# OWL Evolution 二次开发总体设计

> 设计基线：OWL 当前源码 + CAMEL `v0.2.84`。本阶段只产出设计，不修改业务源码。

## 1. 目标与边界

OWL Evolution 在保留 CAMEL `Task`、`ChatAgent`、`Workforce`、`FailureHandlingConfig` 和 `RecoveryStrategy` 的前提下，补充两个控制面能力：

- **Durable Agent**：任务状态、执行 attempt、安全检查点和工具调用账本可持久化；异常退出后从稳定边界恢复。
- **Adaptive Workforce**：以标准化能力、权限、成本和历史表现筛选成员，再复用 CAMEL Coordinator 做最终语义分配。

第一版约束：

- Python 单语言、单服务进程、SQLite；允许同一进程内异步并发。
- 不引入 Temporal、Kafka、Redis、Kubernetes 或独立消息队列。
- 不追求任意指令位置恢复；只从定义好的安全检查点恢复。
- 不承诺任意第三方副作用工具 exactly-once；统一提供 at-least-once、去重、reconcile 和人工审批机制。
- 不序列化 `Workforce`、`ChatAgent`、model client、event loop、锁或 callable。

## 2. 真实源码基线与审计差异

### 2.1 已再次确认的源码事实

- OWL `examples/run.py:45-170` 创建专业 `ChatAgent`，`:173-214` 创建 `Workforce`，`:225-231` 直接执行 `process_task()`。
- `Workforce` 构造器（`CAMEL/camel/societies/workforce/workforce.py:312`）原生接受 `callbacks` 和 `failure_handling_config`。
- `WorkforceCallback`（`.../workforce_callback.py`）覆盖 task created/decomposed/assigned/started/updated/completed/failed、worker created/deleted 和 all completed。
- `Task`（`CAMEL/camel/tasks/task.py:217`）已包含 `id/state/type/parent/subtasks/result/failure_count/assigned_worker_id/dependencies/additional_info`。
- `RecoveryStrategy` 已有 `retry/replan/decompose/create_worker/reassign`；默认 `max_retries=3`。
- `FunctionTool.__call__()` / `async_call()`（`CAMEL/camel/toolkits/function_tool.py:486/:564`）是工具执行包装点。

### 2.2 对 `source-audit.md` 的细化

审计报告总体结论成立，但本次进一步确认：

1. CAMEL callback 的抽象说明明确允许实现“persist or stream events”，因此事件采集应优先直接实现 `WorkforceCallback`，不必解析日志。
2. callback 不能覆盖所有 durable 原子边界：没有 checkpoint/recovery-applied/tool-call 事件；仅靠 callback 不足以恢复。
3. `Task.state` 的源码默认值实际是 `FAILED`，并带有 `TODO: Add logic for OPEN in workforce.py`。Evolution 不能直接沿用该默认值表达持久任务初态，应定义独立状态机并显式映射。
4. `WorkforceSnapshot` 是浅拷贝式内存结构，不可作为 durable checkpoint 格式。
5. 第一版无需新建独立顶层包 `owl_evolution`；当前 wheel 只打包 `owl`（`pyproject.toml`），故新增路径统一放在 `owl/evolution/`，更符合现有工程结构。

## 3. 总体架构

```text
CLI / Gradio（后续）
        │
        ▼
EvolutionService                 统一 submit/run/pause/resume/status
        │
        ├── AtomicStateCommitter ──────┐
        ├── RepositoryUnitOfWork       │ SQLite
        ├── RecoveryService            │ 单事务写状态+事件+checkpoint
        └── TeamService ───────────────┘
                     │
                     ▼
CamelWorkforceFactory
        │
        ├── DurableWorkforce(Workforce)  少量 hook
        ├── PersistenceCallback           生命周期事件
        ├── DurableFunctionTool            工具账本
        └── WorkerSpec → ChatAgent/worker  重建而非反序列化
```

### 3.1 控制面与执行面

- **控制面**：`owl/evolution/`；拥有持久状态机、事务、恢复、成员选择和工具可靠性策略。
- **执行面**：CAMEL；继续负责分解、依赖调度、Agent 池、模型调用、质量判断、失败分析与结果 compose。
- **适配层**：只把持久领域对象映射成 CAMEL 对象，或把 CAMEL 事件投影回持久库；不让数据库模型渗入 CAMEL。

## 4. 模块和文件设计

### 4.1 新增文件

```text
owl/evolution/
├─ __init__.py
├─ config.py                         # EvolutionConfig、DB 路径、版本
├─ domain/
│  ├─ __init__.py
│  ├─ enums.py                      # Run/Task/Attempt/Tool/Worker 状态
│  ├─ models.py                     # dataclass/Pydantic 领域实体
│  └─ transitions.py                # 合法状态转换与不变量
├─ persistence/
│  ├─ __init__.py
│  ├─ connection.py                 # sqlite3 连接、事务、WAL、busy_timeout
│  ├─ repositories.py               # repository Protocol/ABC
│  ├─ unit_of_work.py                # 一个关键转换一个 SQLite transaction
│  ├─ sqlite_repositories.py        # 第一版实现
│  └─ migrations/
│     └─ 001_initial.sql
├─ orchestration/
│  ├─ __init__.py
│  ├─ service.py                    # EvolutionService
│  ├─ checkpoint.py                 # CheckpointService/CheckpointPayload
│  ├─ transitions.py                # TransitionCommand/AtomicStateCommitter
│  ├─ recovery.py                   # RecoveryService、UNKNOWN 处理
│  └─ acceptance.py                 # 软件项目验收门禁
├─ camel_adapter/
│  ├─ __init__.py
│  ├─ factory.py                    # CamelWorkforceFactory
│  ├─ workforce.py                  # DurableWorkforce
│  ├─ worker.py                     # DurableSingleAgentWorker，CP3 hook
│  ├─ callback.py                   # PersistenceCallback，仅收集/归一化事实
│  ├─ fact_buffer.py                # task-scoped callback facts
│  ├─ task_mapper.py                # Task ↔ DurableTask
│  └─ context.py                    # ContextHandoffBuilder
├─ tools/
│  ├─ __init__.py
│  ├─ durable_tool.py               # DurableFunctionTool
│  ├─ ledger.py                     # ToolExecutionLedger
│  ├─ policies.py                   # READ_ONLY/IDEMPOTENT/SIDE_EFFECT
│  ├─ executors.py                  # LocalGuarded/DockerSandbox executor
│  └─ reconcilers.py                # file/git/command postcondition 检查
├─ workforce/
│  ├─ __init__.py
│  ├─ specs.py                      # WorkerSpec/ToolCapability
│  ├─ registry.py                   # WorkerRegistry
│  ├─ scoring.py                    # PerformanceScorer
│  ├─ selector.py                   # 硬过滤+评分+候选集
│  └─ lifecycle.py                  # add/replace/drain/remove
├─ scenarios/
│  └─ software_project.py           # 第一版角色模板和交付物
└─ cli.py                           # submit/run/status/resume/recover

tests/evolution/
├─ unit/
├─ integration/
└─ fixtures/
```

### 4.2 后续需要修改的现有文件

| 文件 | 最小改动 |
|---|---|
| `pyproject.toml` | 增加 Evolution CLI entry point；SQLite 使用标准库，不新增 DB 依赖 |
| `examples/run.py` | 保留现有函数；新增可选 `construct_evolution_service()` 或改由 `owl.evolution.cli` 调用现有 Agent factory |
| `examples/run_{claude,deepseek,gemini,groq,qwen,vllm}.py` | 第二阶段再抽取共同 `WorkerSpec`；首版只支持一个参考模型配置，避免同时改七份 |
| `owl/webapp.py` | durable CLI 验证后再接 submit/status/resume；不作为第一批改动 |
| `owl/webapp_zh.py`、`owl/webapp_jp.py` | 与主 Web 同步，避免再次漂移 |
| `owl/utils/document_toolkit.py` | 原工具不直接改；在装配时用 `DurableFunctionTool` 包裹 |

不修改 CAMEL 安装包源码。

## 5. 复用、包装与扩展清单

### 5.1 直接复用

- `camel.tasks.Task`：运行时任务载体、分解与 compose。
- `camel.agents.ChatAgent`：模型、memory 和工具循环。
- `camel.societies.Workforce`：依赖调度、质量检查和 recovery。
- `FailureHandlingConfig`、`RecoveryStrategy`：失败策略配置。
- `SingleAgentWorker`、`AgentPool`：同角色并发 clone。
- OWL `DocumentProcessingToolkit` 和 CAMEL toolkit。

### 5.2 callback 使用点

新增 `PersistenceCallback(WorkforceCallback)`，但它不再直接写关键 projection：

- `task_created/decomposed/assigned/started/updated/completed/failed`：转换为不可变 `CallbackFact`，放入 task-scoped `FactBuffer`，由 adapter 在相应安全点一次性提交。
- `worker_created/deleted`：由 `AtomicStateCommitter` 原子提交 membership projection + event；失败时阻止该 worker 参与调度。
- `log_message/all_tasks_completed`：只作为观测事件，可单独提交 event-only transaction；最终 Run 成功仍由验收门禁判断。

callback 方法为同步接口，禁止执行模型、慢 I/O 或独立的关键状态写入。重复 fact 由 `(run_id,event_type,task_id,attempt_no,semantic_version)` 去重。adapter 提交后清空对应 fact；崩溃前未提交的 fact 不被当作 durable 事实。

### 5.3 自定义 adapter 使用点

`DurableWorkforce(Workforce)` 只覆盖以下受保护方法，并始终先/后调用 `super()`：

- `_decompose_task()`：super 成功后保存 `DECOMPOSITION_COMMITTED` checkpoint。
- `_post_task()`：投递前以事务保存 assignee、attempt 和 `BEFORE_DISPATCH` checkpoint；随后调用 super。
- `_handle_completed_task()`：super 完成父任务状态推进/compose 后保存 CP5；worker 原始结果不在此首次落库。
- `_apply_recovery_strategy()`：super 成功后保存 strategy、更新后的 task graph 与 `RECOVERY_APPLIED` checkpoint。
- `_find_assignee()`：逐 task 建立候选 scope，调用父类实际分配逻辑，并强制 Top-K 二次校验。
- `_get_valid_worker_ids()` / `_get_child_nodes_info()`：候选 scope 内只暴露 Top-K；scope 外保持父类行为。
- `_handle_task_assignment_fallbacks()`：候选 scope 内禁止未经 registry 验证的 fallback worker。

这些不是 CAMEL 稳定公共 API，必须：锁定 `camel-ai==0.2.84`、做签名测试、每次升级执行 adapter contract tests。若上游新增正式 hook，应立即迁移。

`DurableSingleAgentWorker._process_task()` 调用父类后、`Worker._process_single_task()` 返回 channel 前提交 task/attempt/tool summary 与 CP3，从而同时覆盖成功和失败结果。

`DurableFunctionTool(FunctionTool)` 覆盖 `__call__()` 和 `async_call()`，但沿用原 callable 的 OpenAI schema；运行上下文由 `contextvars` 传入 `run_id/task_id/attempt_id`，不污染模型可见参数。

## 6. 第一版产品场景：长期软件项目开发

### 6.1 角色、职责与交付物

| Agent | 职责 | 必须交付 |
|---|---|---|
| Product/Planner Agent | 澄清目标、拆 Epic/Task、定义验收标准和依赖 | 任务图、验收标准、风险列表 |
| Repository Analyst Agent | 只读分析仓库结构、约束和影响面 | 源码定位报告、修改清单 |
| Architect Agent | 在现有架构内给出最小设计 | ADR/接口契约/数据变更方案 |
| Implementation Agent | 在授权工作区实现单个可审查任务 | 代码 diff、变更说明 |
| Test Agent | 设计并运行单元/集成测试 | 测试代码、命令、结果 |
| Reviewer Agent | 审查正确性、安全性、回归和范围 | review findings、通过/退回结论 |
| Integrator Agent | 汇总已通过任务、解决小范围集成问题 | 集成结果、最终变更摘要 |
| Acceptance Agent | 按用户标准和测试门禁验收 | 验收报告、未满足项 |

首版团队不必一次全建。Planner 常驻；Repository Analyst 与 Architect 先加入；Implementation/Test/Reviewer 按任务类型动态加入。Integrator/Acceptance 在里程碑结束时加入。

### 6.2 完成标准

单个 durable task 完成必须同时满足：

1. CAMEL Task 返回非失败结果；
2. 指定 deliverable 已持久记录；
3. 要求的验证命令 exit code 为 0；
4. Reviewer/Acceptance 门禁通过；
5. 所有关键 tool ledger 项均非 `RUNNING/UNKNOWN`。

整个 Run 成功必须满足所有 required task 为 `SUCCEEDED`、无阻断依赖、验收测试通过，并生成最终报告。CAMEL `AllTasksCompletedEvent` 本身不是充分条件。

## 7. 模块调用顺序

```text
cli.submit(goal)
 → EvolutionService.create_run()
 → SoftwareProjectScenario.initial_worker_specs()
 → WorkerRegistry.register()
 → CamelWorkforceFactory.build(run_id, specs, callback, durable tools)
 → DurableWorkforce.process_task_async(camel.Task)
 → callback + adapter checkpoints → SQLite
 → Workforce recovery strategies
 → AcceptanceService.evaluate()
 → EvolutionService.complete_run()
```

恢复路径：

```text
cli.recover()
 → RecoveryService.scan_recoverable_runs()
 → claim run lease
 → reconcile RUNNING/UNKNOWN tool calls
 → load latest valid checkpoint + current projections
 → CamelWorkforceFactory.rebuild()
 → TaskMapper.rebuild_open_tasks()
 → resume only safe/retryable attempts
```

## 8. 个人开发成本控制

- 首版只支持 SQLite 和一个进程 owner，不做分布式选主。
- 用标准库 `sqlite3` + SQL migration，不引入 ORM。
- 先做 CLI 演示，再接 Gradio。
- 先覆盖只读工具、代码执行和工作区文件写入；外部发消息/支付等工具默认禁用。
- 先做固定角色模板 + 可评分选择，不做完全自由的 Agent 自生成市场。
- 只实现安全点恢复，不恢复模型 token stream 中间态。

## 9. 关键风险和缓解

| 风险 | 缓解 |
|---|---|
| CAMEL protected hook 变化 | 精确锁版本、签名/行为 contract test、adapter 单点隔离 |
| callback 与 checkpoint 重复事件 | event `dedupe_key` 唯一约束，repository upsert |
| crash 位于 DB commit 与 channel post 之间 | attempt 状态 `DISPATCH_READY`；恢复时重新投递但工具 ledger 去重 |
| 工具已执行但结果未落库 | 标记 `UNKNOWN`，按工具 policy reconcile/审批，禁止盲重试副作用工具 |
| SQLite 并发锁 | WAL、短事务、busy_timeout、单 writer service |
| 动态建员失控 | max team size、预算、权限 allowlist、角色 TTL |
| LLM 错误分配 | 硬约束前置、候选集限制、assignment 验证、失败 reassign |

## 10. 审查修订：统一原子状态提交

### 10.1 唯一关键写入口

所有关键转换只能调用：

```text
AtomicStateCommitter.commit(TransitionCommand) -> CommitReceipt
```

`TransitionCommand` 同时携带 expected versions、projection mutations、events、checkpoint 和 dedupe key。`RepositoryUnitOfWork` 在一个 SQLite transaction 中按“校验版本 → 更新 projection → 插入 event → 插入 checkpoint → commit”执行。任何一步失败全部 rollback。

`CheckpointService` 只构造/校验 payload，不拥有 connection、不自行 commit。Repository 只提供同一 UoW 内的 SQL 操作，不允许 service 拼接多个独立 repository transaction。

### 10.2 关键转换所有权

| 转换 | Callback | Adapter/Service |
|---|---|---|
| 分解完成 | 收集 created/decomposed facts | `_decompose_task` 提交 graph+events+CP1 |
| 分配/投递前 | 收集 assigned/started facts | `_post_task` 提交 assignee+attempt+events+CP2 |
| worker 返回 | 此时 CAMEL 尚未发 completed/failed callback | `DurableSingleAgentWorker` 直接提交 task+attempt+tool summary+`WORKER_RESULT_RECORDED`+CP3 |
| recovery 应用 | 收集 updated/decomposed facts | `_apply_recovery_strategy` 提交 graph/member/attempt+CP4 |
| parent compose | 收集后续 completed fact | `_handle_completed_task` 提交 parent result+event+CP5 |
| Run terminal | 收集 all-completed 观测 | `EvolutionService` 经 acceptance 后原子提交 |

callback 绝不覆盖已有 terminal projection。重复 callback 只产生相同 dedupe key；版本不匹配时返回 already-applied 或 conflict，不做 last-write-wins。

### 10.3 持久化失败传播

关键 commit 失败时 adapter 设置内存 `durability_fault`、禁止新 dispatch、请求 `stop_gracefully()` 并抛出 `DurabilityCommitError`。Orchestrator 捕获后停止当前 owner；若数据库仍可写，单独把 Run 标为 `PAUSED` 并记录 `error_code=DURABILITY_FAULT`，若数据库不可用则依靠 lease 到期由下次启动恢复。不得记录日志后继续推进。

## 11. 审查修订：软件执行隔离

第一版提供两级 executor，明确 `cwd` 不是安全沙箱：

- `LocalGuardedExecutor`：仅用于用户信任的本地仓库。每 Run 创建临时工作副本或 `git worktree`；realpath 白名单、命令 allowlist、无 shell 拼接、timeout、进程树终止、输出限额。它是防误操作层，不宣称隔离恶意代码。
- `DockerSandboxExecutor`（可选但处理不可信代码时强制）：只挂载 Run 工作区，默认只读源 + 独立可写层，`--network none`、CPU/memory/pids 限制、非 root、超时 kill。个人开发者可在已安装 Docker 时启用，不引入常驻业务中间件。

所有写入在临时工作区发生；进入用户仓库前生成 diff，由 Reviewer 检查路径、二进制、secret 和大文件。删除、覆盖仓库外路径、网络开启、安装系统包、git push/reset/clean、修改 CI/凭据等需人工审批。Windows 本地模式无法仅靠标准库可靠限制 CPU/内存/网络，因此不可信代码必须使用容器或拒绝执行。

