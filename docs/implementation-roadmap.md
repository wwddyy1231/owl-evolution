# OWL Evolution 实施路线图

## 1. 总体顺序

```text
T0 基线契约
 → T1 领域模型
 → T2 SQLite/UoW/原子提交
 → T3 callback fact bridge
 → T5 tool ledger + 受控执行
 → T4 checkpoint + worker/workforce adapter
 → T6 durable orchestration
 → T7 crash recovery
 → T8 WorkerSpec/registry
 → T9 评分与选择
 → T10 团队调整
 → T11 软件项目场景
 → T12 CLI 端到端
 → T13 Web 接入与加固（后置）
```

每个任务均应形成独立 commit；通过验收后再进入下一项。

## 2. T0：源码契约测试与开发骨架

**开发目标**：固定 CAMEL v0.2.84 适配边界，建立空的 Evolution 包和测试目录。

**修改文件**：

- 新增 `owl/evolution/__init__.py`、`owl/evolution/config.py`
- 新增 `tests/evolution/unit/test_camel_contract.py`
- 后续修改 `pyproject.toml` 测试配置（若现有 pytest 可直接发现则不改）

**实现步骤**：

1. 读取实际 CAMEL package version。
2. 断言 `Workforce.__init__` 支持 callbacks/failure config。
3. 断言 Workforce `_decompose_task/_post_task/_handle_completed_task/_apply_recovery_strategy/_find_assignee/_get_valid_worker_ids/_get_child_nodes_info/_handle_task_assignment_fallbacks` 与 `SingleAgentWorker._process_task` 签名。
4. 断言 `WorkforceCallback` 必需方法与事件字段。
5. 断言 `FunctionTool.__call__/async_call` 可包装。
6. 记录并断言 assignment、dispatch、worker return、complete/recovery 的方法调用顺序。
7. 对每个 adapter 目标方法验证 `super()` 调用恰好一次，并检查调用前后 Workforce 状态变化。
8. 加入并发 worker、五类 Recovery Strategy 和 hook 故障注入的契约场景。

**前置依赖**：无。

**难度**：低。

**技术风险**：当前工作环境未安装 CAMEL；实现阶段必须先按 `pyproject.toml` 安装精确依赖。

**单元测试**：即 contract test；版本/签名不符必须 fail fast。

**集成测试**：构造最小 mock ChatAgent/Workforce，不调用真实 LLM；并发执行、Recovery Strategy 完整链路和 checkpoint hook 前后异常。

**验收标准**：CI/本地能明确报告兼容或不兼容；不得静默跳过 protected API 检查；升级满足第 18 节准入条件。

## 3. T1：领域模型和状态机

**开发目标**：建立与 CAMEL 解耦的 Run/Task/Attempt/Event/Checkpoint/Tool/Worker 状态。

**修改文件**：

- 新增 `owl/evolution/domain/enums.py`
- 新增 `owl/evolution/domain/models.py`
- 新增 `owl/evolution/domain/transitions.py`
- 新增 `tests/evolution/unit/test_transitions.py`

**实现步骤**：

1. 实现文档定义的枚举与不可变 ID/时间字段。
2. 定义合法状态转移表和 guard。
3. 定义完成判定函数，不依赖聊天记录。
4. 定义 JSON serialization schema version。

**前置依赖**：T0。

**难度**：中。

**技术风险**：把 CAMEL `TaskState.FAILED` 默认值错误映射为新任务初态。

**单元测试**：所有合法/非法转换、terminal 状态不可回退、required dependency 和 UNKNOWN 完成阻断。

**集成测试**：创建软件项目 Run 的最小 task graph，并推进到成功/失败。

**验收标准**：状态机覆盖设计文档；非法推进抛明确领域异常。

## 4. T2：SQLite schema、Unit of Work 与原子提交

**开发目标**：实现所有 durable 数据原子持久化。

**修改文件**：

- 新增 `owl/evolution/persistence/connection.py`
- 新增 `owl/evolution/persistence/repositories.py`
- 新增 `owl/evolution/persistence/unit_of_work.py`
- 新增 `owl/evolution/persistence/sqlite_repositories.py`
- 新增 `owl/evolution/orchestration/transitions.py`
- 新增 `owl/evolution/persistence/migrations/001_initial.sql`
- 新增 `tests/evolution/unit/test_sqlite_repositories.py`

**实现步骤**：

1. migration runner、WAL/foreign key/busy timeout。
2. 实现每线程短连接、单 writer lock 和 transaction UoW；repository 不自行 commit。
3. 实现 version compare-and-set、lease claim/renew/release。
4. 实现 event dedupe、checkpoint sequence/hash。
5. 对 tool ledger 建唯一幂等索引。
6. 实现 `AtomicStateCommitter.commit(TransitionCommand)`，同一事务更新 projection/event/checkpoint。
7. 实现 event chain、watermark 和 checkpoint/projection version 校验。

**前置依赖**：T1。

**难度**：中高。

**技术风险**：嵌套事务、SQLite lock、部分写入。

**单元测试**：CRUD、FK、unique、rollback、CAS、lease 竞争、checkpoint hash；在 projection/event/checkpoint 各步骤注入异常均整体 rollback；并发 async command 串行写。

**集成测试**：临时 DB 从建库到重开读取完整 Run。

**验收标准**：注入异常不会留下半个状态转换；两 owner 只能一个 claim 成功。

## 5. T3：CAMEL callback fact bridge

**开发目标**：不解析日志即可持久化 Workforce 生命周期事实。

**修改文件**：

- 新增 `owl/evolution/camel_adapter/callback.py`
- 新增 `owl/evolution/camel_adapter/fact_buffer.py`
- 新增 `owl/evolution/camel_adapter/task_mapper.py`
- 新增 `tests/evolution/unit/test_persistence_callback.py`

**实现步骤**：

1. 完整实现 `WorkforceCallback` 抽象方法。
2. 映射 CAMEL event → immutable CallbackFact，不独立更新关键 projection。
3. 用 run/task/attempt 上下文生成 dedupe key，由 adapter 原子消费。
4. 日志类 event-only command 仍通过 AtomicStateCommitter。
5. 持久失败设置 DurabilityFaultController，阻止新 dispatch。

**前置依赖**：T0、T2。

**难度**：中。

**技术风险**：callback 重复、部分事件缺 attempt id、事件顺序不等于事务顺序。

**单元测试**：每类 event 映射、重复回调去重、未知 task 处理。

**集成测试**：最小 Workforce 使用 mock worker，验证 created→assigned→started→completed 事件链。

**验收标准**：CAMEL 生命周期可查询；callback 不承担 checkpoint、Attempt 更新或 recovery 决策；重复 callback 不覆盖 terminal 状态。

## 6. T4：DurableWorkforce 与五类 checkpoint

**开发目标**：在真实安全边界保存可恢复快照。

**修改文件**：

- 新增 `owl/evolution/camel_adapter/workforce.py`
- 新增 `owl/evolution/camel_adapter/worker.py`
- 新增 `owl/evolution/orchestration/checkpoint.py`
- 扩展 `task_mapper.py`
- 新增 `tests/evolution/unit/test_checkpoint_service.py`
- 新增 `tests/evolution/integration/test_durable_workforce_hooks.py`

**实现步骤**：

1. 实现纯数据 `CheckpointPayload`。
2. DurableWorkforce 覆盖最小 protected methods，委托 super。
3. `DurableSingleAgentWorker._process_task()` 在 channel return 前提交 CP3。
4. CP1–CP5 均以一个 TransitionCommand 同时提交 projection/event/checkpoint。
5. 保存 runtime/schema/prompt/tool versions 和 payload hash。
6. 实现从 durable task graph 重建 CAMEL Task。

**前置依赖**：T2、T3、T5（CP3 依赖 tool ledger 证据）。

**难度**：高。

**技术风险**：CAMEL 内部调用顺序、override 重入、compose 检测错误。

**单元测试**：payload 构建、hash、无 Python 对象/callable、Task 双向映射。

**集成测试**：真实 Workforce mock LLM 跑分解/分配/成功/失败/五类 recovery/compose；断言调用顺序、super 次数、并发行为；CP1–CP5 每个 SQL 步骤故障注入。

**验收标准**：五类检查点均可生成并重建等价 task graph；关键转换不存在部分提交；adapter 不复制 CAMEL 方法主体。

## 7. T5：Tool Execution Ledger、工具包装与受控执行

**开发目标**：所有纳管工具调用有 PLANNED→终态记录和幂等/reconcile 策略。

**修改文件**：

- 新增 `owl/evolution/tools/policies.py`
- 新增 `owl/evolution/tools/ledger.py`
- 新增 `owl/evolution/tools/durable_tool.py`
- 新增 `owl/evolution/tools/executors.py`
- 新增 `owl/evolution/tools/reconcilers.py`
- 新增 `tests/evolution/unit/test_tool_ledger.py`
- 新增 `tests/evolution/integration/test_durable_function_tool.py`

**实现步骤**：

1. canonical args/hash/idempotency key。
2. 实现 READ_ONLY/IDEMPOTENT/SIDE_EFFECT policy。
3. 子类化 `FunctionTool`，保留原 schema，覆盖 sync/async 执行。
4. 用 `contextvars` 注入 run/task/attempt。
5. 为每类工具实现程序化 logical operation ID resolver；无 resolver 的 SIDE_EFFECT 必须审批。
6. 实现文件写入/git/命令的首批 reconciler。
7. 实现可信代码用 `LocalGuardedExecutor` 和不可信代码用可选 `DockerSandboxExecutor`。
8. 临时 worktree、realpath/argv allowlist、timeout、进程树 kill、输出限额；容器增加 network/CPU/memory/pids/non-root 限制。

**前置依赖**：T0、T2。

**难度**：高。

**技术风险**：不可序列化结果、sync/async 差异、工具 schema 被 wrapper 改坏、secret 泄露。

**单元测试**：hash 稳定、成功结果复用、FAILED/UNKNOWN、secret redact、policy 分支。

**集成测试**：同一逻辑操作调用两次只产生一次文件副作用；模拟 crash 后 reconcile；路径穿越、命令注入、超时、进程树、网络和资源限制。

**验收标准**：工具 schema 与原工具一致；SIDE_EFFECT UNKNOWN 不自动盲重试；本地模式不声称恶意代码隔离，无容器时拒绝不可信执行。

## 8. T6：EvolutionService durable orchestration

**开发目标**：提供统一 submit/run/pause/resume/cancel/status 控制面。

**修改文件**：

- 新增 `owl/evolution/orchestration/service.py`
- 新增 `owl/evolution/camel_adapter/factory.py`
- 新增 `owl/evolution/orchestration/acceptance.py`
- 新增 `tests/evolution/integration/test_orchestration_service.py`

**实现步骤**：

1. 创建 Run、冻结 config/runtime versions。
2. factory 构造 coordinator/task agent/worker/callback/durable tools。
3. 后台 async task 运行 `process_task_async()`；同步 CLI 不直接调用 `process_task()`。
4. 状态查询从 DB 读取，不从 Workforce 私有字段读取。
5. pause/cancel 实现 drain 语义；最终状态经过 AcceptanceService。

**前置依赖**：T3–T5。

**难度**：高。

**技术风险**：event loop 生命周期、callback DB 异常、取消窗口。

**单元测试**：service command validation、Run transition、acceptance rules。

**集成测试**：提交小任务→完成；暂停→恢复；取消时无新 dispatch。

**验收标准**：所有对外状态均来自 durable store；完成事件不绕过验收门禁。

## 9. T7：服务重启恢复和故障注入

**开发目标**：从 SQLite 恢复未完成 Run。

**修改文件**：

- 新增 `owl/evolution/orchestration/recovery.py`
- 新增 `tests/evolution/integration/test_crash_recovery.py`
- 新增 `tests/evolution/fixtures/crash_points.py`

**实现步骤**：

1. 扫描 recoverable/paused/waiting Run。
2. lease claim，RUNNING attempt/tool 转 UNKNOWN。
3. reconcile tool calls。
4. 读取 latest valid checkpoint，重建 team/Task/Workforce。
5. 对 DISPATCH_READY 复用 attempt 重投；对 UNKNOWN 按 policy 处理。
6. 续租和 graceful release。

**前置依赖**：T6。

**难度**：很高。

**技术风险**：重复推进、checkpoint/projection 不一致、未知副作用。

**单元测试**：recoverability 分类、checkpoint fallback、invariant checker。

**集成测试**：覆盖 durable design 的九个 crash 点，使用子进程强制退出后重启。

**验收标准**：至少一次长任务在 worker 执行前后 crash 均能恢复；无重复文件写入；不确定副作用停在审批状态。

## 10. T8：WorkerSpec 和能力注册中心

**开发目标**：标准化角色、工具、模型、权限、成本和并发约束。

**修改文件**：

- 新增 `owl/evolution/workforce/specs.py`
- 新增 `owl/evolution/workforce/registry.py`
- 新增 `tests/evolution/unit/test_worker_registry.py`

**实现步骤**：

1. 定义 WorkerSpec/ToolCapability/PermissionPolicy。
2. 白名单 factory registry，禁止数据库 callable/import path 任意执行。
3. 注册、版本、启停、run snapshot。
4. 从 spec 生成 CAMEL worker description 和 ChatAgent。

**前置依赖**：T2。

**难度**：中。

**技术风险**：能力标签过细/过粗、权限未真正约束工具。

**单元测试**：schema、版本冲突、factory allowlist、权限校验。

**集成测试**：由 spec 构造 worker 并注册到 Workforce。

**验收标准**：Run 能重启后用冻结 spec version 重建同等 worker。

## 11. T9：历史表现评分和候选选择

**开发目标**：实现硬过滤、可解释评分和 Top-K。

**修改文件**：

- 新增 `owl/evolution/workforce/scoring.py`
- 新增 `owl/evolution/workforce/selector.py`
- 扩展 `owl/evolution/camel_adapter/workforce.py`
- 扩展 SQLite metrics repository
- 新增 `tests/evolution/unit/test_candidate_selector.py`

**实现步骤**：

1. 实现硬规则及 rejection reasons。
2. 实现 Bayesian success、质量、可靠性、时延、成本、fit 和 confidence。
3. 实现冷启动 prior 与受控 exploration。
4. 输出 selection trace；冻结 scoring policy/spec/metrics watermark。
5. 在 DurableWorkforce 中用 AssignmentScope 逐 task 限制 `_get_valid_worker_ids()` 与 `_get_child_nodes_info()`。
6. 调用父类 `_find_assignee([task])` 后二次验证 candidate membership；约束 fallback 建员。

**前置依赖**：T8；指标更新依赖 T3/T6。

**难度**：中高。

**技术风险**：样本偏差、缺失指标、Coordinator 忽略排序。

**单元测试**：每个过滤规则、公式边界、冷启动、tie-break、固定 seed。

**集成测试**：构造历史 attempts，验证候选变化；恶意 Coordinator 返回“真实存在但非候选”的 ID 必须被拒绝；不同 task 候选 scope 不串用；未审批 fallback worker 不得分配。

**验收标准**：每次选择都能给出过滤原因、分项得分和最终候选；权限永远优先于分数。

## 12. T10：动态团队生命周期

**开发目标**：安全 add/replace/reassign/drain/remove-on-rebuild。

**修改文件**：

- 新增 `owl/evolution/workforce/lifecycle.py`
- 新增 `owl/evolution/camel_adapter/context.py`
- 扩展 `factory.py`、`workforce.py`
- 新增 `tests/evolution/integration/test_team_lifecycle.py`

**实现步骤**：

1. member 状态机和 team size/budget guard。
2. 对 CAMEL CREATE_WORKER 结果登记临时 spec/member。
3. 失败后 REASSIGN 创建 handoff/new attempt。
4. DRAINING 阻止新任务；in-flight 完成后 rebuild 排除成员。
5. 不直接修改 CAMEL `_children` 删除节点。

**前置依赖**：T7–T9。

**难度**：高。

**技术风险**：in-flight 所有权、动态 worker 权限、handoff 信息不足。

**单元测试**：member transitions、预算、handoff redaction。

**集成测试**：技能缺口新增、失败替换、drain 中任务安全结束、重启后移除。

**验收标准**：不可中断工具运行时不会销毁 Agent；团队变化完整留痕。

## 13. T11：长期软件项目场景

**开发目标**：提供第一版可演示角色模板、任务类型和验收门禁。

**修改文件**：

- 新增 `owl/evolution/scenarios/software_project.py`
- 新增 `tests/evolution/integration/test_software_project_scenario.py`

**实现步骤**：

1. 定义 Planner/Analyst/Architect/Implementation/Test/Reviewer/Integrator/Acceptance WorkerSpec。
2. 定义任务类型、required artifacts、角色隔离规则。
3. 定义 repository revision、test command 和 acceptance report。
4. 首版限制在临时 fixture workspace，避免破坏真实仓库。
5. 所有代码/命令通过 T5 executor；本地可信模式与容器不可信模式明确区分。
6. Git diff 经 Reviewer 检查后才能合入目标工作区；push/reset/clean、仓库外写入、网络开启和系统包安装走审批。

**前置依赖**：T8–T10。

**难度**：中高。

**技术风险**：任务过大、Agent 写入越界、测试命令不稳定。

**单元测试**：模板权限、交付物要求、实现者/reviewer 隔离。

**集成测试**：小型 Python bugfix 项目，从分析到测试验收。

**验收标准**：生成任务图、动态团队、代码 diff、测试结果、review 和 acceptance report。

## 14. T12：CLI 端到端演示

**开发目标**：个人开发者可不启动 Web 即验证 durable/adaptive 能力。

**修改文件**：

- 新增 `owl/evolution/cli.py`
- 修改 `pyproject.toml` 添加 `owl-evolution` entry point
- 最小修改 `examples/run.py`，复用其 agent/tool 创建逻辑或抽出 factory
- 新增 `tests/evolution/integration/test_cli.py`

**实现步骤**：

1. 命令：`init-db/submit/run/status/events/pause/resume/recover/approve/cancel`。
2. JSON 与人类可读输出。
3. submit 后返回 run id；run/status 可跨进程调用。
4. 提供 `--simulate-crash-at` 仅测试环境使用。

**前置依赖**：T6–T11。

**难度**：中。

**技术风险**：CLI 进程退出时后台任务生命周期；首版 `run` 命令应前台持有 owner lease。

**单元测试**：参数、exit code、错误消息。

**集成测试**：子进程 submit/run/crash/recover/status。

**验收标准**：一套命令可完整演示服务重启恢复和失败后团队调整。

## 15. T13：Gradio 接入与生产前加固

**开发目标**：在 CLI 稳定后，把 durable run 控制接入现有 UI，并解决当前接口漂移。

**修改文件**：

- 修改 `owl/webapp.py`
- 同步修改 `owl/webapp_zh.py`、`owl/webapp_jp.py`
- 评估删除或明确弃用 `owl/webapp_backup.py`
- 新增 UI service adapter tests

**实现步骤**：

1. UI 不再要求 Workforce 示例提供 `construct_society()`；调用 EvolutionService。
2. 增加 run id/status/events/pause/resume/approval。
3. 移除全局单一 CURRENT_PROCESS 假设，按 run id 查询。
4. 保持旧 RolePlaying 模式为明确的 legacy 选项，而非隐式混用。

**前置依赖**：T12。

**难度**：中高。

**技术风险**：三份 UI 重复、线程与 async bridge、浏览器刷新后的状态恢复。

**单元测试**：service adapter，不依赖浏览器。

**集成测试**：提交、刷新页面、暂停、重启服务、恢复、审批。

**验收标准**：刷新/重启不丢 Run；UI 与 CLI 展示同一数据库状态。

## 16. 里程碑

| 里程碑 | 包含任务 | 可独立演示结果 |
|---|---|---|
| M1 Durable Data | T0–T3 | CAMEL 事件可靠写入 SQLite |
| M2 Safe Checkpoint | T4–T5 | task/tool 安全点与幂等文件操作 |
| M3 Restart Recovery | T6–T7 | 进程 crash 后恢复 Run |
| M4 Adaptive Team | T8–T10 | 可解释选员、替换、新增和 drain |
| M5 Product Demo | T11–T12 | 软件项目从目标到测试验收 |
| M6 UI | T13 | Gradio durable 控制台 |

## 17. 第一版总体验收

在一个小型 Python 项目 fixture 上：

1. 用户提交开发目标，系统持久化 Run 并拆出带依赖任务。
2. 按权限/能力/历史表现组建团队，保留选择 trace。
3. Implementation 执行后人为终止进程。
4. 新进程扫描并 claim Run，从有效 checkpoint 恢复。
5. 已成功且幂等键相同的工具不重复产生副作用。
6. 模拟 worker 失败，系统 reassign 或新增合格 worker，并完成 context handoff。
7. Test/Reviewer/Acceptance 通过后 Run 才为 `SUCCEEDED`。
8. 数据库能完整查询 task attempts、events、checkpoints、tool ledger 和 team changes。

若存在无法 reconcile 的副作用工具，正确验收结果是进入 `WAITING_APPROVAL`，而不是宣称自动恢复成功。

## 18. CAMEL v0.2.84 锁定与升级准入

`pyproject.toml` 继续精确锁定 `camel-ai[owl]==0.2.84`。升级 PR 必须同时满足：

1. T0 签名、调用顺序、super 次数和状态前后变化测试通过；
2. callback event 字段/触发点 golden tests 无未解释差异；
3. 并发 worker 和 TaskChannel claim/return 行为测试通过；
4. retry/replan/reassign/decompose/create_worker 五条完整 recovery 测试通过；
5. CP1–CP5 故障注入满足原子性；
6. Top-K 非候选绕过测试通过；
7. sync/async `FunctionTool` ledger 测试通过；
8. crash recovery 矩阵无重复副作用；
9. 人工审查 CAMEL release diff 后更新兼容性记录和 runtime version；
10. 任一关键项失败则保持旧版本，不提供“非 durable 降级运行”。

