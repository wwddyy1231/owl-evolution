# OWL Evolution

> **Durable execution + adaptive workforce control plane, built around [OWL](https://github.com/camel-ai/owl) and [CAMEL-AI](https://github.com/camel-ai/camel) v0.2.84.**
>
> 在 OWL / CAMEL 之上新增的"控制面"：让多智能体任务可以崩溃恢复、可以审计、可以把工具副作用控制在可解释的范围内；成员选择从"LLM 自由发挥"变成"硬约束 + 可解释评分 + Top-K 候选"。

本仓库是 OWL 的一个 fork，上游 OWL 的示例、工具与 README 保持原样；新增实现全部位于 [`owl/evolution/`](owl/evolution)，设计文档位于 [`docs/`](docs)，测试位于 [`tests/evolution/`](tests/evolution)。

---

## 1. 为什么需要这一层

OWL 把 Agent 装配、工具包和 UI 做得很薄，真正的调度能力来自 CAMEL 的 `Workforce`。但 `Workforce` 是**进程内**调度器：

- 任务队列、依赖图、assignee、并发计数、快照全部在 Python 内存里，进程退出即丢失；
- 工具调用直接执行 callable，没有幂等键、调用账本和副作用对账；
- 成员选择只依赖 Coordinator 对 worker description 的语义判断，没有权限、容量、预算和历史表现的确定性约束；
- `WorkforceSnapshot` 是浅拷贝的内存结构，不能作为可重启的 checkpoint；
- `AllTasksCompletedEvent` 只说明"调度器认为都跑完了"，不构成验收证据。

因此这一层的目标不是"再加几个 Agent"，而是补齐**执行真相**：

| 问题 | 本项目给出的答案 |
|---|---|
| 崩溃后任务图还在吗？ | 持久化任务图 + 依赖 + attempt + 版本号，按 checkpoint 重建 |
| 结果已产生但没落库怎么办？ | 把 CP3 前移到 worker 返回内存 channel 之前 |
| 工具会不会重复执行？ | canonical JSON 幂等键 + 三档策略 + 四类 reconciler + 审批兜底 |
| LLM 会不会选错人？ | 硬过滤 → 版本化评分 → Top-K 候选域 → 派发前二次校验 |
| 状态为什么是这样？ | 单事务原子提交 + append-only 事件 + receipt，可回放审计 |

## 2. 架构

```text
                   ┌──────────────────────────────────────────┐
                   │            CAMEL / OWL (执行面)           │
                   │  ChatAgent · Task · Workforce · Channel   │
                   └───────────────────▲──────────────────────┘
                                       │ 仅通过 callback / 受保护 hook / 工具包装接入
┌──────────────────────────────────────┴──────────────────────────────────────┐
│                        owl/evolution (控制面)                                │
│                                                                             │
│  domain/          状态机与不变量（Run/Task/Attempt/Tool/Approval/Worker）     │
│  persistence/     SQLite + UnitOfWork + AtomicStateCommitter + 事件/检查点    │
│  camel_adapter/   WorkforceCallback → FactBuffer → CP1..CP5 → 重建           │
│  tools/           幂等键 · 账本 · reconciler · 受控执行器                     │
│  registry/        WorkerSpec 版本化 · 容量预留 · drain · 指标                 │
│  assignment/      候选集 · 授权 TTL · 原子派发 · 派发前 guard                 │
│  adaptive/        需求分析 → 组队规划（硬约束优先，可解释）                   │
│  metrics/         采集 → 聚合 → 评分快照（贝叶斯平滑 + 置信因子）             │
└─────────────────────────────────────────────────────────────────────────────┘
```

设计原则：

1. **不 fork 内核**：不修改 CAMEL 安装包，也不把数据库模型渗进 CAMEL；适配层只做双向映射。
2. **不序列化运行对象**：`Workforce`/`ChatAgent`/model client/event loop 无法可靠反序列化，恢复时按 `WorkerSpec` **重建**。
3. **只在安全点恢复**：不做 token 级恢复，任何"执行到一半"的中间态都显式建模为 `UNKNOWN`。
4. **控制面持有真相**：`Workforce` 的内存是执行缓存，数据库投影才是系统记录。

## 3. 关键机制

### 3.1 单事务原子提交

所有关键状态推进只能走一个入口：

```text
AtomicStateCommitter.commit(TransitionCommand) -> CommitReceipt
```

一个 `BEGIN IMMEDIATE` 事务内完成：版本校验（compare-and-set）→ 投影更新 → 追加事件 → 写 checkpoint → 记录 receipt。任一步失败整体回滚，不会出现"事件已写、attempt 未更新"或"任务已完成、checkpoint 未提交"。

- `command_id + payload_hash`：同命令重复提交返回 `already_applied`；同 ID 不同负载判定为损坏。
- 乐观锁：`expected_version` 不匹配直接失败，不做 last-write-wins。
- 故障注入：投影后 / 事件后 / checkpoint 后 / receipt 前四个阶段注入异常，均有测试断言"全有或全无"。

### 3.2 五类安全检查点

| 检查点 | 触发位置 | 落库内容 |
|---|---|---|
| `DECOMPOSITION_COMMITTED` | `_decompose_task()` super 成功后 | 任务图、依赖边、child 初态、DAG 校验 |
| `BEFORE_DISPATCH` | `_post_task()` 投递前 | assignee、新 attempt、候选与评分决策 |
| `WORKER_RESULT_RECORDED` | worker 返回 channel 之前 | 原始结果 + hash、attempt 终态、工具汇总、artifacts |
| `RECOVERY_APPLIED` | `_apply_recovery_strategy()` 成功后 | 策略、新任务图/成员/attempt |
| `COMPOSITION_COMMITTED` | 父任务 compose 之后 | child result hash 列表、父结果 |

另有 `MANUAL_PAUSE` / `APPROVAL_WAIT` / `RUN_TERMINAL` 三个辅助安全点。

CP3 之所以必须前移：CAMEL 的 `Worker._process_single_task()` 是"执行 → 设置 state → `return_task()`"，而 `TaskChannel` 在取回时会删除 packet。等 Workforce 收到结果再落库，窗口过大，且覆盖不到失败任务。

### 3.3 Callback 只收事实

`PersistenceCallback` 实现 `WorkforceCallback` 的全部 11 个抽象方法，但**不写关键状态**：它把 CAMEL 事件转成不可变 `CallbackFact` 放进线程安全 `FactBuffer`（去重、容量上限、重入队、ack 后清除），由 adapter 用 `TransitionCommand` 原子消费。崩溃前未提交的 fact 不算持久事实。

### 3.4 崩溃恢复

```text
scan recoverable runs → claim lease（version CAS）→ 过期 attempt/task/tool 转 UNKNOWN
→ 按工具类型 reconcile（文件 hash / git object / 测试命令 / 外部 API ref）
→ 读取最近有效 checkpoint（payload hash + 事件 watermark 校验）
→ 按 WorkerSpec 重建 Workforce → 只注入未完成任务 → 恢复派发
```

- Run lease：`owner_id + lease_expires_at + version`，续租心跳，graceful 释放。
- 若 lease 已过期但 worker 心跳仍新鲜，**延迟恢复**，避免把在途任务误判为 `UNKNOWN`。
- `UNKNOWN` 不等于 `FAILED`：按证据分为"派发未确认 / 无副作用的进程丢失 / 副作用可证 / 副作用不可证 / 工件漂移 / 持久化故障"，分别走向安全重试、只补总结、人工审批或暂停。

### 3.5 工具执行账本

- `DurableFunctionTool` 子类化 CAMEL `FunctionTool`，**保留原 schema**；`run_id/task_id/attempt_id` 通过 `contextvars` 注入，模型看不到内部字段。
- 幂等键：`SHA256(run_id | task_id | logical_operation | tool | version | args_hash)`；canonical JSON 保证跨 attempt 稳定，敏感字段先剔除再哈希。
- 三档策略：`READ_ONLY`（可重试/可复用）、`IDEMPOTENT`（前后置条件校验）、`SIDE_EFFECT`（无专用 resolver 必须审批）。
- 四类 reconciler：文件写入、git commit、测试执行、外部 API，用于崩溃后判定"效果到底发生没有"。

### 3.6 受控执行

`ControlledSubprocessExecutor`：工作区 realpath 白名单、argv 白名单、`shell=False`、超时、进程树终止、输出限额、输入/输出哈希留账。

本地模式**只是防误操作层**，不宣称隔离恶意代码；不可信代码 fail-closed，必须走 Docker（非 root、只挂载 Run workspace、`--network none`、CPU/内存/pids 限制）。

### 3.7 自适应组队

```text
任务 → 需求分析（能力项/复杂度/人数/并行度，证据不足则 NEEDS_CLARIFICATION）
     → 硬约束过滤（权限 / 容量 / 预算 / 团队规模）
     → 版本化评分（成功率贝叶斯平滑 + 质量 + 可靠性 + 时延 + 成本 + 能力匹配，× 小样本置信因子）
     → Top-K 候选集 + 带 TTL 的候选授权
     → CAMEL Coordinator 语义决策（候选域之外既不可见也不可选）
     → 派发前 guard 二次校验 + 容量预留 + 原子派发
```

评分权重与先验是**冻结版本**：改权重只新增版本，历史决策可复现，不回写重算。安全/权限是硬过滤，不是评分项。

Top-K 是程序级约束，不是 prompt 建议：`AssignmentScope`（contextvar）同时收窄 `_get_valid_worker_ids()`、`_get_child_nodes_info()`、fallback 建员和派发前校验；Coordinator 返回"真实存在但不在候选集"的 worker 会被拒绝，并有测试覆盖。

## 4. 快速开始

```bash
git clone https://github.com/wwddyy1231/owl-evolution.git
cd owl-evolution
uv sync --python 3.12        # 或 pip install -e .
python examples/evolution_quickstart.py
python -m pytest tests/evolution -q
```

`examples/evolution_quickstart.py` 不需要 LLM 或 API Key：它建库、提交一个包含 Run 投影 / Task 投影 / 事件 / checkpoint / receipt 的原子命令，再重放同一命令验证幂等，最后重开数据库确认投影落盘。

> 运行时依赖：Python 3.10–3.12、`camel-ai[owl]==0.2.84`、Pydantic v2、SQLite（标准库）。
> 数据库默认位于 `.owl-evolution/evolution.db`，首次连接自动执行迁移。

当前对外入口是**程序化 API**（`DurableWorkforce`、`RecoveryService`、`WorkerRegistry`、`CandidateSelector`、`AtomicAssignmentDispatcher`、`AdaptiveWorkforceService`）；`tests/evolution/` 里的用例是各模块最完整的用法示例。CLI 与 Gradio 控制台（roadmap T12–T13）尚未接入。

## 5. 目录结构

```text
owl/evolution/
├─ domain/          # 枚举、领域模型、7 类实体状态机与完成判定
├─ persistence/     # SQLite 连接、UoW、原子提交、repository、migrations 001–005
├─ camel_adapter/   # callback → fact → checkpoint → 重建（workforce/worker/recovery）
├─ tools/           # 幂等键、账本、reconciler、受控执行器
├─ registry/        # WorkerSpec 版本化、容量预留、drain、指标
├─ assignment/      # 候选集、授权、guard、原子派发
├─ adaptive/        # 需求分析、组队规划
├─ metrics/         # 采集、聚合、评分、快照
└─ config.py
tests/evolution/    # 17 个单元模块 + 1 个集成模块
docs/               # 源码审计、总体设计、持久化、数据库、路线图、设计评审
```

## 6. 测试与质量

| 维度 | 现状 |
|---|---|
| 测试规模 | 18 个测试模块、256 个测试函数、7,687 行测试 |
| 覆盖重点 | 原子提交与故障注入、callback 事实桥、CP1–CP5、工具账本与崩溃窗口、租约与恢复、Top-K 防绕过、并发竞争、真实子进程崩溃 |
| 真实链路 | 部分测试直接驱动真实 CAMEL `Workforce` / `TaskChannel`（用 mock LLM），验证调用顺序与 super 次数 |
| 契约锁定 | `camel-ai==0.2.84` 签名、callback 字段、channel claim/return 语义均有 contract test，升级 CAMEL 时 fail-fast |

## 7. 非目标与已知限制

- 不承诺任意第三方副作用的 exactly-once：统一 at-least-once + 幂等 + 对账 + 人工审批。
- 不做 token 级恢复、跨机器迁移、分布式选主；单进程 + SQLite 单写者。
- CAMEL 的受保护 hook 不是稳定公共 API：升级必须重跑契约测试，失败则拒绝升级，不提供"非 durable 降级运行"。
- 动态建员的语义能力仍由 LLM 辅助判断；硬约束只保证安全边界，不保证质量最优。
- 服务尚未有 CLI/UI 封装，也没有生产级压测数据。

## 8. 设计文档

| 文档 | 内容 |
|---|---|
| [`docs/source-audit.md`](docs/source-audit.md) | OWL / CAMEL v0.2.84 源码审计：能复用什么、缺什么、风险在哪 |
| [`docs/development-design.md`](docs/development-design.md) | 总体架构、控制面/执行面边界、adapter 接入点 |
| [`docs/durable-execution-design.md`](docs/durable-execution-design.md) | 状态机、五类检查点、UNKNOWN 分类、崩溃决策表 |
| [`docs/database-design.md`](docs/database-design.md) | 表结构、事务边界、租约、checkpoint 一致性校验 |
| [`docs/adaptive-workforce-design.md`](docs/adaptive-workforce-design.md) | WorkerSpec、硬过滤、评分公式、Top-K 强约束 |
| [`docs/implementation-roadmap.md`](docs/implementation-roadmap.md) | T0–T13 落地顺序与验收标准 |
| [`docs/design-review-report.md`](docs/design-review-report.md) | 设计评审：原子性、CP3 位置、Top-K 绕过、沙箱等修订 |

## 9. 许可证与致谢

本项目基于 [OWL](https://github.com/camel-ai/owl)（Apache-2.0）与 [CAMEL-AI](https://github.com/camel-ai/camel)（Apache-2.0）构建，沿用其许可证与引用信息（见 `LICENSE`、`CITATION.cff`）。上游能力归原作者所有；`owl/evolution/` 为在其之上的二次开发。
