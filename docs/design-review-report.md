# OWL Evolution 架构设计审查报告

> 审查基线：当前五份设计文档、OWL 源码、CAMEL v0.2.84 官方源码。仅修改设计文档，未开始业务代码开发。

## 1. 审查结论

原总体方向正确：Python + SQLite 单进程控制面、外围适配 CAMEL、复用 Task/Workforce/ChatAgent/Recovery Strategy，不序列化运行对象。本次审查发现的主要问题不是技术选型，而是关键边界尚未闭合：callback 与 checkpoint 可能分事务、CP3 首次持久化过晚、Top-K 只有限制意图但缺少程序级封锁、代码执行隔离不足、protected API 测试维度不够。

修订后保留原架构，新增三个明确机制：

1. `AtomicStateCommitter + RepositoryUnitOfWork + TransitionCommand`：关键 projection/event/checkpoint 单事务提交。
2. `DurableSingleAgentWorker`：worker 生成结果后、返回内存 TaskChannel 前提交 CP3。
3. `AssignmentScope`：在 CAMEL 实际 `_find_assignee()` 链路中同时约束可见 worker、valid IDs、fallback 和最终 dispatch。

## 2. 真实源码依据

### 2.1 Callback

`CAMEL/camel/societies/workforce/workforce_callback.py` 定义同步 `WorkforceCallback`。`workforce.py` 各处直接循环调用 callback，例如：

- worker created：`:600-607`；
- task updated：`:1686-1700`；
- assigned：`:4206-4215`；
- started：`:3921-3925`；
- completed：`:4745-4756`。

调用点没有统一 transaction，也没有全局异常隔离。因此 callback 不能各自独立写关键状态后再期待另一个 service 补 checkpoint。

### 2.2 Worker return 窗口

`CAMEL/camel/societies/workforce/worker.py:92-104`：worker 完成 `_process_task()` 后设置 Task state，再调用 `TaskChannel.return_task()`。`task_channel.py:148-170` 中 publisher 取 returned task 时会从 channel index/dict 删除 packet。因此 CP3 若只放在 Workforce `_handle_completed_task()`，窗口过大，失败 task 也覆盖不到。

### 2.3 Assignment

`workforce.py:3809-3911` 的 `_find_assignee()`：

- `_get_valid_worker_ids()` 获取全体合法 child；
- `_call_coordinator_for_assignment()` 使用 `_get_child_nodes_info()`；
- `_validate_assignments()` 按 valid IDs 验证；
- 无效/缺失 assignment 会进入 fallback 创建 worker。

`_post_ready_tasks()`（`:4157-4215`）随后把 assignment 写入内存。故只在 prompt 中写 Top-K 不能构成安全约束。

### 2.4 Recovery 与工具

`_apply_recovery_strategy()`（`:1637-1837`）真实执行 retry/replan/reassign/decompose/create_worker，其中 reassign 再次调用 `_find_assignee()`。`ChatAgent._execute_tool()` / `_aexecute_tool()`（`chat_agent.py:3791-3910`）直接调用注册 tool，CAMEL 自身没有 durable ledger。

## 3. 问题与修订差异

| 问题 | 修订前 | 修订后 |
|---|---|---|
| callback/checkpoint 原子性 | callback 与 CheckpointService 可能分别写库 | callback 仅生成 fact；adapter 用一个 TransitionCommand 原子写 projection/event/checkpoint |
| 重复 callback | 依赖 event dedupe，但可能覆盖 projection | fact/command 双层 dedupe + expected version；terminal 状态禁止 last-write-wins |
| 持久失败传播 | callback 短事务失败但传播规则不清 | `DurabilityFaultController` 禁止新 dispatch，graceful stop；数据库不可用时依赖 lease 恢复 |
| CP3 位置 | Workforce 收到结果后提交 | `DurableSingleAgentWorker._process_task()` 返回后、channel return 前提交 |
| CP3 前 crash | 原则性 reconcile | 新增 UNKNOWN 分类和文件/Git/tool 证据决策表 |
| Top-K | Top-K 描述交给 Coordinator | candidate scope 同时限制 child info、valid IDs、fallback、最终 dispatch |
| 执行安全 | 工作区/sandbox 描述较粗 | LocalGuarded 明确只是防误操作；不可信代码要求 Docker sandbox 或拒绝 |
| SQLite 并发 | WAL + single writer 概念 | 每线程短连接、writer lock、BEGIN IMMEDIATE、async `to_thread` 且必须等待 receipt |
| scoring 演进 | 权重存 config | immutable scoring policy version + spec version + metrics watermark |
| logical operation ID | task/plan 生成 | 每工具 policy resolver 程序生成；无 resolver 的副作用工具审批 |
| CAMEL compatibility | 签名测试 | 增加顺序、super 次数、状态变化、并发、五策略、checkpoint 故障注入 |

## 4. 最终模块职责

### 4.1 `PersistenceCallback`

- 把 CAMEL lifecycle event 归一化为 immutable `CallbackFact`。
- task 关键 fact 进入内存 `FactBuffer`，不自行更新 Attempt/Task。
- log 等观测事件可提交 event-only command，但仍走统一 committer。
- 不构造 checkpoint、不触发 recovery、不调用模型。

### 4.2 `CheckpointService`

- 只构造、校验、hash 纯数据 payload。
- 不拥有 connection、不自行 commit。
- 加载时验证 event watermark/chain、projection version、schema/runtime version。

### 4.3 `AtomicStateCommitter`

- 唯一关键写入口。
- 一个 SQLite transaction 执行 version guard、projection、event、checkpoint。
- 返回 `CommitReceipt`；相同 command/payload 可幂等重放，不同 payload 冲突视为损坏。

### 4.4 Adapter

- `DurableSingleAgentWorker` 提交 CP3。
- `DurableWorkforce` 提交 CP1/CP2/CP4/CP5，并强制候选 scope。
- adapter 消费 callback facts；commit 成功才允许后续内存动作。

### 4.5 Tool layer

- `DurableFunctionTool` 保留 CAMEL schema，所有纳管调用进入 ledger。
- resolver 生成 logical operation ID；reconciler 检查 postcondition。
- executors 控制工作区、路径、命令、timeout 和资源策略。

## 5. Worker 已完成但 CP3 未提交的最终方案

首先通过 `DurableSingleAgentWorker` 缩小窗口，但无法在 SQLite transaction 与文件/Git/外部系统之间构造真正分布式原子事务。最终采用“受控执行 + durable intent/result + postcondition reconcile”：

1. 每个工具调用先写 PLANNED/RUNNING；
2. 文件/Git/外部操作通过受控 executor；
3. 成功后先写 tool result/postcondition；
4. worker 汇总完成后提交 CP3；
5. crash 时只依据 ledger、artifact hash、Git object/ref、外部 ref 判断；
6. 能证明效果完成则只恢复总结，不重放副作用；
7. 能证明未发生且操作可重试才新建 attempt；
8. 无法判断则 `WAITING_APPROVAL`。

这提供的是受控的 at-least-once/幂等或人工 reconcile，不宣称通用 exactly-once。

## 6. Top-K 最终实现方案

每个 task 独立：

```text
selector.filter_and_score(task)
 → candidate_ids Top-K
 → AssignmentScope(contextvar)
 → DurableWorkforce._get_valid_worker_ids() 仅返回候选交集
 → DurableWorkforce._get_child_nodes_info() 仅描述候选
 → super()._find_assignee([task])
 → adapter 二次验证 candidate/permission/concurrency/budget
 → CP2 再次验证 decision_id
 → dispatch
```

fallback 不调用父类的无限制建员路径，必须先通过 WorkerRegistry 创建受限临时 spec。REASSIGN 因为走同一 `_find_assignee()` 自动受约束，并排除原失败 worker。

## 7. 软件开发安全隔离最终方案

### 7.1 可信本地模式

- 每 Run 独立临时复制或 git worktree；
- realpath 文件白名单，拒绝 symlink/path traversal 越界；
- argv allowlist，`shell=False`，禁止拼接命令字符串；
- subprocess timeout、进程树终止、输出大小限制；
- network 默认策略为禁用意图，但本地跨平台无法可靠强制；
- 所有改动先出 Git diff，不自动 push/merge。

该模式只是防误操作，不是恶意代码安全沙箱。

### 7.2 不可信代码模式

Docker 可用时使用非 root 容器、只挂载 Run workspace、`--network none`、CPU/memory/pids limit、timeout。Docker 不可用时拒绝运行不可信代码，不使用“设置 cwd”冒充安全隔离。

### 7.3 审批

仓库外写、删除/覆盖高价值文件、开启网络、系统包安装、git push/reset/clean、修改 secret/CI/security policy、无法 reconcile 的副作用均需 durable approval。

## 8. SQLite 最终并发模型

- 单进程、多个 async Agent。
- connection 不跨线程共享；每 UoW 在线程内短连接。
- process-wide single writer lock 串行状态写，WAL 支持并发读。
- async 调用 `to_thread` 并等待完成，不 fire-and-forget。
- transaction 中无 await、模型、文件或网络操作。
- busy timeout 后进入 durability fault，停止推进。

个人开发成本低，性能足以覆盖第一版；未来吞吐不足时再替换 repository backend，而非提前引入服务。

## 9. CAMEL 版本兼容策略

继续精确锁定 `camel-ai[owl]==0.2.84`。升级必须通过：

- 方法签名和 event schema；
- 方法调用顺序与 super 次数；
- 状态前后变化；
- 并发 worker；
- 五类 recovery 完整链路；
- CP1–CP5 故障注入原子性；
- Top-K 绕过测试；
- sync/async tool ledger；
- crash recovery 无重复副作用。

任何关键测试失败即拒绝升级，不提供静默的非 durable 模式。

## 10. 对 T0–T13 顺序的影响

任务编号保留，执行顺序调整为：

```text
T0 → T1 → T2 → T3 → T5 → T4 → T6 → T7 → T8 → T9 → T10 → T11 → T12 → T13
```

变化原因：

- T2 增加 UoW/AtomicStateCommitter，是后续全部一致性的基础。
- T3 从“持久 callback”改为“fact bridge”。
- T5 前移到 T4 前，因为 CP3 恢复判断必须依赖 tool ledger/postcondition。
- T4 增加 `DurableSingleAgentWorker`、原子 command 和更完整 contract tests。
- T9 增加 CAMEL candidate scope 与恶意 assignee 测试。
- T11 强制使用 T5 executor 和 Git diff 审批。
- T0 增加升级准入所需的调用顺序、super、状态、并发和 recovery 基线。

## 11. 尚未解决的风险

1. SQLite 与外部副作用无法形成全局原子事务；只能用 intent、幂等、postcondition 和 reconcile 缩小风险。
2. CAMEL protected API 仍非稳定公共契约；测试能发现变化，不能消除升级成本。
3. Windows 本地进程很难仅用 Python 标准库可靠限制网络/CPU/内存；不可信代码依赖 Docker 或拒绝执行。
4. 某些第三方 API 没有查询接口或幂等键，UNKNOWN 只能人工处理。
5. CP3 前纯 LLM 最终文本可能丢失；没有副作用时允许重跑或基于 durable tool results 重新总结。
6. 单 writer SQLite 限制吞吐，但第一版个人使用可接受。
7. 动态 worker 的语义能力仍由 LLM 辅助判断；硬权限/候选验证只能保证安全边界，不能保证质量最优。

## 12. 已更新文档

- `docs/development-design.md`：新增统一提交职责、adapter candidate hooks 和安全隔离。
- `docs/database-design.md`：新增 UoW、连接模型、原子 command、一致性验证和评分版本。
- `docs/durable-execution-design.md`：CP3 前移、UNKNOWN 分类、恢复决策表、logical operation ID。
- `docs/adaptive-workforce-design.md`：按 CAMEL v0.2.84 真实路径实现 Top-K 强约束。
- `docs/implementation-roadmap.md`：调整 T0/T2/T3/T4/T5/T9/T11，并增加升级准入。

