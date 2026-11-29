# Durable Agent 执行设计

## 1. 设计目标

Durable execution 的含义是：系统能回答“这个 Run 进行到哪里、哪些工作已经确认完成、哪些结果不确定、下一步可安全做什么”，并在服务重启后从安全点继续。它不等于保存聊天记录，也不等于序列化内存中的 `Workforce`。

第一版保证：

- task graph、assignee、attempt、failure count、事件和关键结果持久化；
- 五个必需安全点有事务 checkpoint；
- crash 后最多重新投递一个未确认 attempt；
- tool call 通过 ledger 避免盲目重复；
- `UNKNOWN` 副作用操作必须 reconcile 或人工处理。

## 2. 领域状态机

### 2.1 Run

```text
CREATED → PLANNING → RUNNING ─────────────→ SUCCEEDED
                       │  ├→ PAUSING → PAUSED → RECOVERING → RUNNING
                       │  ├→ WAITING_APPROVAL ─────────────→ RUNNING
                       │  ├→ RECOVERING ───────────────────→ RUNNING
                       │  └────────────────────────────────→ FAILED
                       └───────────────────────────────────→ CANCELLED
```

只有 `EvolutionService` 可推进 Run 状态；callback 只能提交事实，由 service/repository 应用状态转换。

### 2.2 Task

```text
CREATED → BLOCKED/READY → DISPATCH_READY → RUNNING → SUCCEEDED
                   ↑             │             ├→ FAILED → recovery → READY
                   │             │             ├→ UNKNOWN → reconcile
                   └ dependency ─┘             └→ WAITING_APPROVAL
```

完成判定：

- worker 给出结构化非失败结果；
- result 已保存且 hash 可校验；
- attempt 为 `SUCCEEDED`；
- 本任务要求的工具调用没有 `RUNNING/UNKNOWN`；
- 若任务有验证门禁，验证 artifact/命令成功；
- 父任务需所有 required child 成功并完成 `Task.compose()`。

### 2.3 Attempt

每次 `retry/reassign/replan/create_worker` 后的实际执行均新建 attempt。`decompose` 会结束原 attempt，并产生新 child tasks。attempt 永不覆盖历史 worker、input 和 error。

## 3. CAMEL 状态映射

| CAMEL 内存状态 | 持久化投影 |
|---|---|
| `_pending_tasks` | `durable_tasks` 中 `READY/BLOCKED/DISPATCH_READY` |
| `_completed_tasks` | `SUCCEEDED/FAILED/CANCELLED` task；不以 list 位置为真相 |
| `_task_dependencies` | `task_dependencies` |
| `_assignees` / `Task.assigned_worker_id` | `durable_tasks.assigned_worker_id` + 当前 attempt.worker_id |
| `Task.state` | 显式映射至 durable task status |
| `Task.failure_count` | `durable_tasks.failure_count`；attempt 表保留每次失败 |
| `_in_flight_tasks` | 由 active attempts 计算，不持久化裸 counter |
| `_snapshots` | 不复用；转换为版本化 checkpoint payload |
| callbacks | append-only `execution_events` + projection 更新 |

恢复时数据库投影是系统记录；CAMEL 内存对象是可重建执行缓存。

## 4. 五类安全检查点

### CP1：任务分解完成 `DECOMPOSITION_COMMITTED`

触发：`DurableWorkforce._decompose_task()` 调用 `super()` 成功返回后。

原子保存：

- root/parent 与所有 child 的 id、content、type、additional_info；
- parent-child 关系；
- 完整 dependency edge；
- child 初态 `READY/BLOCKED`；
- planner/model/prompt schema version；
- `TASK_DECOMPOSED` event 与 checkpoint。

恢复：重建 CAMEL `Task` 树；校验 DAG；不再次调用 planner。任务、依赖、状态、event、checkpoint 与 command receipt 在同一 SQLite transaction 中提交；事务失败时不留下孤立 child。未提交时才允许重新分解。

### CP2：任务分配之前 `BEFORE_DISPATCH`

触发：`DurableWorkforce._post_task()` 调用 `super()` 前。

原子保存：

- task 当前内容与依赖结果版本；
- assignee、worker spec/version；
- 新 attempt id/no/input；
- task=`DISPATCH_READY`、attempt=`DISPATCH_READY`；
- 选择候选、评分和 Coordinator 决策；
- checkpoint/event。

commit 后才向 `TaskChannel` 投递。CAMEL 0.2.84 的 `_post_task` 会吞掉 channel 异常，因此 DurableWorkforce 必须观察实际 `post_task` 结果。channel 抛错不能证明任务未入队；同一事务将 attempt/task 标为 `UNKNOWN`、Run 转入审批并记录诊断。批准本身不解除该歧义，未完成外部核对前不自动重投。

### CP3：Worker 执行完成 `WORKER_RESULT_RECORDED`

触发：新增 `DurableSingleAgentWorker._process_task()` 调用父类得到 task result/state 后、父类 `Worker._process_single_task()` 调用 `TaskChannel.return_task()` 前。真实源码中 `worker.py:93-98` 是“执行 → 设置 state → return channel”，而 `TaskChannel.get_returned_task_by_publisher()` 会在取回时删除 packet（`task_channel.py:148-170`）；因此不能等到 Workforce 取回后才首次持久化结果。

原子保存：

- worker 原始结构化结果、result hash；
- attempt success/failure、token、耗时、error；
- task 状态/failure count；
- 本 attempt tool call 汇总；
- artifacts；
- checkpoint/event。

恢复：已记录成功则不再运行 worker；重建一个“待 Workforce 消费”的 returned result，进入质量检查/父任务合成。若存在 tool `UNKNOWN`，task 保持 `UNKNOWN`，先 reconcile。

`DurableSingleAgentWorker` 只覆盖 `_process_task()`，调用 `await super()._process_task(...)` 后提交 CP3，不复制 `Worker._process_single_task()` 的 active-set/channel 管理。commit 失败时设置共享 `DurabilityFaultController`，Workforce 禁止新 dispatch 并停止；由于 worker 外层会捕获异常，不能只依赖异常向上传播。

### CP4：失败恢复策略应用完成 `RECOVERY_APPLIED`

触发：`DurableWorkforce._apply_recovery_strategy()` 的 `super()` 成功后。

保存：

- CAMEL `RecoveryStrategy`、reasoning、modified content；
- 原 attempt 终态；
- reassign 后 worker、replan 后内容、decompose 后 graph、新 worker membership；
- failure count 和下一 task 状态；
- checkpoint/event。

恢复：不得重新选择策略；按 checkpoint 的已应用结果继续。`retry/reassign/replan/create_worker` 下一次 dispatch 才创建新 attempt；`decompose` 从 child graph 继续。

### CP5：父任务合成完成 `COMPOSITION_COMMITTED`

触发：`_handle_completed_task()` 使 parent 完成且 `Task.compose()` 已更新结果之后。

保存：

- child result id/hash 列表；
- compose prompt/model version；
- parent result/hash/state；
- acceptance requirements；
- checkpoint/event。

恢复：hash 匹配则不重新 compose；child 结果变化则旧 checkpoint 不可复用，生成新 compose attempt。

### 额外安全点

- `MANUAL_PAUSE`：pause 已生效且没有新 dispatch。
- `APPROVAL_WAIT`：审批对象已持久化。
- `RUN_TERMINAL`：最终状态、验收报告、未解决 UNKNOWN 列表。

## 5. Callback 与 adapter 的职责划分

### 5.1 `PersistenceCallback`

实现 CAMEL `WorkforceCallback` 全部抽象方法，负责事实事件和轻量 projection。callback 可能重复、顺序受执行路径影响，所以每个事件生成稳定 `dedupe_key`：

```text
run_id:event_type:task_id:attempt_no:semantic_version
```

它不执行 checkpoint payload 装配、不触发 recovery、不调用 Workforce，也不独立更新 Attempt。关键 callback fact 先进入内存 buffer；adapter 的 `TransitionCommand` 消费 fact 并与 projection/event/checkpoint 原子提交。

### 5.2 `DurableWorkforce`

使用受保护 hook 是因为 v0.2.84 没有正式 checkpoint/recovery-applied hook。覆盖方法必须保持签名并委托 `super()`；adapter 中禁止复制 CAMEL 方法主体。

版本防护：

- import 时验证 CAMEL version；
- `inspect.signature()` contract test；
- 测试每个 override 的 super 调用次数和事件顺序；
- 版本不匹配时 fail fast，不静默降级 durability。

### 5.3 原子提交失败

`AtomicStateCommitter` 是唯一关键写入口。任一步 SQL 失败即 rollback，因而不会出现“Event 已记录但 Attempt 未更新”或“Task 完成但 checkpoint 未提交”。重复 command 依靠 command id/payload hash 返回 already-applied。

关键 commit 失败：

1. 设置进程内 `DurabilityFaultController`；
2. `DurableWorkforce._post_ready_tasks()` 和 `_post_task()` 在入口检查 fault，拒绝新投递；
3. 请求 graceful stop；
4. 若数据库可用，使用独立最小 command 把 Run 标为 durability fault；若数据库不可用，不伪造已持久状态，等待 lease 过期；
5. Orchestrator 将错误返回 CLI/UI，不允许 CAMEL 的宽泛 `except` 把故障变成普通日志后继续。

## 6. 服务启动与异常恢复

### 6.1 启动扫描

`RecoveryService.scan_recoverable_runs(now)` 查询：

- 非 terminal Run；
- `owner_id IS NULL` 或 lease 已过期；
- 状态为 `RUNNING/PAUSING/RECOVERING` 的 Run 先标记 `RECOVERING`；
- `PAUSED/WAITING_APPROVAL` 只恢复控制状态，不自动继续。

### 6.2 claim 与单 owner

用 version + lease 原子 claim。claim 失败即跳过，防止两个恢复器同时推进。第一版同进程仍保留该机制以便测试 crash 窗口。

### 6.3 中断识别

恢复器检查：

- `RUNNING` attempt 且 heartbeat 过期 → `UNKNOWN`；
- 过期 lease 下的 `DISPATCH_READY` → `UNKNOWN`，审批后仅当 Worker 尚未开始且不存在 tool ledger 记录时才可恢复为 `READY`；channel 已报错的 dispatch outcome 仍需外部核对，不自动重投；
- tool `RUNNING` 且 owner 消失 → `UNKNOWN`；
- task `RUNNING` 但无 active attempt → 状态不一致，转 `UNKNOWN` 并记录诊断事件；
- 完成 task 的 result/hash/artifact 缺失 → checkpoint 无效，回退或失败。

UNKNOWN Attempt 分类：

- `DISPATCH_UNCONFIRMED`：CP2 已提交但不知是否被 worker 领取；先审批，只有恢复流程能确认 worker 未开始时才以新 attempt 恢复；channel 报错但可能已入队时保持阻塞，直至外部核对。
- `PROCESS_LOST_NO_SIDE_EFFECT`：worker 中断，ledger 无成功/未知副作用；可新 attempt 重试。
- `RESULT_LOST_EFFECTS_KNOWN`：工具/文件/git 效果均可验证，但 worker result/CP3 丢失；合成恢复结果或让 Agent 只做总结，不重做副作用。
- `SIDE_EFFECT_UNCONFIRMED`：存在 side-effect tool UNKNOWN；先 reconcile，不能自动重试。
- `ARTIFACT_DRIFT`：工作区现状与 ledger hash 不符；暂停人工审查。
- `DURABILITY_FAULT`：数据库提交失败；恢复前做一致性检查并从上一个有效 checkpoint 决策。

### 6.4 重建 Workforce

1. 读取 Run 冻结配置与 team membership。
2. `WorkerRegistry` 解析 `WorkerSpec`，`CamelWorkforceFactory` 重新创建 model/toolkit/ChatAgent。
3. 重建 coordinator、task agent 和 `DurableWorkforce`；注册 `PersistenceCallback`。
4. `TaskMapper` 从 durable tasks 构造新的 CAMEL `Task`，显式设置 state、parent、dependencies、failure_count、assigned_worker_id、result。
5. 只注入未完成任务；已完成结果作为 dependency context。
6. 用 latest valid checkpoint 的 watermark 校验当前 projection；checkpoint 后的 event 已反映到 projection，无需重放 CAMEL 内部动作。
7. reconcile UNKNOWN，再恢复 dispatch。

不能调用 `Workforce.restore_from_snapshot()` 恢复跨进程状态，因为其 `WorkforceSnapshot` 只存在内存且不含工具账本/in-flight 语义。`interactive=True` 会进入该快照路径，DurableWorkforce 在入口及内部快照方法中 fail closed 拒绝；Worker membership 只接受已持久化且 ACTIVE 的注册项，CAMEL 动态添加 worker 的公开方法均禁用。

### 6.5 防止重复推进

- Run lease 保证单 owner。
- task/attempt version 作为 compare-and-set。
- 每个状态转换附 `command_id`/event dedupe key。
- dispatch 重试复用 attempt id。
- compose 以 child result hash set 为幂等输入。
- tool call 使用独立 idempotency key。

## 7. Tool Execution Ledger

### 7.1 状态机

```text
PLANNED → RUNNING → SUCCEEDED
                  ├→ FAILED
                  └→ UNKNOWN → SUCCEEDED/FAILED/APPROVAL_REQUIRED
```

`UNKNOWN` 表示可能已经产生效果但系统没有确认结果，不能等同于 FAILED。

### 7.2 幂等键与参数哈希

canonical args：JSON key 排序、稳定数字/Unicode 编码、剔除 secret；`args_hash=SHA256(canonical_json)`。

默认 key：

```text
SHA256(run_id | task_id | logical_operation | tool_name | tool_version | args_hash)
```

逻辑操作 ID 由受控 tool policy resolver 生成，不使用随机 model tool_call_id，也不让 LLM任意指定：

- read：`tool + canonical args + source/version`；
- 写文件：`workspace_id + relative_path + desired_content_hash`；
- git commit：`repo_id + desired_tree_hash + normalized_message_hash`；
- 测试/命令：`workspace_revision + argv_hash + input_artifact_hash`；
- 外部 API：使用外部系统支持的 business/idempotency key。

通用 SIDE_EFFECT 工具如果没有专用 resolver 和 reconcile 实现，执行前必须审批，并只生成一次持久 operation id；UNKNOWN 后不得生成新 ID 绕过去重。

### 7.3 三类工具策略

| 类型 | 示例 | 恢复策略 |
|---|---|---|
| `READ_ONLY` | 搜索、读取文件、解析文档 | 可重试；成功结果可按 key 复用，注意外部数据时效 |
| `IDEMPOTENT` | “写入指定内容到指定文件”、按 key upsert | 调用前后 hash 验证；可重试 |
| `SIDE_EFFECT` | 发消息、创建 issue、提交不可逆外部操作 | 需要外部 idempotency key 或 reconcile；否则 UNKNOWN 后人工审批 |

代码执行工具另设策略：只允许工作区 sandbox；保存命令、cwd、输入文件 hash、exit code 和输出 artifact。不能假设任意脚本幂等。

### 7.4 `DurableFunctionTool`

执行流程：

1. 从 `contextvars` 读取 run/task/attempt。
2. 计算 args hash/idempotency key。
3. 事务创建/读取 `PLANNED`。
4. 若已有 `SUCCEEDED` 且 policy 允许复用，返回保存结果。
5. 标 `RUNNING` 并执行原 `FunctionTool` callable。
6. 保存 serializable result 或 artifact ref，标 `SUCCEEDED`。
7. 确定性异常标 `FAILED`；进程级中断留作启动时 `UNKNOWN`。

包装器保留原 tool schema，不能把 `run_id` 等内部字段暴露给 LLM。

### 7.5 reconcile

- 文件写入：检查目标路径、content hash、mtime；匹配即成功。
- git commit：检查 commit hash/message/tree；存在即成功。
- 测试命令：通常可重新执行，但旧结果只在 source tree hash 未变时复用。
- 外部 API：用 `external_ref` 查询；无查询能力则请求审批。

## 7.6 CP3 前崩溃恢复决策表

| 证据 | 完成判断 | 自动动作 | 是否可安全重试 |
|---|---|---|---|
| CP3 存在且 hash 有效 | worker 结果已 durable | 不重跑 worker，继续质量/compose | 否，无需重试 |
| 所有 tool 均 SUCCEEDED，文件/git postcondition 匹配，CP3 缺失 | 副作用完成，最终文本丢失 | 生成恢复摘要/只重跑无副作用总结阶段 | 不可重做副作用 |
| 仅 READ_ONLY tool SUCCEEDED/FAILED，无工作区变化 | worker 是否完成未知 | 新 attempt 重试 | 是 |
| 文件 tool RUNNING/UNKNOWN，但目标 content hash 匹配 | 文件操作完成 | ledger reconcile→SUCCEEDED，再只总结 | 不重写 |
| 文件现状不匹配且可证明未改变 | 未完成 | FAILED/新 attempt | 是 |
| git commit UNKNOWN，目标 tree/commit 可查到 | Git 操作完成 | 保存 external ref，reconcile 成功 | 不重复 commit |
| git 状态与预期 tree 不一致 | 结果冲突 | `ARTIFACT_DRIFT` + 人工审查 | 否 |
| 任一不可逆外部 tool UNKNOWN | 无法判断 | `WAITING_APPROVAL`/外部查询 | 否 |
| 工具全完成但存在未纳管的文件/git变化 | 违反执行边界 | quarantine worker，人工 diff 审查 | 否 |

判断证据只来自 ledger、artifact hash、文件系统 postcondition、Git object/ref 和外部 API reference；Agent 聊天记录只能辅助解释，不能证明完成。

## 8. Agent 上下文恢复

不把 ChatAgent memory 当执行真相。恢复上下文由 `ContextHandoffBuilder` 从以下内容生成：

- task 当前 content 和 acceptance criteria；
- 已满足 dependency 的 result 摘要/artifact；
- 最近一次 attempt 的失败与 recovery reasoning；
- 已成功 tool operation 摘要；
- repository 当前 revision/hash；
- 权限和预算。

可选保存 CAMEL memory 仅用于提高连贯性；缺失时不影响正确恢复。

## 9. 暂停、取消和审批

- `pause`：先将 Run 置 `PAUSING`，调用 `Workforce.pause()`；等待当前可中断边界后保存 `MANUAL_PAUSE`，再置 `PAUSED`。
- 不可中断 side-effect tool 执行中不强杀；等完成/超时后归类结果。
- `cancel`：禁止新 dispatch，drain in-flight；未完成 task 置 `CANCELLED`。强制 kill 后 active attempt/tool 为 `UNKNOWN`。
- approval：持久 `Approval` 后 Run=`WAITING_APPROVAL`；决议通过原子提交记录状态、决议人、时间、理由、event 与 receipt。`APPROVED` 不授权盲目重放；显式 resume 会先 reconcile UNKNOWN，无法确认时保持审批阻塞。只有尚未开始执行的 dispatch attempt 才能在确认无 tool ledger 记录后重新排队。

## 10. 故障注入测试矩阵

| crash 点 | 预期恢复 |
|---|---|
| 分解完成但 CP1 commit 前 | 重新分解并 upsert，无重复 child |
| CP2 commit 后、channel post 前 | `UNKNOWN` 并审批；恢复流程确认 Worker 未开始后方可重新排队 |
| channel post 抛错或结果未确认 | `UNKNOWN` 并审批；未经外部核对不自动重投 |
| worker 开始、首次工具前 | attempt UNKNOWN→安全重试 |
| side-effect tool 返回前进程退出 | tool UNKNOWN，reconcile/审批，不盲重试 |
| worker 返回后、CP3 前 | 根据 tool ledger/reconcile 决定重跑或补记 |
| CP3 后、recovery 前 | 从已记录失败继续选择 strategy |
| CP4 后崩溃 | 不重复应用 strategy |
| compose 后、CP5 前 | 以 child hashes 幂等重做 compose |
| CP5 后、Run 完成前 | 直接执行 acceptance/final transition |

每个故障点还必须断言 projection、event 和 checkpoint 要么全部存在，要么全部不存在；不得只验证“最终能继续”。

## 11. 非目标

- token 级恢复；
- 跨机器任务迁移；
- 所有工具 exactly-once；
- 无外部业务键的不可逆调用自动重试；
- CAMEL 内部 TaskChannel 的持久化替换。第一版在安全点外围实现 durability。

