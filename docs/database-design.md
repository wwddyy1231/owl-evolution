# OWL Evolution 数据库设计

## 1. 选型

第一版使用 Python 标准库 `sqlite3`：单文件、零外部服务、事务足以覆盖个人开发和单进程演示。启用：

```sql
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;
PRAGMA synchronous = FULL;
```

写操作统一通过 `owl/evolution/persistence/unit_of_work.py` 的短事务完成。领域层只依赖 repository 接口，为以后替换 PostgreSQL 留边界，但第一版不实现第二种数据库。

## 2. 持久实体

### 2.1 Run

代表一次用户目标的完整执行。

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | TEXT PK | UUID |
| `goal` | TEXT | 原始目标 |
| `scenario` | TEXT | 首版为 `software_project` |
| `status` | TEXT | `CREATED/PLANNING/RUNNING/PAUSING/PAUSED/WAITING_APPROVAL/RECOVERING/SUCCEEDED/FAILED/CANCELLED` |
| `version` | INTEGER | 乐观并发版本 |
| `owner_id` | TEXT NULL | 当前进程 owner |
| `lease_expires_at` | TEXT NULL | lease 到期时间 |
| `runtime_version` | TEXT | OWL Evolution + CAMEL 版本 |
| `config_json` | TEXT | 冻结的运行配置、预算和策略 |
| `final_result` | TEXT NULL | 最终结果 |
| `error` | TEXT NULL | 终止原因 |
| `created_at/updated_at/started_at/finished_at` | TEXT | UTC ISO-8601 |

### 2.2 DurableTask

是 CAMEL `Task` 的持久投影，不替代运行时对象。

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | TEXT | 保持与 `camel.tasks.Task.id` 一致 |
| `run_id` | TEXT FK | 所属 Run |
| `parent_task_id` | TEXT NULL FK | 父任务 |
| `task_type` | TEXT NULL | 任务分类 |
| `content` | TEXT | 当前任务内容；replan 后更新 |
| `original_content` | TEXT | 首次内容，审计用 |
| `status` | TEXT | 见状态机 |
| `required` | INTEGER | 是否阻断 Run 成功 |
| `result` | TEXT NULL | 完整结果或 artifact 引用 |
| `result_hash` | TEXT NULL | 结果完整性/去重 |
| `failure_count` | INTEGER | 映射 CAMEL `failure_count` |
| `assigned_worker_id` | TEXT NULL | 当前 assignee |
| `quality_score` | INTEGER NULL | CAMEL 分析或 reviewer 评分 |
| `additional_info_json` | TEXT | 可 JSON 化的 additional_info |
| `position` | INTEGER | 同级稳定排序 |
| `version` | INTEGER | 乐观并发 |
| timestamps | TEXT | created/updated/started/finished |

持久状态：`CREATED/READY/BLOCKED/DISPATCH_READY/RUNNING/WAITING_APPROVAL/SUCCEEDED/FAILED/CANCELLED/UNKNOWN`。

CAMEL 映射：

| CAMEL `TaskState` | DurableTask |
|---|---|
| `OPEN` | `READY` 或 `BLOCKED`（取决于依赖） |
| `RUNNING` | `RUNNING` |
| `DONE` | `SUCCEEDED`，但还需产品验收门禁 |
| `FAILED` | `FAILED` 或 recovery 后重新 `READY` |
| `DELETED` | `CANCELLED` |

不采用 CAMEL Task 默认 `FAILED` 作为持久初态。

### 2.3 TaskDependency

复合主键 `(run_id, task_id, depends_on_task_id)`；禁止自依赖。写入分解结果时校验 DAG。依赖任务只有 `SUCCEEDED` 才满足；optional dependency 可额外增加 `is_required`。

### 2.4 TaskAttempt

每次实际分派/重试都是新 attempt；不能只累加 `failure_count`。

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | TEXT PK | UUID |
| `run_id/task_id` | TEXT FK | 归属 |
| `attempt_no` | INTEGER | 每 task 从 1 单调递增，唯一 |
| `worker_id` | TEXT | 本次执行者 |
| `status` | TEXT | `CREATED/DISPATCH_READY/RUNNING/SUCCEEDED/FAILED/CANCELLED/UNKNOWN` |
| `recovery_strategy` | TEXT NULL | 导致下一 attempt 的 CAMEL 策略 |
| `input_json` | TEXT | 内容、依赖结果摘要、上下文版本 |
| `output` | TEXT NULL | worker 返回内容 |
| `error_type/error_message` | TEXT NULL | 结构化失败 |
| `token_usage_json` | TEXT NULL | token 指标 |
| `started_at/heartbeat_at/finished_at` | TEXT | 生命周期 |

唯一约束 `(task_id, attempt_no)`；同一 task 最多一个 `RUNNING/DISPATCH_READY` 由事务逻辑保证。

### 2.5 ExecutionEvent

append-only 审计日志，不作为唯一状态源；当前投影表用于快速恢复。

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | INTEGER PK AUTOINCREMENT | 全局顺序 |
| `event_id` | TEXT UNIQUE | UUID |
| `run_id` | TEXT FK | 归属 |
| `task_id/attempt_id/worker_id` | TEXT NULL | 关联 |
| `event_type` | TEXT | 领域事件名 |
| `source` | TEXT | `ORCHESTRATOR/CAMEL_CALLBACK/ADAPTER/TOOL/USER` |
| `payload_json` | TEXT | 事件 payload |
| `dedupe_key` | TEXT UNIQUE | callback 重放去重 |
| `created_at` | TEXT | UTC |

### 2.6 Checkpoint

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | TEXT PK | UUID |
| `run_id` | TEXT FK | 归属 |
| `sequence_no` | INTEGER | run 内单调递增，唯一 |
| `kind` | TEXT | 五类安全点及人工暂停 |
| `task_id/attempt_id` | TEXT NULL | 触发对象 |
| `payload_json` | TEXT | 纯数据快照 |
| `payload_hash` | TEXT | SHA-256 |
| `schema_version` | INTEGER | 首版 1 |
| `runtime_version` | TEXT | CAMEL/Evolution 版本 |
| `is_valid` | INTEGER | 校验/迁移失败时置 0 |
| `created_at` | TEXT | UTC |

### 2.7 ToolExecution

| 字段 | 类型 | 说明 |
|---|---|---|
| `id` | TEXT PK | tool call UUID |
| `run_id/task_id/attempt_id` | TEXT FK | 执行上下文 |
| `tool_name/tool_version` | TEXT | 工具标识 |
| `policy` | TEXT | `READ_ONLY/IDEMPOTENT/SIDE_EFFECT` |
| `idempotency_key` | TEXT | 业务去重键 |
| `args_json/args_hash` | TEXT | canonical JSON 与 SHA-256 |
| `status` | TEXT | `PLANNED/RUNNING/SUCCEEDED/FAILED/UNKNOWN` |
| `result_json/result_hash` | TEXT NULL | 可序列化结果或 artifact 引用 |
| `error` | TEXT NULL | 错误 |
| `external_ref` | TEXT NULL | 外部系统操作 ID，供 reconcile |
| `reconcile_status` | TEXT NULL | 恢复核对结论 |
| timestamps | TEXT | planned/started/finished/updated |

对 `(run_id, tool_name, idempotency_key)` 建唯一索引。`attempt_id` 不进入默认幂等键，以便 retry attempt 复用已成功结果；需要每次执行的工具可在 policy 中显式覆盖。

### 2.8 WorkerSpec 与成员

- `worker_specs`：可用角色模板。
- `run_workers`：某 Run 实际成员、状态、加入/退出原因。
- `worker_metrics`：按 worker spec + task type 聚合表现。

评分配置另存 `scoring_policy_versions`：`id/version/weights_json/prior_json/formula_hash/created_at`。每个 selection decision 保存使用的 policy version、worker spec version 和指标 watermark，历史结果可复现；修改权重只新增版本，不原地改写旧版本。

详见 `adaptive-workforce-design.md`。

### 2.9 Approval 与 Artifact

- `approvals`：`PENDING/APPROVED/REJECTED/EXPIRED/CANCELLED`，关联 run/task/tool call。
- `artifacts`：保存路径、类型、hash、size、producer attempt；数据库只存 metadata，大文件保留在工作区。

## 3. 表关系

```text
runs 1─N durable_tasks 1─N task_attempts 1─N tool_executions
 │          │   └─N task_dependencies N─1 durable_tasks
 │          ├─N artifacts
 │          └─N approvals
 ├─N execution_events
 ├─N checkpoints
 └─N run_workers N─1 worker_specs 1─N worker_metrics
```

## 4. 初始 migration 草案

实现文件为 `owl/evolution/persistence/migrations/001_initial.sql`。关键约束：

```sql
CREATE TABLE schema_migrations (
  version INTEGER PRIMARY KEY,
  applied_at TEXT NOT NULL
);

CREATE TABLE runs (
  id TEXT PRIMARY KEY,
  goal TEXT NOT NULL,
  scenario TEXT NOT NULL,
  status TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 0,
  owner_id TEXT,
  lease_expires_at TEXT,
  runtime_version TEXT NOT NULL,
  config_json TEXT NOT NULL,
  final_result TEXT,
  error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  started_at TEXT,
  finished_at TEXT
);

CREATE TABLE durable_tasks (
  id TEXT NOT NULL,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  parent_task_id TEXT,
  task_type TEXT,
  content TEXT NOT NULL,
  original_content TEXT NOT NULL,
  status TEXT NOT NULL,
  required INTEGER NOT NULL DEFAULT 1 CHECK(required IN (0,1)),
  result TEXT,
  result_hash TEXT,
  failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count >= 0),
  assigned_worker_id TEXT,
  quality_score INTEGER CHECK(quality_score BETWEEN 0 AND 100),
  additional_info_json TEXT NOT NULL DEFAULT '{}',
  position INTEGER NOT NULL DEFAULT 0,
  version INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  started_at TEXT,
  finished_at TEXT,
  PRIMARY KEY(run_id, id),
  FOREIGN KEY(run_id, parent_task_id)
    REFERENCES durable_tasks(run_id, id)
);

CREATE TABLE task_dependencies (
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  depends_on_task_id TEXT NOT NULL,
  is_required INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY(run_id, task_id, depends_on_task_id),
  CHECK(task_id <> depends_on_task_id),
  FOREIGN KEY(run_id, task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(run_id, depends_on_task_id) REFERENCES durable_tasks(run_id,id)
);
```

其余表使用同样的明确 FK/UNIQUE/CHECK，不使用 pickle/BLOB 保存运行对象。

## 5. 原子事务边界

每次 durable 状态推进必须在一个 SQLite transaction 中同时完成：

1. 校验当前 `version/status`；
2. 更新 projection（run/task/attempt/tool）；
3. 追加 `execution_events`；
4. 如为安全点则插入 checkpoint；
5. commit 后才执行下一项不可回滚的内存动作。

典型例：dispatch 前事务写 `Task=DISPATCH_READY`、新 attempt、assignee、event、checkpoint；commit 后才调用 CAMEL `_post_task()`。如果进程在 commit 后、投递前崩溃，恢复器把该 attempt 视为可重新投递，而不是新建重复 attempt。

### 5.1 `TransitionCommand` 与 `AtomicStateCommitter`

唯一关键写接口：

```text
commit(command: TransitionCommand) -> CommitReceipt
```

command 包含：`command_id`、run/task/attempt expected version、目标状态、projection patch、零到多个 event、可选 checkpoint、fact dedupe keys。一个 `BEGIN IMMEDIATE` transaction 内完成全部更新；成功 receipt 返回新 versions/event ids/checkpoint id。唯一键冲突且 payload hash 相同返回 `already_applied=True`；相同 command id 但 payload 不同视为 corruption。

禁止以下调用方式：先 `EventRepository.append()`，再另开事务更新 Attempt；或先更新 Task，随后让 `CheckpointService` 自行 commit。`CheckpointService` 是纯 payload builder/validator。

### 5.2 Callback fact

callback 的 task lifecycle facts 默认只存在内存 `FactBuffer`，直到 adapter 用上述接口提交。仅日志类 event 可使用 event-only command，但仍走 `AtomicStateCommitter`。因此重复 callback 不会覆盖 projection；terminal 状态更新必须通过 expected version 和状态机 guard。

## 6. 乐观并发与 lease

第一版虽为单进程，仍实现简单防重复推进：

```sql
UPDATE runs
SET owner_id=?, lease_expires_at=?, version=version+1
WHERE id=?
  AND version=?
  AND (owner_id IS NULL OR lease_expires_at < ? OR owner_id=?);
```

更新行数必须为 1。运行中定期续租；graceful stop 释放 lease。系统时钟统一 UTC；单机不处理严重时钟漂移。

### 6.1 多异步 Agent 的连接管理

- 不跨线程共享 `sqlite3.Connection`，不使用 `check_same_thread=False` 规避保护。
- 每个 UoW 在执行它的线程中创建 connection，transaction 完成即关闭；读查询同理使用短连接。
- 进程内只有一个 `AtomicStateCommitter` writer lock；并发 Agent 的写 command 串行化。SQLite WAL 允许并发读。
- async adapter 用 `await asyncio.to_thread(committer.commit, command)`，并等待 receipt 后才能继续内存状态推进；不 fire-and-forget。
- sync tool executor 在线程内直接 commit；所有 transaction 内禁止 `await`、模型调用、文件 I/O。
- `BEGIN IMMEDIATE` + busy timeout；超过 timeout 视为 durability failure，触发停止新 dispatch，而非无限重试。

这会牺牲少量写吞吐，但个人开发版状态写远少于 token/tool 计算，换取简单一致性。

## 7. Checkpoint payload 规范

payload 只包含可重建数据：

```json
{
  "schema_version": 1,
  "run": {"id": "...", "status": "RUNNING", "config_version": 1},
  "tasks": [{
    "id": "t1", "parent_id": null, "content": "...",
    "status": "READY", "failure_count": 0,
    "assigned_worker_id": null, "result": null,
    "additional_info": {}
  }],
  "dependencies": [{"task_id": "t2", "depends_on": "t1"}],
  "active_attempts": [{"id": "a1", "task_id": "t1", "status": "RUNNING"}],
  "team": [{"run_worker_id": "...", "worker_spec_id": "...", "status": "ACTIVE"}],
  "artifacts": [{"id": "...", "path": "...", "sha256": "..."}],
  "watermarks": {"last_event_id": 123}
}
```

不保存 Agent memory 全量对象。必要对话上下文另存为可选 message records/artifact，并由 `ContextHandoffBuilder` 生成精简恢复上下文。

### 7.1 Checkpoint/Event 一致性验证

checkpoint 保存 `last_event_id`、`event_chain_hash`、projection versions 和 payload hash。加载时：

1. 校验 payload hash/schema/runtime；
2. 校验 checkpoint 引用 event 存在且属于同一 Run；
3. 从上一 checkpoint 到 watermark 重算事件链 hash；
4. 比较 task/attempt projection versions；
5. 不一致则 checkpoint 置 invalid，回退上一有效 checkpoint并生成诊断事件。

event chain 用 `SHA256(previous_hash | canonical_event)` 提供意外损坏检测，不宣称防恶意篡改。

## 8. Repository API

`repositories.py` 定义：

- `RunRepository.create/get/claim_lease/renew_lease/transition/list_recoverable`
- `TaskRepository.upsert_graph/transition/list_by_run/list_ready`
- `AttemptRepository.create/mark_running/finish/mark_unknown`
- `EventRepository.append/list_after`
- `CheckpointRepository.save/get_latest_valid`
- `ToolExecutionRepository.plan/start/succeed/fail/mark_unknown/find_by_key`
- `WorkerRepository.register/add_to_run/drain/remove/update_metrics`
- `ApprovalRepository.request/resolve/list_pending`

repository method 接受显式 UoW/connection；除只读查询外，不得在 method 内自行 commit。

业务服务不直接拼 SQL。

## 9. 保留与清理

- 首版不自动删除运行数据。
- artifact 可配置保留期，但删除前校验没有未完成 Run 引用。
- event/checkpoint 是审计与恢复证据，不在 Run 完成时立即压缩。
- 敏感 tool args/result 支持字段级 redact；API key 永不写数据库。

## 10. 数据库测试

- migration 从空库成功并可重复启动。
- FK、唯一幂等键、DAG 自依赖约束生效。
- 每个状态转换的 projection/event/checkpoint 原子性。
- 事务中注入异常后无部分写入。
- 两个 owner 同时 claim 只有一个成功。
- WAL 下并发读不阻塞短写；busy timeout 行为可控。
- payload hash 被篡改时 checkpoint 判无效并回退上一有效版本。

