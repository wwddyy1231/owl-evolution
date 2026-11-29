CREATE TABLE IF NOT EXISTS schema_migrations (
  version INTEGER PRIMARY KEY,
  applied_at TEXT NOT NULL
);

CREATE TABLE runs (
  id TEXT PRIMARY KEY,
  goal TEXT NOT NULL CHECK(length(trim(goal)) > 0),
  scenario TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('CREATED','PLANNING','RUNNING','PAUSING','PAUSED','WAITING_APPROVAL','RECOVERING','SUCCEEDED','FAILED','CANCELLED')),
  version INTEGER NOT NULL DEFAULT 0 CHECK(version >= 0),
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
  content TEXT NOT NULL CHECK(length(trim(content)) > 0),
  original_content TEXT NOT NULL CHECK(length(trim(original_content)) > 0),
  status TEXT NOT NULL CHECK(status IN ('CREATED','READY','BLOCKED','DISPATCH_READY','RUNNING','WAITING_APPROVAL','SUCCEEDED','FAILED','CANCELLED','UNKNOWN')),
  required INTEGER NOT NULL DEFAULT 1 CHECK(required IN (0,1)),
  result TEXT,
  result_hash TEXT CHECK(result_hash IS NULL OR (
    length(result_hash) = 64 AND result_hash NOT GLOB '*[^0-9a-f]*'
  )),
  failure_count INTEGER NOT NULL DEFAULT 0 CHECK(failure_count >= 0),
  assigned_worker_id TEXT,
  quality_score INTEGER CHECK(quality_score BETWEEN 0 AND 100),
  additional_info_json TEXT NOT NULL DEFAULT '{}',
  position INTEGER NOT NULL DEFAULT 0 CHECK(position >= 0),
  version INTEGER NOT NULL DEFAULT 0 CHECK(version >= 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  started_at TEXT,
  finished_at TEXT,
  PRIMARY KEY(run_id, id),
  UNIQUE(id),
  FOREIGN KEY(run_id, parent_task_id) REFERENCES durable_tasks(run_id, id),
  CHECK(parent_task_id IS NULL OR parent_task_id <> id)
);

CREATE TABLE task_dependencies (
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  depends_on_task_id TEXT NOT NULL,
  is_required INTEGER NOT NULL DEFAULT 1 CHECK(is_required IN (0,1)),
  PRIMARY KEY(run_id, task_id, depends_on_task_id),
  CHECK(task_id <> depends_on_task_id),
  FOREIGN KEY(run_id, task_id) REFERENCES durable_tasks(run_id,id) ON DELETE CASCADE,
  FOREIGN KEY(run_id, depends_on_task_id) REFERENCES durable_tasks(run_id,id)
);

CREATE TABLE task_attempts (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  attempt_no INTEGER NOT NULL CHECK(attempt_no > 0),
  worker_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('CREATED','DISPATCH_READY','RUNNING','SUCCEEDED','FAILED','CANCELLED','UNKNOWN')),
  recovery_strategy TEXT,
  input_json TEXT NOT NULL,
  output TEXT,
  error_type TEXT,
  error_message TEXT,
  token_usage_json TEXT,
  started_at TEXT,
  heartbeat_at TEXT,
  finished_at TEXT,
  UNIQUE(run_id,id),
  UNIQUE(task_id,attempt_no),
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX uq_task_active_attempt
  ON task_attempts(run_id,task_id)
  WHERE status IN ('DISPATCH_READY','RUNNING');

CREATE TABLE execution_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT,
  attempt_id TEXT,
  worker_id TEXT,
  event_type TEXT NOT NULL,
  source TEXT NOT NULL CHECK(source IN ('ORCHESTRATOR','CAMEL_CALLBACK','ADAPTER','TOOL','USER')),
  payload_json TEXT NOT NULL,
  dedupe_key TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(run_id,attempt_id) REFERENCES task_attempts(run_id,id)
);

CREATE TABLE checkpoints (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  sequence_no INTEGER NOT NULL CHECK(sequence_no > 0),
  kind TEXT NOT NULL CHECK(kind IN ('DECOMPOSITION_COMMITTED','BEFORE_DISPATCH','WORKER_RESULT_RECORDED','RECOVERY_APPLIED','COMPOSITION_COMMITTED','MANUAL_PAUSE','APPROVAL_WAIT','RUN_TERMINAL')),
  task_id TEXT,
  attempt_id TEXT,
  payload_json TEXT NOT NULL,
  payload_hash TEXT NOT NULL CHECK(
    length(payload_hash) = 64 AND payload_hash NOT GLOB '*[^0-9a-f]*'
  ),
  schema_version INTEGER NOT NULL CHECK(schema_version > 0),
  runtime_version TEXT NOT NULL,
  is_valid INTEGER NOT NULL CHECK(is_valid IN (0,1)),
  created_at TEXT NOT NULL,
  UNIQUE(run_id,sequence_no),
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(run_id,attempt_id) REFERENCES task_attempts(run_id,id)
);

CREATE TABLE tool_executions (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL,
  attempt_id TEXT NOT NULL,
  tool_name TEXT NOT NULL,
  tool_version TEXT NOT NULL,
  policy TEXT NOT NULL CHECK(policy IN ('READ_ONLY','IDEMPOTENT','SIDE_EFFECT')),
  idempotency_key TEXT NOT NULL CHECK(length(trim(idempotency_key)) > 0),
  args_json TEXT NOT NULL,
  args_hash TEXT NOT NULL CHECK(
    length(args_hash) = 64 AND args_hash NOT GLOB '*[^0-9a-f]*'
  ),
  status TEXT NOT NULL CHECK(status IN ('PLANNED','RUNNING','SUCCEEDED','FAILED','UNKNOWN')),
  result_json TEXT,
  result_hash TEXT CHECK(result_hash IS NULL OR (
    length(result_hash) = 64 AND result_hash NOT GLOB '*[^0-9a-f]*'
  )),
  error TEXT,
  external_ref TEXT,
  reconcile_status TEXT,
  planned_at TEXT NOT NULL,
  started_at TEXT,
  finished_at TEXT,
  updated_at TEXT NOT NULL,
  UNIQUE(run_id,id),
  UNIQUE(run_id,tool_name,idempotency_key),
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id) ON DELETE CASCADE,
  FOREIGN KEY(run_id,attempt_id) REFERENCES task_attempts(run_id,id) ON DELETE CASCADE
);

CREATE TABLE worker_specs (
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version > 0),
  agent_type TEXT NOT NULL,
  description TEXT NOT NULL,
  capabilities_json TEXT NOT NULL,
  supported_task_types_json TEXT NOT NULL,
  tools_json TEXT NOT NULL,
  model_json TEXT NOT NULL,
  cost_json TEXT NOT NULL,
  concurrency_json TEXT NOT NULL,
  permissions_json TEXT NOT NULL,
  runtime_factory_key TEXT NOT NULL,
  cold_start_prior_json TEXT NOT NULL,
  enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(id,version)
);

CREATE TABLE run_workers (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  worker_spec_id TEXT NOT NULL,
  worker_spec_version INTEGER NOT NULL,
  runtime_worker_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('PROPOSED','ACTIVE','DRAINING','REMOVED','FAILED','QUARANTINED')),
  joined_reason TEXT NOT NULL,
  removed_reason TEXT,
  version INTEGER NOT NULL DEFAULT 0 CHECK(version >= 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  activated_at TEXT,
  removed_at TEXT,
  FOREIGN KEY(worker_spec_id,worker_spec_version) REFERENCES worker_specs(id,version),
  UNIQUE(run_id,id)
);

CREATE TABLE worker_metrics (
  id TEXT PRIMARY KEY,
  worker_spec_id TEXT NOT NULL,
  worker_spec_version INTEGER NOT NULL,
  task_type TEXT NOT NULL,
  total_attempts INTEGER NOT NULL CHECK(total_attempts >= 0),
  success_count INTEGER NOT NULL CHECK(success_count >= 0),
  failure_count INTEGER NOT NULL CHECK(failure_count >= 0),
  unknown_count INTEGER NOT NULL CHECK(unknown_count >= 0),
  total_tokens INTEGER NOT NULL CHECK(total_tokens >= 0),
  total_cost REAL NOT NULL CHECK(total_cost >= 0),
  total_duration_seconds REAL NOT NULL CHECK(total_duration_seconds >= 0),
  quality_score_sum REAL NOT NULL CHECK(quality_score_sum >= 0),
  watermark_event_id TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  CHECK(success_count + failure_count + unknown_count <= total_attempts),
  CHECK(quality_score_sum <= total_attempts * 100),
  UNIQUE(worker_spec_id,worker_spec_version,task_type),
  FOREIGN KEY(worker_spec_id,worker_spec_version) REFERENCES worker_specs(id,version)
);

CREATE TABLE approvals (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT,
  tool_execution_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('PENDING','APPROVED','REJECTED','EXPIRED','CANCELLED')),
  reason TEXT NOT NULL,
  requested_by TEXT NOT NULL,
  resolved_by TEXT,
  decision_note TEXT,
  expires_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  resolved_at TEXT,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(run_id,tool_execution_id) REFERENCES tool_executions(run_id,id)
);

CREATE TABLE artifacts (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  task_id TEXT,
  producer_attempt_id TEXT,
  path TEXT NOT NULL,
  artifact_type TEXT NOT NULL,
  content_hash TEXT NOT NULL CHECK(
    length(content_hash) = 64 AND content_hash NOT GLOB '*[^0-9a-f]*'
  ),
  size INTEGER NOT NULL CHECK(size >= 0),
  metadata_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(run_id,producer_attempt_id) REFERENCES task_attempts(run_id,id)
);

CREATE TABLE command_receipts (
  command_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
  payload_hash TEXT NOT NULL CHECK(
    length(payload_hash) = 64 AND payload_hash NOT GLOB '*[^0-9a-f]*'
  ),
  receipt_json TEXT NOT NULL,
  committed_at TEXT NOT NULL
);
