CREATE TABLE planning_policy_versions (
  policy_id TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version > 0),
  algorithm TEXT NOT NULL CHECK(length(trim(algorithm)) > 0),
  parameters_json TEXT NOT NULL,
  policy_hash TEXT NOT NULL CHECK(
    length(policy_hash) = 64 AND policy_hash NOT GLOB '*[^0-9a-f]*'
  ),
  created_at TEXT NOT NULL,
  PRIMARY KEY(policy_id,version)
);

CREATE TABLE task_requirements_versions (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version > 0),
  task_version INTEGER NOT NULL CHECK(task_version >= 0),
  input_hash TEXT NOT NULL CHECK(
    length(input_hash) = 64 AND input_hash NOT GLOB '*[^0-9a-f]*'
  ),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  UNIQUE(run_id,task_id,version),
  UNIQUE(run_id,task_id,input_hash)
);

CREATE TABLE adaptive_workforce_plans (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  plan_version INTEGER NOT NULL CHECK(plan_version > 0),
  requirement_id TEXT NOT NULL REFERENCES task_requirements_versions(id),
  planning_policy_id TEXT NOT NULL,
  planning_policy_version INTEGER NOT NULL,
  previous_plan_id TEXT REFERENCES adaptive_workforce_plans(id),
  trigger_reason TEXT,
  status TEXT NOT NULL CHECK(
    status IN ('FEASIBLE','INFEASIBLE','NEEDS_CLARIFICATION')
  ),
  input_hash TEXT NOT NULL CHECK(
    length(input_hash) = 64 AND input_hash NOT GLOB '*[^0-9a-f]*'
  ),
  registry_watermark INTEGER NOT NULL CHECK(registry_watermark >= 0),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(planning_policy_id,planning_policy_version)
    REFERENCES planning_policy_versions(policy_id,version),
  UNIQUE(run_id,task_id,plan_version),
  UNIQUE(run_id,task_id,input_hash)
);

CREATE INDEX ix_adaptive_plans_task
  ON adaptive_workforce_plans(run_id,task_id,plan_version DESC);

CREATE TABLE adaptive_replanning_events (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  previous_plan_id TEXT NOT NULL REFERENCES adaptive_workforce_plans(id),
  new_plan_id TEXT NOT NULL REFERENCES adaptive_workforce_plans(id),
  trigger_reason TEXT NOT NULL CHECK(length(trim(trigger_reason)) > 0),
  affected_task_ids_json TEXT NOT NULL,
  diff_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  UNIQUE(previous_plan_id,new_plan_id)
);

CREATE TABLE adaptive_command_receipts (
  command_id TEXT PRIMARY KEY,
  operation_type TEXT NOT NULL,
  payload_hash TEXT NOT NULL CHECK(
    length(payload_hash) = 64 AND payload_hash NOT GLOB '*[^0-9a-f]*'
  ),
  result_json TEXT NOT NULL,
  committed_at TEXT NOT NULL
);
