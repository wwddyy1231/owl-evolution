CREATE TABLE ranking_policy_versions (
  policy_id TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version > 0),
  algorithm TEXT NOT NULL CHECK(length(trim(algorithm)) > 0),
  policy_hash TEXT NOT NULL CHECK(
    length(policy_hash) = 64 AND policy_hash NOT GLOB '*[^0-9a-f]*'
  ),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(policy_id,version)
);

CREATE TABLE candidate_sets (
  candidate_set_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  plan_id TEXT NOT NULL REFERENCES adaptive_workforce_plans(id),
  plan_version INTEGER NOT NULL CHECK(plan_version > 0),
  ranking_policy_id TEXT NOT NULL,
  ranking_policy_version INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN (
    'READY','INSUFFICIENT_CANDIDATES','NO_ELIGIBLE_CANDIDATES'
  )),
  input_hash TEXT NOT NULL CHECK(
    length(input_hash) = 64 AND input_hash NOT GLOB '*[^0-9a-f]*'
  ),
  expires_at TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id),
  FOREIGN KEY(ranking_policy_id,ranking_policy_version)
    REFERENCES ranking_policy_versions(policy_id,version),
  UNIQUE(run_id,task_id,input_hash)
);

CREATE INDEX ix_candidate_sets_task
  ON candidate_sets(run_id,task_id,created_at DESC);

CREATE TABLE assignment_candidates (
  candidate_id TEXT PRIMARY KEY,
  candidate_set_id TEXT NOT NULL REFERENCES candidate_sets(candidate_set_id),
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  worker_spec_id TEXT NOT NULL,
  worker_spec_version INTEGER NOT NULL CHECK(worker_spec_version > 0),
  run_worker_id TEXT NOT NULL REFERENCES run_workers(id),
  runtime_worker_id TEXT NOT NULL,
  eligibility INTEGER NOT NULL CHECK(eligibility IN (0,1)),
  rank INTEGER CHECK(rank > 0),
  ranking_score REAL NOT NULL CHECK(ranking_score >= 0 AND ranking_score <= 100),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(worker_spec_id,worker_spec_version)
    REFERENCES worker_specs(id,version),
  UNIQUE(candidate_set_id,run_worker_id)
);

CREATE INDEX ix_assignment_candidates_set_rank
  ON assignment_candidates(candidate_set_id,eligibility,rank);

CREATE TABLE candidate_authorizations (
  authorization_id TEXT PRIMARY KEY,
  candidate_id TEXT NOT NULL REFERENCES assignment_candidates(candidate_id),
  candidate_set_id TEXT NOT NULL REFERENCES candidate_sets(candidate_set_id),
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  task_id TEXT NOT NULL,
  run_id TEXT NOT NULL,
  plan_id TEXT NOT NULL REFERENCES adaptive_workforce_plans(id),
  plan_version INTEGER NOT NULL CHECK(plan_version > 0),
  command_id TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL CHECK(status IN ('ISSUED','CONSUMED','EXPIRED','REVOKED')),
  expires_at TEXT NOT NULL,
  consumed_attempt_id TEXT REFERENCES task_attempts(id),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id)
);

CREATE INDEX ix_candidate_authorizations_lookup
  ON candidate_authorizations(candidate_set_id,candidate_id,status);

CREATE TABLE assignment_records (
  assignment_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  attempt_id TEXT NOT NULL UNIQUE REFERENCES task_attempts(id),
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  run_worker_id TEXT NOT NULL REFERENCES run_workers(id),
  candidate_set_id TEXT NOT NULL REFERENCES candidate_sets(candidate_set_id),
  candidate_id TEXT NOT NULL REFERENCES assignment_candidates(candidate_id),
  authorization_id TEXT NOT NULL UNIQUE
    REFERENCES candidate_authorizations(authorization_id),
  plan_id TEXT NOT NULL REFERENCES adaptive_workforce_plans(id),
  previous_assignment_id TEXT REFERENCES assignment_records(assignment_id),
  reassignment_reason TEXT,
  status TEXT NOT NULL CHECK(status IN (
    'COMMITTED','DISPATCH_UNKNOWN','COMPLETED','FAILED'
  )),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id)
);

CREATE INDEX ix_assignment_records_task
  ON assignment_records(run_id,task_id,created_at);

CREATE TABLE assignment_events (
  event_id TEXT PRIMARY KEY,
  assignment_id TEXT NOT NULL REFERENCES assignment_records(assignment_id),
  run_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  event_type TEXT NOT NULL CHECK(length(trim(event_type)) > 0),
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(run_id,task_id) REFERENCES durable_tasks(run_id,id)
);

CREATE INDEX ix_assignment_events_assignment
  ON assignment_events(assignment_id,created_at,event_id);

CREATE TABLE assignment_command_receipts (
  command_id TEXT PRIMARY KEY,
  operation_type TEXT NOT NULL,
  payload_hash TEXT NOT NULL CHECK(
    length(payload_hash) = 64 AND payload_hash NOT GLOB '*[^0-9a-f]*'
  ),
  result_json TEXT NOT NULL,
  committed_at TEXT NOT NULL
);
