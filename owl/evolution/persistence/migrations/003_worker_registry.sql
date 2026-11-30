CREATE TABLE registry_workers (
  worker_id TEXT PRIMARY KEY,
  current_spec_version INTEGER NOT NULL CHECK(current_spec_version > 0),
  status TEXT NOT NULL CHECK(status IN ('ACTIVE','INACTIVE','DRAINING','RETIRED')),
  config_source TEXT NOT NULL CHECK(length(trim(config_source)) > 0),
  metadata_json TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 0 CHECK(version >= 0),
  capacity_version INTEGER NOT NULL DEFAULT 0 CHECK(capacity_version >= 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  draining_since TEXT,
  retired_at TEXT,
  FOREIGN KEY(worker_id,current_spec_version)
    REFERENCES worker_specs(id,version),
  CHECK(status <> 'DRAINING' OR draining_since IS NOT NULL),
  CHECK(status <> 'RETIRED' OR retired_at IS NOT NULL)
);

INSERT INTO registry_workers(
  worker_id,current_spec_version,status,config_source,metadata_json,
  version,capacity_version,created_at,updated_at
)
SELECT ws.id,MAX(ws.version),'ACTIVE','migration-v3','{}',0,0,
       MIN(ws.created_at),MAX(ws.updated_at)
FROM worker_specs ws
GROUP BY ws.id;

CREATE TABLE capability_tags (
  tag TEXT PRIMARY KEY,
  category TEXT NOT NULL CHECK(length(trim(category)) > 0),
  description TEXT NOT NULL CHECK(length(trim(description)) > 0),
  created_at TEXT NOT NULL,
  CHECK(tag = lower(tag)),
  CHECK(tag NOT GLOB '*[^a-z0-9_]*')
);

CREATE TABLE worker_capacity_reservations (
  id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  run_worker_id TEXT,
  attempt_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('RESERVED','RELEASED')),
  created_at TEXT NOT NULL,
  released_at TEXT,
  FOREIGN KEY(run_worker_id) REFERENCES run_workers(id),
  UNIQUE(worker_id,attempt_id),
  CHECK(status <> 'RELEASED' OR released_at IS NOT NULL)
);

CREATE INDEX ix_worker_capacity_reservations_active
  ON worker_capacity_reservations(worker_id,status);

CREATE TABLE worker_drains (
  id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  command_id TEXT NOT NULL UNIQUE,
  target_status TEXT NOT NULL CHECK(target_status IN ('INACTIVE','RETIRED')),
  status TEXT NOT NULL CHECK(
    status IN ('DRAINING','COMPLETED','CANCELLED','TIMED_OUT')
  ),
  reason TEXT NOT NULL CHECK(length(trim(reason)) > 0),
  version INTEGER NOT NULL DEFAULT 0 CHECK(version >= 0),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  deadline_at TEXT,
  completed_at TEXT
);

CREATE INDEX ix_worker_drains_active
  ON worker_drains(worker_id,status,created_at);

CREATE TABLE worker_registry_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL UNIQUE,
  worker_id TEXT NOT NULL REFERENCES registry_workers(worker_id),
  event_type TEXT NOT NULL CHECK(length(trim(event_type)) > 0),
  command_id TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX ix_worker_registry_events_worker
  ON worker_registry_events(worker_id,id);

CREATE TABLE registry_command_receipts (
  command_id TEXT PRIMARY KEY,
  operation_type TEXT NOT NULL,
  payload_hash TEXT NOT NULL CHECK(
    length(payload_hash) = 64 AND payload_hash NOT GLOB '*[^0-9a-f]*'
  ),
  result_json TEXT NOT NULL,
  committed_at TEXT NOT NULL
);
