CREATE TABLE scoring_policy_versions (
  policy_id TEXT NOT NULL,
  version INTEGER NOT NULL CHECK(version > 0),
  weights_json TEXT NOT NULL,
  priors_json TEXT NOT NULL,
  parameters_json TEXT NOT NULL,
  formula_hash TEXT NOT NULL CHECK(
    length(formula_hash) = 64 AND formula_hash NOT GLOB '*[^0-9a-f]*'
  ),
  created_at TEXT NOT NULL,
  PRIMARY KEY(policy_id, version)
);

CREATE TABLE worker_metrics_snapshots (
  id TEXT PRIMARY KEY,
  worker_spec_id TEXT NOT NULL,
  worker_spec_version INTEGER NOT NULL CHECK(worker_spec_version > 0),
  task_category TEXT NOT NULL,
  raw_metrics_json TEXT NOT NULL,
  normalized_metrics_json TEXT NOT NULL,
  capability_score REAL CHECK(capability_score BETWEEN 0 AND 100),
  evaluation_status TEXT NOT NULL CHECK(
    evaluation_status IN ('EVALUATED','INSUFFICIENT_DATA','NO_DATA')
  ),
  confidence REAL NOT NULL CHECK(confidence BETWEEN 0 AND 1),
  sample_count INTEGER NOT NULL CHECK(sample_count >= 0),
  scoring_policy_id TEXT NOT NULL,
  scoring_policy_version INTEGER NOT NULL CHECK(scoring_policy_version > 0),
  metrics_spec_version INTEGER NOT NULL CHECK(metrics_spec_version > 0),
  metrics_watermark INTEGER NOT NULL CHECK(metrics_watermark >= 0),
  source_event_ids_json TEXT NOT NULL,
  observed_from TEXT,
  observed_through TEXT,
  evaluated_at TEXT NOT NULL,
  FOREIGN KEY(worker_spec_id,worker_spec_version)
    REFERENCES worker_specs(id,version),
  FOREIGN KEY(scoring_policy_id,scoring_policy_version)
    REFERENCES scoring_policy_versions(policy_id,version),
  UNIQUE(
    worker_spec_id,
    worker_spec_version,
    task_category,
    scoring_policy_id,
    scoring_policy_version,
    metrics_spec_version,
    metrics_watermark
  )
);

CREATE INDEX ix_worker_metrics_snapshots_latest
  ON worker_metrics_snapshots(
    worker_spec_id,
    worker_spec_version,
    task_category,
    evaluated_at DESC
  );
