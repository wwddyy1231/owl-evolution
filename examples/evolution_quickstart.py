"""Minimal OWL Evolution quickstart.

Runs without an LLM or CAMEL runtime: it only exercises the control plane
(SQLite schema, single-transaction atomic commit, idempotent command replay).

    python examples/evolution_quickstart.py
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from pathlib import Path

from owl.evolution.domain.enums import CheckpointKind, RunStatus, TaskStatus
from owl.evolution.domain.models import (
    Checkpoint,
    DurableTask,
    ExecutionEvent,
    Run,
    TaskAttempt,
)
from owl.evolution.persistence import (
    AtomicStateCommitter,
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
    TransitionCommand,
    migrate,
)


def payload_hash(payload: dict) -> str:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def counts(db_path: Path) -> dict[str, int]:
    connection = sqlite3.connect(db_path)
    try:
        tables = ("runs", "durable_tasks", "execution_events", "checkpoints", "command_receipts")
        return {
            table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in tables
        }
    finally:
        connection.close()


def main() -> None:
    db_path = Path(".owl-evolution") / "quickstart.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for stale in (db_path, Path(f"{db_path}-wal"), Path(f"{db_path}-shm")):
        stale.unlink(missing_ok=True)
    config = SQLiteConfig(path=db_path)
    print(f"database   : {db_path}")
    print(f"schema     : v{migrate(config)}")

    run = Run(goal="demo: commit one task graph atomically", runtime_version="0.1.0")
    task = DurableTask(
        run_id=run.id,
        task_type="implementation",
        content="write a hello-world endpoint",
        original_content="write a hello-world endpoint",
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=str(uuid.uuid4()),
    )
    RepositoryUnitOfWork.execute(
        config,
        lambda uow: (
            uow.runs.create(run),
            uow.tasks.create(task),
            uow.attempts.create(attempt),
        ),
    )

    checkpoint_payload = {
        "schema_version": 1,
        "run": {"id": run.id, "status": RunStatus.PLANNING.value},
        "tasks": [{"id": task.id, "status": TaskStatus.READY.value}],
    }
    command = TransitionCommand(
        command_id=str(uuid.uuid4()),
        run_id=run.id,
        expected_version=run.version,
        projection_updates=(
            ProjectionUpdate(
                entity_type="run",
                entity_id=run.id,
                expected_status=RunStatus.CREATED.value,
                target_status=RunStatus.PLANNING.value,
                expected_version=run.version,
            ),
            ProjectionUpdate(
                entity_type="task",
                entity_id=task.id,
                expected_status=TaskStatus.CREATED.value,
                target_status=TaskStatus.READY.value,
                expected_version=task.version,
            ),
        ),
        event=ExecutionEvent(
            run_id=run.id,
            task_id=task.id,
            event_type="TASK_DECOMPOSED",
            source="ORCHESTRATOR",
            payload_json={"task_id": task.id},
            dedupe_key=f"{run.id}:TASK_DECOMPOSED:{task.id}:1",
        ),
        checkpoint=Checkpoint(
            run_id=run.id,
            sequence_no=1,
            kind=CheckpointKind.DECOMPOSITION_COMMITTED,
            task_id=task.id,
            payload_json=checkpoint_payload,
            payload_hash=payload_hash(checkpoint_payload),
            runtime_version="0.1.0",
        ),
    )

    committer = AtomicStateCommitter(config)
    receipt = committer.commit(command)
    print(
        "committed  : "
        f"run_v={receipt.new_versions.get('run')} "
        f"event={receipt.event_id[:8]} checkpoint={receipt.checkpoint_id[:8]}"
    )

    replay = committer.commit(command)
    print(f"replayed   : already_applied={replay.already_applied} (same payload hash)")

    print(f"rows       : {counts(db_path)}")

    reopened = RepositoryUnitOfWork.execute(
        config, lambda uow: uow.tasks.get(run.id, task.id), write=False
    )
    print(f"after reopen: task={reopened.status.value} failure_count={reopened.failure_count}")


if __name__ == "__main__":
    main()
