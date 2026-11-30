from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    AttemptStatus,
    RunStatus,
    TaskStatus,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    DurableTask,
    ExecutionEvent,
    Run,
    RunWorker,
    TaskAttempt,
    WorkerSpec,
)
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig, migrate


def _uid() -> str:
    return str(uuid4())


@pytest.fixture
def metrics_database(tmp_path: Path):
    config = SQLiteConfig(tmp_path / "metrics-integration.sqlite3")
    migrate(config)
    spec = WorkerSpec(
        id=_uid(),
        name="Python worker",
        agent_type="implementation",
        description="Implements Python tasks",
        capabilities={"python": 0.9},
        supported_task_types=["python"],
        runtime_factory_key="tests.worker",
    )
    run = Run(
        id=_uid(), goal="Evaluate", scenario="test", status=RunStatus.RUNNING,
        runtime_version="test"
    )
    worker = RunWorker(
        id=_uid(), run_id=run.id, worker_spec_id=spec.id,
        worker_spec_version=spec.version, runtime_worker_id="worker-1",
        status=WorkerStatus.ACTIVE, joined_reason="test"
    )

    def seed(uow: RepositoryUnitOfWork) -> None:
        uow.workers.register(spec)
        uow.runs.create(run)
        uow.workers.add_to_run(worker)

    RepositoryUnitOfWork.execute(config, seed)
    return config, spec, worker, run


@pytest.fixture
def terminal_task_factory():
    def add(config, worker, run, number: int) -> None:
        started = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(
            minutes=number
        )
        task = DurableTask(
            id=_uid(), run_id=run.id, task_type="python", content=f"task {number}",
            original_content=f"task {number}", status=TaskStatus.SUCCEEDED,
            assigned_worker_id=worker.id, quality_score=90,
            created_at=started, updated_at=started + timedelta(seconds=number),
            started_at=started, finished_at=started + timedelta(seconds=number)
        )
        attempt = TaskAttempt(
            id=_uid(), run_id=run.id, task_id=task.id, attempt_no=1,
            worker_id=worker.id, status=AttemptStatus.SUCCEEDED,
            started_at=started, finished_at=started + timedelta(seconds=number)
        )
        event = ExecutionEvent(
            run_id=run.id, task_id=task.id, attempt_id=attempt.id,
            worker_id=worker.id, event_type="WORKER_RESULT_RECORDED",
            source="ORCHESTRATOR", dedupe_key=f"result:{attempt.id}"
        )

        def persist(uow: RepositoryUnitOfWork) -> None:
            uow.tasks.create(task)
            uow.attempts.create(attempt)
            uow.events.append(event)

        RepositoryUnitOfWork.execute(config, persist)

    return add
