"""Real SQLite tests for migrations, repositories, and Unit of Work."""

import asyncio
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    CheckpointKind,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    Approval,
    Artifact,
    Checkpoint,
    DurableTask,
    ExecutionEvent,
    Run,
    RunWorker,
    TaskAttempt,
    TaskDependency,
    ToolExecution,
    WorkerMetrics,
    WorkerSpec,
)
from owl.evolution.persistence import (
    NestedUnitOfWorkError,
    OptimisticLockError,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
    open_connection,
)

HASH = "a" * 64


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def database():
    path = Path(f"t2-test-{uuid4()}.db")
    config = SQLiteConfig(path)
    migrate(config)
    yield config
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)


def create_run() -> Run:
    return Run(goal="test durable execution", runtime_version="test/1")


def test_empty_database_migration_and_repeated_startup(database):
    assert migrate(database) == 5
    connection = open_connection(database)
    try:
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        assert {
            "schema_migrations", "runs", "durable_tasks", "task_dependencies",
            "task_attempts", "execution_events", "checkpoints", "tool_executions",
            "worker_specs", "run_workers", "worker_metrics",
            "scoring_policy_versions", "worker_metrics_snapshots", "approvals",
            "artifacts", "command_receipts", "registry_workers",
            "capability_tags", "worker_capacity_reservations", "worker_drains",
            "worker_registry_events", "registry_command_receipts",
            "planning_policy_versions", "task_requirements_versions",
            "adaptive_workforce_plans", "adaptive_replanning_events",
            "adaptive_command_receipts",
            "ranking_policy_versions", "candidate_sets",
            "assignment_candidates", "candidate_authorizations",
            "assignment_records", "assignment_events",
            "assignment_command_receipts",
        } <= tables
        assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert connection.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 5
    finally:
        connection.close()


def test_all_repository_create_read_update_and_delete(database):
    run = create_run()
    task = DurableTask(
        run_id=run.id,
        content="implement",
        original_content="implement",
        status=TaskStatus.READY,
    )
    dependency = DurableTask(
        run_id=run.id,
        content="design",
        original_content="design",
        status=TaskStatus.SUCCEEDED,
        position=1,
    )
    edge = TaskDependency(
        run_id=run.id, task_id=task.id, depends_on_task_id=dependency.id
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=uid(),
    )
    event = ExecutionEvent(
        run_id=run.id,
        task_id=task.id,
        event_type="TASK_CREATED",
        source="ORCHESTRATOR",
        dedupe_key=f"created:{task.id}",
    )
    checkpoint = Checkpoint(
        run_id=run.id,
        sequence_no=1,
        kind=CheckpointKind.DECOMPOSITION_COMMITTED,
        payload_hash=HASH,
        runtime_version="test/1",
    )
    tool = ToolExecution(
        run_id=run.id,
        task_id=task.id,
        attempt_id=attempt.id,
        tool_name="read_file",
        tool_version="1",
        policy=ToolPolicy.READ_ONLY,
        idempotency_key="read:one",
        args_hash=HASH,
    )
    spec = WorkerSpec(
        name="implementer",
        agent_type="implementer",
        description="implements",
        capabilities={"python": 0.9},
        runtime_factory_key="software.implementer",
    )
    worker = RunWorker(
        run_id=run.id,
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        joined_reason="selected",
    )
    metrics = WorkerMetrics(
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        task_type="implementation",
        total_attempts=1,
        success_count=1,
    )
    approval = Approval(
        run_id=run.id,
        task_id=task.id,
        reason="approval test",
        requested_by="test",
    )
    artifact = Artifact(
        run_id=run.id,
        task_id=task.id,
        producer_attempt_id=attempt.id,
        path="artifact.txt",
        artifact_type="text/plain",
        content_hash=HASH,
        size=4,
    )

    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        uow.tasks.upsert_graph([dependency, task], [edge])
        uow.attempts.create(attempt)
        stored_event = uow.events.append(event)
        uow.checkpoints.save(checkpoint)
        uow.tools.plan(tool)
        uow.workers.register(spec)
        uow.workers.add_to_run(worker)
        uow.workers.update_metrics(metrics)
        uow.approvals.request(approval)
        uow.artifacts.create(artifact)
        assert stored_event.id == 1

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id) == run
        assert uow.tasks.get(run.id, task.id) == task
        assert uow.tasks.list_ready(run.id) == [task]
        assert len(uow.tasks.list_by_run(run.id)) == 2
        assert uow.attempts.get(attempt.id) == attempt
        assert uow.attempts.list_by_task(task.id) == [attempt]
        assert uow.events.get(event.event_id).event_id == event.event_id
        assert uow.events.list_after(run.id)[0].id == 1
        assert uow.checkpoints.get(checkpoint.id) == checkpoint
        assert uow.checkpoints.get_latest_valid(run.id) == checkpoint
        assert uow.tools.get(tool.id) == tool
        assert uow.tools.find_by_key(run.id, "read_file", "read:one") == tool
        assert uow.workers.get_spec(spec.id, 1) == spec
        assert uow.workers.get_run_worker(worker.id) == worker
        assert uow.workers.get_metrics(spec.id, 1, "implementation") == metrics
        assert uow.approvals.get(approval.id) == approval
        assert uow.approvals.list_pending(run.id) == [approval]
        assert uow.artifacts.get(artifact.id) == artifact
        assert uow.artifacts.list_by_run(run.id) == [artifact]

    with RepositoryUnitOfWork(database) as uow:
        changed_run = run.model_copy(update={"version": 1, "goal": "updated"})
        uow.runs.update(changed_run, 0)
        changed_task = task.model_copy(update={"version": 1, "content": "updated"})
        uow.tasks.update(changed_task, 0)
        changed_attempt = attempt.model_copy(update={"status": AttemptStatus.FAILED})
        uow.attempts.update(changed_attempt, AttemptStatus.CREATED.value)
        changed_tool = tool.model_copy(update={"status": ToolExecutionStatus.RUNNING})
        uow.tools.update(changed_tool, "PLANNED")
        changed_worker = worker.model_copy(
            update={"status": WorkerStatus.ACTIVE, "version": 1}
        )
        uow.workers.update_run_worker(changed_worker, 0)
        resolved = approval.model_copy(
            update={
                "status": ApprovalStatus.APPROVED,
                "resolved_at": datetime.now(timezone.utc),
            }
        )
        uow.approvals.resolve(resolved)
        uow.artifacts.delete(artifact.id)

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id).version == 1
        assert uow.tasks.get(run.id, task.id).content == "updated"
        assert uow.attempts.get(attempt.id).status is AttemptStatus.FAILED
        assert uow.tools.get(tool.id).status.value == "RUNNING"
        assert uow.workers.get_run_worker(worker.id).status is WorkerStatus.ACTIVE
        assert uow.approvals.get(approval.id).status is ApprovalStatus.APPROVED
        assert uow.artifacts.get(artifact.id) is None


def test_foreign_key_and_unique_constraints_are_real(database):
    run = create_run()
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        with pytest.raises(sqlite3.IntegrityError):
            uow.tasks.create(
                DurableTask(run_id=uid(), content="orphan", original_content="orphan")
            )

    task = DurableTask(run_id=run.id, content="task", original_content="task")
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(task)
        attempt = TaskAttempt(
            run_id=run.id, task_id=task.id, attempt_no=1, worker_id=uid()
        )
        uow.attempts.create(attempt)
        with pytest.raises(sqlite3.IntegrityError):
            uow.attempts.create(
                TaskAttempt(
                    run_id=run.id, task_id=task.id, attempt_no=1, worker_id=uid()
                )
            )


def test_database_rejects_invalid_status_and_multiple_active_attempts(database):
    run = create_run()
    task = DurableTask(run_id=run.id, content="task", original_content="task")
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        uow.tasks.create(task)
        with pytest.raises(sqlite3.IntegrityError):
            uow.connection.execute(
                "UPDATE runs SET status='NOT_A_STATUS' WHERE id=?", (run.id,)
            )
        with pytest.raises(sqlite3.IntegrityError):
            uow.connection.execute(
                "UPDATE durable_tasks SET result_hash=? WHERE id=?",
                ("z" * 64, task.id),
            )
        uow.attempts.create(
            TaskAttempt(
                run_id=run.id,
                task_id=task.id,
                attempt_no=1,
                worker_id=uid(),
                status=AttemptStatus.RUNNING,
            )
        )
        with pytest.raises(sqlite3.IntegrityError):
            uow.attempts.create(
                TaskAttempt(
                    run_id=run.id,
                    task_id=task.id,
                    attempt_no=2,
                    worker_id=uid(),
                    status=AttemptStatus.DISPATCH_READY,
                )
            )


def test_worker_metrics_aggregate_constraints_are_real(database):
    spec = WorkerSpec(
        name="constraint worker",
        agent_type="test",
        description="tests database constraints",
        runtime_factory_key="test.worker",
    )
    timestamp = datetime.now(timezone.utc).isoformat()
    with RepositoryUnitOfWork(database) as uow:
        uow.workers.register(spec)
        with pytest.raises(sqlite3.IntegrityError):
            uow.connection.execute(
                "INSERT INTO worker_metrics "
                "(id,worker_spec_id,worker_spec_version,task_type,total_attempts,"
                "success_count,failure_count,unknown_count,total_tokens,total_cost,"
                "total_duration_seconds,quality_score_sum,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    uid(),
                    spec.id,
                    spec.version,
                    "coding",
                    1,
                    2,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    timestamp,
                    timestamp,
                ),
            )


def test_tool_business_key_event_dedupe_and_checkpoint_sequence_are_unique(database):
    run = create_run()
    task = DurableTask(run_id=run.id, content="task", original_content="task")
    attempt = TaskAttempt(
        run_id=run.id, task_id=task.id, attempt_no=1, worker_id=uid()
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        uow.tasks.create(task)
        uow.attempts.create(attempt)
        tool = ToolExecution(
            run_id=run.id, task_id=task.id, attempt_id=attempt.id,
            tool_name="tool", tool_version="1", policy=ToolPolicy.IDEMPOTENT,
            idempotency_key="logical-op", args_hash=HASH,
        )
        uow.tools.plan(tool)
        with pytest.raises(sqlite3.IntegrityError):
            uow.tools.plan(tool.model_copy(update={"id": uid()}))
        event = ExecutionEvent(
            run_id=run.id, event_type="ONE", source="USER", dedupe_key="same"
        )
        uow.events.append(event)
        with pytest.raises(sqlite3.IntegrityError):
            uow.events.append(event.model_copy(update={"event_id": uid()}))
        checkpoint = Checkpoint(
            run_id=run.id, sequence_no=1, kind=CheckpointKind.BEFORE_DISPATCH,
            payload_hash=HASH, runtime_version="test",
        )
        uow.checkpoints.save(checkpoint)
        with pytest.raises(sqlite3.IntegrityError):
            uow.checkpoints.save(checkpoint.model_copy(update={"id": uid()}))


def test_unit_of_work_rolls_back_and_rejects_nesting(database):
    run = create_run()
    with pytest.raises(RuntimeError, match="rollback"):
        with RepositoryUnitOfWork(database) as uow:
            uow.runs.create(run)
            raise RuntimeError("rollback")
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id) is None
    with RepositoryUnitOfWork(database):
        with pytest.raises(NestedUnitOfWorkError):
            with RepositoryUnitOfWork(database):
                pass


@pytest.mark.asyncio
async def test_async_unit_of_work_keeps_lifecycle_in_worker_thread(database):
    run = create_run()
    await RepositoryUnitOfWork.execute_async(
        database, lambda uow: uow.runs.create(run)
    )
    loaded = await RepositoryUnitOfWork.execute_async(
        database, lambda uow: uow.runs.get(run.id), write=False
    )
    assert loaded == run


@pytest.mark.asyncio
async def test_async_unit_of_work_rejects_await_inside_transaction(database):
    async def invalid_operation(_uow):
        await asyncio.sleep(0)

    with pytest.raises(TypeError, match="must be synchronous"):
        await RepositoryUnitOfWork.execute_async(database, invalid_operation)


def test_optimistic_update_conflict_does_not_overwrite(database):
    run = create_run()
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
    with pytest.raises(OptimisticLockError):
        with RepositoryUnitOfWork(database) as uow:
            uow.runs.update(run.model_copy(update={"version": 1}), expected_version=4)
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id).version == 0


def test_wal_allows_reader_snapshot_while_writer_commits(database):
    run = create_run()
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
    reader = open_connection(database)
    try:
        reader.execute("BEGIN")
        assert reader.execute("SELECT version FROM runs WHERE id=?", (run.id,)).fetchone()[0] == 0
        with RepositoryUnitOfWork(database) as uow:
            uow.runs.update(run.model_copy(update={"version": 1}), 0)
        assert reader.execute("SELECT version FROM runs WHERE id=?", (run.id,)).fetchone()[0] == 0
        reader.rollback()
        assert reader.execute("SELECT version FROM runs WHERE id=?", (run.id,)).fetchone()[0] == 1
    finally:
        reader.close()


def test_busy_timeout_fails_instead_of_waiting_forever(database):
    holder = open_connection(database)
    contender_config = SQLiteConfig(database.path, busy_timeout_ms=75)
    contender = open_connection(contender_config)
    try:
        holder.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            contender.execute("BEGIN IMMEDIATE")
        elapsed = time.monotonic() - started
        assert 0.05 <= elapsed < 1.0
    finally:
        holder.rollback()
        holder.close()
        contender.close()


def test_run_lease_compare_and_set(database):
    run = create_run()
    expires = datetime.now(timezone.utc) + timedelta(minutes=1)
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        claimed = uow.runs.claim_lease(run.id, "owner", expires, 0)
        assert claimed.owner_id == "owner"
        assert claimed.version == 1
    with pytest.raises(OptimisticLockError):
        with RepositoryUnitOfWork(database) as uow:
            uow.runs.claim_lease(run.id, "other", expires, 1)
