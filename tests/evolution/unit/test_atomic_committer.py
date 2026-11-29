"""AtomicStateCommitter integration tests against real SQLite."""

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    AttemptStatus,
    CheckpointKind,
    TaskStatus,
)
from owl.evolution.domain.models import (
    Checkpoint,
    DurableTask,
    ExecutionEvent,
    Run,
    TaskAttempt,
    TaskDependency,
)
from owl.evolution.persistence import (
    AtomicStateCommitter,
    CommandConflictError,
    InjectedCommitFailure,
    OptimisticLockError,
    ProjectionUpdate,
    RepositoryUnitOfWork,
    SQLiteConfig,
    TransitionCommand,
    migrate,
)
from owl.evolution.domain.transitions import IllegalTransitionError

HASH = "b" * 64


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def database():
    path = Path(f"t2-commit-{uuid4()}.db")
    config = SQLiteConfig(path)
    migrate(config)
    yield config
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)


def seed(database):
    run = Run(goal="atomic", runtime_version="test")
    task = DurableTask(
        run_id=run.id,
        content="work",
        original_content="work",
        status=TaskStatus.RUNNING,
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=uid(),
        status=AttemptStatus.RUNNING,
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.runs.create(run)
        uow.tasks.create(task)
        uow.attempts.create(attempt)
    return run, task, attempt


def command_for(run, task, attempt, *, command_id=None, checkpoint=True, suffix=""):
    event = ExecutionEvent(
        run_id=run.id,
        task_id=task.id,
        attempt_id=attempt.id,
        event_type="WORKER_RESULT_RECORDED",
        source="ADAPTER",
        dedupe_key=f"result:{attempt.id}{suffix}",
        payload_json={"result": "ok"},
    )
    cp = (
        Checkpoint(
            run_id=run.id,
            task_id=task.id,
            attempt_id=attempt.id,
            sequence_no=1,
            kind=CheckpointKind.WORKER_RESULT_RECORDED,
            payload_json={"attempt": attempt.id},
            payload_hash=HASH,
            runtime_version="test",
        )
        if checkpoint
        else None
    )
    return TransitionCommand(
        command_id=command_id or uid(),
        run_id=run.id,
        expected_version=run.version,
        projection_updates=(
            ProjectionUpdate(
                entity_type="attempt",
                entity_id=attempt.id,
                expected_status="RUNNING",
                target_status="SUCCEEDED",
                values={"output": "ok"},
            ),
            ProjectionUpdate(
                entity_type="task",
                entity_id=task.id,
                expected_status="RUNNING",
                expected_version=0,
                target_status="SUCCEEDED",
                values={"result": "ok"},
            ),
        ),
        event=event,
        checkpoint=cp,
    )


def read_counts(database, run, task, attempt):
    with RepositoryUnitOfWork(database, write=False) as uow:
        return {
            "run": uow.runs.get(run.id),
            "task": uow.tasks.get(run.id, task.id),
            "attempt": uow.attempts.get(attempt.id),
            "events": len(uow.events.list_after(run.id)),
            "checkpoint": uow.checkpoints.get_latest_valid(run.id),
            "receipts": uow.connection.execute(
                "SELECT count(*) FROM command_receipts"
            ).fetchone()[0],
        }


def test_projection_event_checkpoint_and_receipt_commit_atomically(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)

    receipt = AtomicStateCommitter(database).commit(command)
    state = read_counts(database, run, task, attempt)

    assert not receipt.already_applied
    assert receipt.new_versions == {"task:" + task.id: 1, "run": 1}
    assert receipt.checkpoint_id == command.checkpoint.id
    assert state["run"].version == 1
    assert state["task"].status is TaskStatus.SUCCEEDED
    assert state["attempt"].status is AttemptStatus.SUCCEEDED
    assert state["events"] == 1
    assert state["checkpoint"] == command.checkpoint
    assert state["receipts"] == 1


def test_same_command_and_payload_is_idempotent(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    first = AtomicStateCommitter(database).commit(command)
    second = AtomicStateCommitter(database).commit(command)

    assert not first.already_applied
    assert second.already_applied
    assert second.event_id == first.event_id
    state = read_counts(database, run, task, attempt)
    assert state["events"] == 1
    assert state["run"].version == 1


def test_empty_creation_fields_preserve_legacy_command_hash(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    legacy_payload = command.model_dump(mode="json")
    for field in (
        "create_tasks",
        "create_dependencies",
        "create_attempts",
        "create_approvals",
    ):
        legacy_payload.pop(field)
    canonical = json.dumps(
        legacy_payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )

    assert command.payload_hash() == hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def test_same_command_id_with_different_payload_is_conflict(database):
    run, task, attempt = seed(database)
    command_id = uid()
    first = command_for(run, task, attempt, command_id=command_id)
    AtomicStateCommitter(database).commit(first)
    changed = first.model_copy(
        update={
            "event": first.event.model_copy(
                update={"payload_json": {"result": "different"}}
            )
        }
    )
    with pytest.raises(CommandConflictError):
        AtomicStateCommitter(database).commit(changed)


def test_expected_version_conflict_does_not_write(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt).model_copy(
        update={"expected_version": 4}
    )
    with pytest.raises(OptimisticLockError):
        AtomicStateCommitter(database).commit(command)
    state = read_counts(database, run, task, attempt)
    assert state["events"] == state["receipts"] == 0
    assert state["task"].status is TaskStatus.RUNNING


def test_illegal_projection_transition_rolls_back(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    bad_update = command.projection_updates[1].model_copy(
        update={"target_status": "CREATED"}
    )
    command = command.model_copy(
        update={"projection_updates": (command.projection_updates[0], bad_update)}
    )
    with pytest.raises(IllegalTransitionError):
        AtomicStateCommitter(database).commit(command)
    state = read_counts(database, run, task, attempt)
    assert state["attempt"].status is AttemptStatus.RUNNING
    assert state["events"] == state["receipts"] == 0


@pytest.mark.parametrize("protected_field", ["id", "run_id", "status", "version"])
def test_projection_cannot_replace_protected_task_fields(database, protected_field):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    replacement = 8 if protected_field == "version" else uid()
    task_update = command.projection_updates[1].model_copy(
        update={"values": {protected_field: replacement}}
    )
    command = command.model_copy(
        update={"projection_updates": (command.projection_updates[0], task_update)}
    )

    with pytest.raises(ValueError, match="protected fields"):
        AtomicStateCommitter(database).commit(command)

    state = read_counts(database, run, task, attempt)
    assert state["attempt"].status is AttemptStatus.RUNNING
    assert state["task"].status is TaskStatus.RUNNING
    assert state["events"] == state["receipts"] == 0


@pytest.mark.parametrize(
    "fault_stage",
    ["after_projection", "after_event", "after_checkpoint", "before_receipt"],
)
def test_fault_injection_rolls_back_the_entire_transaction(database, fault_stage):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    with pytest.raises(InjectedCommitFailure, match=fault_stage):
        AtomicStateCommitter(database, fault_stage=fault_stage).commit(command)

    state = read_counts(database, run, task, attempt)
    assert state["run"].version == 0
    assert state["task"].status is TaskStatus.RUNNING
    assert state["attempt"].status is AttemptStatus.RUNNING
    assert state["events"] == 0
    assert state["checkpoint"] is None
    assert state["receipts"] == 0


def test_event_unique_failure_rolls_back_projection(database):
    run, task, attempt = seed(database)
    duplicate_event = ExecutionEvent(
        run_id=run.id,
        event_type="EXISTING",
        source="USER",
        dedupe_key="duplicate",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.events.append(duplicate_event)
    command = command_for(run, task, attempt, checkpoint=False)
    command = command.model_copy(
        update={
            "event": command.event.model_copy(update={"dedupe_key": "duplicate"})
        }
    )
    with pytest.raises(sqlite3.IntegrityError):
        AtomicStateCommitter(database).commit(command)
    state = read_counts(database, run, task, attempt)
    assert state["run"].version == 0
    assert state["task"].status is TaskStatus.RUNNING
    assert state["events"] == 1
    assert state["receipts"] == 0


def test_checkpoint_unique_failure_rolls_back_projection_and_event(database):
    run, task, attempt = seed(database)
    existing = Checkpoint(
        run_id=run.id,
        sequence_no=1,
        kind=CheckpointKind.BEFORE_DISPATCH,
        payload_hash=HASH,
        runtime_version="test",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.checkpoints.save(existing)
    command = command_for(run, task, attempt)
    with pytest.raises(sqlite3.IntegrityError):
        AtomicStateCommitter(database).commit(command)
    state = read_counts(database, run, task, attempt)
    assert state["run"].version == 0
    assert state["attempt"].status is AttemptStatus.RUNNING
    assert state["events"] == 0
    assert state["checkpoint"] == existing


def test_two_writers_with_same_version_have_one_winner(database):
    run, task, attempt = seed(database)
    first = command_for(run, task, attempt, suffix=":one")
    second = command_for(run, task, attempt, suffix=":two", checkpoint=False)

    def submit(command):
        try:
            return AtomicStateCommitter(database).commit(command)
        except Exception as exc:
            return exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(submit, [first, second]))

    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, OptimisticLockError) for item in outcomes) == 1
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id).version == 1
        assert len(uow.events.list_after(run.id)) == 1


@pytest.mark.parametrize(
    "fault_stage", ["after_task_inserts", "after_dependency_inserts"]
)
def test_cp1_graph_and_checkpoint_roll_back_together(database, fault_stage):
    run, _, _ = seed(database)
    parent = DurableTask(
        run_id=run.id,
        content="new parent",
        original_content="new parent",
    )
    child = DurableTask(
        run_id=run.id,
        parent_task_id=parent.id,
        content="new child",
        original_content="new child",
    )
    dependency = TaskDependency(
        run_id=run.id,
        task_id=child.id,
        depends_on_task_id=parent.id,
    )
    checkpoint = Checkpoint(
        run_id=run.id,
        sequence_no=1,
        kind=CheckpointKind.DECOMPOSITION_COMMITTED,
        payload_hash=HASH,
        runtime_version=run.runtime_version,
    )
    command = TransitionCommand(
        command_id=uid(),
        run_id=run.id,
        expected_version=run.version,
        create_tasks=(parent, child),
        create_dependencies=(dependency,),
        event=ExecutionEvent(
            run_id=run.id,
            event_type="CP1",
            source="ADAPTER",
            dedupe_key=f"cp1:{parent.id}",
        ),
        checkpoint=checkpoint,
    )

    with pytest.raises(InjectedCommitFailure, match=fault_stage):
        AtomicStateCommitter(database, fault_stage=fault_stage).commit(command)

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.tasks.get(run.id, parent.id) is None
        assert uow.tasks.get(run.id, child.id) is None
        assert uow.connection.execute(
            "SELECT count(*) FROM task_dependencies WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0
        assert uow.connection.execute(
            "SELECT count(*) FROM execution_events WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0
        assert uow.connection.execute(
            "SELECT count(*) FROM checkpoints WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0
        assert uow.connection.execute(
            "SELECT count(*) FROM command_receipts WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0


def test_cp1_duplicate_command_is_idempotent_and_payload_conflict(database):
    run, _, _ = seed(database)
    parent = DurableTask(
        run_id=run.id,
        content="parent",
        original_content="parent",
    )
    command = TransitionCommand(
        command_id=uid(),
        run_id=run.id,
        expected_version=run.version,
        create_tasks=(parent,),
        event=ExecutionEvent(
            run_id=run.id,
            event_type="CP1",
            source="ADAPTER",
            dedupe_key=f"cp1:{parent.id}",
        ),
    )
    committer = AtomicStateCommitter(database)
    first = committer.commit(command)
    second = committer.commit(command)
    assert second.already_applied
    assert second.event_id == first.event_id

    changed = command.model_copy(
        update={
            "create_tasks": (
                parent.model_copy(update={"content": "changed"}),
            )
        }
    )
    with pytest.raises(CommandConflictError):
        committer.commit(changed)
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.tasks.get(run.id, parent.id).content == "parent"
        assert uow.connection.execute(
            "SELECT count(*) FROM durable_tasks WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 2


def test_cp2_attempt_and_transition_roll_back_together(database):
    run, _, _ = seed(database)
    task = DurableTask(
        run_id=run.id,
        content="dispatch",
        original_content="dispatch",
        status=TaskStatus.READY,
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=uid(),
    )
    checkpoint = Checkpoint(
        run_id=run.id,
        sequence_no=1,
        kind=CheckpointKind.BEFORE_DISPATCH,
        payload_hash=HASH,
        runtime_version=run.runtime_version,
    )
    command = TransitionCommand(
        command_id=uid(),
        run_id=run.id,
        expected_version=run.version,
        create_tasks=(task,),
        create_attempts=(attempt,),
        projection_updates=(
            ProjectionUpdate(
                entity_type="task",
                entity_id=task.id,
                expected_status=TaskStatus.READY.value,
                expected_version=task.version,
                target_status=TaskStatus.DISPATCH_READY.value,
            ),
            ProjectionUpdate(
                entity_type="attempt",
                entity_id=attempt.id,
                expected_status=AttemptStatus.CREATED.value,
                target_status=AttemptStatus.DISPATCH_READY.value,
            ),
        ),
        event=ExecutionEvent(
            run_id=run.id,
            task_id=task.id,
            attempt_id=attempt.id,
            event_type="CP2",
            source="ADAPTER",
            dedupe_key=f"cp2:{attempt.id}",
        ),
        checkpoint=checkpoint,
    )

    with pytest.raises(InjectedCommitFailure, match="after_attempt_inserts"):
        AtomicStateCommitter(
            database, fault_stage="after_attempt_inserts"
        ).commit(command)

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.tasks.get(run.id, task.id) is None
        assert uow.attempts.get(attempt.id) is None
        assert uow.connection.execute(
            "SELECT count(*) FROM execution_events WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0
        assert uow.connection.execute(
            "SELECT count(*) FROM checkpoints WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0
        assert uow.connection.execute(
            "SELECT count(*) FROM command_receipts WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0


def test_concurrent_cp1_commands_do_not_leave_losing_graph(database):
    run, _, _ = seed(database)

    def graph_command(content):
        task = DurableTask(
            run_id=run.id,
            content=content,
            original_content=content,
        )
        return TransitionCommand(
            command_id=uid(),
            run_id=run.id,
            expected_version=run.version,
            create_tasks=(task,),
            event=ExecutionEvent(
                run_id=run.id,
                event_type="CP1",
                source="ADAPTER",
                dedupe_key=f"cp1:{task.id}",
            ),
        )

    commands = (graph_command("one"), graph_command("two"))

    def submit(command):
        try:
            return AtomicStateCommitter(database).commit(command)
        except Exception as exc:
            return exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(submit, commands))

    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    assert sum(isinstance(item, OptimisticLockError) for item in outcomes) == 1
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.connection.execute(
            "SELECT count(*) FROM durable_tasks WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 2
        assert len(uow.events.list_after(run.id)) == 1


@pytest.mark.asyncio
async def test_async_commit_waits_for_transaction_completion(database):
    run, task, attempt = seed(database)
    command = command_for(run, task, attempt)
    receipt = await AtomicStateCommitter(database).commit_async(command)
    assert receipt.new_versions["run"] == 1
    assert read_counts(database, run, task, attempt)["receipts"] == 1
