"""Durable Workforce tests using temporary SQLite and local CAMEL doubles."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import inspect
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from camel.societies.workforce.utils import RecoveryStrategy
from camel.societies.workforce import SingleAgentWorker, Workforce
from camel.societies.workforce.events import TaskCreatedEvent, TaskStartedEvent
from camel.tasks import Task
from camel.tasks.task import TaskState

from owl.evolution.camel_adapter import PersistenceCallback
from owl.evolution.camel_adapter.orchestration import (
    ActiveAttemptError,
    ApprovalDecisionError,
    ApprovalService,
    CallbackFactPersister,
    CheckpointIntegrityError,
    CheckpointService,
    ContextHandoffBuilder,
    DurabilityFaultController,
    DurabilityFaultStage,
    DurableSingleAgentWorker,
    DurableWorkforce,
    DurableTaskDispatchError,
    InjectedDurabilityFault,
    RecoveryService,
    RunLeaseError,
    TaskAlreadyDispatched,
    TaskMapper,
    TaskMappingError,
    UnsupportedDurableWorker,
    UnsupportedInteractiveExecution,
)
from owl.evolution.domain.enums import (
    AttemptStatus,
    CheckpointKind,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
)
from owl.evolution.domain.models import (
    Approval,
    DurableTask,
    Run,
    RunWorker,
    TaskAttempt,
    ToolExecution,
    WorkerSpec,
)
from owl.evolution.persistence import (
    AtomicStateCommitter,
    InjectedCommitFailure,
    OptimisticLockError,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
)
from owl.evolution.tools import (
    ReconciliationDetermination,
    ReconciliationResult,
    ToolExecutionLedger,
)


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def database(tmp_path: Path):
    config = SQLiteConfig(tmp_path / "durable-workforce.db")
    migrate(config)
    yield config


def create_run(
    config: SQLiteConfig,
    *,
    status: RunStatus = RunStatus.RUNNING,
    owner_id: str | None = None,
    lease_expires_at: datetime | None = None,
) -> Run:
    run = Run(
        goal="durable workforce test",
        runtime_version="test-runtime",
        status=status,
        owner_id=owner_id,
        lease_expires_at=lease_expires_at,
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.runs.create(run)
    return run


def register_worker(
    config: SQLiteConfig,
    run_id: str,
    runtime_worker_id: str,
) -> None:
    spec = WorkerSpec(
        name=f"worker-{runtime_worker_id}",
        agent_type="single-agent",
        description="test registered worker",
        runtime_factory_key="test-worker",
    )
    membership = RunWorker(
        run_id=run_id,
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        runtime_worker_id=runtime_worker_id,
        status="ACTIVE",
        joined_reason="test setup",
    )
    with RepositoryUnitOfWork(config) as uow:
        uow.workers.register(spec)
        uow.workers.add_to_run(membership)


def workforce_shell(
    config: SQLiteConfig,
    run_id: str,
    *,
    fault_controller: DurabilityFaultController | None = None,
) -> DurableWorkforce:
    workforce = object.__new__(DurableWorkforce)
    workforce.config = config
    workforce.run_id = run_id
    workforce.task_mapper = TaskMapper(config, run_id)
    workforce.checkpoint_service = CheckpointService(config)
    workforce.context_builder = ContextHandoffBuilder()
    workforce.fault_controller = fault_controller or DurabilityFaultController()
    workforce._task_dependencies = {}
    return workforce


def seed_dispatched_task(
    config: SQLiteConfig,
    run_id: str,
    task: Task,
    runtime_worker_id: str = "worker-1",
):
    workforce = workforce_shell(config, run_id)
    task_id = workforce.task_mapper.task_id(task.id)
    with RepositoryUnitOfWork(config) as uow:
        uow.tasks.create(workforce.task_mapper.to_durable(task))
    context = workforce.context_builder.build(
        task, parent=task.parent, dependencies=task.dependencies
    )
    attempt = workforce._create_attempt(task_id, runtime_worker_id, context)
    workforce._commit_before_dispatch(
        task_id, attempt, runtime_worker_id, context
    )
    return workforce, attempt


def read_task_and_attempt(config: SQLiteConfig, run_id: str, task_id: str, attempt_id: str):
    with RepositoryUnitOfWork(config, write=False) as uow:
        return (
            uow.tasks.get(run_id, task_id),
            uow.attempts.get(attempt_id),
            uow.checkpoints.get_latest_valid(run_id),
        )


def test_checkpoint_is_atomic_idempotent_and_hash_verified(database):
    run = create_run(database)
    service = CheckpointService(database)
    args = {
        "run_id": run.id,
        "kind": CheckpointKind.MANUAL_PAUSE,
        "operation_key": "pause:one",
        "payload": {"reason": "test", "sequence": 1},
    }

    first = service.commit_checkpoint(**args)
    second = service.commit_checkpoint(**args)

    assert first.id == second.id
    assert first.sequence_no == second.sequence_no == 1
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id).version == 1
        assert len(uow.events.list_after(run.id)) == 1
        assert uow.checkpoints.get_latest_valid(run.id) == first

    with RepositoryUnitOfWork(database) as uow:
        uow.connection.execute(
            "UPDATE checkpoints SET payload_hash=? WHERE id=?",
            ("0" * 64, first.id),
        )
    with pytest.raises(CheckpointIntegrityError, match="hash"):
        service.latest_valid(run.id)


def test_task_mapper_persists_idempotent_graph_and_hides_internal_fields(database):
    run = create_run(database)
    root = Task(content="root work", id="root/not-a-uuid")
    prerequisite = Task(content="first", id="step:1")
    dependent = Task(content="second", id="step:2")
    dependent.parent = root
    dependent.dependencies = [prerequisite]
    mapper = TaskMapper(database, run.id)

    first = mapper.plan_graph(
        parent_task=root,
        tasks=[prerequisite, dependent],
        dependency_map={"step:2": ["step:1"]},
    )
    CheckpointService(database).commit_checkpoint(
        run_id=run.id,
        kind=CheckpointKind.MANUAL_PAUSE,
        operation_key="test-task-graph",
        payload={"task_ids": sorted(first.tasks_by_id)},
        create_tasks=first.new_tasks,
        create_dependencies=first.new_dependencies,
    )
    second = mapper.plan_graph(
        parent_task=root,
        tasks=[prerequisite, dependent],
        dependency_map={"step:2": ["step:1"]},
    )
    restored = mapper.load_task_graph()

    assert mapper.task_id(root.id) == mapper.task_id(root.id)
    assert len(first.tasks_by_id) == 3
    assert len(first.new_tasks) == 3
    assert len(first.new_dependencies) == 1
    assert not second.new_tasks
    assert not second.new_dependencies
    assert restored["step:2"].parent.id == root.id
    assert [item.id for item in restored["step:2"].dependencies] == ["step:1"]
    assert "_owl_camel_task_id" not in (restored["root/not-a-uuid"].additional_info or {})


def test_task_mapper_rejects_unpersistable_payloads_and_dependencies(database):
    run = create_run(database)
    mapper = TaskMapper(database, run.id)
    with pytest.raises(TaskMappingError, match="multimodal"):
        mapper.to_durable(
            Task(content="image work", id="image", image_list=["image.png"])
        )

    task = Task(content="dependent", id="dependent")
    task.dependencies = [Task(content="missing", id="missing")]
    with pytest.raises(TaskMappingError, match="unknown task"):
        mapper.plan_graph(parent_task=None, tasks=[task])
    assert mapper.get_task(task.id) is None


def test_context_handoff_excludes_internal_metadata():
    task = Task(
        content="summarize",
        id="task-1",
        additional_info={"visible": "yes", "_owl_secret": "hidden"},
    )

    handoff = ContextHandoffBuilder().build(task)

    assert handoff["task"]["additional_info"] == {"visible": "yes"}
    assert len(handoff["context_hash"]) == 64


@pytest.mark.asyncio
async def test_cp1_persists_decomposition_and_dependency_statuses(database):
    run = create_run(database)
    root = Task(content="parent", id="parent")
    first = Task(content="first", id="first")
    second = Task(content="second", id="second")
    first.parent = root
    second.parent = root
    second.dependencies = [first]
    fault_controller = DurabilityFaultController(
        DurabilityFaultStage.AFTER_CP1
    )
    workforce = workforce_shell(
        database, run.id, fault_controller=fault_controller
    )
    workforce._task_dependencies = {"second": ["first"]}

    with pytest.raises(InjectedDurabilityFault):
        DurableWorkforce._record_decomposition(
            workforce, root, [first, second]
        )
    committed_version = RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id).version, write=False
    )
    DurableWorkforce._record_decomposition(workforce, root, [first, second])

    first_row = workforce.task_mapper.get_task("first")
    second_row = workforce.task_mapper.get_task("second")
    assert first_row.status is TaskStatus.READY
    assert second_row.status is TaskStatus.BLOCKED
    assert workforce.checkpoint_service.latest_valid(run.id).kind is (
        CheckpointKind.DECOMPOSITION_COMMITTED
    )
    assert RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id).version, write=False
    ) == committed_version


@pytest.mark.asyncio
async def test_cp2_is_durable_before_camel_channel_post(database):
    run = create_run(database)
    task = Task(content="execute", id="task-before-dispatch")
    mapper = TaskMapper(database, run.id)
    durable = DurableTask(
        id=mapper.task_id(task.id),
        run_id=run.id,
        content=task.content,
        original_content=task.content,
        status=TaskStatus.READY,
        additional_info_json={"_owl_camel_task_id": task.id},
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(durable)
    workforce = workforce_shell(database, run.id)

    child = object.__new__(DurableSingleAgentWorker)
    child.run_id = run.id
    child.config = database
    child.node_id = "worker-1"
    register_worker(database, run.id, child.node_id)
    workforce._children = [child]
    workforce.node_id = "workforce"
    workforce._callbacks = []
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._in_flight_tasks = 0
    workforce._increment_in_flight_tasks = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)

    async def verify_before_post(*args):
        assert len(args) == 3
        persisted = workforce.task_mapper.get_task(task.id)
        assert persisted.status is TaskStatus.DISPATCH_READY
        assert workforce.checkpoint_service.latest_valid(run.id).kind is (
            CheckpointKind.BEFORE_DISPATCH
        )

    workforce._channel = SimpleNamespace(
        post_task=AsyncMock(side_effect=verify_before_post)
    )
    await DurableWorkforce._post_task(workforce, task, "worker-1")

    workforce._channel.post_task.assert_awaited_once()
    with pytest.raises(TaskAlreadyDispatched, match="recovery is required"):
        await DurableWorkforce._post_task(workforce, task, "worker-1")
    workforce._channel.post_task.assert_awaited_once()
    recovery = RecoveryService(database).recover(
        run.id,
        owner_id="recovery-owner",
    )
    assert recovery.unknown_attempts[0].status is AttemptStatus.UNKNOWN


@pytest.mark.asyncio
async def test_dispatch_channel_failure_is_unknown_and_blocks_automatic_replay(database):
    run = create_run(database)
    task = Task(content="dispatch failure", id="failed-dispatch")
    mapper = TaskMapper(database, run.id)
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(
            mapper.to_durable(task).model_copy(update={"status": TaskStatus.READY})
        )
    workforce = workforce_shell(database, run.id)
    child = object.__new__(DurableSingleAgentWorker)
    child.run_id = run.id
    child.config = database
    child.node_id = "worker-1"
    register_worker(database, run.id, child.node_id)
    workforce._children = [child]
    workforce.node_id = "workforce"
    workforce._callbacks = []
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._in_flight_tasks = 0
    workforce._increment_in_flight_tasks = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)
    accepted = []

    async def accept_then_raise(*args):
        assert len(args) == 3
        accepted.append(args[0].id)
        raise RuntimeError("channel acknowledgement was lost")

    workforce._channel = SimpleNamespace(
        post_task=AsyncMock(side_effect=accept_then_raise)
    )

    with pytest.raises(DurableTaskDispatchError, match="failed to dispatch"):
        await DurableWorkforce._post_task(workforce, task, "worker-1")

    assert workforce._channel.post_task.await_count == 1
    assert accepted == [task.id]
    saved_task = mapper.get_task(task.id)
    attempts = RepositoryUnitOfWork.execute(
        database,
        lambda uow: uow.connection.execute(
            "SELECT id FROM task_attempts WHERE run_id=? AND task_id=?",
            (run.id, saved_task.id),
        ).fetchall(),
        write=False,
    )
    saved_attempt = RepositoryUnitOfWork.execute(
        database,
        lambda uow: uow.attempts.get(attempts[0]["id"]),
        write=False,
    )
    assert saved_task.status is TaskStatus.UNKNOWN
    assert saved_attempt.status is AttemptStatus.UNKNOWN
    assert saved_attempt.error_type == "DispatchOutcomeUnknown"
    assert workforce.checkpoint_service.latest_valid(run.id).kind is (
        CheckpointKind.RECOVERY_APPLIED
    )
    assert workforce._increment_in_flight_tasks.call_count == 0
    with RepositoryUnitOfWork(database, write=False) as uow:
        approval = uow.approvals.list_pending(run.id)[0]
        current_run = uow.runs.get(run.id)

    decisions = ApprovalService(database)
    decisions.resolve(
        approval.id,
        approved=True,
        resolved_by="operator",
        decision_note="check external channel before retry",
        expected_run_version=current_run.version,
        command_id=uid(),
    )
    resumed = decisions.resume(run.id, owner_id="recovery-owner")
    assert resumed.run.status is RunStatus.RECOVERING
    assert not resumed.ready_tasks
    assert mapper.get_task(task.id).status is TaskStatus.UNKNOWN


@pytest.mark.asyncio
async def test_successful_dispatch_crash_recovers_as_unknown(database):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    task = Task(content="accepted then crash", id="accepted-dispatch")
    mapper = TaskMapper(database, run.id)
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(
            mapper.to_durable(task).model_copy(update={"status": TaskStatus.READY})
        )
    workforce = workforce_shell(database, run.id)
    child = object.__new__(DurableSingleAgentWorker)
    child.run_id = run.id
    child.config = database
    child.node_id = "worker-1"
    register_worker(database, run.id, child.node_id)
    workforce._children = [child]
    workforce.node_id = "workforce"
    workforce._callbacks = []
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._in_flight_tasks = 0
    workforce._increment_in_flight_tasks = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)
    workforce._channel = SimpleNamespace(post_task=AsyncMock())
    await DurableWorkforce._post_task(workforce, task, "worker-1")
    assert workforce._channel.post_task.await_count == 1
    attempt = mapper.get_attempt_for_task(task.id)
    assert attempt is not None

    plan = RecoveryService(database).recover(
        run.id,
        owner_id="new-owner",
        now=now,
    )

    assert len(plan.unknown_attempts) == 1
    assert plan.unknown_attempts[0].id == attempt.id
    assert plan.unknown_attempts[0].status is AttemptStatus.UNKNOWN


@pytest.mark.asyncio
async def test_cp2_crash_after_commit_does_not_post_task(database):
    run = create_run(database)
    task = Task(content="execute", id="crash-before-post")
    mapper = TaskMapper(database, run.id)
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(
            DurableTask(
                id=mapper.task_id(task.id),
                run_id=run.id,
                content=task.content,
                original_content=task.content,
                status=TaskStatus.READY,
                additional_info_json={"_owl_camel_task_id": task.id},
            )
        )
    workforce = workforce_shell(
        database,
        run.id,
        fault_controller=DurabilityFaultController(
            DurabilityFaultStage.AFTER_CP2
        ),
    )
    child = object.__new__(DurableSingleAgentWorker)
    child.run_id = run.id
    child.config = database
    child.node_id = "worker-1"
    register_worker(database, run.id, child.node_id)
    workforce._children = [child]
    workforce.node_id = "workforce"
    workforce._callbacks = []
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._in_flight_tasks = 0
    workforce._increment_in_flight_tasks = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)
    workforce._channel = SimpleNamespace(post_task=AsyncMock())

    with pytest.raises(InjectedDurabilityFault):
        await DurableWorkforce._post_task(workforce, task, "worker-1")

    workforce._channel.post_task.assert_not_awaited()
    durable = mapper.get_task(task.id)
    assert durable.status is TaskStatus.DISPATCH_READY
    assert workforce.checkpoint_service.latest_valid(run.id).kind is (
        CheckpointKind.BEFORE_DISPATCH
    )


@pytest.mark.asyncio
async def test_worker_commits_cp3_before_return_and_reuses_result(database):
    run = create_run(database)
    task = Task(content="work", id="worker-task")
    workforce, attempt = seed_dispatched_task(database, run.id, task)
    worker = object.__new__(DurableSingleAgentWorker)
    worker.run_id = run.id
    worker.config = database
    worker.task_mapper = workforce.task_mapper
    worker.checkpoint_service = workforce.checkpoint_service
    worker.context_builder = ContextHandoffBuilder()
    worker.fault_controller = DurabilityFaultController()
    worker.node_id = "worker-1"
    worker._active_task_ids = set()
    worker._process_task = AsyncMock(return_value=TaskState.DONE)
    worker._channel = SimpleNamespace(return_task=AsyncMock())
    worker.heartbeat_interval = 15.0
    task.state = TaskState.OPEN
    task.result = "durably completed"

    await DurableSingleAgentWorker._process_single_task(worker, task)

    durable_task, durable_attempt, checkpoint = read_task_and_attempt(
        database,
        run.id,
        workforce.task_mapper.task_id(task.id),
        attempt.id,
    )
    assert durable_task.status is TaskStatus.SUCCEEDED
    assert durable_attempt.status is AttemptStatus.SUCCEEDED
    assert checkpoint.kind is CheckpointKind.WORKER_RESULT_RECORDED
    worker._channel.return_task.assert_awaited_once_with(task.id)


@pytest.mark.asyncio
async def test_cp3_fault_after_commit_does_not_return_or_reexecute(database):
    run = create_run(database)
    task = Task(content="work", id="crash-after-result")
    workforce, _ = seed_dispatched_task(database, run.id, task)
    fault = DurabilityFaultController(DurabilityFaultStage.AFTER_CP3)
    worker = object.__new__(DurableSingleAgentWorker)
    worker.run_id = run.id
    worker.config = database
    worker.task_mapper = workforce.task_mapper
    worker.checkpoint_service = workforce.checkpoint_service
    worker.context_builder = ContextHandoffBuilder()
    worker.fault_controller = fault
    worker.node_id = "worker-1"
    worker._active_task_ids = set()
    worker._process_task = AsyncMock(return_value=TaskState.DONE)
    worker._channel = SimpleNamespace(return_task=AsyncMock())
    worker.heartbeat_interval = 15.0
    task.result = "saved"

    with pytest.raises(InjectedDurabilityFault):
        await DurableSingleAgentWorker._process_single_task(worker, task)
    worker._channel.return_task.assert_not_awaited()

    duplicate = Task(content="work", id=task.id)
    await DurableSingleAgentWorker._process_single_task(worker, duplicate)
    worker._process_task.assert_awaited_once()
    worker._channel.return_task.assert_awaited_once_with(task.id)
    assert duplicate.result == "saved"


@pytest.mark.asyncio
async def test_cp4_records_authorized_recovery_before_retry(database):
    run = create_run(database)
    mapper = TaskMapper(database, run.id)
    failed = DurableTask(
        id=mapper.task_id("failed-task"),
        run_id=run.id,
        content="retry this",
        original_content="retry this",
        status=TaskStatus.FAILED,
        failure_count=1,
        additional_info_json={"_owl_camel_task_id": "failed-task"},
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(failed)
    workforce = workforce_shell(
        database,
        run.id,
        fault_controller=DurabilityFaultController(
            DurabilityFaultStage.AFTER_CP4
        ),
    )
    decision = SimpleNamespace(
        recovery_strategy=RecoveryStrategy.RETRY,
        modified_task_content=None,
    )
    task = Task(content="retry this", id="failed-task", failure_count=1)

    with pytest.raises(InjectedDurabilityFault):
        await DurableWorkforce._apply_recovery_strategy(
            workforce, task, decision, "worker-1"
        )

    assert mapper.get_task("failed-task").status is TaskStatus.READY
    assert workforce.checkpoint_service.latest_valid(run.id).kind is (
        CheckpointKind.RECOVERY_APPLIED
    )


def test_cp5_commits_composition_once(database):
    run = create_run(database)
    mapper = TaskMapper(database, run.id)
    task = DurableTask(
        id=mapper.task_id("root"),
        run_id=run.id,
        content="compose",
        original_content="compose",
        status=TaskStatus.RUNNING,
        additional_info_json={"_owl_camel_task_id": "root"},
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(task)
    workforce = workforce_shell(database, run.id)
    camel_task = Task(
        content=task.content,
        id="root",
        state=TaskState.DONE,
        result="final result",
    )

    DurableWorkforce._record_composition(workforce, camel_task)
    first_version = RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id).version, write=False
    )
    DurableWorkforce._record_composition(workforce, camel_task)

    saved = mapper_task = workforce.task_mapper.get_task("root")
    assert mapper_task.status is TaskStatus.SUCCEEDED
    assert saved.result_hash is not None
    assert workforce.checkpoint_service.latest_valid(run.id).kind is (
        CheckpointKind.COMPOSITION_COMMITTED
    )
    assert RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id).version, write=False
    ) == first_version
    assert RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id).status, write=False
    ) is RunStatus.SUCCEEDED


def test_callback_batch_is_acknowledged_only_after_atomic_persistence(database):
    run = create_run(database)
    mapper = TaskMapper(database, run.id)
    task = Task(content="event target", id="event-task")
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(mapper.to_durable(task))
    workforce = workforce_shell(database, run.id)
    attempt = workforce._create_attempt(
        mapper.task_id(task.id),
        "worker-1",
        ContextHandoffBuilder().build(task),
    )
    workforce._commit_before_dispatch(
        mapper.task_id(task.id),
        attempt,
        "worker-1",
        ContextHandoffBuilder().build(task),
    )
    callback = PersistenceCallback(run.id)
    callback.log_task_created(
        TaskCreatedEvent(
            task_id=task.id,
            description=task.content,
            metadata={"attempt_id": attempt.id},
        )
    )
    fact = callback.buffer.peek()[0]
    fault = DurabilityFaultController(
        DurabilityFaultStage.BEFORE_CALLBACK_ACK
    )
    persister = CallbackFactPersister(
        database, mapper, callback.buffer, fault_controller=fault
    )

    with pytest.raises(InjectedDurabilityFault):
        persister.flush()
    assert callback.buffer.size() == 1
    assert persister.flush() == 1
    assert callback.buffer.size() == 0
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert len(uow.events.list_after(run.id)) == 2
        assert uow.events.get(fact.fact_id).attempt_id == attempt.id


def test_recovery_marks_expired_dispatch_unknown_and_requires_approval(database):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    task = Task(content="uncertain task", id="uncertain")
    workforce, attempt = seed_dispatched_task(database, run.id, task)

    plan = RecoveryService(database).recover(
        run.id,
        owner_id="new-owner",
        now=now,
    )

    task_row, attempt_row, checkpoint = read_task_and_attempt(
        database,
        run.id,
        workforce.task_mapper.task_id(task.id),
        attempt.id,
    )
    assert task_row.status is TaskStatus.UNKNOWN
    assert attempt_row.status is AttemptStatus.UNKNOWN
    assert checkpoint.kind is CheckpointKind.RECOVERY_APPLIED
    assert len(plan.unknown_attempts) == 1
    assert len(plan.pending_approvals) == 1
    assert plan.run.status is RunStatus.WAITING_APPROVAL


def test_recovery_marks_running_task_without_attempt_unknown(database):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        status=RunStatus.RUNNING,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    mapper = TaskMapper(database, run.id)
    task = DurableTask(
        id=mapper.task_id("orphaned-running"),
        run_id=run.id,
        content="coordinator task",
        original_content="coordinator task",
        status=TaskStatus.RUNNING,
        additional_info_json={"_owl_camel_task_id": "orphaned-running"},
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(task)

    plan = RecoveryService(database).recover(
        run.id,
        owner_id="new-owner",
        now=now,
    )

    assert len(plan.unknown_tasks) == 1
    assert plan.unknown_tasks[0].status is TaskStatus.UNKNOWN
    assert plan.run.status is RunStatus.WAITING_APPROVAL
    assert len(plan.pending_approvals) == 1


def test_approval_decision_is_atomic_idempotent_and_resumes_unstarted_attempt(
    database,
):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    task = Task(content="not yet started", id="approved-resume")
    workforce, attempt = seed_dispatched_task(database, run.id, task)
    recovery = RecoveryService(database)
    pending = recovery.recover(
        run.id,
        owner_id="recovery-owner",
        now=now,
    )
    assert len(pending.pending_approvals) == 1
    approval = pending.pending_approvals[0]
    service = ApprovalService(database, recovery_service=recovery)
    command_id = uid()

    decided = service.resolve(
        approval.id,
        approved=True,
        resolved_by="operator-1",
        decision_note="channel delivery was not acknowledged",
        expected_run_version=pending.run.version,
        command_id=command_id,
    )
    duplicate = service.resolve(
        approval.id,
        approved=True,
        resolved_by="operator-1",
        decision_note="channel delivery was not acknowledged",
        expected_run_version=pending.run.version,
        command_id=command_id,
    )
    with pytest.raises(ApprovalDecisionError, match="another command"):
        service.resolve(
            approval.id,
            approved=True,
            resolved_by="operator-1",
            decision_note="channel delivery was not acknowledged",
            expected_run_version=pending.run.version,
            command_id=uid(),
        )
    assert decided.status.value == "APPROVED"
    assert decided.resolved_by == "operator-1"
    assert decided.decision_note == "channel delivery was not acknowledged"
    assert decided.resolved_at is not None
    assert duplicate.id == decided.id
    with RepositoryUnitOfWork(database, write=False) as uow:
        receipt = uow.connection.execute(
            "SELECT command_id FROM command_receipts WHERE command_id=?",
            (command_id,),
        ).fetchone()
    assert receipt["command_id"] == command_id

    resumed = service.resume(
        run.id,
        owner_id="recovery-owner",
        now=now,
    )
    durable_task = workforce.task_mapper.get_task(task.id)
    with RepositoryUnitOfWork(database, write=False) as uow:
        saved_attempt = uow.attempts.get(attempt.id)
        decision_events = [
            event
            for event in uow.events.list_after(run.id)
            if event.event_type == "APPROVAL_APPROVED"
        ]
    assert durable_task.status is TaskStatus.READY
    assert saved_attempt.status is AttemptStatus.UNKNOWN
    assert len(resumed.ready_tasks) == 1
    assert len(decision_events) == 1


def test_rejected_approval_cancels_run_and_wrong_version_is_rejected(database):
    run = create_run(database, status=RunStatus.WAITING_APPROVAL)
    approval = Approval(
        run_id=run.id,
        status="PENDING",
        reason="unknown task outcome",
        requested_by="recovery",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.approvals.request(approval)
    service = ApprovalService(database)

    with pytest.raises(OptimisticLockError, match="expected version"):
        service.resolve(
            approval.id,
            approved=False,
            resolved_by="operator-2",
            decision_note="",
            expected_run_version=run.version + 1,
            command_id=uid(),
        )
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.approvals.get(approval.id).status.value == "PENDING"
        assert uow.runs.get(run.id).status is RunStatus.WAITING_APPROVAL

    rejected = service.resolve(
        approval.id,
        approved=False,
        resolved_by="operator-2",
        decision_note="do not resume",
        expected_run_version=run.version,
        command_id=uid(),
    )
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert rejected.status.value == "REJECTED"
        assert uow.runs.get(run.id).status is RunStatus.CANCELLED
        assert any(
            event.event_type == "APPROVAL_REJECTED"
            for event in uow.events.list_after(run.id)
        )


def test_approval_decision_commit_failure_rolls_back(database):
    run = create_run(database, status=RunStatus.WAITING_APPROVAL)
    approval = Approval(
        run_id=run.id,
        status="PENDING",
        reason="commit rollback",
        requested_by="recovery",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.approvals.request(approval)
    checkpoints = CheckpointService(
        database,
        committer=AtomicStateCommitter(
            database, fault_stage="after_projection"
        ),
    )
    service = ApprovalService(database, checkpoint_service=checkpoints)

    with pytest.raises(InjectedCommitFailure):
        service.resolve(
            approval.id,
            approved=True,
            resolved_by="operator",
            decision_note=None,
            expected_run_version=run.version,
            command_id=uid(),
        )

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.approvals.get(approval.id).status.value == "PENDING"
        assert uow.runs.get(run.id).status is RunStatus.WAITING_APPROVAL
        assert uow.events.list_after(run.id) == []
        assert uow.connection.execute(
            "SELECT count(*) FROM command_receipts WHERE run_id=?",
            (run.id,),
        ).fetchone()[0] == 0


def test_concurrent_approval_decisions_have_one_winner(database):
    run = create_run(database, status=RunStatus.WAITING_APPROVAL)
    approval = Approval(
        run_id=run.id,
        status="PENDING",
        reason="concurrent decision",
        requested_by="recovery",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.approvals.request(approval)
    service = ApprovalService(database)

    def decide(approved):
        try:
            return service.resolve(
                approval.id,
                approved=approved,
                resolved_by=f"operator-{approved}",
                decision_note=None,
                expected_run_version=run.version,
                command_id=uid(),
            )
        except (ApprovalDecisionError, OptimisticLockError) as exc:
            return exc

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(decide, (True, False)))

    assert sum(not isinstance(item, Exception) for item in outcomes) == 1
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.approvals.get(approval.id).status.value in {
            "APPROVED",
            "REJECTED",
        }
        assert len(
            [
                event
                for event in uow.events.list_after(run.id)
                if event.event_type.startswith("APPROVAL_")
            ]
        ) == 1


def test_approved_unknown_tool_is_reconciled_again_before_resume(database):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    task = DurableTask(
        run_id=run.id,
        content="external operation",
        original_content="external operation",
        status=TaskStatus.RUNNING,
        additional_info_json={"_owl_camel_task_id": "external-operation"},
    )
    attempt = TaskAttempt(
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=uid(),
        status=AttemptStatus.RUNNING,
        started_at=now - timedelta(minutes=1),
    )
    execution = ToolExecution(
        run_id=run.id,
        task_id=task.id,
        attempt_id=attempt.id,
        tool_name="external-write",
        tool_version="1",
        policy=ToolPolicy.SIDE_EFFECT,
        idempotency_key="external-key",
        args_json={"value": "test"},
        args_hash="a" * 64,
        status=ToolExecutionStatus.RUNNING,
        planned_at=now - timedelta(minutes=2),
        started_at=now - timedelta(seconds=30),
        updated_at=now - timedelta(seconds=30),
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.tasks.create(task)
        uow.attempts.create(attempt)
        uow.tools.plan(execution)
    calls = []

    class UncertainReconciler:
        def reconcile(self, current):
            calls.append(current.id)
            return ReconciliationResult(
                ReconciliationDetermination.UNKNOWN,
                details="external state remains ambiguous",
            )

    ledger = ToolExecutionLedger(database)
    service = RecoveryService(
        database,
        tool_ledger=ledger,
        tool_reconcilers={"external-write": UncertainReconciler()},
    )
    initial = service.recover(
        run.id,
        owner_id="recovery-owner",
        now=now,
    )
    tool_approval = next(
        item
        for item in initial.pending_approvals
        if item.tool_execution_id == execution.id
    )
    task_approval = next(
        item
        for item in initial.pending_approvals
        if item.task_id == task.id
    )
    decisions = ApprovalService(database, recovery_service=service)
    current_version = initial.run.version
    for approval in (tool_approval, task_approval):
        resolved = decisions.resolve(
            approval.id,
            approved=True,
            resolved_by="operator-3",
            decision_note="reconcile before any retry",
            expected_run_version=current_version,
            command_id=uid(),
        )
        current_version = RepositoryUnitOfWork.execute(
            database,
            lambda uow: uow.runs.get(run.id).version,
            write=False,
        )
        assert resolved.status.value == "APPROVED"

    resumed = decisions.resume(
        run.id,
        owner_id="recovery-owner",
        now=now,
    )
    current = ledger.get_by_id(execution.id)
    assert len(calls) >= 2
    assert current.status is ToolExecutionStatus.UNKNOWN
    assert resumed.run.status is RunStatus.WAITING_APPROVAL
    assert len(resumed.pending_approvals) == 1
    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.attempts.get(attempt.id).status is AttemptStatus.UNKNOWN
        assert uow.tasks.get(run.id, task.id).status is TaskStatus.UNKNOWN
        assert len(uow.approvals.list_pending(run.id)) == 1


def test_recovery_defers_when_worker_heartbeat_is_fresh(database):
    now = datetime.now(timezone.utc)
    run = create_run(
        database,
        owner_id="old-owner",
        lease_expires_at=now - timedelta(seconds=1),
    )
    task = Task(content="active", id="fresh-heartbeat")
    workforce, attempt = seed_dispatched_task(database, run.id, task)
    worker = object.__new__(DurableSingleAgentWorker)
    worker.run_id = run.id
    worker.config = database
    worker.task_mapper = workforce.task_mapper
    worker.checkpoint_service = workforce.checkpoint_service
    worker.context_builder = ContextHandoffBuilder()
    worker.fault_controller = DurabilityFaultController()
    worker.node_id = "worker-1"
    worker._mark_running(task.id, attempt.id)
    worker._touch_attempt(attempt.id)

    service = RecoveryService(
        database,
        heartbeat_timeout=timedelta(minutes=1),
    )
    with pytest.raises(ActiveAttemptError, match="heartbeat"):
        service.recover(run.id, owner_id="new-owner", now=now)

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.runs.get(run.id).owner_id == "old-owner"
        assert uow.attempts.get(attempt.id).status is AttemptStatus.RUNNING


def test_run_lease_claim_renew_and_release(database):
    run = create_run(database)
    workforce = workforce_shell(database, run.id)
    workforce.owner_id = "durable-owner"
    workforce.lease_duration = timedelta(seconds=30)

    workforce._claim_run_lease()
    claimed = RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id), write=False
    )
    assert claimed.owner_id == "durable-owner"
    assert claimed.lease_expires_at is not None
    assert claimed.lease_expires_at > datetime.now(timezone.utc)

    workforce._renew_run_lease()
    workforce._release_run_lease()
    released = RepositoryUnitOfWork.execute(
        database, lambda uow: uow.runs.get(run.id), write=False
    )
    assert released.owner_id == "durable-owner"
    assert released.lease_expires_at < datetime.now(timezone.utc)


def test_workforce_cannot_claim_another_live_run_lease(database):
    run = create_run(
        database,
        owner_id="existing-owner",
        lease_expires_at=datetime.now(timezone.utc) + timedelta(minutes=1),
    )
    workforce = workforce_shell(database, run.id)
    workforce.owner_id = "new-owner"

    with pytest.raises(RunLeaseError, match="owned"):
        workforce._claim_run_lease()


@pytest.mark.asyncio
async def test_interactive_execution_fails_before_lease_or_persistence(database):
    run = create_run(database)
    workforce = workforce_shell(database, run.id)
    workforce._running = False
    task = Task(content="interactive", id="interactive-task")

    with pytest.raises(UnsupportedInteractiveExecution, match="snapshot"):
        await workforce.process_task_async(task, interactive=True)
    with pytest.raises(UnsupportedInteractiveExecution, match="snapshot"):
        await DurableWorkforce._process_task_with_snapshot(workforce, task)
    with pytest.raises(UnsupportedInteractiveExecution, match="snapshot"):
        await Workforce.process_task_async(
            workforce, task, interactive=True
        )
    with pytest.raises(UnsupportedInteractiveExecution, match="snapshot"):
        await DurableWorkforce._run_with_lease_heartbeat(
            workforce, None, task, interactive=True
        )

    with RepositoryUnitOfWork(database, write=False) as uow:
        assert uow.tasks.list_by_run(run.id) == []
        assert uow.checkpoints.get_latest_valid(run.id) is None
        assert uow.runs.get(run.id).version == 0


@pytest.mark.asyncio
async def test_noninteractive_execution_uses_durable_path(database):
    run = create_run(database)
    workforce = workforce_shell(database, run.id)
    workforce._running = False
    task = Task(content="normal execution", id="normal-task")
    durable = DurableTask(
        id=workforce.task_mapper.task_id(task.id),
        run_id=run.id,
        content=task.content,
        original_content=task.content,
        status=TaskStatus.READY,
        additional_info_json={"_owl_camel_task_id": task.id},
    )
    graph = SimpleNamespace(tasks_by_id={durable.id: durable})
    workforce._ensure_root_task = Mock(return_value=graph)
    workforce.task_mapper.get_task = Mock(return_value=durable)
    workforce._start_root_task = Mock()
    workforce._claim_run_lease = Mock()

    async def idle_heartbeat():
        await asyncio.Event().wait()

    workforce._run_lease_heartbeat = idle_heartbeat
    workforce._run_with_lease_heartbeat = AsyncMock(return_value=task)
    workforce._record_composition = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)
    workforce._release_run_lease = Mock()

    result = await workforce.process_task_async(task, interactive=False)

    assert result is task
    workforce._run_with_lease_heartbeat.assert_awaited_once()
    workforce._start_root_task.assert_called_once_with(durable, graph)
    workforce._claim_run_lease.assert_called_once()


def test_workforce_requires_persisted_worker_membership(database):
    run = create_run(database)
    worker = object.__new__(DurableSingleAgentWorker)
    worker.run_id = run.id
    worker.config = database
    worker.node_id = "registered-runtime-worker"
    workforce = workforce_shell(database, run.id)
    workforce._children = [worker]

    spec = WorkerSpec(
        name="registered",
        agent_type="single-agent",
        description="registered worker",
        runtime_factory_key="test-worker",
    )
    membership = RunWorker(
        run_id=run.id,
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        runtime_worker_id=worker.node_id,
        status="ACTIVE",
        joined_reason="test setup",
    )
    with RepositoryUnitOfWork(database) as uow:
        uow.workers.register(spec)
        uow.workers.add_to_run(membership)

    DurableWorkforce._validate_durable_children(workforce)

    workforce._children[0].node_id = "unregistered-runtime-worker"
    with pytest.raises(UnsupportedDurableWorker, match="registered"):
        DurableWorkforce._validate_durable_children(workforce)


def test_registered_worker_is_accepted_during_workforce_initialization(
    database, monkeypatch
):
    run = create_run(database)
    worker = object.__new__(DurableSingleAgentWorker)
    worker.run_id = run.id
    worker.config = database
    worker.node_id = "initial-worker"
    register_worker(database, run.id, worker.node_id)

    def base_init(self, description, children=None, **kwargs):
        self._children = children or []
        self._callbacks = kwargs.get("callbacks") or []

    monkeypatch.setattr(Workforce, "__init__", base_init)
    workforce = DurableWorkforce(
        description="registered workers only",
        children=[worker],
        run_id=run.id,
        config=database,
    )

    assert workforce._children == [worker]
    assert workforce.run_id == run.id
    workforce._callbacks[0].log_task_started(
        TaskStartedEvent(task_id="task", worker_id=worker.node_id)
    )
    assert workforce.fact_buffer.size() == 0


@pytest.mark.asyncio
async def test_all_public_worker_add_apis_are_disabled(database):
    run = create_run(database)
    workforce = workforce_shell(database, run.id)
    workforce._children = []

    with pytest.raises(UnsupportedDurableWorker, match="registered"):
        DurableWorkforce.add_single_agent_worker(
            workforce, "worker", Mock()
        )
    with pytest.raises(UnsupportedDurableWorker, match="role-playing"):
        DurableWorkforce.add_role_playing_worker(
            workforce, "role", "assistant", "user"
        )
    with pytest.raises(UnsupportedDurableWorker, match="nested"):
        DurableWorkforce.add_workforce(workforce, Mock(spec=Workforce))
    with pytest.raises(UnsupportedDurableWorker, match="dynamic worker"):
        await DurableWorkforce._create_worker_node_for_task(
            workforce, Task(content="add worker", id="add-worker")
        )

    assert workforce._children == []


def test_durable_workforce_overrides_preserve_camel_method_shapes():
    pairs = (
        (DurableWorkforce._decompose_task, Workforce._decompose_task),
        (
            DurableWorkforce._update_dependencies_for_decomposition,
            Workforce._update_dependencies_for_decomposition,
        ),
        (DurableWorkforce._post_task, Workforce._post_task),
        (
            DurableWorkforce.add_single_agent_worker,
            Workforce.add_single_agent_worker,
        ),
        (
            DurableWorkforce.add_role_playing_worker,
            Workforce.add_role_playing_worker,
        ),
        (DurableWorkforce.add_workforce, Workforce.add_workforce),
        (
            DurableWorkforce._handle_completed_task,
            Workforce._handle_completed_task,
        ),
        (
            DurableWorkforce._apply_recovery_strategy,
            Workforce._apply_recovery_strategy,
        ),
        (
            DurableSingleAgentWorker._process_single_task,
            SingleAgentWorker._process_single_task,
        ),
        (
            DurableWorkforce.process_task_async,
            Workforce.process_task_async,
        ),
    )
    for implementation, contract in pairs:
        implementation_parameters = inspect.signature(
            implementation
        ).parameters.values()
        contract_parameters = inspect.signature(contract).parameters.values()
        assert [
            (parameter.name, parameter.kind, parameter.default)
            for parameter in implementation_parameters
        ] == [
            (parameter.name, parameter.kind, parameter.default)
            for parameter in contract_parameters
        ]
        assert inspect.iscoroutinefunction(implementation) is inspect.iscoroutinefunction(
            contract
        )
