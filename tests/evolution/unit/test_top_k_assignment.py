"""T9 enforced Top-K worker assignment tests."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4, uuid5

import pytest

from camel.societies.workforce.utils import TaskAssignment, TaskAssignResult
from camel.tasks import Task

from owl.evolution.adaptive import AdaptiveWorkforceService, ResourceConstraints
from owl.evolution.assignment import (
    AssignmentGuard,
    AssignmentGuardError,
    AtomicAssignmentDispatcher,
    AuthorizationStatus,
    CandidateAuthorizationService,
    CandidateSelector,
    CandidateSetStatus,
    ExclusionReason,
)
from owl.evolution.domain.enums import (
    AttemptStatus,
    RegistryWorkerStatus,
    RunStatus,
    TaskStatus,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    DurableTask,
    Run,
    RunWorker,
    TaskAttempt,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.camel_adapter.orchestration import (
    CheckpointService,
    ContextHandoffBuilder,
    DurabilityFaultController,
    DurableSingleAgentWorker,
    DurableWorkforce,
    TaskMapper,
)
from owl.evolution.camel_adapter.orchestration.workforce import _GuardedTaskChannel
from owl.evolution.metrics import MetricsSnapshotStore, default_scoring_policy
from owl.evolution.persistence import (
    AtomicStateCommitter,
    CommandConflictError,
    InjectedCommitFailure,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
    open_connection,
)
from owl.evolution.persistence.connection import MIGRATIONS_DIR
from owl.evolution.registry import WorkerRegistry


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def assignment_database(tmp_path: Path) -> SQLiteConfig:
    config = SQLiteConfig(tmp_path / "assignment.sqlite3")
    assert migrate(config) == 5
    return config


def test_schema_four_upgrades_to_assignment_schema(tmp_path: Path):
    config = SQLiteConfig(tmp_path / "schema-four.sqlite3")
    connection = open_connection(config)
    try:
        connection.execute(
            "CREATE TABLE schema_migrations "
            "(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
        )
        for version in range(1, 5):
            migration = next(MIGRATIONS_DIR.glob(f"{version:03d}_*.sql"))
            connection.executescript(migration.read_text(encoding="utf-8"))
            connection.execute(
                "INSERT INTO schema_migrations(version,applied_at) VALUES (?,?)",
                (version, "2026-11-30T00:00:00+00:00"),
            )
    finally:
        connection.close()

    assert migrate(config) == 5
    upgraded = open_connection(config)
    try:
        tables = {
            row[0]
            for row in upgraded.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "candidate_sets",
            "assignment_candidates",
            "candidate_authorizations",
            "assignment_records",
        } <= tables
        assert upgraded.execute(
            "SELECT COUNT(*) FROM schema_migrations"
        ).fetchone()[0] == 5
    finally:
        upgraded.close()


def seed_task(config: SQLiteConfig, *, content: str = "Implement Python"):
    run = Run(
        id=uid(),
        goal="enforced assignment",
        scenario="test",
        status=RunStatus.RUNNING,
        runtime_version="test/1",
    )
    task = DurableTask(
        id=uid(),
        run_id=run.id,
        task_type="python",
        content=content,
        original_content=content,
        status=TaskStatus.READY,
    )
    RepositoryUnitOfWork.execute(
        config,
        lambda uow: (uow.runs.create(run), uow.tasks.create(task)),
    )
    return run, task


def add_worker(
    config: SQLiteConfig,
    run: Run,
    *,
    proficiency: float = 1.0,
    capabilities: dict[str, float] | None = None,
    prior: float = 0.75,
    permissions: dict | None = None,
    max_concurrency: int = 1,
):
    worker_id = uid()
    runtime_worker_id = f"runtime-{worker_id[:8]}"
    spec = WorkerSpec(
        id=worker_id,
        name=f"worker-{worker_id[:8]}",
        agent_type="implementation",
        description="Python worker",
        capabilities=capabilities or {"python": proficiency},
        supported_task_types=["python"],
        cost={"fixed_task_cost": 0.1, "expected_duration_seconds": 30},
        concurrency={"max_concurrency": max_concurrency},
        permissions=permissions or {},
        runtime_factory_key="tests.t9_worker",
        cold_start_prior={"success": prior},
    )
    WorkerRegistry(config).register(
        spec, command_id=uid(), config_source="test"
    )
    run_worker = RunWorker(
        id=str(
            uuid5(UUID(run.id), f"camel-worker:v1:{runtime_worker_id}")
        ),
        run_id=run.id,
        worker_spec_id=worker_id,
        worker_spec_version=1,
        runtime_worker_id=runtime_worker_id,
        status=WorkerStatus.ACTIVE,
        joined_reason="test",
    )
    RepositoryUnitOfWork.execute(
        config, lambda uow: uow.workers.add_to_run(run_worker)
    )
    return spec, run_worker


def make_plan(config, run, task, *, constraints=None):
    return AdaptiveWorkforceService(config).plan(
        run.id,
        task.id,
        command_id=uid(),
        constraints=constraints or ResourceConstraints(),
    ).plan


def select_and_authorize(config, plan, *, k=3):
    selection = CandidateSelector(config).select(
        plan.id, command_id=uid(), k=k
    )
    candidate_id = selection.candidate_set.top_candidate_ids[0]
    authorization = CandidateAuthorizationService(config).issue(
        candidate_id, command_id=uid()
    )
    candidate = next(
        item for item in selection.candidates if item.candidate_id == candidate_id
    )
    return selection, candidate, authorization


def test_hard_filters_record_every_exclusion_reason(assignment_database):
    run, task = seed_task(assignment_database)
    eligible_spec, _ = add_worker(
        assignment_database, run, prior=0.9, permissions={"production": True}
    )
    weak_spec, _ = add_worker(
        assignment_database, run, proficiency=0.1,
        permissions={"production": True}
    )
    denied_spec, _ = add_worker(assignment_database, run)
    inactive_spec, _ = add_worker(
        assignment_database, run, permissions={"production": True}
    )
    registry = WorkerRegistry(assignment_database)
    inactive = registry.get(inactive_spec.id)
    registry.set_status(
        inactive_spec.id,
        RegistryWorkerStatus.INACTIVE,
        command_id=uid(),
        expected_version=inactive.version,
        reason="test",
    )
    plan = make_plan(
        assignment_database,
        run,
        task,
        constraints=ResourceConstraints(required_permissions={"production": True}),
    )

    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid(), k=5
    )
    by_worker = {item.worker_id: item for item in selection.candidates}

    assert selection.candidate_set.status is CandidateSetStatus.READY
    assert by_worker[eligible_spec.id].exclusion_reasons == ()
    assert ExclusionReason.CAPABILITY_MISMATCH in by_worker[weak_spec.id].exclusion_reasons
    assert ExclusionReason.PERMISSION_DENIED in by_worker[denied_spec.id].exclusion_reasons
    assert ExclusionReason.WORKER_INACTIVE in by_worker[inactive_spec.id].exclusion_reasons


def test_top_k_reuses_t6_scores_and_is_deterministic(assignment_database):
    run, task = seed_task(assignment_database)
    workers = [add_worker(assignment_database, run) for _ in range(3)]
    policy = default_scoring_policy()
    for score, (spec, _) in zip((70.0, 95.0, 85.0), workers):
        MetricsSnapshotStore(assignment_database).commit(
            policy,
            WorkerMetricsSnapshot(
                worker_spec_id=spec.id,
                worker_spec_version=1,
                task_category="python",
                raw_metrics={"attempts": 20},
                normalized_metrics={"success": score / 100},
                capability_score=score,
                evaluation_status="EVALUATED",
                confidence=1.0,
                sample_count=20,
                scoring_policy_id=policy.policy_id,
                scoring_policy_version=policy.version,
                metrics_spec_version=1,
                metrics_watermark=0,
            ),
        )
    plan = make_plan(assignment_database, run, task)
    selector = CandidateSelector(assignment_database)
    command_id = uid()

    first = selector.select(plan.id, command_id=command_id, k=2)
    replay = selector.select(plan.id, command_id=command_id, k=2)
    ranked = sorted(
        (item for item in first.candidates if item.rank is not None),
        key=lambda item: item.rank,
    )

    assert [item.ranking_score for item in ranked] == [95.0, 85.0, 70.0]
    assert len(first.candidate_set.top_candidate_ids) == 2
    assert replay.candidate_set.candidate_set_id == first.candidate_set.candidate_set_id
    assert replay.already_applied
    assert all(item.score_explanation["source"] == "T6_CAPABILITY_SCORE" for item in ranked)


def test_no_data_uses_cold_start_prior_not_zero(assignment_database):
    run, task = seed_task(assignment_database)
    add_worker(assignment_database, run, prior=0.82)
    plan = make_plan(assignment_database, run, task)

    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid(), k=3
    )
    candidate = next(item for item in selection.candidates if item.eligibility)

    assert candidate.historical_score == 82.0
    assert candidate.sample_count == 0
    assert candidate.score_explanation["source"] == "COLD_START_PRIOR"


def test_k_larger_than_population_returns_actual_candidates(assignment_database):
    run, task = seed_task(assignment_database)
    add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)

    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid(), k=10
    )

    assert selection.candidate_set.status is CandidateSetStatus.READY
    assert len(selection.candidate_set.top_candidate_ids) == 1


def test_collective_plan_can_have_no_individually_eligible_candidate(
    assignment_database,
):
    run, task = seed_task(
        assignment_database, content="Implement Python backend"
    )
    add_worker(
        assignment_database, run, capabilities={"python": 1.0}
    )
    add_worker(
        assignment_database, run, capabilities={"backend": 1.0}
    )
    plan = make_plan(assignment_database, run, task)

    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid(), k=3
    )

    assert selection.candidate_set.status is CandidateSetStatus.NO_ELIGIBLE_CANDIDATES
    assert not selection.candidate_set.top_candidate_ids
    assert all(
        ExclusionReason.CAPABILITY_MISMATCH in item.exclusion_reasons
        for item in selection.candidates
    )


def test_equal_scores_use_stable_worker_id_tie_break(assignment_database):
    run, task = seed_task(assignment_database)
    workers = [add_worker(assignment_database, run, prior=0.75) for _ in range(3)]
    plan = make_plan(assignment_database, run, task)

    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid(), k=3
    )
    ranked = sorted(
        (item for item in selection.candidates if item.rank is not None),
        key=lambda item: item.rank,
    )

    assert [item.worker_id for item in ranked] == sorted(
        item[0].id for item in workers
    )


def test_authorization_is_task_plan_and_worker_scoped(assignment_database):
    run, task = seed_task(assignment_database)
    add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)
    _, candidate, authorization = select_and_authorize(assignment_database, plan)
    guard = AssignmentGuard(assignment_database)

    guard.validate_assignment(
        task_id=task.id,
        run_id=run.id,
        worker_id=candidate.worker_id,
        runtime_worker_id=candidate.runtime_worker_id,
        candidate_id=candidate.candidate_id,
        authorization_id=authorization.authorization_id,
    )
    with pytest.raises(AssignmentGuardError, match="task"):
        guard.validate_assignment(
            task_id=uid(),
            run_id=run.id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
        )
    with pytest.raises(AssignmentGuardError, match="worker ID mismatch"):
        guard.validate_assignment(
            task_id=task.id,
            run_id=run.id,
            worker_id=uid(),
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
        )


def test_authorization_revoke_expiry_and_idempotency(assignment_database):
    run, task = seed_task(assignment_database)
    add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)
    selection = CandidateSelector(assignment_database).select(
        plan.id, command_id=uid()
    )
    candidate_id = selection.candidate_set.top_candidate_ids[0]
    service = CandidateAuthorizationService(assignment_database)
    command_id = uid()
    first = service.issue(candidate_id, command_id=command_id)
    replay = service.issue(candidate_id, command_id=command_id)
    assert replay.authorization_id == first.authorization_id

    revoked = service.revoke(first.authorization_id)
    assert revoked.status is AuthorizationStatus.REVOKED
    candidate = CandidateSelector(assignment_database).get_candidate(candidate_id)
    with pytest.raises(AssignmentGuardError, match="REVOKED"):
        AssignmentGuard(assignment_database).validate_assignment(
            task_id=task.id,
            run_id=run.id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate_id,
            authorization_id=first.authorization_id,
        )

    fresh = service.issue(candidate_id, command_id=uid())
    now = datetime.now(timezone.utc)
    expired = fresh.model_copy(
        update={
            "created_at": now - timedelta(seconds=10),
            "expires_at": now - timedelta(seconds=1),
        }
    )
    RepositoryUnitOfWork.execute(
        assignment_database,
        lambda uow: uow.assignment.update_authorization(
            expired, AuthorizationStatus.ISSUED.value
        ),
    )
    with pytest.raises(AssignmentGuardError, match="expired"):
        AssignmentGuard(assignment_database).validate_assignment(
            task_id=task.id,
            run_id=run.id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate_id,
            authorization_id=fresh.authorization_id,
        )


def test_guard_rejects_registry_and_capacity_changes(assignment_database):
    run, task = seed_task(assignment_database)
    spec, _ = add_worker(assignment_database, run, max_concurrency=2)
    plan = make_plan(assignment_database, run, task)
    _, candidate, authorization = select_and_authorize(assignment_database, plan)
    WorkerRegistry(assignment_database).reserve_capacity(
        spec.id, reservation_id=uid(), command_id=uid()
    )

    with pytest.raises(AssignmentGuardError, match="watermark|capacity"):
        AssignmentGuard(assignment_database).validate_assignment(
            task_id=task.id,
            run_id=run.id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
        )


def test_reselection_can_exclude_previous_worker_and_preserves_history(
    assignment_database,
):
    run, task = seed_task(assignment_database)
    workers = [add_worker(assignment_database, run) for _ in range(2)]
    plan = make_plan(assignment_database, run, task)
    selector = CandidateSelector(assignment_database)
    first = selector.select(plan.id, command_id=uid(), k=2)
    previous = next(
        item
        for item in first.candidates
        if item.candidate_id == first.candidate_set.top_candidate_ids[0]
    )

    second = selector.select(
        plan.id,
        command_id=uid(),
        k=2,
        exclude_worker_ids=(previous.worker_id,),
    )

    assert previous.worker_id not in {
        item.worker_id
        for item in second.candidates
        if item.candidate_id in second.candidate_set.top_candidate_ids
    }
    assert len(selector.history(run.id, task.id)) == 2
    assert len(workers) == 2


def test_atomic_assignment_consumes_auth_reserves_capacity_and_creates_attempt(
    assignment_database,
):
    run, task = seed_task(assignment_database)
    _, run_worker = add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)
    _, candidate, authorization = select_and_authorize(assignment_database, plan)
    attempt = TaskAttempt(
        id=uid(),
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=run_worker.id,
        input_json={"goal": task.content},
    )
    dispatcher = AtomicAssignmentDispatcher(assignment_database)
    command_id = uid()

    assignment = dispatcher.commit(
        candidate_id=candidate.candidate_id,
        authorization_id=authorization.authorization_id,
        runtime_worker_id=candidate.runtime_worker_id,
        attempt=attempt,
        context=attempt.input_json,
        command_id=command_id,
    )
    replay = dispatcher.commit(
        candidate_id=candidate.candidate_id,
        authorization_id=authorization.authorization_id,
        runtime_worker_id=candidate.runtime_worker_id,
        attempt=attempt,
        context=attempt.input_json,
        command_id=command_id,
    )

    stored_task, stored_attempt, stored_auth, reservation = RepositoryUnitOfWork.execute(
        assignment_database,
        lambda uow: (
            uow.tasks.get(run.id, task.id),
            uow.attempts.get(attempt.id),
            uow.assignment.get_authorization(authorization.authorization_id),
            uow.registry.get_reservation(attempt.id),
        ),
        write=False,
    )
    assert replay.assignment_id == assignment.assignment_id
    assert stored_task.status is TaskStatus.DISPATCH_READY
    assert stored_attempt.status is AttemptStatus.DISPATCH_READY
    assert stored_auth.status is AuthorizationStatus.CONSUMED
    assert stored_auth.consumed_attempt_id == attempt.id
    assert reservation.attempt_id == attempt.id
    assert dispatcher.history(run.id, task.id) == (assignment,)
    with pytest.raises(AssignmentGuardError, match="CONSUMED"):
        AssignmentGuard(assignment_database).validate_assignment(
            task_id=task.id,
            run_id=run.id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
        )


def test_assignment_fault_rolls_back_every_record(assignment_database):
    run, task = seed_task(assignment_database)
    _, run_worker = add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)
    _, candidate, authorization = select_and_authorize(assignment_database, plan)
    attempt = TaskAttempt(
        id=uid(), run_id=run.id, task_id=task.id, attempt_no=1,
        worker_id=run_worker.id
    )
    dispatcher = AtomicAssignmentDispatcher(assignment_database)
    dispatcher.committer = AtomicStateCommitter(
        assignment_database, fault_stage="after_assignment_attempt"
    )

    with pytest.raises(InjectedCommitFailure):
        dispatcher.commit(
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
            runtime_worker_id=candidate.runtime_worker_id,
            attempt=attempt,
            context={},
            command_id=uid(),
        )

    stored_attempt, stored_auth, reservation = RepositoryUnitOfWork.execute(
        assignment_database,
        lambda uow: (
            uow.attempts.get(attempt.id),
            uow.assignment.get_authorization(authorization.authorization_id),
            uow.registry.get_reservation(attempt.id),
        ),
        write=False,
    )
    assert stored_attempt is None
    assert stored_auth.status is AuthorizationStatus.ISSUED
    assert reservation is None
    assert dispatcher.history(run.id, task.id) == ()


def test_real_sqlite_concurrency_allows_only_one_last_capacity_winner(
    assignment_database,
):
    run = Run(
        id=uid(), goal="concurrency", scenario="test",
        status=RunStatus.RUNNING, runtime_version="test/1"
    )
    tasks = [
        DurableTask(
            id=uid(), run_id=run.id, task_type="python", content="Implement Python",
            original_content="Implement Python", status=TaskStatus.READY
        )
        for _ in range(2)
    ]
    RepositoryUnitOfWork.execute(
        assignment_database,
        lambda uow: (uow.runs.create(run), [uow.tasks.create(item) for item in tasks]),
    )
    _, run_worker = add_worker(assignment_database, run, max_concurrency=1)
    prepared = []
    for task in tasks:
        plan = make_plan(assignment_database, run, task)
        _, candidate, authorization = select_and_authorize(assignment_database, plan)
        prepared.append((task, candidate, authorization))

    def assign(item):
        task, candidate, authorization = item
        attempt = TaskAttempt(
            id=uid(), run_id=run.id, task_id=task.id, attempt_no=1,
            worker_id=run_worker.id
        )
        return AtomicAssignmentDispatcher(assignment_database).commit(
            candidate_id=candidate.candidate_id,
            authorization_id=authorization.authorization_id,
            runtime_worker_id=candidate.runtime_worker_id,
            attempt=attempt,
            context={},
            command_id=uid(),
        )

    successes = []
    failures = []
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(assign, item) for item in prepared]
        for future in futures:
            try:
                successes.append(future.result())
            except Exception as exc:
                failures.append(exc)

    assert len(successes) == 1
    assert len(failures) == 1
    assert isinstance(failures[0], AssignmentGuardError)
    assert "watermark" in str(failures[0]) or "capacity" in str(failures[0])


def test_assignment_command_payload_conflict_is_rejected(assignment_database):
    run, task = seed_task(assignment_database)
    add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, task)
    selector = CandidateSelector(assignment_database)
    command_id = uid()
    selector.select(plan.id, command_id=command_id, k=1)

    with pytest.raises(CommandConflictError):
        selector.select(plan.id, command_id=command_id, k=2)


def workforce_shell(config: SQLiteConfig, run: Run) -> DurableWorkforce:
    workforce = object.__new__(DurableWorkforce)
    workforce.config = config
    workforce.run_id = run.id
    workforce.task_mapper = TaskMapper(config, run.id)
    workforce.checkpoint_service = CheckpointService(config)
    workforce.context_builder = ContextHandoffBuilder()
    workforce.fault_controller = DurabilityFaultController()
    workforce._pending_assignments = {}
    workforce._adaptive_plan_overrides = {}
    workforce._assignment_exclusions = {}
    workforce._task_dependencies = {}
    workforce._completed_tasks = []
    workforce._pending_tasks = []
    workforce._callbacks = []
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._in_flight_tasks = 0
    workforce._increment_in_flight_tasks = Mock()
    workforce.flush_callback_facts = Mock(return_value=0)
    workforce.node_id = "workforce"
    workforce.coordinator_agent = SimpleNamespace(reset=Mock())
    return workforce


def seed_camel_task(config: SQLiteConfig, camel_id: str):
    run = Run(
        id=uid(), goal="CAMEL T9", scenario="test",
        status=RunStatus.RUNNING, runtime_version="test/1"
    )
    task = Task(content="Implement Python", id=camel_id, type="python")
    mapper = TaskMapper(config, run.id)
    durable = mapper.to_durable(task).model_copy(update={"status": TaskStatus.READY})
    RepositoryUnitOfWork.execute(
        config,
        lambda uow: (uow.runs.create(run), uow.tasks.create(durable)),
    )
    return run, task, durable


def durable_child(config, run, run_worker):
    child = object.__new__(DurableSingleAgentWorker)
    child.run_id = run.id
    child.config = config
    child.node_id = run_worker.runtime_worker_id
    child.description = f"worker {run_worker.runtime_worker_id}"
    child.worker = SimpleNamespace(tool_dict={})
    return child


@pytest.mark.asyncio
async def test_coordinator_cannot_bypass_task_scoped_top_k(assignment_database):
    run, task, durable_task = seed_camel_task(
        assignment_database, "camel-top-k-bypass"
    )
    workers = [
        add_worker(assignment_database, run, prior=prior)
        for prior in (0.95, 0.90, 0.85, 0.10)
    ]
    plan = make_plan(assignment_database, run, durable_task)
    workforce = workforce_shell(assignment_database, run)
    workforce._children = [
        durable_child(assignment_database, run, item[1]) for item in workers
    ]
    workforce.bind_adaptive_plan(task.id, plan.id)
    forbidden_runtime = workers[-1][1].runtime_worker_id
    workforce._call_coordinator_for_assignment = lambda tasks, invalid_ids=None: (
        TaskAssignResult(
            assignments=[
                TaskAssignment(
                    task_id=tasks[0].id,
                    assignee_id=forbidden_runtime,
                    dependencies=[],
                )
            ]
        )
    )

    with pytest.raises(AssignmentGuardError, match="fallback"):
        await workforce._find_assignee([task])
    assert task.id not in workforce._pending_assignments


@pytest.mark.asyncio
async def test_planned_dispatch_requires_guard_and_reaches_guarded_channel(
    assignment_database,
):
    run, task, durable_task = seed_camel_task(
        assignment_database, "camel-enforced-dispatch"
    )
    _, run_worker = add_worker(assignment_database, run)
    plan = make_plan(assignment_database, run, durable_task)
    workforce = workforce_shell(assignment_database, run)
    child = durable_child(assignment_database, run, run_worker)
    workforce._children = [child]
    workforce.bind_adaptive_plan(task.id, plan.id)
    base_channel = SimpleNamespace(post_task=AsyncMock())
    workforce._channel = _GuardedTaskChannel(
        base_channel, workforce._validate_channel_assignment
    )
    workforce._call_coordinator_for_assignment = lambda tasks, invalid_ids=None: (
        TaskAssignResult(
            assignments=[
                TaskAssignment(
                    task_id=tasks[0].id,
                    assignee_id=run_worker.runtime_worker_id,
                    dependencies=[],
                )
            ]
        )
    )

    with pytest.raises(AssignmentGuardError, match="lacks committed"):
        await workforce._channel.post_task(
            task, workforce.node_id, run_worker.runtime_worker_id
        )
    result = await workforce._find_assignee([task])
    await workforce._post_task(task, result.assignments[0].assignee_id)

    base_channel.post_task.assert_awaited_once()
    assignments = AtomicAssignmentDispatcher(assignment_database).history(
        run.id, durable_task.id
    )
    assert len(assignments) == 1
    assert assignments[0].runtime_worker_id == run_worker.runtime_worker_id
