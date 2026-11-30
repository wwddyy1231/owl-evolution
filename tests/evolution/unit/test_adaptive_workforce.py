"""T8 deterministic adaptive workforce planning tests."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest

from owl.evolution.adaptive import (
    AdaptiveWorkforceService,
    PlanStatus,
    RequirementStatus,
    ResourceConstraints,
    TaskComplexity,
)
from owl.evolution.camel_adapter.orchestration import (
    DurableWorkforce,
    StaleAdaptivePlanError,
)
from owl.evolution.domain.enums import AttemptStatus, RegistryWorkerStatus, RunStatus, TaskStatus
from owl.evolution.domain.models import (
    DurableTask,
    ExecutionEvent,
    Run,
    ScoringPolicyVersion,
    TaskAttempt,
    TaskDependency,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.metrics import MetricsSnapshotStore
from owl.evolution.persistence import (
    AtomicStateCommitter,
    CommandConflictError,
    InjectedCommitFailure,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
)
from owl.evolution.registry import WorkerRegistry


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def adaptive_database(tmp_path: Path) -> SQLiteConfig:
    config = SQLiteConfig(tmp_path / "adaptive.sqlite3")
    migrate(config)
    return config


def seed_task(
    config: SQLiteConfig,
    *,
    content: str = "Build a Python backend with a database and tests",
    task_type: str | None = "python",
    with_dependency: bool = False,
) -> tuple[Run, DurableTask]:
    run = Run(
        id=uid(), goal="adaptive planning", scenario="test",
        status=RunStatus.RUNNING, runtime_version="test/1"
    )
    task = DurableTask(
        id=uid(), run_id=run.id, task_type=task_type, content=content,
        original_content=content, status=TaskStatus.READY
    )
    tasks = [task]
    edges: list[TaskDependency] = []
    if with_dependency:
        dependency = DurableTask(
            id=uid(), run_id=run.id, task_type="research", content="research",
            original_content="research", status=TaskStatus.SUCCEEDED,
            result="done", result_hash="a" * 64, position=1
        )
        tasks.append(dependency)
        edges.append(
            TaskDependency(
                run_id=run.id, task_id=task.id,
                depends_on_task_id=dependency.id
            )
        )

    def persist(uow: RepositoryUnitOfWork) -> None:
        uow.runs.create(run)
        uow.tasks.upsert_graph(tasks, edges)

    RepositoryUnitOfWork.execute(config, persist)
    return run, task


def add_worker(
    config: SQLiteConfig,
    capabilities: dict[str, float],
    *,
    cost: float = 0.1,
    permissions: dict | None = None,
) -> str:
    worker_id = uid()
    spec = WorkerSpec(
        id=worker_id,
        name=f"worker-{worker_id[:8]}",
        agent_type="implementation",
        description="test worker",
        capabilities=capabilities,
        supported_task_types=["python"],
        cost={"fixed_task_cost": cost, "expected_duration_seconds": 300},
        concurrency={"max_concurrency": 1},
        permissions=permissions or {},
        runtime_factory_key="tests.adaptive_worker",
    )
    WorkerRegistry(config).register(
        spec, command_id=uid(), config_source="test"
    )
    return worker_id


def test_requirement_analyzer_distinguishes_levels_and_complexity(adaptive_database):
    run, task = seed_task(adaptive_database, with_dependency=True)
    add_worker(adaptive_database, {"python": 0.9, "backend": 0.8})
    add_worker(adaptive_database, {"database": 0.9, "testing": 0.8})

    result = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    )

    requirements = result.requirements
    levels = {item.tag: item.level.value for item in requirements.capabilities}
    assert requirements.status is RequirementStatus.READY
    assert levels["python"] == "REQUIRED"
    assert levels["backend"] == "REQUIRED"
    assert levels["database"] == "REQUIRED"
    assert levels["testing"] == "PREFERRED"
    assert requirements.complexity in {TaskComplexity.MEDIUM, TaskComplexity.HIGH}
    assert requirements.dependency_constraints
    assert requirements.confidence >= 0.5


def test_insufficient_information_requests_clarification(adaptive_database):
    run, task = seed_task(
        adaptive_database, content="Please handle this task", task_type=None
    )
    add_worker(adaptive_database, {"general": 0.8})

    result = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    )

    assert result.requirements.status is RequirementStatus.NEEDS_CLARIFICATION
    assert result.plan.status is PlanStatus.NEEDS_CLARIFICATION
    assert result.plan.confidence <= 0.25


def test_planner_covers_required_capabilities_without_reserving_capacity(
    adaptive_database,
):
    run, task = seed_task(adaptive_database)
    python_worker = add_worker(
        adaptive_database, {"python": 0.95, "backend": 0.9}
    )
    database_worker = add_worker(
        adaptive_database, {"database": 0.9, "testing": 0.9}
    )
    registry = WorkerRegistry(adaptive_database)

    result = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    )

    assert result.plan.status is PlanStatus.FEASIBLE
    assert not result.plan.capability_coverage.missing
    assert {member.worker_id for member in result.plan.team_members} == {
        python_worker,
        database_worker,
    }
    assert all(member.metrics_evidence.value == "NO_DATA" for member in result.plan.team_members)
    assert registry.capacity(python_worker).reserved_capacity == 0
    assert registry.capacity(database_worker).reserved_capacity == 0


def test_hard_budget_and_capability_gaps_are_not_relaxed(adaptive_database):
    run, task = seed_task(adaptive_database)
    add_worker(adaptive_database, {"python": 0.9}, cost=5.0)

    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id,
        task.id,
        command_id=uid(),
        constraints=ResourceConstraints(cost_budget=1.0),
    ).plan

    assert plan.status is PlanStatus.INFEASIBLE
    assert "backend" in plan.capability_coverage.missing
    assert "database" in plan.capability_coverage.missing
    assert any("cost budget" in item for item in plan.constraint_conflicts)


def test_security_permissions_are_hard_constraints(adaptive_database):
    run, task = seed_task(
        adaptive_database,
        content="Perform a security review",
        task_type="security",
    )
    rejected = add_worker(adaptive_database, {"security": 1.0})
    accepted = add_worker(
        adaptive_database,
        {"security": 0.8},
        permissions={"security_review": True},
    )

    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    ).plan

    assert plan.status is PlanStatus.FEASIBLE
    assert {member.worker_id for member in plan.team_members} == {accepted}
    assert rejected not in {member.worker_id for member in plan.team_members}


def test_explicit_permissions_cannot_be_relaxed_by_task_requirements(adaptive_database):
    run, task = seed_task(
        adaptive_database, content="Implement Python", task_type="python"
    )
    rejected = add_worker(adaptive_database, {"python": 1.0})
    accepted = add_worker(
        adaptive_database,
        {"python": 0.8},
        permissions={"production_access": True},
    )

    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id,
        task.id,
        command_id=uid(),
        constraints=ResourceConstraints(
            required_permissions={"production_access": True}
        ),
    ).plan

    assert plan.status is PlanStatus.FEASIBLE
    assert {member.worker_id for member in plan.team_members} == {accepted}
    assert rejected not in {member.worker_id for member in plan.team_members}


def test_required_team_size_and_token_budget_are_hard_constraints(
    adaptive_database,
):
    run, task = seed_task(
        adaptive_database,
        content="Build a Python backend database",
        task_type="python",
    )
    add_worker(
        adaptive_database,
        {"python": 1.0, "backend": 1.0, "database": 1.0},
    )

    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id,
        task.id,
        command_id=uid(),
        constraints=ResourceConstraints(token_budget=1_000),
    ).plan

    assert plan.status is PlanStatus.INFEASIBLE
    assert plan.expected_token_budget > plan.constraints.token_budget
    assert any("required team size" in item for item in plan.constraint_conflicts)
    assert any("token budget" in item for item in plan.constraint_conflicts)


def test_inactive_and_capacity_exhausted_workers_are_unavailable(adaptive_database):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    inactive_id = add_worker(adaptive_database, {"python": 1.0})
    full_id = add_worker(adaptive_database, {"python": 1.0})
    registry = WorkerRegistry(adaptive_database)
    inactive = registry.get(inactive_id)
    registry.set_status(
        inactive_id, RegistryWorkerStatus.INACTIVE, command_id=uid(),
        expected_version=inactive.version, reason="test"
    )
    registry.reserve_capacity(full_id, reservation_id=uid(), command_id=uid())

    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    ).plan

    assert plan.status is PlanStatus.INFEASIBLE
    assert not plan.team_members
    assert any("insufficient available workers" in item for item in plan.constraint_conflicts)


def test_plan_is_idempotent_versioned_and_command_conflicts_are_rejected(
    adaptive_database,
):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    add_worker(adaptive_database, {"python": 1.0})
    service = AdaptiveWorkforceService(adaptive_database)
    command_id = uid()

    first = service.plan(run.id, task.id, command_id=command_id)
    duplicate = service.plan(run.id, task.id, command_id=command_id)
    semantic_duplicate = service.plan(run.id, task.id, command_id=uid())

    assert duplicate.plan.id == first.plan.id
    assert duplicate.already_applied
    assert semantic_duplicate.plan.id == first.plan.id
    assert len(service.plan_history(run.id, task.id)) == 1
    assert len(service.requirement_history(run.id, task.id)) == 1
    with pytest.raises(CommandConflictError):
        service.plan(
            run.id,
            task.id,
            command_id=command_id,
            constraints=ResourceConstraints(max_team_size=2),
        )


def test_replanning_preserves_history_and_does_not_mutate_attempts(adaptive_database):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    first_worker = add_worker(adaptive_database, {"python": 1.0})
    second_worker = add_worker(adaptive_database, {"python": 0.8})
    service = AdaptiveWorkforceService(adaptive_database)
    first = service.plan(run.id, task.id, command_id=uid()).plan
    attempt = TaskAttempt(
        run_id=run.id, task_id=task.id, attempt_no=1, worker_id=uid(),
        status=AttemptStatus.FAILED
    )
    RepositoryUnitOfWork.execute(
        adaptive_database, lambda uow: uow.attempts.create(attempt)
    )
    registry = WorkerRegistry(adaptive_database)
    selected = first.team_members[0].worker_id
    worker = registry.get(selected)
    registry.set_status(
        selected, RegistryWorkerStatus.INACTIVE, command_id=uid(),
        expected_version=worker.version, reason="worker failed"
    )

    replanned = service.replan(
        first.id, command_id=uid(), trigger_reason="WORKER_FAILURE"
    ).plan

    assert replanned.plan_version == 2
    assert replanned.previous_plan_id == first.id
    assert selected not in {item.worker_id for item in replanned.team_members}
    assert {first_worker, second_worker} >= {
        item.worker_id for item in replanned.team_members
    }
    assert len(service.plan_history(run.id, task.id)) == 2
    events = service.replanning_history(run.id, task.id)
    assert len(events) == 1
    assert events[0].previous_plan_id == first.id
    assert events[0].new_plan_id == replanned.id
    assert events[0].trigger_reason == "WORKER_FAILURE"
    assert RepositoryUnitOfWork.execute(
        adaptive_database, lambda uow: uow.attempts.get(attempt.id), write=False
    ) == attempt


def test_unknown_attempt_forces_clarification_and_is_not_retried(adaptive_database):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    add_worker(adaptive_database, {"python": 1.0})
    unknown = TaskAttempt(
        run_id=run.id, task_id=task.id, attempt_no=1, worker_id=uid(),
        status=AttemptStatus.UNKNOWN
    )
    RepositoryUnitOfWork.execute(
        adaptive_database, lambda uow: uow.attempts.create(unknown)
    )

    result = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    )

    assert result.plan.status is PlanStatus.NEEDS_CLARIFICATION
    assert RepositoryUnitOfWork.execute(
        adaptive_database, lambda uow: uow.attempts.get(unknown.id), write=False
    ).status is AttemptStatus.UNKNOWN


def test_execution_validation_detects_registry_capacity_and_task_changes(
    adaptive_database,
):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    worker_id = add_worker(adaptive_database, {"python": 1.0})
    service = AdaptiveWorkforceService(adaptive_database)
    plan = service.plan(run.id, task.id, command_id=uid()).plan
    assert service.validate_for_execution(plan.id).valid

    WorkerRegistry(adaptive_database).reserve_capacity(
        worker_id, reservation_id=uid(), command_id=uid()
    )
    validation = service.validate_for_execution(plan.id)
    assert not validation.valid
    assert any("capacity" in reason or "watermark" in reason for reason in validation.stale_reasons)


def test_metrics_evidence_is_classified_and_updates_make_plan_stale(adaptive_database):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    worker_id = add_worker(adaptive_database, {"python": 1.0})
    policy = ScoringPolicyVersion(
        policy_id="adaptive-metrics",
        version=1,
        weights={
            "success": 0.3, "quality": 0.2, "reliability": 0.2,
            "latency": 0.1, "cost": 0.1, "capability_fit": 0.1,
        },
        priors={"success": 0.5, "quality": 0.5, "reliability": 0.5},
        parameters={
            "bayesian_strength": 5, "minimum_sample_size": 1,
            "full_confidence_sample_size": 10, "confidence_floor": 0.1,
            "target_latency_seconds": 10, "target_cost": 1,
        },
        formula_hash="b" * 64,
    )
    first_snapshot = WorkerMetricsSnapshot(
        worker_spec_id=worker_id, worker_spec_version=1, task_category="python",
        raw_metrics={"attempts": 1}, normalized_metrics={"success": 1.0},
        capability_score=90, evaluation_status="EVALUATED", confidence=0.9,
        sample_count=1, scoring_policy_id=policy.policy_id,
        scoring_policy_version=1, metrics_spec_version=1, metrics_watermark=0,
    )
    MetricsSnapshotStore(adaptive_database).commit(policy, first_snapshot)
    service = AdaptiveWorkforceService(adaptive_database)
    plan = service.plan(run.id, task.id, command_id=uid()).plan
    assert plan.team_members[0].metrics_evidence.value == "SMALL_SAMPLE"

    event = ExecutionEvent(
        run_id=run.id, task_id=task.id, event_type="METRICS_INPUT_UPDATED",
        source="ORCHESTRATOR", dedupe_key=f"metrics:{uid()}"
    )
    stored_event = RepositoryUnitOfWork.execute(
        adaptive_database, lambda uow: uow.events.append(event)
    )
    second_snapshot = first_snapshot.model_copy(
        update={
            "id": uid(), "sample_count": 10, "metrics_watermark": stored_event.id,
            "source_event_ids": [stored_event.id],
        }
    )
    MetricsSnapshotStore(adaptive_database).commit(policy, second_snapshot)

    validation = service.validate_for_execution(plan.id)
    assert not validation.valid
    assert any("metrics changed" in reason for reason in validation.stale_reasons)


def test_execution_validation_detects_metrics_staleness_without_new_snapshot(
    adaptive_database,
):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    worker_id = add_worker(adaptive_database, {"python": 1.0})
    policy = ScoringPolicyVersion(
        policy_id="adaptive-stale-metrics",
        version=1,
        weights={
            "success": 0.3, "quality": 0.2, "reliability": 0.2,
            "latency": 0.1, "cost": 0.1, "capability_fit": 0.1,
        },
        priors={"success": 0.5, "quality": 0.5, "reliability": 0.5},
        parameters={
            "bayesian_strength": 5, "minimum_sample_size": 1,
            "full_confidence_sample_size": 10, "confidence_floor": 0.1,
            "target_latency_seconds": 10, "target_cost": 1,
        },
        formula_hash="c" * 64,
    )
    snapshot = WorkerMetricsSnapshot(
        worker_spec_id=worker_id,
        worker_spec_version=1,
        task_category="python",
        raw_metrics={"attempts": 1},
        normalized_metrics={"success": 1.0},
        capability_score=80,
        evaluation_status="EVALUATED",
        confidence=0.8,
        sample_count=1,
        scoring_policy_id=policy.policy_id,
        scoring_policy_version=1,
        metrics_spec_version=1,
        metrics_watermark=0,
    )
    MetricsSnapshotStore(adaptive_database).commit(policy, snapshot)
    service = AdaptiveWorkforceService(adaptive_database)
    plan = service.plan(run.id, task.id, command_id=uid()).plan

    RepositoryUnitOfWork.execute(
        adaptive_database,
        lambda uow: uow.events.append(
            ExecutionEvent(
                run_id=run.id,
                task_id=task.id,
                event_type="METRICS_INPUT_UPDATED",
                source="ORCHESTRATOR",
                dedupe_key=f"metrics:{uid()}",
            )
        ),
    )

    validation = service.validate_for_execution(plan.id)
    assert not validation.valid
    assert any("metrics became stale" in reason for reason in validation.stale_reasons)


def test_durable_workforce_revalidates_explicit_adaptive_plan_before_dispatch(
    adaptive_database,
):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    worker_id = add_worker(adaptive_database, {"python": 1.0})
    plan = AdaptiveWorkforceService(adaptive_database).plan(
        run.id, task.id, command_id=uid()
    ).plan
    bound_task = task.model_copy(
        update={"additional_info_json": {"_owl_adaptive_plan_id": plan.id}}
    )
    workforce = object.__new__(DurableWorkforce)
    workforce.config = adaptive_database
    workforce.run_id = run.id

    workforce._validate_adaptive_plan(bound_task)
    WorkerRegistry(adaptive_database).reserve_capacity(
        worker_id, reservation_id=uid(), command_id=uid()
    )

    with pytest.raises(StaleAdaptivePlanError, match="not dispatchable"):
        workforce._validate_adaptive_plan(bound_task)


def test_adaptive_commit_failure_rolls_back_every_record(adaptive_database):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    add_worker(adaptive_database, {"python": 1.0})
    service = AdaptiveWorkforceService(adaptive_database)
    service.committer = AtomicStateCommitter(
        adaptive_database, fault_stage="after_adaptive_operation"
    )

    with pytest.raises(InjectedCommitFailure):
        service.plan(run.id, task.id, command_id=uid())

    assert service.plan_history(run.id, task.id) == ()
    assert service.requirement_history(run.id, task.id) == ()


def test_concurrent_plans_get_distinct_versions_without_lost_history(
    adaptive_database,
):
    run, task = seed_task(adaptive_database, content="Implement Python", task_type="python")
    add_worker(adaptive_database, {"python": 1.0})
    service = AdaptiveWorkforceService(adaptive_database)

    def create(max_team_size: int):
        return service.plan(
            run.id,
            task.id,
            command_id=uid(),
            constraints=ResourceConstraints(max_team_size=max_team_size),
        ).plan

    with ThreadPoolExecutor(max_workers=2) as pool:
        plans = list(pool.map(create, (1, 2)))

    assert {plan.plan_version for plan in plans} == {1, 2}
    assert len(service.plan_history(run.id, task.id)) == 2
