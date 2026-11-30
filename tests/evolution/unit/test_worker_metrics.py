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
    ScoringPolicyVersion,
    TaskAttempt,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.metrics import (
    CapabilityEvaluator,
    CollectedMetrics,
    MetricSample,
    MetricsAggregator,
    MetricsCollector,
    MetricsSnapshotStore,
    default_scoring_policy,
    normalize_task_category,
)
from owl.evolution.persistence import (
    AtomicStateCommitter,
    ImmutableRecordConflictError,
    InjectedCommitFailure,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
)


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def database(tmp_path: Path) -> tuple[SQLiteConfig, WorkerSpec, RunWorker, Run]:
    config = SQLiteConfig(tmp_path / "metrics.sqlite3")
    migrate(config)
    spec = WorkerSpec(
        id=uid(),
        name="Python worker",
        agent_type="implementation",
        description="Implements Python tasks",
        capabilities={"python": 0.9, "database": 0.4},
        supported_task_types=["python", "database"],
        cost={"input_per_million": 1.0, "output_per_million": 2.0},
        runtime_factory_key="tests.worker",
    )
    run = Run(
        id=uid(),
        goal="Evaluate worker",
        scenario="test",
        status=RunStatus.RUNNING,
        runtime_version="test",
    )
    worker = RunWorker(
        id=uid(),
        run_id=run.id,
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        runtime_worker_id="worker-1",
        status=WorkerStatus.ACTIVE,
        joined_reason="test",
    )

    def seed(uow: RepositoryUnitOfWork) -> None:
        uow.workers.register(spec)
        uow.runs.create(run)
        uow.workers.add_to_run(worker)

    RepositoryUnitOfWork.execute(config, seed)
    return config, spec, worker, run


def add_terminal_task(
    config: SQLiteConfig,
    worker: RunWorker,
    run: Run,
    *,
    number: int,
    task_type: str = "python",
    task_status: TaskStatus = TaskStatus.SUCCEEDED,
    attempt_status: AttemptStatus = AttemptStatus.SUCCEEDED,
    attempt_no: int = 1,
    quality_score: int | None = 90,
    token_usage: dict[str, int] | None = None,
) -> tuple[DurableTask, TaskAttempt, ExecutionEvent]:
    started = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=number)
    task = DurableTask(
        id=uid(),
        run_id=run.id,
        task_type=task_type,
        content=f"task {number}",
        original_content=f"task {number}",
        status=task_status,
        assigned_worker_id=worker.id,
        quality_score=quality_score,
        created_at=started,
        updated_at=started + timedelta(seconds=number + 1),
        started_at=started,
        finished_at=started + timedelta(seconds=number + 1),
    )
    attempt = TaskAttempt(
        id=uid(),
        run_id=run.id,
        task_id=task.id,
        attempt_no=attempt_no,
        worker_id=worker.id,
        status=attempt_status,
        token_usage_json=token_usage,
        started_at=started,
        finished_at=started + timedelta(seconds=number + 1),
    )
    event = ExecutionEvent(
        run_id=run.id,
        task_id=task.id,
        attempt_id=attempt.id,
        worker_id=worker.id,
        event_type="WORKER_RESULT_RECORDED",
        source="ORCHESTRATOR",
        dedupe_key=f"result:{attempt.id}",
    )

    def persist(uow: RepositoryUnitOfWork) -> None:
        uow.tasks.create(task)
        uow.attempts.create(attempt)
        uow.events.append(event)

    RepositoryUnitOfWork.execute(config, persist)
    return task, attempt, event


def test_category_normalization_is_bounded() -> None:
    assert normalize_task_category("Python Development") == "python_development"
    assert normalize_task_category("SQL") == "database"
    assert normalize_task_category("customer-specific-random-value") == "general"


def test_collector_is_idempotent_and_incremental(database) -> None:
    config, _, worker, run = database
    add_terminal_task(config, worker, run, number=1)
    collector = MetricsCollector(config)

    first = collector.collect()
    replay = collector.collect()
    assert first == replay
    assert len(first.samples) == 1

    add_terminal_task(config, worker, run, number=2, task_status=TaskStatus.FAILED,
                      attempt_status=AttemptStatus.FAILED)
    increment = collector.collect(after_watermark=first.watermark)
    assert len(increment.samples) == 1
    assert increment.samples[0].attempt_status is AttemptStatus.FAILED


def test_collector_ignores_duplicate_callbacks_and_unexecuted_tasks(database) -> None:
    config, _, worker, run = database
    task, attempt, _ = add_terminal_task(config, worker, run, number=1)
    unexecuted = DurableTask(
        id=uid(),
        run_id=run.id,
        task_type="python",
        content="never dispatched",
        original_content="never dispatched",
        status=TaskStatus.CANCELLED,
    )

    def persist(uow: RepositoryUnitOfWork) -> None:
        uow.tasks.create(unexecuted)
        uow.events.append(
            ExecutionEvent(
                run_id=run.id,
                task_id=task.id,
                attempt_id=attempt.id,
                worker_id=worker.id,
                event_type="TASK_COMPLETED",
                source="CAMEL_CALLBACK",
                dedupe_key=f"callback:{attempt.id}",
            )
        )

    RepositoryUnitOfWork.execute(config, persist)
    collected = MetricsCollector(config).collect()
    assert len(collected.samples) == 1


def sample(
    task_id: str,
    attempt_id: str,
    *,
    attempt_no: int,
    attempt_status: AttemptStatus,
    task_status: TaskStatus,
    event_id: int,
) -> MetricSample:
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return MetricSample(
        worker_spec_id="00000000-0000-0000-0000-000000000001",
        worker_spec_version=1,
        task_category="python_development",
        run_id="00000000-0000-0000-0000-000000000002",
        task_id=task_id,
        attempt_id=attempt_id,
        attempt_no=attempt_no,
        attempt_status=attempt_status,
        task_status=task_status,
        is_last_attempt=attempt_no == 2,
        was_reassigned=False,
        duration_seconds=10.0,
        token_usage=None,
        estimated_cost=None,
        quality_score=None,
        started_at=now,
        finished_at=now + timedelta(seconds=10),
        source_event_id=event_id,
    )


def test_aggregator_keeps_task_and_attempt_denominators_separate() -> None:
    spec_id = "00000000-0000-0000-0000-000000000001"
    task_id = uid()
    collected = CollectedMetrics(
        samples=(
            sample(task_id, uid(), attempt_no=1, attempt_status=AttemptStatus.FAILED,
                   task_status=TaskStatus.SUCCEEDED, event_id=1),
            sample(task_id, uid(), attempt_no=2, attempt_status=AttemptStatus.SUCCEEDED,
                   task_status=TaskStatus.SUCCEEDED, event_id=2),
        ),
        watermark=2,
        after_watermark=0,
        source_event_ids=(1, 2),
    )
    raw = MetricsAggregator().aggregate(
        collected, worker_spec_id=spec_id, worker_spec_version=1,
        task_category="python_development"
    ).raw_metrics
    assert raw["task_count"] == 1
    assert raw["task_success_count"] == 1
    assert raw["attempt_count"] == 2
    assert raw["attempt_failure_rate"] == 0.5
    assert raw["average_attempts_per_task"] == 2
    assert raw["token_usage_availability"] == "unavailable"
    assert raw["estimated_execution_cost"] is None


def test_small_sample_does_not_produce_score(database) -> None:
    config, spec, worker, run = database
    add_terminal_task(config, worker, run, number=1)
    snapshot = CapabilityEvaluator(config).evaluate(
        spec.id, spec.version, task_category="python"
    )
    assert snapshot.evaluation_status == "INSUFFICIENT_DATA"
    assert snapshot.capability_score is None
    assert snapshot.sample_count == 1


def test_zero_sample_is_no_data_and_not_zero_score(database) -> None:
    config, spec, _, _ = database
    snapshot = CapabilityEvaluator(config).evaluate(spec.id, spec.version)
    assert snapshot.evaluation_status == "NO_DATA"
    assert snapshot.capability_score is None
    assert snapshot.confidence == 0


def test_categories_keep_distinct_capability_evidence(database) -> None:
    config, spec, worker, run = database
    for number in range(1, 6):
        add_terminal_task(config, worker, run, number=number, task_type="python")
    for number in range(6, 11):
        add_terminal_task(
            config,
            worker,
            run,
            number=number,
            task_type="database",
            task_status=TaskStatus.FAILED,
            attempt_status=AttemptStatus.FAILED,
        )
    snapshots = {
        item.task_category: item
        for item in CapabilityEvaluator(config).evaluate_categories(
            spec.id, spec.version
        )
    }
    assert snapshots["python_development"].raw_metrics["task_success_rate"] == 1
    assert snapshots["database"].raw_metrics["task_success_rate"] == 0
    assert snapshots["python_development"].capability_score > snapshots[
        "database"
    ].capability_score


def test_evaluator_persists_replayable_history(database) -> None:
    config, spec, worker, run = database
    for number in range(1, 7):
        add_terminal_task(
            config,
            worker,
            run,
            number=number,
            token_usage={"input_tokens": 100, "output_tokens": 50},
        )
    evaluator = CapabilityEvaluator(config)
    first = evaluator.evaluate(spec.id, spec.version, task_category="python")
    replay = evaluator.evaluate(spec.id, spec.version, task_category="python")
    assert replay.id == first.id
    assert first.evaluation_status == "EVALUATED"
    assert first.capability_score is not None
    assert first.raw_metrics["task_success_count"] == 6
    assert first.source_event_ids == sorted(first.source_event_ids)

    original_policy = default_scoring_policy()
    policy = ScoringPolicyVersion(
        policy_id=original_policy.policy_id,
        version=2,
        weights={
            "success": 0.40,
            "quality": 0.20,
            "reliability": 0.15,
            "latency": 0.10,
            "cost": 0.05,
            "capability_fit": 0.10,
        },
        priors=original_policy.priors,
        parameters=original_policy.parameters,
        formula_hash=original_policy.formula_hash,
    )
    rescored = evaluator.recalculate(first, policy)
    assert rescored.id != first.id
    assert rescored.metrics_watermark == first.metrics_watermark
    assert rescored.raw_metrics == first.raw_metrics
    assert len(evaluator.store.history(spec.id, spec.version)) == 2


def test_snapshot_payload_conflict_rolls_back(database) -> None:
    config, spec, _, _ = database
    policy = default_scoring_policy()
    base = WorkerMetricsSnapshot(
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        task_category="overall",
        raw_metrics={"task_count": 0},
        normalized_metrics={"unavailable_dimensions": ["success"]},
        evaluation_status="NO_DATA",
        confidence=0,
        sample_count=0,
        scoring_policy_id=policy.policy_id,
        scoring_policy_version=policy.version,
        metrics_spec_version=1,
        metrics_watermark=0,
    )
    store = MetricsSnapshotStore(config)
    stored = store.commit(policy, base)
    conflicting = base.model_copy(
        update={"id": uid(), "raw_metrics": {"task_count": 1}}
    )
    with pytest.raises(ImmutableRecordConflictError):
        store.commit(policy, conflicting)
    assert store.latest(spec.id, spec.version, "overall").id == stored.id


def test_snapshot_commit_failure_rolls_back_policy_and_snapshot(database) -> None:
    config, spec, _, _ = database
    policy = default_scoring_policy().model_copy(
        update={"policy_id": "rollback-test", "version": 1}
    )
    snapshot = WorkerMetricsSnapshot(
        worker_spec_id=spec.id,
        worker_spec_version=spec.version,
        task_category="overall",
        raw_metrics={"task_count": 0},
        normalized_metrics={"unavailable_dimensions": ["success"]},
        evaluation_status="NO_DATA",
        confidence=0,
        sample_count=0,
        scoring_policy_id=policy.policy_id,
        scoring_policy_version=policy.version,
        metrics_spec_version=1,
        metrics_watermark=0,
    )
    committer = AtomicStateCommitter(config, fault_stage="after_metrics_policy")
    with pytest.raises(InjectedCommitFailure):
        committer.commit_metrics_snapshot(policy, snapshot)
    assert RepositoryUnitOfWork.execute(
        config,
        lambda uow: uow.metrics.get_policy(policy.policy_id, policy.version),
        write=False,
    ) is None
