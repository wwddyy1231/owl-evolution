"""Durable worker registry lifecycle, capacity, and query tests."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    DrainStatus,
    RegistryWorkerStatus,
    RunStatus,
    TaskStatus,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    Approval,
    DurableTask,
    Run,
    RunWorker,
    ScoringPolicyVersion,
    TaskAttempt,
    WorkerMetricsSnapshot,
    WorkerSpec,
)
from owl.evolution.domain.transitions import TerminalStateError
from owl.evolution.metrics import MetricsSnapshotStore
from owl.evolution.persistence import (
    CommandConflictError,
    OptimisticLockError,
    RepositoryUnitOfWork,
    SQLiteConfig,
    migrate,
    open_connection,
)
from owl.evolution.persistence.connection import MIGRATIONS_DIR
from owl.evolution.registry import (
    CapacityExhaustedError,
    RegistrationConflictError,
    RegistryValidationError,
    WorkerRegistry,
    WorkerUnavailableError,
)


def uid() -> str:
    return str(uuid4())


@pytest.fixture
def registry_database(tmp_path: Path) -> SQLiteConfig:
    config = SQLiteConfig(tmp_path / "worker-registry.sqlite3")
    migrate(config)
    return config


def spec(*, worker_id: str | None = None, concurrency: int = 2) -> WorkerSpec:
    return WorkerSpec(
        id=worker_id or uid(),
        name="Python worker",
        agent_type="implementation",
        description="Implements Python services",
        capabilities={"Python 3": 0.9, "PyTest": 0.8},
        supported_task_types=["python"],
        model={"api_key_ref": "vault://workers/python"},
        concurrency={"max_concurrency": concurrency},
        runtime_factory_key="tests.python_worker",
    )


def register(registry: WorkerRegistry, worker_spec: WorkerSpec | None = None):
    return registry.register(
        worker_spec or spec(),
        command_id=uid(),
        config_source="test-suite",
        metadata={"owner": "platform"},
    )


def test_v2_database_upgrade_backfills_latest_worker_version(tmp_path: Path):
    config = SQLiteConfig(tmp_path / "upgrade-v2.sqlite3")
    connection = sqlite3.connect(config.path)
    connection.execute(
        "CREATE TABLE schema_migrations "
        "(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
    )
    for version, name in (
        (1, "001_initial.sql"),
        (2, "002_worker_metrics_snapshots.sql"),
    ):
        connection.executescript((MIGRATIONS_DIR / name).read_text(encoding="utf-8"))
        connection.execute(
            "INSERT INTO schema_migrations(version,applied_at) VALUES (?,?)",
            (version, datetime.now(timezone.utc).isoformat()),
        )
    worker_id = uid()
    created = datetime.now(timezone.utc).isoformat()
    values = (
        worker_id,
        "legacy worker",
        "implementation",
        "migrated worker",
        "{}",
        "[]",
        "[]",
        "{}",
        "{}",
        '{"max_concurrency":1}',
        "{}",
        "tests.legacy",
        "{}",
        1,
        created,
        created,
    )
    for version in (1, 2):
        connection.execute(
            "INSERT INTO worker_specs "
            "(id,name,version,agent_type,description,capabilities_json,"
            "supported_task_types_json,tools_json,model_json,cost_json,"
            "concurrency_json,permissions_json,runtime_factory_key,"
            "cold_start_prior_json,enabled,created_at,updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (values[0], values[1], version, *values[2:]),
        )
    connection.commit()
    connection.close()

    assert migrate(config) == 3
    upgraded = open_connection(config)
    try:
        row = upgraded.execute(
            "SELECT current_spec_version,status,config_source "
            "FROM registry_workers WHERE worker_id=?",
            (worker_id,),
        ).fetchone()
        assert tuple(row) == (2, "ACTIVE", "migration-v3")
        assert upgraded.execute(
            "SELECT COUNT(*) FROM worker_specs WHERE id=?", (worker_id,)
        ).fetchone()[0] == 2
    finally:
        upgraded.close()


def seed_active_attempt(
    config: SQLiteConfig,
    worker_spec: WorkerSpec,
    *,
    status: AttemptStatus = AttemptStatus.UNKNOWN,
) -> tuple[RunWorker, TaskAttempt]:
    run = Run(
        id=uid(),
        goal="exercise drain",
        scenario="test",
        status=RunStatus.RUNNING,
        runtime_version="test/1",
    )
    run_worker = RunWorker(
        id=uid(),
        run_id=run.id,
        worker_spec_id=worker_spec.id,
        worker_spec_version=worker_spec.version,
        runtime_worker_id=f"runtime-{uid()}",
        status=WorkerStatus.ACTIVE,
        joined_reason="test",
    )
    task = DurableTask(
        id=uid(),
        run_id=run.id,
        content="work",
        original_content="work",
        status=TaskStatus.UNKNOWN if status is AttemptStatus.UNKNOWN else TaskStatus.RUNNING,
        assigned_worker_id=run_worker.id,
    )
    attempt = TaskAttempt(
        id=uid(),
        run_id=run.id,
        task_id=task.id,
        attempt_no=1,
        worker_id=run_worker.id,
        status=status,
        started_at=datetime.now(timezone.utc),
    )

    def persist(uow: RepositoryUnitOfWork) -> None:
        uow.runs.create(run)
        uow.workers.add_to_run(run_worker)
        uow.tasks.create(task)
        uow.attempts.create(attempt)

    RepositoryUnitOfWork.execute(config, persist)
    return run_worker, attempt


def test_registration_is_normalized_idempotent_and_audited(registry_database):
    registry = WorkerRegistry(registry_database)
    worker_spec = spec()
    command_id = uid()

    first = registry.register(
        worker_spec,
        command_id=command_id,
        config_source="test-suite",
        metadata={"owner": "platform"},
    )
    repeated = registry.register(
        worker_spec,
        command_id=command_id,
        config_source="test-suite",
        metadata={"owner": "platform"},
    )

    assert repeated == first
    assert registry.get_spec(first.worker_id).capabilities == {
        "python": 0.9,
        "testing": 0.8,
    }
    assert {tag.tag for tag in registry.list_tags()} == {"python", "testing"}
    assert [event.event_type for event in registry.events(first.worker_id)] == [
        "WORKER_REGISTERED"
    ]

    with pytest.raises(CommandConflictError):
        registry.register(
            worker_spec,
            command_id=command_id,
            config_source="different-source",
        )

    conflicting = worker_spec.model_copy(update={"description": "different"})
    with pytest.raises(RegistrationConflictError):
        registry.register(
            conflicting,
            command_id=uid(),
            config_source="test-suite",
            metadata={"owner": "platform"},
        )


def test_registration_rejects_embedded_credentials(registry_database):
    registry = WorkerRegistry(registry_database)
    unsafe = spec().model_copy(update={"model": {"api_key": "sk-not-safe"}})

    with pytest.raises(RegistryValidationError):
        register(registry, unsafe)


def test_concurrent_registration_converges_on_one_worker(registry_database):
    registry = WorkerRegistry(registry_database)
    worker_spec = spec()

    def register_once(_: int):
        return registry.register(
            worker_spec,
            command_id=uid(),
            config_source="test-suite",
            metadata={"owner": "platform"},
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        workers = list(pool.map(register_once, range(6)))

    assert {item.worker_id for item in workers} == {worker_spec.id}
    assert len(registry.list()) == 1
    assert len(registry.spec_history(worker_spec.id)) == 1


def test_spec_upgrade_preserves_history_and_run_worker_pin(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)
    version_one = registry.get_spec(worker.worker_id)
    run_worker, _ = seed_active_attempt(
        registry_database, version_one, status=AttemptStatus.SUCCEEDED
    )

    version_two = registry.add_capability(
        worker.worker_id,
        "Database Schema",
        0.75,
        command_id=uid(),
        expected_version=worker.version,
    )

    assert version_two.version == 2
    assert version_two.capabilities["database_schema"] == 0.75
    assert [item.version for item in registry.spec_history(worker.worker_id)] == [1, 2]
    assert registry.get_spec(worker.worker_id, 1) == version_one
    assert registry.spec_diff(worker.worker_id, 1, 2)["capabilities"]
    assert run_worker.worker_spec_version == 1

    with pytest.raises(OptimisticLockError):
        registry.remove_capability(
            worker.worker_id,
            "database_schema",
            command_id=uid(),
            expected_version=0,
        )


def test_lifecycle_optimistic_lock_and_terminal_retirement(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)

    inactive = registry.set_status(
        worker.worker_id,
        RegistryWorkerStatus.INACTIVE,
        command_id=uid(),
        expected_version=worker.version,
        reason="maintenance",
    )
    with pytest.raises(OptimisticLockError):
        registry.set_status(
            worker.worker_id,
            RegistryWorkerStatus.ACTIVE,
            command_id=uid(),
            expected_version=worker.version,
            reason="stale request",
        )
    active = registry.set_status(
        worker.worker_id,
        RegistryWorkerStatus.ACTIVE,
        command_id=uid(),
        expected_version=inactive.version,
        reason="maintenance complete",
    )
    retired = registry.set_status(
        worker.worker_id,
        RegistryWorkerStatus.RETIRED,
        command_id=uid(),
        expected_version=active.version,
        reason="decommissioned",
    )

    assert retired.status is RegistryWorkerStatus.RETIRED
    with pytest.raises(TerminalStateError):
        registry.set_status(
            worker.worker_id,
            RegistryWorkerStatus.ACTIVE,
            command_id=uid(),
            expected_version=retired.version,
            reason="cannot resurrect",
        )


def test_workforce_membership_query_honors_global_registry_status(
    registry_database,
):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)
    run_worker, _ = seed_active_attempt(
        registry_database,
        registry.get_spec(worker.worker_id),
        status=AttemptStatus.SUCCEEDED,
    )

    def active_member(uow: RepositoryUnitOfWork):
        return uow.registry.active_run_worker(
            run_worker.run_id, run_worker.runtime_worker_id
        )

    assert RepositoryUnitOfWork.execute(
        registry_database, active_member, write=False
    ) == run_worker
    registry.set_status(
        worker.worker_id,
        RegistryWorkerStatus.INACTIVE,
        command_id=uid(),
        expected_version=worker.version,
        reason="stop new assignments",
    )
    assert RepositoryUnitOfWork.execute(
        registry_database, active_member, write=False
    ) is None


def test_capacity_is_atomic_and_survives_registry_restart(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry, spec(concurrency=2))

    def reserve_one(_: int) -> bool:
        try:
            registry.reserve_capacity(
                worker.worker_id,
                reservation_id=uid(),
                command_id=uid(),
            )
            return True
        except CapacityExhaustedError:
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(reserve_one, range(8)))

    assert sum(outcomes) == 2
    restarted = WorkerRegistry(registry_database)
    capacity = restarted.capacity(worker.worker_id)
    assert capacity.reserved_capacity == 2
    assert capacity.available_capacity == 0
    assert capacity.capacity_version == 2

    with pytest.raises(OptimisticLockError):
        restarted.reserve_capacity(
            worker.worker_id,
            reservation_id=uid(),
            command_id=uid(),
            expected_capacity_version=0,
        )


def test_concurrent_terminal_capacity_releases_are_serialized(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry, spec(concurrency=2))
    reservations = [
        registry.reserve_capacity(
            worker.worker_id, reservation_id=uid(), command_id=uid()
        )
        for _ in range(2)
    ]

    def release(reservation):
        return registry.release_capacity(reservation.id, command_id=uid())

    with ThreadPoolExecutor(max_workers=2) as pool:
        released = list(pool.map(release, reservations))

    assert all(item.status.value == "RELEASED" for item in released)
    capacity = registry.capacity(worker.worker_id)
    assert capacity.available_capacity == 2
    assert capacity.capacity_version == 4


def test_unknown_attempt_blocks_release_and_drain_then_resume_completes(
    registry_database,
):
    registry = WorkerRegistry(registry_database)
    worker = register(registry, spec(concurrency=2))
    worker_spec = registry.get_spec(worker.worker_id)
    run_worker, attempt = seed_active_attempt(registry_database, worker_spec)
    reservation = registry.reserve_capacity(
        worker.worker_id,
        reservation_id=uid(),
        command_id=uid(),
        run_worker_id=run_worker.id,
        attempt_id=attempt.id,
    )

    with pytest.raises(WorkerUnavailableError, match="UNKNOWN"):
        registry.release_capacity(
            reservation.id,
            command_id=uid(),
            expected_capacity_version=registry.capacity(worker.worker_id).capacity_version,
        )

    progress = registry.drain_worker(
        worker.worker_id,
        command_id=uid(),
        expected_version=registry.get(worker.worker_id).version,
        reason="rolling replacement",
        target_status=RegistryWorkerStatus.INACTIVE,
    )
    assert progress.blocked
    assert progress.active_attempts == 1
    with pytest.raises(WorkerUnavailableError):
        registry.reserve_capacity(
            worker.worker_id,
            reservation_id=uid(),
            command_id=uid(),
        )

    def finish(uow: RepositoryUnitOfWork) -> None:
        current = uow.attempts.get(attempt.id)
        assert current is not None
        uow.attempts.update(
            current.model_copy(
                update={
                    "status": AttemptStatus.SUCCEEDED,
                    "finished_at": datetime.now(timezone.utc),
                }
            ),
            AttemptStatus.UNKNOWN.value,
        )

    RepositoryUnitOfWork.execute(registry_database, finish)
    resumed = WorkerRegistry(registry_database).resume_drains()
    assert len(resumed) == 1
    assert resumed[0].drain_status is DrainStatus.COMPLETED
    assert resumed[0].worker_status is RegistryWorkerStatus.INACTIVE


def test_empty_drain_completes_and_retires_immediately(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)

    progress = registry.drain_worker(
        worker.worker_id,
        command_id=uid(),
        expected_version=worker.version,
        reason="retire unused worker",
    )

    assert progress.drain_status is DrainStatus.COMPLETED
    assert progress.worker_status is RegistryWorkerStatus.RETIRED
    assert registry.get(worker.worker_id).retired_at is not None


def test_pending_approval_blocks_drain_completion(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)
    _, attempt = seed_active_attempt(
        registry_database,
        registry.get_spec(worker.worker_id),
        status=AttemptStatus.SUCCEEDED,
    )
    approval = Approval(
        run_id=attempt.run_id,
        task_id=attempt.task_id,
        reason="reconcile external outcome",
        requested_by="recovery",
    )
    RepositoryUnitOfWork.execute(
        registry_database, lambda uow: uow.approvals.request(approval)
    )

    progress = registry.drain_worker(
        worker.worker_id,
        command_id=uid(),
        expected_version=worker.version,
        reason="wait for reconciliation",
        target_status=RegistryWorkerStatus.INACTIVE,
    )
    assert progress.pending_approvals == 1
    assert progress.blocked

    now = datetime.now(timezone.utc)
    RepositoryUnitOfWork.execute(
        registry_database,
        lambda uow: uow.approvals.resolve(
            approval.model_copy(
                update={
                    "status": ApprovalStatus.APPROVED,
                    "resolved_by": "operator",
                    "updated_at": now,
                    "resolved_at": now,
                }
            )
        ),
    )
    completed = registry.check_drain(progress.drain_id)
    assert completed.drain_status is DrainStatus.COMPLETED
    assert completed.worker_status is RegistryWorkerStatus.INACTIVE


def test_drain_can_be_cancelled_or_time_out_without_killing_work(registry_database):
    registry = WorkerRegistry(registry_database)
    cancelled_worker = register(registry)
    _, cancelled_attempt = seed_active_attempt(
        registry_database, registry.get_spec(cancelled_worker.worker_id)
    )
    draining = registry.drain_worker(
        cancelled_worker.worker_id,
        command_id=uid(),
        expected_version=cancelled_worker.version,
        reason="maintenance cancelled",
        target_status=RegistryWorkerStatus.INACTIVE,
    )
    cancelled = registry.cancel_drain(
        draining.drain_id, command_id=uid(), reason="operator cancelled"
    )
    assert cancelled.drain_status is DrainStatus.CANCELLED
    assert cancelled.worker_status is RegistryWorkerStatus.INACTIVE
    assert RepositoryUnitOfWork.execute(
        registry_database,
        lambda uow: uow.attempts.get(cancelled_attempt.id),
        write=False,
    ).status is AttemptStatus.UNKNOWN

    timed_worker = register(registry)
    _, timed_attempt = seed_active_attempt(
        registry_database, registry.get_spec(timed_worker.worker_id)
    )
    timing = registry.drain_worker(
        timed_worker.worker_id,
        command_id=uid(),
        expected_version=timed_worker.version,
        reason="bounded maintenance window",
        timeout_seconds=0.001,
    )
    time.sleep(0.01)
    timed_out = registry.check_drain(timing.drain_id)
    assert timed_out.drain_status is DrainStatus.TIMED_OUT
    assert timed_out.worker_status is RegistryWorkerStatus.DRAINING
    assert RepositoryUnitOfWork.execute(
        registry_database,
        lambda uow: uow.attempts.get(timed_attempt.id),
        write=False,
    ).status is AttemptStatus.UNKNOWN
    recovered = registry.cancel_drain(
        timing.drain_id, command_id=uid(), reason="timeout fallback"
    )
    assert recovered.drain_status is DrainStatus.CANCELLED
    assert recovered.worker_status is RegistryWorkerStatus.INACTIVE


def test_metrics_queries_remain_pinned_to_worker_spec_version(registry_database):
    registry = WorkerRegistry(registry_database)
    worker = register(registry)
    policy = ScoringPolicyVersion(
        policy_id="registry-test-policy",
        version=1,
        weights={
            "success": 0.3,
            "quality": 0.2,
            "reliability": 0.2,
            "latency": 0.1,
            "cost": 0.1,
            "capability_fit": 0.1,
        },
        priors={"success": 0.5, "quality": 0.5, "reliability": 0.5},
        parameters={
            "bayesian_strength": 5,
            "minimum_sample_size": 1,
            "full_confidence_sample_size": 10,
            "confidence_floor": 0.1,
            "target_latency_seconds": 10,
            "target_cost": 1,
        },
        formula_hash="a" * 64,
    )
    snapshot = WorkerMetricsSnapshot(
        worker_spec_id=worker.worker_id,
        worker_spec_version=1,
        task_category="python",
        raw_metrics={"attempts": 3},
        normalized_metrics={"success": 0.8},
        capability_score=80,
        evaluation_status="EVALUATED",
        confidence=0.6,
        sample_count=3,
        scoring_policy_id=policy.policy_id,
        scoring_policy_version=policy.version,
        metrics_spec_version=1,
        metrics_watermark=0,
    )
    stored = MetricsSnapshotStore(registry_database).commit(policy, snapshot)

    assert registry.latest_metrics(
        worker.worker_id, task_category="python", spec_version=1
    ) == stored
    assert registry.metrics_history(worker.worker_id, 1, task_category="python") == (
        stored,
    )
    assert registry.scoring_policy(policy.policy_id, policy.version) == policy
    assert not registry.metrics_are_stale(stored)
