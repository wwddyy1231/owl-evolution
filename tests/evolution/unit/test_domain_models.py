"""Unit tests for Evolution's persistence-oriented domain entities."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from owl.evolution.domain.enums import (
    ApprovalStatus,
    AttemptStatus,
    CheckpointKind,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
    WorkerStatus,
)
from owl.evolution.domain.models import (
    DOMAIN_SCHEMA_VERSION,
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
    validate_attempt_numbers,
    validate_task_dependency,
    validate_task_graph,
)

HASH = "a" * 64


def uid() -> str:
    return str(uuid4())


def build_entities():
    run_id = uid()
    task_id = uid()
    attempt_id = uid()
    worker_id = uid()
    spec_id = uid()
    now = datetime.now(timezone.utc)
    return [
        Run(
            id=run_id,
            goal="build software",
            runtime_version="evolution/0.1 camel/0.2.84",
            config_json={"budget": 10},
        ),
        DurableTask(
            id=task_id,
            run_id=run_id,
            content="implement",
            original_content="implement",
            task_type="implementation",
        ),
        TaskDependency(
            run_id=run_id,
            task_id=task_id,
            depends_on_task_id=uid(),
        ),
        TaskAttempt(
            id=attempt_id,
            run_id=run_id,
            task_id=task_id,
            attempt_no=1,
            worker_id=worker_id,
            input_json={"context_version": 1},
        ),
        ExecutionEvent(
            run_id=run_id,
            task_id=task_id,
            event_type="TASK_CREATED",
            source="ORCHESTRATOR",
            payload_json={"required": True},
            dedupe_key="run:task:created",
        ),
        Checkpoint(
            run_id=run_id,
            sequence_no=1,
            kind=CheckpointKind.DECOMPOSITION_COMMITTED,
            payload_hash=HASH,
            runtime_version="evolution/0.1 camel/0.2.84",
        ),
        ToolExecution(
            run_id=run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            tool_name="read_file",
            tool_version="1",
            policy=ToolPolicy.READ_ONLY,
            idempotency_key="read:source.py:v1",
            args_json={"path": "source.py"},
            args_hash=HASH,
        ),
        WorkerSpec(
            id=spec_id,
            name="Python implementer",
            agent_type="implementer",
            description="Writes tested Python",
            capabilities={"python": 0.9},
            supported_task_types=["implementation"],
            tools=[{"name": "read_file", "policy": "READ_ONLY"}],
            model={"platform": "openai", "profile": "default"},
            concurrency={"max_concurrency": 1},
            permissions={"workspace_write": True},
            runtime_factory_key="software.python_implementer",
            cold_start_prior={"quality": 0.7},
        ),
        RunWorker(
            run_id=run_id,
            worker_spec_id=spec_id,
            worker_spec_version=1,
            joined_reason="selected for implementation",
        ),
        WorkerMetrics(
            worker_spec_id=spec_id,
            worker_spec_version=1,
            task_type="implementation",
            total_attempts=2,
            success_count=1,
            failure_count=1,
            total_tokens=100,
            total_cost=0.25,
            quality_score_sum=80,
        ),
        Approval(
            run_id=run_id,
            task_id=task_id,
            reason="side effect requires approval",
            requested_by="orchestrator",
            expires_at=now + timedelta(hours=1),
        ),
        Artifact(
            run_id=run_id,
            task_id=task_id,
            producer_attempt_id=attempt_id,
            path="artifacts/result.json",
            artifact_type="application/json",
            content_hash=HASH,
            size=42,
            metadata_json={"validated": True},
        ),
    ]


@pytest.mark.parametrize(
    ("enum_type", "expected"),
    [
        (RunStatus, ["CREATED", "PLANNING", "RUNNING", "PAUSING", "PAUSED", "WAITING_APPROVAL", "RECOVERING", "SUCCEEDED", "FAILED", "CANCELLED"]),
        (TaskStatus, ["CREATED", "READY", "BLOCKED", "DISPATCH_READY", "RUNNING", "WAITING_APPROVAL", "SUCCEEDED", "FAILED", "CANCELLED", "UNKNOWN"]),
        (AttemptStatus, ["CREATED", "DISPATCH_READY", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED", "UNKNOWN"]),
        (ToolExecutionStatus, ["PLANNED", "RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"]),
        (CheckpointKind, ["DECOMPOSITION_COMMITTED", "BEFORE_DISPATCH", "WORKER_RESULT_RECORDED", "RECOVERY_APPLIED", "COMPOSITION_COMMITTED", "MANUAL_PAUSE", "APPROVAL_WAIT", "RUN_TERMINAL"]),
        (ApprovalStatus, ["PENDING", "APPROVED", "REJECTED", "EXPIRED", "CANCELLED"]),
        (WorkerStatus, ["PROPOSED", "ACTIVE", "DRAINING", "REMOVED", "FAILED", "QUARANTINED"]),
        (ToolPolicy, ["READ_ONLY", "IDEMPOTENT", "SIDE_EFFECT"]),
    ],
)
def test_enum_values_are_stable_strings(enum_type, expected):
    assert [item.value for item in enum_type] == expected
    assert all(isinstance(item.value, str) for item in enum_type)


@pytest.mark.parametrize("entity", build_entities())
def test_every_entity_supports_json_round_trip(entity):
    serialized = entity.to_json()
    restored = type(entity).from_json(serialized)

    assert restored == entity
    assert restored.SERIALIZATION_SCHEMA_VERSION == DOMAIN_SCHEMA_VERSION == 1


def test_defaults_are_utc_and_enum_is_serialized_as_string():
    run = Run(goal="goal", runtime_version="runtime")

    assert run.created_at.tzinfo is timezone.utc
    assert '"status":"CREATED"' in run.to_json()
    assert run.from_json(run.to_json()).created_at.tzinfo is timezone.utc


@pytest.mark.parametrize(
    "factory",
    [
        lambda: Run(goal=" ", runtime_version="runtime"),
        lambda: Run(goal="goal", runtime_version="runtime", created_at=datetime.now()),
        lambda: DurableTask(run_id="not-a-uuid", content="x", original_content="x"),
        lambda: DurableTask(run_id=uid(), content="x", original_content="x", quality_score=101),
        lambda: TaskAttempt(run_id=uid(), task_id=uid(), attempt_no=0, worker_id=uid()),
        lambda: Checkpoint(run_id=uid(), sequence_no=0, kind=CheckpointKind.BEFORE_DISPATCH, payload_hash=HASH, runtime_version="runtime"),
        lambda: ToolExecution(run_id=uid(), task_id=uid(), attempt_id=uid(), tool_name="tool", tool_version="1", policy=ToolPolicy.READ_ONLY, idempotency_key=" ", args_hash=HASH),
        lambda: Artifact(run_id=uid(), path="x", artifact_type="text", content_hash="bad", size=1),
        lambda: Artifact(run_id=uid(), path="x", artifact_type="text", content_hash=HASH, size=-1),
        lambda: WorkerMetrics(worker_spec_id=uid(), worker_spec_version=1, task_type="x", total_attempts=-1),
        lambda: WorkerMetrics(worker_spec_id=uid(), worker_spec_version=1, task_type="x", total_attempts=1, success_count=2),
        lambda: WorkerSpec(name="w", agent_type="generalist", description="d", capabilities={"python": 1.1}, runtime_factory_key="factory"),
    ],
)
def test_invalid_entity_fields_are_rejected(factory):
    with pytest.raises((ValidationError, ValueError)):
        factory()


def test_task_rejects_self_parent_and_dependency_rejects_self_edge():
    task_id = uid()
    run_id = uid()
    with pytest.raises(ValidationError, match="own parent"):
        DurableTask(
            id=task_id,
            run_id=run_id,
            parent_task_id=task_id,
            content="x",
            original_content="x",
        )
    with pytest.raises(ValidationError, match="depend on itself"):
        TaskDependency(
            run_id=run_id,
            task_id=task_id,
            depends_on_task_id=task_id,
        )


def test_dependency_validation_requires_same_run_and_matching_endpoints():
    task = DurableTask(
        run_id=uid(), content="task", original_content="task"
    )
    depends_on = DurableTask(
        run_id=uid(), content="dependency", original_content="dependency"
    )
    dependency = TaskDependency(
        run_id=task.run_id,
        task_id=task.id,
        depends_on_task_id=depends_on.id,
    )

    with pytest.raises(ValueError, match="same run"):
        validate_task_dependency(dependency, task, depends_on)


def test_attempt_number_uniqueness_validation():
    run_id, task_id = uid(), uid()
    attempts = [
        TaskAttempt(run_id=run_id, task_id=task_id, attempt_no=1, worker_id=uid()),
        TaskAttempt(run_id=run_id, task_id=task_id, attempt_no=1, worker_id=uid()),
    ]

    with pytest.raises(ValueError, match="duplicate attempt_no"):
        validate_attempt_numbers(attempts)


def test_task_graph_rejects_cycles():
    run_id = uid()
    first = DurableTask(run_id=run_id, content="a", original_content="a")
    second = DurableTask(run_id=run_id, content="b", original_content="b")
    dependencies = [
        TaskDependency(run_id=run_id, task_id=first.id, depends_on_task_id=second.id),
        TaskDependency(run_id=run_id, task_id=second.id, depends_on_task_id=first.id),
    ]

    with pytest.raises(ValueError, match="cycle"):
        validate_task_graph([first, second], dependencies)


@pytest.mark.parametrize("runtime_value", [object(), lambda: None])
def test_runtime_objects_are_rejected_from_json_fields(runtime_value):
    with pytest.raises(ValidationError):
        Run(
            goal="goal",
            runtime_version="runtime",
            config_json={"runtime_object": runtime_value},
        )


def test_worker_spec_does_not_mix_historical_metrics():
    with pytest.raises(ValidationError, match="historical_performance"):
        WorkerSpec(
            name="worker",
            agent_type="generalist",
            description="worker",
            runtime_factory_key="factory",
            historical_performance={"success": 1},
        )
