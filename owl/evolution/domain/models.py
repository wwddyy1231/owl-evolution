"""Persistence-oriented domain entities with no CAMEL runtime objects."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Annotated, ClassVar, Literal, Optional, TypeVar
from uuid import UUID, uuid4

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    model_validator,
)

from .enums import (
    ApprovalStatus,
    AttemptStatus,
    CapacityReservationStatus,
    CheckpointKind,
    DrainStatus,
    RegistryWorkerStatus,
    RunStatus,
    TaskStatus,
    ToolExecutionStatus,
    ToolPolicy,
    WorkerStatus,
)

DOMAIN_SCHEMA_VERSION = 1
_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def utc_now() -> datetime:
    """Return an aware UTC timestamp."""

    return datetime.now(timezone.utc)


def new_uuid() -> str:
    return str(uuid4())


def _uuid_string(value: str) -> str:
    try:
        parsed = UUID(value)
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError("must be a UUID string") from exc
    canonical = str(parsed)
    if value.lower() != canonical:
        raise ValueError("must be a canonical UUID string")
    return canonical


def _non_empty(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("must not be empty")
    return value


def _sha256(value: str) -> str:
    value = value.lower()
    if not _SHA256_PATTERN.fullmatch(value):
        raise ValueError("must be a 64-character SHA-256 hex digest")
    return value


def _utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)


UUIDString = Annotated[str, AfterValidator(_uuid_string)]
NonEmptyString = Annotated[str, AfterValidator(_non_empty)]
Sha256 = Annotated[str, AfterValidator(_sha256)]
UtcDateTime = Annotated[datetime, AfterValidator(_utc_datetime)]

ModelT = TypeVar("ModelT", bound="DomainModel")


class DomainModel(BaseModel):
    """Immutable, JSON-safe base for persisted domain facts."""

    SERIALIZATION_SCHEMA_VERSION: ClassVar[int] = DOMAIN_SCHEMA_VERSION
    model_config = ConfigDict(extra="forbid", frozen=True)

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls: type[ModelT], value: str) -> ModelT:
        return cls.model_validate_json(value)


def _validate_lifecycle_times(
    created_at: datetime,
    updated_at: datetime,
    started_at: Optional[datetime] = None,
    finished_at: Optional[datetime] = None,
) -> None:
    if updated_at < created_at:
        raise ValueError("updated_at must not precede created_at")
    if started_at is not None and started_at < created_at:
        raise ValueError("started_at must not precede created_at")
    if finished_at is not None:
        lower_bound = started_at or created_at
        if finished_at < lower_bound:
            raise ValueError("finished_at must not precede lifecycle start")


class Run(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    goal: NonEmptyString
    scenario: NonEmptyString = "software_project"
    status: RunStatus = RunStatus.CREATED
    version: int = Field(default=0, ge=0)
    owner_id: Optional[NonEmptyString] = None
    lease_expires_at: Optional[UtcDateTime] = None
    runtime_version: NonEmptyString
    config_json: dict[str, JsonValue] = Field(default_factory=dict)
    final_result: Optional[str] = None
    error: Optional[str] = None
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    started_at: Optional[UtcDateTime] = None
    finished_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_lifecycle(self) -> Run:
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            self.started_at,
            self.finished_at,
        )
        return self


class DurableTask(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    parent_task_id: Optional[UUIDString] = None
    task_type: Optional[NonEmptyString] = None
    content: NonEmptyString
    original_content: NonEmptyString
    status: TaskStatus = TaskStatus.CREATED
    required: bool = True
    result: Optional[str] = None
    result_hash: Optional[Sha256] = None
    failure_count: int = Field(default=0, ge=0)
    assigned_worker_id: Optional[UUIDString] = None
    quality_score: Optional[int] = Field(default=None, ge=0, le=100)
    additional_info_json: dict[str, JsonValue] = Field(default_factory=dict)
    position: int = Field(default=0, ge=0)
    version: int = Field(default=0, ge=0)
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    started_at: Optional[UtcDateTime] = None
    finished_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_task(self) -> DurableTask:
        if self.parent_task_id == self.id:
            raise ValueError("task must not be its own parent")
        if self.result_hash is not None and self.result is None:
            raise ValueError("result_hash requires a result")
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            self.started_at,
            self.finished_at,
        )
        return self


class TaskDependency(DomainModel):
    run_id: UUIDString
    task_id: UUIDString
    depends_on_task_id: UUIDString
    is_required: bool = True

    @model_validator(mode="after")
    def reject_self_dependency(self) -> TaskDependency:
        if self.task_id == self.depends_on_task_id:
            raise ValueError("task must not depend on itself")
        return self


class TaskAttempt(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    task_id: UUIDString
    attempt_no: int = Field(gt=0)
    worker_id: UUIDString
    status: AttemptStatus = AttemptStatus.CREATED
    recovery_strategy: Optional[NonEmptyString] = None
    input_json: dict[str, JsonValue] = Field(default_factory=dict)
    output: Optional[str] = None
    error_type: Optional[str] = None
    error_message: Optional[str] = None
    token_usage_json: Optional[dict[str, int]] = None
    started_at: Optional[UtcDateTime] = None
    heartbeat_at: Optional[UtcDateTime] = None
    finished_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_attempt(self) -> TaskAttempt:
        if self.token_usage_json is not None and any(
            value < 0 for value in self.token_usage_json.values()
        ):
            raise ValueError("token usage values must not be negative")
        if (
            self.started_at is not None
            and self.heartbeat_at is not None
            and self.heartbeat_at < self.started_at
        ):
            raise ValueError("heartbeat_at must not precede started_at")
        if self.finished_at is not None:
            if self.started_at is None:
                raise ValueError("finished_at requires started_at")
            if self.finished_at < self.started_at:
                raise ValueError("finished_at must not precede started_at")
        return self


class ExecutionEvent(DomainModel):
    id: Optional[int] = Field(default=None, gt=0)
    event_id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    task_id: Optional[UUIDString] = None
    attempt_id: Optional[UUIDString] = None
    worker_id: Optional[UUIDString] = None
    event_type: NonEmptyString
    source: Literal[
        "ORCHESTRATOR", "CAMEL_CALLBACK", "ADAPTER", "TOOL", "USER"
    ]
    payload_json: dict[str, JsonValue] = Field(default_factory=dict)
    dedupe_key: NonEmptyString
    created_at: UtcDateTime = Field(default_factory=utc_now)


class Checkpoint(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    sequence_no: int = Field(gt=0)
    kind: CheckpointKind
    task_id: Optional[UUIDString] = None
    attempt_id: Optional[UUIDString] = None
    payload_json: dict[str, JsonValue] = Field(default_factory=dict)
    payload_hash: Sha256
    schema_version: int = Field(default=1, gt=0)
    runtime_version: NonEmptyString
    is_valid: bool = True
    created_at: UtcDateTime = Field(default_factory=utc_now)


class ToolExecution(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    task_id: UUIDString
    attempt_id: UUIDString
    tool_name: NonEmptyString
    tool_version: NonEmptyString
    policy: ToolPolicy
    idempotency_key: NonEmptyString
    args_json: dict[str, JsonValue] = Field(default_factory=dict)
    args_hash: Sha256
    status: ToolExecutionStatus = ToolExecutionStatus.PLANNED
    result_json: Optional[JsonValue] = None
    result_hash: Optional[Sha256] = None
    error: Optional[str] = None
    external_ref: Optional[str] = None
    reconcile_status: Optional[str] = None
    planned_at: UtcDateTime = Field(default_factory=utc_now)
    started_at: Optional[UtcDateTime] = None
    finished_at: Optional[UtcDateTime] = None
    updated_at: UtcDateTime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_tool_execution(self) -> ToolExecution:
        if self.result_hash is not None and self.result_json is None:
            raise ValueError("result_hash requires result_json")
        if self.updated_at < self.planned_at:
            raise ValueError("updated_at must not precede planned_at")
        if self.started_at is not None and self.started_at < self.planned_at:
            raise ValueError("started_at must not precede planned_at")
        if self.finished_at is not None:
            lower_bound = self.started_at or self.planned_at
            if self.finished_at < lower_bound:
                raise ValueError("finished_at must not precede execution")
        return self


class WorkerSpec(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    name: NonEmptyString
    version: int = Field(default=1, gt=0)
    agent_type: NonEmptyString
    description: NonEmptyString
    capabilities: dict[str, float] = Field(default_factory=dict)
    supported_task_types: list[NonEmptyString] = Field(default_factory=list)
    tools: list[dict[str, JsonValue]] = Field(default_factory=list)
    model: dict[str, JsonValue] = Field(default_factory=dict)
    cost: dict[str, JsonValue] = Field(default_factory=dict)
    concurrency: dict[str, JsonValue] = Field(default_factory=dict)
    permissions: dict[str, JsonValue] = Field(default_factory=dict)
    runtime_factory_key: NonEmptyString
    cold_start_prior: dict[str, float] = Field(default_factory=dict)
    enabled: bool = True
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_spec(self) -> WorkerSpec:
        if any(not 0 <= value <= 1 for value in self.capabilities.values()):
            raise ValueError("capability proficiency must be between 0 and 1")
        if any(not 0 <= value <= 1 for value in self.cold_start_prior.values()):
            raise ValueError("cold-start priors must be between 0 and 1")
        _validate_lifecycle_times(self.created_at, self.updated_at)
        return self


class RunWorker(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    worker_spec_id: UUIDString
    worker_spec_version: int = Field(gt=0)
    runtime_worker_id: Optional[NonEmptyString] = None
    status: WorkerStatus = WorkerStatus.PROPOSED
    joined_reason: NonEmptyString
    removed_reason: Optional[str] = None
    version: int = Field(default=0, ge=0)
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    activated_at: Optional[UtcDateTime] = None
    removed_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_membership(self) -> RunWorker:
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            self.activated_at,
            self.removed_at,
        )
        return self


class RegistryWorker(DomainModel):
    """Stable worker identity and global lifecycle state."""

    worker_id: UUIDString
    current_spec_version: int = Field(gt=0)
    status: RegistryWorkerStatus = RegistryWorkerStatus.ACTIVE
    config_source: NonEmptyString
    metadata_json: dict[str, JsonValue] = Field(default_factory=dict)
    version: int = Field(default=0, ge=0)
    capacity_version: int = Field(default=0, ge=0)
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    draining_since: Optional[UtcDateTime] = None
    retired_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_registry_worker(self) -> RegistryWorker:
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            self.draining_since,
            self.retired_at,
        )
        if self.status is RegistryWorkerStatus.DRAINING:
            if self.draining_since is None:
                raise ValueError("draining worker requires draining_since")
        if self.status is RegistryWorkerStatus.RETIRED:
            if self.retired_at is None:
                raise ValueError("retired worker requires retired_at")
        return self


class CapabilityTag(DomainModel):
    tag: NonEmptyString
    category: NonEmptyString
    description: NonEmptyString
    created_at: UtcDateTime = Field(default_factory=utc_now)


class CapacityReservation(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    worker_id: UUIDString
    run_worker_id: Optional[UUIDString] = None
    attempt_id: Optional[UUIDString] = None
    status: CapacityReservationStatus = CapacityReservationStatus.RESERVED
    created_at: UtcDateTime = Field(default_factory=utc_now)
    released_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_reservation(self) -> CapacityReservation:
        if self.released_at is not None and self.released_at < self.created_at:
            raise ValueError("released_at must not precede created_at")
        if (
            self.status is CapacityReservationStatus.RELEASED
            and self.released_at is None
        ):
            raise ValueError("released reservation requires released_at")
        return self


class WorkerCapacity(DomainModel):
    worker_id: UUIDString
    max_concurrency: int = Field(gt=0)
    current_active_attempts: int = Field(ge=0)
    reserved_capacity: int = Field(ge=0)
    available_capacity: int = Field(ge=0)
    capacity_version: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_capacity(self) -> WorkerCapacity:
        expected = max(
            0,
            self.max_concurrency
            - self.current_active_attempts
            - self.reserved_capacity,
        )
        if self.available_capacity != expected:
            raise ValueError("available_capacity is inconsistent")
        return self


class WorkerDrain(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    worker_id: UUIDString
    command_id: UUIDString
    target_status: RegistryWorkerStatus
    status: DrainStatus = DrainStatus.DRAINING
    reason: NonEmptyString
    version: int = Field(default=0, ge=0)
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    deadline_at: Optional[UtcDateTime] = None
    completed_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_drain(self) -> WorkerDrain:
        if self.target_status not in {
            RegistryWorkerStatus.INACTIVE,
            RegistryWorkerStatus.RETIRED,
        }:
            raise ValueError("drain target must be INACTIVE or RETIRED")
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            None,
            self.completed_at,
        )
        if self.deadline_at is not None and self.deadline_at < self.created_at:
            raise ValueError("deadline_at must not precede created_at")
        return self


class RegistryEvent(DomainModel):
    id: Optional[int] = Field(default=None, gt=0)
    event_id: UUIDString = Field(default_factory=new_uuid)
    worker_id: UUIDString
    event_type: NonEmptyString
    command_id: UUIDString
    payload_json: dict[str, JsonValue] = Field(default_factory=dict)
    created_at: UtcDateTime = Field(default_factory=utc_now)


class WorkerMetrics(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    worker_spec_id: UUIDString
    worker_spec_version: int = Field(gt=0)
    task_type: NonEmptyString
    total_attempts: int = Field(default=0, ge=0)
    success_count: int = Field(default=0, ge=0)
    failure_count: int = Field(default=0, ge=0)
    unknown_count: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    total_cost: float = Field(default=0.0, ge=0)
    total_duration_seconds: float = Field(default=0.0, ge=0)
    quality_score_sum: float = Field(default=0.0, ge=0)
    watermark_event_id: Optional[UUIDString] = None
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_metrics(self) -> WorkerMetrics:
        classified = self.success_count + self.failure_count + self.unknown_count
        if classified > self.total_attempts:
            raise ValueError("classified attempts exceed total_attempts")
        if self.quality_score_sum > self.total_attempts * 100:
            raise ValueError("quality_score_sum exceeds possible maximum")
        _validate_lifecycle_times(self.created_at, self.updated_at)
        return self


class ScoringPolicyVersion(DomainModel):
    """Immutable, persisted inputs for a reproducible capability score."""

    policy_id: NonEmptyString
    version: int = Field(gt=0)
    weights: dict[str, float]
    priors: dict[str, float]
    parameters: dict[str, float]
    formula_hash: Sha256
    created_at: UtcDateTime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_policy(self) -> ScoringPolicyVersion:
        required_weights = {
            "success",
            "quality",
            "reliability",
            "latency",
            "cost",
            "capability_fit",
        }
        required_priors = {"success", "quality", "reliability"}
        required_parameters = {
            "bayesian_strength",
            "minimum_sample_size",
            "full_confidence_sample_size",
            "confidence_floor",
            "target_latency_seconds",
            "target_cost",
        }
        if set(self.weights) != required_weights:
            raise ValueError("scoring weights have unsupported or missing dimensions")
        if set(self.priors) != required_priors:
            raise ValueError("scoring priors have unsupported or missing dimensions")
        if set(self.parameters) != required_parameters:
            raise ValueError("scoring parameters have unsupported or missing values")
        if not self.weights or any(value < 0 for value in self.weights.values()):
            raise ValueError("scoring weights must be non-negative and non-empty")
        if abs(sum(self.weights.values()) - 1.0) > 1e-9:
            raise ValueError("scoring weights must sum to 1")
        if any(not 0 <= value <= 1 for value in self.priors.values()):
            raise ValueError("scoring priors must be between 0 and 1")
        if any(value < 0 for value in self.parameters.values()):
            raise ValueError("scoring parameters must not be negative")
        if not 0 <= self.parameters["confidence_floor"] <= 1:
            raise ValueError("confidence_floor must be between 0 and 1")
        for name in (
            "bayesian_strength",
            "minimum_sample_size",
            "full_confidence_sample_size",
            "target_latency_seconds",
            "target_cost",
        ):
            if self.parameters[name] <= 0:
                raise ValueError(f"{name} must be positive")
        return self


class WorkerMetricsSnapshot(DomainModel):
    """An immutable evaluation tied to one policy and event watermark."""

    id: UUIDString = Field(default_factory=new_uuid)
    worker_spec_id: UUIDString
    worker_spec_version: int = Field(gt=0)
    task_category: NonEmptyString
    raw_metrics: dict[str, JsonValue]
    normalized_metrics: dict[str, JsonValue]
    capability_score: Optional[float] = Field(default=None, ge=0, le=100)
    evaluation_status: Literal["EVALUATED", "INSUFFICIENT_DATA", "NO_DATA"]
    confidence: float = Field(ge=0, le=1)
    sample_count: int = Field(ge=0)
    scoring_policy_id: NonEmptyString
    scoring_policy_version: int = Field(gt=0)
    metrics_spec_version: int = Field(gt=0)
    metrics_watermark: int = Field(ge=0)
    source_event_ids: list[int] = Field(default_factory=list)
    observed_from: Optional[UtcDateTime] = None
    observed_through: Optional[UtcDateTime] = None
    evaluated_at: UtcDateTime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_snapshot(self) -> WorkerMetricsSnapshot:
        if self.source_event_ids != sorted(set(self.source_event_ids)):
            raise ValueError("source_event_ids must be sorted and unique")
        if any(event_id <= 0 for event_id in self.source_event_ids):
            raise ValueError("source_event_ids must be positive")
        if self.source_event_ids and self.source_event_ids[-1] > self.metrics_watermark:
            raise ValueError("source event exceeds metrics watermark")
        if self.observed_from and self.observed_through:
            if self.observed_through < self.observed_from:
                raise ValueError("observed_through must not precede observed_from")
        if self.evaluation_status == "EVALUATED" and self.capability_score is None:
            raise ValueError("evaluated snapshot requires capability_score")
        if self.evaluation_status != "EVALUATED" and self.capability_score is not None:
            raise ValueError("non-evaluated snapshot must not have capability_score")
        return self


class Approval(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    task_id: Optional[UUIDString] = None
    tool_execution_id: Optional[UUIDString] = None
    status: ApprovalStatus = ApprovalStatus.PENDING
    reason: NonEmptyString
    requested_by: NonEmptyString
    resolved_by: Optional[str] = None
    decision_note: Optional[str] = None
    expires_at: Optional[UtcDateTime] = None
    created_at: UtcDateTime = Field(default_factory=utc_now)
    updated_at: UtcDateTime = Field(default_factory=utc_now)
    resolved_at: Optional[UtcDateTime] = None

    @model_validator(mode="after")
    def validate_approval(self) -> Approval:
        _validate_lifecycle_times(
            self.created_at,
            self.updated_at,
            None,
            self.resolved_at,
        )
        if self.expires_at is not None and self.expires_at < self.created_at:
            raise ValueError("expires_at must not precede created_at")
        if self.status is ApprovalStatus.PENDING and self.resolved_at is not None:
            raise ValueError("pending approval must not have resolved_at")
        return self


class Artifact(DomainModel):
    id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    task_id: Optional[UUIDString] = None
    producer_attempt_id: Optional[UUIDString] = None
    path: NonEmptyString
    artifact_type: NonEmptyString
    content_hash: Sha256
    size: int = Field(ge=0)
    metadata_json: dict[str, JsonValue] = Field(default_factory=dict)
    created_at: UtcDateTime = Field(default_factory=utc_now)


def validate_task_dependency(
    dependency: TaskDependency,
    task: DurableTask,
    depends_on: DurableTask,
) -> None:
    """Validate identities and same-run membership for a dependency edge."""

    if dependency.task_id != task.id:
        raise ValueError("dependency task_id does not match task")
    if dependency.depends_on_task_id != depends_on.id:
        raise ValueError("dependency target does not match depends_on task")
    if len({dependency.run_id, task.run_id, depends_on.run_id}) != 1:
        raise ValueError("dependency endpoints must belong to the same run")


def validate_attempt_numbers(attempts: list[TaskAttempt]) -> None:
    """Enforce the domain-level `(task_id, attempt_no)` uniqueness rule."""

    seen: set[tuple[str, int]] = set()
    for attempt in attempts:
        key = (attempt.task_id, attempt.attempt_no)
        if key in seen:
            raise ValueError("duplicate attempt_no for task")
        seen.add(key)


def validate_task_graph(
    tasks: list[DurableTask], dependencies: list[TaskDependency]
) -> None:
    """Validate same-run edges, endpoint existence, and acyclicity."""

    task_by_id = {task.id: task for task in tasks}
    if len(task_by_id) != len(tasks):
        raise ValueError("duplicate task id")
    graph: dict[str, set[str]] = {task.id: set() for task in tasks}
    for dependency in dependencies:
        task = task_by_id.get(dependency.task_id)
        depends_on = task_by_id.get(dependency.depends_on_task_id)
        if task is None or depends_on is None:
            raise ValueError("dependency references an unknown task")
        validate_task_dependency(dependency, task, depends_on)
        graph[task.id].add(depends_on.id)

    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(task_id: str) -> None:
        if task_id in visiting:
            raise ValueError("task dependency graph contains a cycle")
        if task_id in visited:
            return
        visiting.add(task_id)
        for dependency_id in graph[task_id]:
            visit(dependency_id)
        visiting.remove(task_id)
        visited.add(task_id)

    for task_id in graph:
        visit(task_id)
