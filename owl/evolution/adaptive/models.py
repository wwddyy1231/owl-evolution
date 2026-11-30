"""Immutable models used by deterministic adaptive workforce planning."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator


def _uid() -> str:
    return str(uuid4())


def _now() -> datetime:
    return datetime.now(timezone.utc)


class AdaptiveModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, use_enum_values=False)


class TaskComplexity(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class RequirementStatus(str, Enum):
    READY = "READY"
    NEEDS_CLARIFICATION = "NEEDS_CLARIFICATION"


class CapabilityLevel(str, Enum):
    REQUIRED = "REQUIRED"
    PREFERRED = "PREFERRED"
    OPTIONAL = "OPTIONAL"


class PlanStatus(str, Enum):
    FEASIBLE = "FEASIBLE"
    INFEASIBLE = "INFEASIBLE"
    NEEDS_CLARIFICATION = "NEEDS_CLARIFICATION"


class MetricsEvidence(str, Enum):
    VERIFIED = "VERIFIED"
    SMALL_SAMPLE = "SMALL_SAMPLE"
    NO_DATA = "NO_DATA"
    STALE = "STALE"
    UNAVAILABLE = "UNAVAILABLE"


class CapabilityRequirement(AdaptiveModel):
    tag: str = Field(min_length=1, max_length=64)
    level: CapabilityLevel
    weight: float = Field(default=1.0, gt=0)
    minimum_proficiency: float = Field(default=0.0, ge=0, le=1)
    depends_on: tuple[str, ...] = ()
    rationale: str = Field(min_length=1)


class TaskRequirements(AdaptiveModel):
    id: str = Field(default_factory=_uid)
    run_id: str
    task_id: str
    version: int = Field(gt=0)
    task_version: int = Field(ge=0)
    status: RequirementStatus
    task_category: str
    capabilities: tuple[CapabilityRequirement, ...]
    complexity: TaskComplexity
    complexity_evidence: tuple[str, ...]
    expected_duration_seconds: float | None = Field(default=None, gt=0)
    expected_token_budget: int | None = Field(default=None, gt=0)
    expected_cost_budget: float | None = Field(default=None, gt=0)
    required_worker_count: int = Field(default=1, gt=0)
    parallelism: int = Field(default=1, gt=0)
    dependency_constraints: tuple[str, ...] = ()
    security_requirements: dict[str, bool] = Field(default_factory=dict)
    confidence: float = Field(ge=0, le=1)
    input_hash: str = Field(min_length=64, max_length=64)
    created_at: datetime = Field(default_factory=_now)

    @model_validator(mode="after")
    def validate_requirements(self) -> TaskRequirements:
        tags = [item.tag for item in self.capabilities]
        if len(tags) != len(set(tags)):
            raise ValueError("capability requirements must be unique")
        if self.parallelism > self.required_worker_count:
            raise ValueError("parallelism cannot exceed required_worker_count")
        return self

    def by_level(self, level: CapabilityLevel) -> tuple[CapabilityRequirement, ...]:
        return tuple(item for item in self.capabilities if item.level is level)


class ResourceConstraints(AdaptiveModel):
    min_team_size: int = Field(default=1, gt=0)
    max_team_size: int = Field(default=4, gt=0)
    max_concurrency: int | None = Field(default=None, gt=0)
    token_budget: int | None = Field(default=None, gt=0)
    cost_budget: float | None = Field(default=None, gt=0)
    time_budget_seconds: float | None = Field(default=None, gt=0)
    required_permissions: dict[str, bool] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_team_bounds(self) -> ResourceConstraints:
        if self.min_team_size > self.max_team_size:
            raise ValueError("min_team_size cannot exceed max_team_size")
        return self


class PlanningPolicyVersion(AdaptiveModel):
    policy_id: str = "deterministic-team-composition"
    version: int = Field(default=1, gt=0)
    algorithm: str = "greedy-capability-cover"
    parameters: dict[str, float] = Field(
        default_factory=lambda: {
            "coordination_cost_per_member": 0.05,
            "minimum_metrics_confidence": 0.5,
            "minimum_verified_samples": 5.0,
            "unverified_evidence_score": 0.5,
        }
    )
    policy_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    created_at: datetime = Field(default_factory=_now)

    @model_validator(mode="after")
    def validate_policy(self) -> PlanningPolicyVersion:
        required = {
            "coordination_cost_per_member",
            "minimum_metrics_confidence",
            "minimum_verified_samples",
            "unverified_evidence_score",
        }
        if set(self.parameters) != required:
            raise ValueError("planning policy parameters are incomplete or unsupported")
        if any(value < 0 for value in self.parameters.values()):
            raise ValueError("planning policy parameters must be non-negative")
        for name in ("minimum_metrics_confidence", "unverified_evidence_score"):
            if self.parameters[name] > 1:
                raise ValueError(f"{name} must be between 0 and 1")
        return self


class PlanMember(AdaptiveModel):
    worker_id: str
    worker_spec_version: int = Field(gt=0)
    role: str
    covered_capabilities: tuple[str, ...]
    declared_fit: float = Field(ge=0, le=1)
    metrics_evidence: MetricsEvidence
    metrics_snapshot_ids: tuple[str, ...] = ()
    metrics_watermarks: tuple[int, ...] = ()
    scoring_policy_refs: tuple[str, ...] = ()
    capacity_version: int = Field(ge=0)
    available_capacity: int = Field(ge=0)
    expected_cost: float = Field(ge=0)
    expected_duration_seconds: float = Field(gt=0)
    rationale: tuple[str, ...]


class CapabilityCoverage(AdaptiveModel):
    required: tuple[str, ...]
    covered: tuple[str, ...]
    missing: tuple[str, ...]
    preferred_covered: tuple[str, ...]
    ratio: float = Field(ge=0, le=1)


class AdaptiveWorkforcePlan(AdaptiveModel):
    id: str = Field(default_factory=_uid)
    run_id: str
    task_id: str
    plan_version: int = Field(gt=0)
    requirement_id: str
    requirement_version: int = Field(gt=0)
    task_version: int = Field(ge=0)
    planning_policy_id: str
    planning_policy_version: int = Field(gt=0)
    previous_plan_id: str | None = None
    trigger_reason: str | None = None
    status: PlanStatus
    team_members: tuple[PlanMember, ...]
    capability_coverage: CapabilityCoverage
    expected_cost: float = Field(ge=0)
    expected_token_budget: int = Field(ge=0)
    expected_duration_seconds: float = Field(ge=0)
    concurrency: int = Field(ge=0)
    constraints: ResourceConstraints
    constraint_conflicts: tuple[str, ...] = ()
    planning_rationale: tuple[str, ...]
    confidence: float = Field(ge=0, le=1)
    registry_watermark: int = Field(ge=0)
    dependency_versions: dict[str, int] = Field(default_factory=dict)
    input_hash: str = Field(min_length=64, max_length=64)
    created_at: datetime = Field(default_factory=_now)


class PlanValidation(AdaptiveModel):
    plan_id: str
    valid: bool
    stale_reasons: tuple[str, ...]
    checked_at: datetime = Field(default_factory=_now)


class ReplanningEvent(AdaptiveModel):
    id: str = Field(default_factory=_uid)
    run_id: str
    task_id: str
    previous_plan_id: str
    new_plan_id: str
    trigger_reason: str
    affected_task_ids: tuple[str, ...]
    diff: dict[str, Any]
    created_at: datetime = Field(default_factory=_now)


class PlanningResult(AdaptiveModel):
    requirements: TaskRequirements
    plan: AdaptiveWorkforcePlan
    already_applied: bool = False
    operation: Literal["PLAN", "REPLAN"]
