"""Immutable T9 candidate, authorization, and assignment records."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def new_id() -> str:
    return str(uuid4())


class AssignmentModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, use_enum_values=False)


class CandidateSetStatus(str, Enum):
    READY = "READY"
    INSUFFICIENT_CANDIDATES = "INSUFFICIENT_CANDIDATES"
    NO_ELIGIBLE_CANDIDATES = "NO_ELIGIBLE_CANDIDATES"


class AuthorizationStatus(str, Enum):
    ISSUED = "ISSUED"
    CONSUMED = "CONSUMED"
    EXPIRED = "EXPIRED"
    REVOKED = "REVOKED"


class AssignmentStatus(str, Enum):
    COMMITTED = "COMMITTED"
    DISPATCH_UNKNOWN = "DISPATCH_UNKNOWN"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ExclusionReason(str, Enum):
    NOT_IN_ADAPTIVE_PLAN = "NOT_IN_ADAPTIVE_PLAN"
    RUN_WORKER_INACTIVE = "RUN_WORKER_INACTIVE"
    WORKER_INACTIVE = "WORKER_INACTIVE"
    WORKER_DRAINING = "WORKER_DRAINING"
    WORKER_RETIRED = "WORKER_RETIRED"
    SPEC_VERSION_MISMATCH = "SPEC_VERSION_MISMATCH"
    TASK_TYPE_UNSUPPORTED = "TASK_TYPE_UNSUPPORTED"
    CAPABILITY_MISMATCH = "CAPABILITY_MISMATCH"
    PERMISSION_DENIED = "PERMISSION_DENIED"
    CAPACITY_EXHAUSTED = "CAPACITY_EXHAUSTED"
    CAPACITY_VERSION_MISMATCH = "CAPACITY_VERSION_MISMATCH"
    METRICS_STALE = "METRICS_STALE"
    METRICS_POLICY_MISMATCH = "METRICS_POLICY_MISMATCH"
    PLAN_EXPIRED = "PLAN_EXPIRED"
    REASSIGNMENT_EXCLUDED = "REASSIGNMENT_EXCLUDED"


class RankingPolicyVersion(AssignmentModel):
    policy_id: str = "t9-top-k"
    version: int = Field(default=1, gt=0)
    algorithm: str = "t6-score-deterministic-top-k"
    default_k: int = Field(default=3, gt=0)
    minimum_candidate_count: int = Field(default=1, gt=0)
    authorization_ttl_seconds: int = Field(default=300, gt=0)
    cold_start_score: float = Field(default=75.0, ge=0, le=100)
    policy_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    created_at: datetime = Field(default_factory=utc_now)


class Candidate(AssignmentModel):
    candidate_id: str = Field(default_factory=new_id)
    candidate_set_id: str
    worker_id: str
    worker_spec_id: str
    worker_spec_version: int = Field(gt=0)
    run_worker_id: str
    runtime_worker_id: str
    task_id: str
    run_id: str
    plan_id: str
    plan_version: int = Field(gt=0)
    task_category: str
    required_capabilities: tuple[str, ...]
    preferred_capabilities: tuple[str, ...]
    declared_capability_coverage: float = Field(ge=0, le=1)
    observed_capability_score: float | None = Field(default=None, ge=0, le=100)
    historical_score: float = Field(ge=0, le=100)
    ranking_score: float = Field(ge=0, le=100)
    confidence: float = Field(ge=0, le=1)
    sample_count: int = Field(ge=0)
    metrics_snapshot_id: str | None = None
    scoring_policy_id: str | None = None
    scoring_policy_version: int | None = Field(default=None, gt=0)
    metrics_watermark: int | None = Field(default=None, ge=0)
    registry_version: int = Field(ge=0)
    registry_watermark: int = Field(ge=0)
    capacity_version: int = Field(ge=0)
    available_capacity: int = Field(ge=0)
    estimated_cost: float = Field(ge=0)
    estimated_latency: float = Field(gt=0)
    eligibility: bool
    exclusion_reasons: tuple[ExclusionReason, ...] = ()
    score_explanation: dict[str, Any]
    rank: int | None = Field(default=None, gt=0)
    created_at: datetime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_eligibility(self) -> Candidate:
        if self.eligibility and self.exclusion_reasons:
            raise ValueError("eligible candidate cannot have exclusion reasons")
        if not self.eligibility and not self.exclusion_reasons:
            raise ValueError("excluded candidate requires an exclusion reason")
        if self.rank is not None and not self.eligibility:
            raise ValueError("excluded candidate cannot be ranked")
        return self


class CandidateSet(AssignmentModel):
    candidate_set_id: str = Field(default_factory=new_id)
    run_id: str
    task_id: str
    plan_id: str
    plan_version: int = Field(gt=0)
    requirement_id: str
    ranking_policy_id: str
    ranking_policy_version: int = Field(gt=0)
    requested_k: int = Field(gt=0)
    minimum_candidate_count: int = Field(gt=0)
    status: CandidateSetStatus
    candidate_ids: tuple[str, ...]
    eligible_candidate_ids: tuple[str, ...]
    top_candidate_ids: tuple[str, ...]
    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    registry_watermark: int = Field(ge=0)
    expires_at: datetime
    created_at: datetime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_membership(self) -> CandidateSet:
        all_ids = set(self.candidate_ids)
        eligible = set(self.eligible_candidate_ids)
        top = set(self.top_candidate_ids)
        if not eligible <= all_ids or not top <= eligible:
            raise ValueError("candidate set membership is inconsistent")
        if len(self.top_candidate_ids) > self.requested_k:
            raise ValueError("top candidates exceed requested K")
        if self.expires_at <= self.created_at:
            raise ValueError("candidate set expiry must follow creation")
        return self


class CandidateAuthorization(AssignmentModel):
    authorization_id: str = Field(default_factory=new_id)
    candidate_id: str
    worker_id: str
    runtime_worker_id: str
    task_id: str
    run_id: str
    plan_id: str
    plan_version: int = Field(gt=0)
    candidate_set_id: str
    ranking_policy_id: str
    ranking_policy_version: int = Field(gt=0)
    registry_version: int = Field(ge=0)
    registry_watermark: int = Field(ge=0)
    worker_spec_version: int = Field(gt=0)
    metrics_snapshot_id: str | None = None
    capacity_version: int = Field(ge=0)
    expires_at: datetime
    command_id: str
    status: AuthorizationStatus = AuthorizationStatus.ISSUED
    consumed_attempt_id: str | None = None
    consumed_at: datetime | None = None
    revoked_at: datetime | None = None
    created_at: datetime = Field(default_factory=utc_now)

    @model_validator(mode="after")
    def validate_lifecycle(self) -> CandidateAuthorization:
        if self.expires_at <= self.created_at:
            raise ValueError("authorization expiry must follow creation")
        if self.status is AuthorizationStatus.CONSUMED:
            if self.consumed_attempt_id is None or self.consumed_at is None:
                raise ValueError("consumed authorization requires attempt and time")
        if self.status is AuthorizationStatus.REVOKED and self.revoked_at is None:
            raise ValueError("revoked authorization requires revoked_at")
        return self


class AssignmentRecord(AssignmentModel):
    assignment_id: str = Field(default_factory=new_id)
    run_id: str
    task_id: str
    attempt_id: str
    worker_id: str
    run_worker_id: str
    runtime_worker_id: str
    candidate_set_id: str
    candidate_id: str
    authorization_id: str
    plan_id: str
    plan_version: int = Field(gt=0)
    ranking_policy_id: str
    ranking_policy_version: int = Field(gt=0)
    worker_spec_version: int = Field(gt=0)
    metrics_snapshot_id: str | None = None
    capacity_version: int = Field(ge=0)
    reservation_id: str
    status: AssignmentStatus = AssignmentStatus.COMMITTED
    reassignment_reason: str | None = None
    previous_assignment_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)


class AssignmentEvent(AssignmentModel):
    event_id: str = Field(default_factory=new_id)
    assignment_id: str
    run_id: str
    task_id: str
    event_type: str
    payload: dict[str, Any]
    created_at: datetime = Field(default_factory=utc_now)


class CandidateSelection(AssignmentModel):
    candidate_set: CandidateSet
    candidates: tuple[Candidate, ...]
    already_applied: bool = False
