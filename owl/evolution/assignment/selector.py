"""Hard-filter-first deterministic Top-K candidate selection."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid5

from owl.evolution.adaptive import AdaptiveWorkforceService, CapabilityLevel
from owl.evolution.domain.enums import RegistryWorkerStatus, WorkerStatus
from owl.evolution.persistence import AtomicStateCommitter, RepositoryUnitOfWork, SQLiteConfig
from owl.evolution.registry import WorkerRegistry

from .exceptions import AssignmentGuardError, CandidateNotFoundError
from .models import (
    Candidate,
    CandidateSelection,
    CandidateSet,
    CandidateSetStatus,
    ExclusionReason,
    RankingPolicyVersion,
)
from .policy import canonical_hash, default_ranking_policy


class CandidateSelector:
    def __init__(self, config: SQLiteConfig):
        self.config = config
        self.registry = WorkerRegistry(config)
        self.adaptive = AdaptiveWorkforceService(config)
        self.committer = AtomicStateCommitter(config)

    def select(
        self,
        plan_id: str,
        *,
        command_id: str,
        k: int | None = None,
        minimum_candidate_count: int | None = None,
        policy: RankingPolicyVersion | None = None,
        exclude_worker_ids: tuple[str, ...] = (),
    ) -> CandidateSelection:
        ranking_policy = policy or default_ranking_policy()
        requested_k = k or ranking_policy.default_k
        minimum = minimum_candidate_count or ranking_policy.minimum_candidate_count
        if requested_k <= 0 or minimum <= 0:
            raise ValueError("K and minimum candidate count must be positive")
        plan = self.adaptive.get_plan(plan_id)
        validation = self.adaptive.validate_for_execution(plan_id)
        if not validation.valid:
            raise AssignmentGuardError(
                "adaptive plan is stale: " + "; ".join(validation.stale_reasons)
            )
        requirements = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.adaptive.get_requirements(plan.requirement_id),
            write=False,
        )
        if requirements is None:
            raise CandidateNotFoundError("plan requirements are missing")
        run_workers = tuple(
            item
            for item in RepositoryUnitOfWork.execute(
                self.config, lambda uow: uow.workers.list_run_workers(), write=False
            )
            if item.run_id == plan.run_id and item.runtime_worker_id is not None
        )
        input_payload = {
            "command_id": command_id,
            "plan_id": plan.id,
            "plan_version": plan.plan_version,
            "plan_input_hash": plan.input_hash,
            "ranking_policy_hash": ranking_policy.policy_hash,
            "k": requested_k,
            "minimum": minimum,
            "excluded": sorted(exclude_worker_ids),
            "run_workers": [
                {
                    "id": item.id,
                    "spec_id": item.worker_spec_id,
                    "spec_version": item.worker_spec_version,
                    "status": item.status.value,
                    "runtime_worker_id": item.runtime_worker_id,
                }
                for item in sorted(run_workers, key=lambda value: value.id)
            ],
        }
        input_hash = canonical_hash(input_payload)
        candidate_set_id = str(uuid5(UUID(plan.id), f"candidate-set:v1:{input_hash}"))
        created_at = datetime.now(timezone.utc)
        expires_at = created_at + timedelta(
            seconds=ranking_policy.authorization_ttl_seconds
        )
        plan_members = {item.worker_id: item for item in plan.team_members}
        excluded = set(exclude_worker_ids)
        candidates = [
            self._candidate(
                candidate_set_id,
                plan,
                requirements,
                run_worker,
                plan_members.get(run_worker.worker_spec_id),
                ranking_policy,
                excluded,
                created_at,
            )
            for run_worker in run_workers
        ]
        eligible = sorted(
            (item for item in candidates if item.eligibility),
            key=lambda item: (
                -item.ranking_score,
                -item.declared_capability_coverage,
                -item.confidence,
                item.worker_id,
                item.runtime_worker_id,
            ),
        )
        ranks = {item.candidate_id: index for index, item in enumerate(eligible, 1)}
        candidates = [
            item.model_copy(update={"rank": ranks.get(item.candidate_id)})
            for item in candidates
        ]
        top = tuple(item.candidate_id for item in eligible[:requested_k])
        status = (
            CandidateSetStatus.NO_ELIGIBLE_CANDIDATES
            if not eligible
            else CandidateSetStatus.INSUFFICIENT_CANDIDATES
            if len(eligible) < minimum
            else CandidateSetStatus.READY
        )
        candidate_set = CandidateSet(
            candidate_set_id=candidate_set_id,
            run_id=plan.run_id,
            task_id=plan.task_id,
            plan_id=plan.id,
            plan_version=plan.plan_version,
            requirement_id=requirements.id,
            ranking_policy_id=ranking_policy.policy_id,
            ranking_policy_version=ranking_policy.version,
            requested_k=requested_k,
            minimum_candidate_count=minimum,
            status=status,
            candidate_ids=tuple(item.candidate_id for item in candidates),
            eligible_candidate_ids=tuple(item.candidate_id for item in eligible),
            top_candidate_ids=top,
            input_hash=input_hash,
            registry_watermark=plan.registry_watermark,
            expires_at=expires_at,
            created_at=created_at,
        )
        def persist(uow: RepositoryUnitOfWork) -> dict:
            uow.assignment.save_policy(ranking_policy)
            stored = uow.assignment.save_candidate_set(
                candidate_set, tuple(candidates)
            )
            stored_candidates = uow.assignment.list_candidates(stored.candidate_set_id)
            return {
                "candidate_set": stored.model_dump(mode="json"),
                "candidates": [item.model_dump(mode="json") for item in stored_candidates],
            }

        result = self.committer.commit_assignment_command(
            command_id=command_id,
            operation_type="SELECT_TOP_K",
            payload=input_payload,
            operation=persist,
        )
        return CandidateSelection(
            candidate_set=CandidateSet.model_validate(result["candidate_set"]),
            candidates=tuple(Candidate.model_validate(item) for item in result["candidates"]),
            already_applied=bool(result.get("already_applied", False)),
        )

    def get_candidate_set(self, candidate_set_id: str) -> CandidateSet:
        value = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.assignment.get_candidate_set(candidate_set_id),
            write=False,
        )
        if value is None:
            raise CandidateNotFoundError(f"candidate set {candidate_set_id} is missing")
        return value

    def get_candidate(self, candidate_id: str) -> Candidate:
        value = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.assignment.get_candidate(candidate_id),
            write=False,
        )
        if value is None:
            raise CandidateNotFoundError(f"candidate {candidate_id} is missing")
        return value

    def history(self, run_id: str, task_id: str) -> tuple[CandidateSet, ...]:
        return tuple(
            RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.assignment.list_candidate_sets(run_id, task_id),
                write=False,
            )
        )

    def _candidate(
        self,
        candidate_set_id,
        plan,
        requirements,
        run_worker,
        plan_member,
        policy,
        excluded,
        created_at,
    ) -> Candidate:
        candidate_id = str(
            uuid5(UUID(candidate_set_id), f"candidate:v1:{run_worker.id}")
        )
        reasons: list[ExclusionReason] = []
        registry = self.registry.get(run_worker.worker_spec_id)
        spec = self.registry.get_spec(
            run_worker.worker_spec_id, run_worker.worker_spec_version
        )
        capacity = self.registry.capacity(run_worker.worker_spec_id)
        if run_worker.status is not WorkerStatus.ACTIVE:
            reasons.append(ExclusionReason.RUN_WORKER_INACTIVE)
        if registry.status is RegistryWorkerStatus.DRAINING:
            reasons.append(ExclusionReason.WORKER_DRAINING)
        elif registry.status is RegistryWorkerStatus.RETIRED:
            reasons.append(ExclusionReason.WORKER_RETIRED)
        elif registry.status is not RegistryWorkerStatus.ACTIVE:
            reasons.append(ExclusionReason.WORKER_INACTIVE)
        if (
            registry.current_spec_version != run_worker.worker_spec_version
            or plan_member is not None
            and plan_member.worker_spec_version != run_worker.worker_spec_version
        ):
            reasons.append(ExclusionReason.SPEC_VERSION_MISMATCH)
        if spec.supported_task_types and requirements.task_category not in spec.supported_task_types:
            reasons.append(ExclusionReason.TASK_TYPE_UNSUPPORTED)
        required = requirements.by_level(CapabilityLevel.REQUIRED)
        preferred = requirements.by_level(CapabilityLevel.PREFERRED)
        missing = [
            item.tag
            for item in required
            if spec.capabilities.get(item.tag, -1) < item.minimum_proficiency
        ]
        if missing:
            reasons.append(ExclusionReason.CAPABILITY_MISMATCH)
        permissions = dict(plan.constraints.required_permissions)
        for name, needed in requirements.security_requirements.items():
            permissions[name] = permissions.get(name, False) or needed
        if any(
            needed and spec.permissions.get(name) is not True
            for name, needed in permissions.items()
        ):
            reasons.append(ExclusionReason.PERMISSION_DENIED)
        if capacity.available_capacity <= 0:
            reasons.append(ExclusionReason.CAPACITY_EXHAUSTED)
        if plan_member is not None and capacity.capacity_version != plan_member.capacity_version:
            reasons.append(ExclusionReason.CAPACITY_VERSION_MISMATCH)
        if run_worker.worker_spec_id in excluded:
            reasons.append(ExclusionReason.REASSIGNMENT_EXCLUDED)
        metrics = self.registry.latest_metrics(
            run_worker.worker_spec_id,
            task_category=requirements.task_category,
            spec_version=run_worker.worker_spec_version,
        )
        if metrics is None and requirements.task_category != "overall":
            metrics = self.registry.latest_metrics(
                run_worker.worker_spec_id,
                task_category="overall",
                spec_version=run_worker.worker_spec_version,
            )
        if metrics is not None and self.registry.metrics_are_stale(metrics):
            reasons.append(ExclusionReason.METRICS_STALE)
        if plan_member is not None:
            expected_metrics = plan_member.metrics_snapshot_ids
            actual_metrics = (metrics.id,) if metrics is not None else ()
            if expected_metrics != actual_metrics:
                reasons.append(ExclusionReason.METRICS_POLICY_MISMATCH)
        required_tags = tuple(item.tag for item in required)
        preferred_tags = tuple(item.tag for item in preferred)
        declared_covered = sum(
            spec.capabilities.get(item.tag, -1) >= item.minimum_proficiency
            for item in required
        )
        coverage = declared_covered / len(required) if required else 1.0
        if metrics is not None and metrics.capability_score is not None:
            historical = metrics.capability_score
            observed = metrics.capability_score
            confidence = metrics.confidence
            sample_count = metrics.sample_count
            source = "T6_CAPABILITY_SCORE"
        else:
            prior_values = tuple(spec.cold_start_prior.values())
            historical = (
                100 * sum(prior_values) / len(prior_values)
                if prior_values
                else policy.cold_start_score
            )
            observed = None
            confidence = 0.25
            sample_count = 0
            source = "COLD_START_PRIOR"
        ranking_score = round(max(0.0, min(100.0, historical)), 6)
        unique_reasons = tuple(dict.fromkeys(reasons))
        return Candidate(
            candidate_id=candidate_id,
            candidate_set_id=candidate_set_id,
            worker_id=run_worker.worker_spec_id,
            worker_spec_id=run_worker.worker_spec_id,
            worker_spec_version=run_worker.worker_spec_version,
            run_worker_id=run_worker.id,
            runtime_worker_id=run_worker.runtime_worker_id,
            task_id=plan.task_id,
            run_id=plan.run_id,
            plan_id=plan.id,
            plan_version=plan.plan_version,
            task_category=requirements.task_category,
            required_capabilities=required_tags,
            preferred_capabilities=preferred_tags,
            declared_capability_coverage=coverage,
            observed_capability_score=observed,
            historical_score=historical,
            ranking_score=ranking_score,
            confidence=confidence,
            sample_count=sample_count,
            metrics_snapshot_id=metrics.id if metrics else None,
            scoring_policy_id=metrics.scoring_policy_id if metrics else None,
            scoring_policy_version=metrics.scoring_policy_version if metrics else None,
            metrics_watermark=metrics.metrics_watermark if metrics else None,
            registry_version=registry.version,
            registry_watermark=plan.registry_watermark,
            capacity_version=capacity.capacity_version,
            available_capacity=capacity.available_capacity,
            estimated_cost=float(spec.cost.get("fixed_task_cost", 0.0)),
            estimated_latency=float(spec.cost.get("expected_duration_seconds", 600.0)),
            eligibility=not unique_reasons,
            exclusion_reasons=unique_reasons,
            score_explanation={
                "source": source,
                "t6_score": observed,
                "confidence": confidence,
                "sample_count": sample_count,
                "declared_coverage": coverage,
                "missing_required": missing,
            },
            created_at=created_at,
        )
