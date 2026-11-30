"""Deterministic hard-constraint-first team composition planner."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from owl.evolution.domain.models import (
    RegistryWorker,
    WorkerCapacity,
    WorkerMetricsSnapshot,
    WorkerSpec,
)

from .analyzer import canonical_hash
from .models import (
    AdaptiveWorkforcePlan,
    CapabilityCoverage,
    CapabilityLevel,
    MetricsEvidence,
    PlanMember,
    PlanningPolicyVersion,
    PlanStatus,
    RequirementStatus,
    ResourceConstraints,
    TaskRequirements,
)


@dataclass(frozen=True, slots=True)
class WorkerPlanningInput:
    registry: RegistryWorker
    spec: WorkerSpec
    capacity: WorkerCapacity
    metrics: WorkerMetricsSnapshot | None
    metrics_stale: bool


def default_planning_policy() -> PlanningPolicyVersion:
    parameters = {
        "coordination_cost_per_member": 0.05,
        "minimum_metrics_confidence": 0.5,
        "minimum_verified_samples": 5.0,
        "unverified_evidence_score": 0.5,
    }
    payload = {
        "policy_id": "deterministic-team-composition",
        "version": 1,
        "algorithm": "greedy-capability-cover",
        "parameters": parameters,
    }
    return PlanningPolicyVersion(
        **payload,
        policy_hash=canonical_hash(payload),
    )


_ROLE_BY_CAPABILITY = {
    "backend": "Backend Developer",
    "frontend": "Frontend Developer",
    "database": "Database Engineer",
    "database_schema": "Database Engineer",
    "testing": "Tester",
    "research": "Researcher",
    "code_review": "Reviewer",
    "security": "Security Analyst",
}


class TeamCompositionPlanner:
    def plan(
        self,
        requirements: TaskRequirements,
        workers: Iterable[WorkerPlanningInput],
        constraints: ResourceConstraints,
        policy: PlanningPolicyVersion,
        *,
        run_id: str,
        task_id: str,
        task_version: int,
        plan_version: int,
        registry_watermark: int,
        dependency_versions: dict[str, int],
        previous_plan_id: str | None = None,
        trigger_reason: str | None = None,
    ) -> AdaptiveWorkforcePlan:
        worker_values = tuple(workers)
        required = requirements.by_level(CapabilityLevel.REQUIRED)
        preferred = requirements.by_level(CapabilityLevel.PREFERRED)
        required_tags = {item.tag for item in required}
        preferred_tags = {item.tag for item in preferred}
        minimums = {item.tag: item.minimum_proficiency for item in required}
        conflicts: list[str] = []
        rationale: list[str] = []

        eligible: list[tuple[WorkerPlanningInput, set[str], float, MetricsEvidence]] = []
        required_permissions = dict(constraints.required_permissions)
        for name, needed in requirements.security_requirements.items():
            required_permissions[name] = required_permissions.get(name, False) or needed
        for worker in worker_values:
            if worker.registry.status.value != "ACTIVE":
                continue
            if worker.capacity.available_capacity <= 0:
                continue
            if not self._permissions_satisfy(
                worker.spec,
                required_permissions,
            ):
                continue
            covered = {
                tag
                for tag in required_tags | preferred_tags
                if worker.spec.capabilities.get(tag, -1) >= minimums.get(tag, 0)
            }
            if not covered and required_tags:
                continue
            evidence, evidence_score = self._metrics_evidence(worker, policy)
            declared_fit = (
                sum(worker.spec.capabilities.get(tag, 0) for tag in covered)
                / max(1, len(covered))
            )
            utility = len(covered & required_tags) * 10 + len(
                covered & preferred_tags
            ) + declared_fit + evidence_score
            eligible.append((worker, covered, utility, evidence))

        uncovered = set(required_tags)
        selected: list[tuple[WorkerPlanningInput, set[str], MetricsEvidence]] = []
        remaining = list(eligible)
        target_size = max(constraints.min_team_size, requirements.required_worker_count)
        target_size = min(target_size, constraints.max_team_size)
        while remaining and len(selected) < constraints.max_team_size:
            remaining.sort(
                key=lambda item: (
                    -len(item[1] & uncovered),
                    -item[2],
                    item[0].registry.worker_id,
                )
            )
            candidate = remaining.pop(0)
            new_required = candidate[1] & uncovered
            if not new_required and len(selected) >= target_size:
                break
            selected.append((candidate[0], candidate[1], candidate[3]))
            uncovered -= new_required
            if not uncovered and len(selected) >= target_size:
                break

        members = tuple(
            self._member(worker, covered, evidence, requirements)
            for worker, covered, evidence in selected
        )
        total_cost = sum(member.expected_cost for member in members) + max(
            0, len(members) - 1
        ) * policy.parameters["coordination_cost_per_member"]
        duration = (
            max((member.expected_duration_seconds for member in members), default=0)
            if requirements.parallelism > 1
            else sum(member.expected_duration_seconds for member in members)
        )
        concurrency = min(
            requirements.parallelism,
            sum(min(1, member.available_capacity) for member in members),
        )
        if uncovered:
            conflicts.append(
                "missing required capabilities: " + ", ".join(sorted(uncovered))
            )
        if len(members) < constraints.min_team_size:
            conflicts.append("insufficient available workers for minimum team size")
        if len(members) < requirements.required_worker_count:
            conflicts.append("insufficient available workers for required team size")
        expected_tokens = requirements.expected_token_budget or 0
        if constraints.token_budget is not None and expected_tokens > constraints.token_budget:
            conflicts.append("estimated token use exceeds hard token budget")
        if constraints.cost_budget is not None and total_cost > constraints.cost_budget:
            conflicts.append("estimated cost exceeds hard cost budget")
        if constraints.time_budget_seconds is not None and duration > constraints.time_budget_seconds:
            conflicts.append("estimated duration exceeds hard time budget")
        if constraints.max_concurrency is not None and concurrency > constraints.max_concurrency:
            conflicts.append("planned concurrency exceeds concurrency budget")
        if concurrency < requirements.parallelism:
            conflicts.append("available capacity cannot satisfy requested parallelism")

        covered_required = required_tags - uncovered
        preferred_covered = preferred_tags & set().union(
            *(member.covered_capabilities for member in members)
        ) if members else set()
        coverage = CapabilityCoverage(
            required=tuple(sorted(required_tags)),
            covered=tuple(sorted(covered_required)),
            missing=tuple(sorted(uncovered)),
            preferred_covered=tuple(sorted(preferred_covered)),
            ratio=(len(covered_required) / len(required_tags) if required_tags else 1.0),
        )
        if requirements.status is RequirementStatus.NEEDS_CLARIFICATION:
            status = PlanStatus.NEEDS_CLARIFICATION
            conflicts.append("task requirements need clarification")
        elif conflicts:
            status = PlanStatus.INFEASIBLE
        else:
            status = PlanStatus.FEASIBLE
        rationale.extend(
            (
                f"hard constraints evaluated before optimization ({len(eligible)} eligible)",
                f"team size {len(members)} balances coverage and coordination overhead",
                "worker metrics are evidence only; declared capabilities remain distinct",
                "plan is advisory and does not reserve capacity or assign a task",
            )
        )
        confidence = min(
            requirements.confidence,
            sum(self._evidence_confidence(member.metrics_evidence) for member in members)
            / max(1, len(members)),
        )
        input_payload = {
            "requirements_hash": requirements.input_hash,
            "constraints": constraints.model_dump(mode="json"),
            "policy_hash": policy.policy_hash,
            "registry_watermark": registry_watermark,
            "task_version": task_version,
            "dependency_versions": dependency_versions,
            "workers": [
                {
                    "worker_id": item.registry.worker_id,
                    "spec_version": item.spec.version,
                    "capacity_version": item.capacity.capacity_version,
                    "available": item.capacity.available_capacity,
                    "metrics_id": item.metrics.id if item.metrics else None,
                    "metrics_watermark": item.metrics.metrics_watermark if item.metrics else None,
                    "metrics_stale": item.metrics_stale,
                }
                for item in sorted(worker_values, key=lambda value: value.registry.worker_id)
            ],
            "previous_plan_id": previous_plan_id,
            "trigger_reason": trigger_reason,
        }
        return AdaptiveWorkforcePlan(
            run_id=run_id,
            task_id=task_id,
            plan_version=plan_version,
            requirement_id=requirements.id,
            requirement_version=requirements.version,
            task_version=task_version,
            planning_policy_id=policy.policy_id,
            planning_policy_version=policy.version,
            previous_plan_id=previous_plan_id,
            trigger_reason=trigger_reason,
            status=status,
            team_members=members,
            capability_coverage=coverage,
            expected_cost=total_cost,
            expected_token_budget=expected_tokens,
            expected_duration_seconds=duration,
            concurrency=concurrency,
            constraints=constraints,
            constraint_conflicts=tuple(conflicts),
            planning_rationale=tuple(rationale),
            confidence=confidence,
            registry_watermark=registry_watermark,
            dependency_versions=dependency_versions,
            input_hash=canonical_hash(input_payload),
        )

    @staticmethod
    def _permissions_satisfy(
        spec: WorkerSpec, required: dict[str, bool]
    ) -> bool:
        return all(
            not needed or spec.permissions.get(name) is True
            for name, needed in required.items()
        )

    @staticmethod
    def _metrics_evidence(
        worker: WorkerPlanningInput, policy: PlanningPolicyVersion
    ) -> tuple[MetricsEvidence, float]:
        snapshot = worker.metrics
        if snapshot is None:
            return MetricsEvidence.NO_DATA, policy.parameters["unverified_evidence_score"]
        score = (snapshot.capability_score or 50.0) / 100
        if worker.metrics_stale:
            return MetricsEvidence.STALE, score * snapshot.confidence * 0.5
        if snapshot.evaluation_status != "EVALUATED":
            return MetricsEvidence.UNAVAILABLE, score * snapshot.confidence * 0.5
        if snapshot.sample_count < policy.parameters["minimum_verified_samples"]:
            return MetricsEvidence.SMALL_SAMPLE, score * snapshot.confidence * 0.75
        if snapshot.confidence < policy.parameters["minimum_metrics_confidence"]:
            return MetricsEvidence.SMALL_SAMPLE, score * snapshot.confidence * 0.75
        return MetricsEvidence.VERIFIED, score * snapshot.confidence

    @staticmethod
    def _member(
        worker: WorkerPlanningInput,
        covered: set[str],
        evidence: MetricsEvidence,
        requirements: TaskRequirements,
    ) -> PlanMember:
        primary = sorted(covered)[0] if covered else "general"
        fixed_cost = float(worker.spec.cost.get("fixed_task_cost", 0.0))
        duration = float(
            worker.spec.cost.get(
                "expected_duration_seconds",
                requirements.expected_duration_seconds or 600,
            )
        )
        snapshot = worker.metrics
        return PlanMember(
            worker_id=worker.registry.worker_id,
            worker_spec_version=worker.spec.version,
            role=_ROLE_BY_CAPABILITY.get(primary, "General Worker"),
            covered_capabilities=tuple(sorted(covered)),
            declared_fit=(
                sum(worker.spec.capabilities.get(tag, 0) for tag in covered)
                / max(1, len(covered))
            ),
            metrics_evidence=evidence,
            metrics_snapshot_ids=(snapshot.id,) if snapshot else (),
            metrics_watermarks=(snapshot.metrics_watermark,) if snapshot else (),
            scoring_policy_refs=(
                f"{snapshot.scoring_policy_id}:{snapshot.scoring_policy_version}",
            )
            if snapshot
            else (),
            capacity_version=worker.capacity.capacity_version,
            available_capacity=worker.capacity.available_capacity,
            expected_cost=fixed_cost,
            expected_duration_seconds=max(1.0, duration),
            rationale=(
                f"covers: {', '.join(sorted(covered)) or 'general capacity'}",
                f"metrics evidence: {evidence.value}",
            ),
        )

    @staticmethod
    def _evidence_confidence(evidence: MetricsEvidence) -> float:
        return {
            MetricsEvidence.VERIFIED: 1.0,
            MetricsEvidence.SMALL_SAMPLE: 0.65,
            MetricsEvidence.NO_DATA: 0.5,
            MetricsEvidence.STALE: 0.4,
            MetricsEvidence.UNAVAILABLE: 0.35,
        }[evidence]
