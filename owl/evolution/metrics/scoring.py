"""Versioned capability scoring with Bayesian small-sample control."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any

from owl.evolution.domain.models import ScoringPolicyVersion, WorkerSpec

from .aggregator import AggregatedMetrics

FORMULA_ID = "owl-worker-capability-v1"


def _formula_hash() -> str:
    return hashlib.sha256(FORMULA_ID.encode("utf-8")).hexdigest()


def default_scoring_policy() -> ScoringPolicyVersion:
    """Return the approved v1 scoring inputs from adaptive-workforce-design."""

    return ScoringPolicyVersion(
        policy_id="owl-default",
        version=1,
        weights={
            "success": 0.30,
            "quality": 0.25,
            "reliability": 0.15,
            "latency": 0.10,
            "cost": 0.10,
            "capability_fit": 0.10,
        },
        priors={"success": 0.65, "quality": 0.70, "reliability": 0.90},
        parameters={
            "bayesian_strength": 5.0,
            "minimum_sample_size": 5.0,
            "full_confidence_sample_size": 20.0,
            "confidence_floor": 0.70,
            "target_latency_seconds": 300.0,
            "target_cost": 1.0,
        },
        formula_hash=_formula_hash(),
    )


@dataclass(frozen=True, slots=True)
class ScoringResult:
    status: str
    score: float | None
    confidence: float
    normalized_metrics: dict[str, Any]


class CapabilityScorer:
    def score(
        self,
        metrics: AggregatedMetrics,
        worker_spec: WorkerSpec,
        policy: ScoringPolicyVersion,
    ) -> ScoringResult:
        raw = metrics.raw_metrics
        sample_count = metrics.sample_count
        if sample_count == 0:
            return ScoringResult(
                status="NO_DATA",
                score=None,
                confidence=0.0,
                normalized_metrics={"unavailable_dimensions": list(policy.weights)},
            )

        strength = policy.parameters["bayesian_strength"]
        successes = raw["task_success_count"]
        success = (successes + strength * policy.priors["success"]) / (
            sample_count + strength
        )
        attempt_count = raw["attempt_count"]
        reliability = (
            1 - raw["attempt_unknown_count"] / attempt_count
            if attempt_count
            else policy.priors["reliability"]
        )
        quality = (
            raw["average_quality_score"] / 100
            if raw["average_quality_score"] is not None
            else policy.priors["quality"]
        )
        latency_value = raw["median_execution_duration_seconds"]
        latency = (
            1
            / (
                1
                + latency_value
                / policy.parameters["target_latency_seconds"]
            )
            if latency_value is not None
            else None
        )
        average_cost = (
            raw["estimated_execution_cost"] / raw["cost_sample_count"]
            if raw["estimated_execution_cost"] is not None
            and raw["cost_sample_count"]
            and raw["cost_availability"] == "available"
            else None
        )
        cost = (
            1 / (1 + average_cost / policy.parameters["target_cost"])
            if average_cost is not None
            else None
        )
        fit = self._capability_fit(worker_spec, metrics.task_category)
        dimensions = {
            "success": success,
            "quality": quality,
            "reliability": reliability,
            "latency": latency,
            "cost": cost,
            "capability_fit": fit,
        }
        available = {
            name: value for name, value in dimensions.items() if value is not None
        }
        unavailable = sorted(set(dimensions) - set(available))
        weight_total = sum(policy.weights[name] for name in available)
        if weight_total <= 0:
            return ScoringResult(
                status="INSUFFICIENT_DATA",
                score=None,
                confidence=0.0,
                normalized_metrics={
                    **dimensions,
                    "unavailable_dimensions": unavailable,
                    "effective_weight": 0.0,
                    "formula_id": FORMULA_ID,
                },
            )
        base_score = sum(
            policy.weights[name] * value for name, value in available.items()
        ) / weight_total
        full_samples = policy.parameters["full_confidence_sample_size"]
        evidence_confidence = min(1.0, sample_count / full_samples)
        confidence_factor = policy.parameters["confidence_floor"] + (
            1 - policy.parameters["confidence_floor"]
        ) * evidence_confidence
        normalized: dict[str, Any] = {
            **dimensions,
            "quality_imputed_from_prior": raw["average_quality_score"] is None,
            "confidence_factor": confidence_factor,
            "unavailable_dimensions": unavailable,
            "effective_weight": weight_total,
            "formula_id": FORMULA_ID,
        }
        minimum = int(policy.parameters["minimum_sample_size"])
        if sample_count < minimum:
            return ScoringResult(
                status="INSUFFICIENT_DATA",
                score=None,
                confidence=evidence_confidence,
                normalized_metrics=normalized,
            )
        return ScoringResult(
            status="EVALUATED",
            score=round(100 * base_score * confidence_factor, 6),
            confidence=evidence_confidence,
            normalized_metrics=normalized,
        )

    @staticmethod
    def _capability_fit(worker_spec: WorkerSpec, category: str) -> float | None:
        if category == "overall":
            return (
                sum(worker_spec.capabilities.values()) / len(worker_spec.capabilities)
                if worker_spec.capabilities
                else None
            )
        direct = worker_spec.capabilities.get(category)
        if direct is not None:
            return direct
        aliases = {
            "python_development": "python",
            "frontend_development": "frontend",
            "database": "database",
            "testing": "testing",
            "debugging": "debugging",
            "documentation": "documentation",
        }
        return worker_spec.capabilities.get(aliases.get(category, category))
