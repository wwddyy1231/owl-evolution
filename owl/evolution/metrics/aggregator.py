"""Aggregate attempt facts into task-level and attempt-level metrics."""

from __future__ import annotations

import math
import statistics
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from owl.evolution.domain.enums import AttemptStatus, TaskStatus

from .collector import CollectedMetrics, MetricSample
from .policy import normalize_task_category


@dataclass(frozen=True, slots=True)
class AggregatedMetrics:
    worker_spec_id: str
    worker_spec_version: int
    task_category: str
    raw_metrics: dict[str, Any]
    sample_count: int
    watermark: int
    source_event_ids: tuple[int, ...]
    observed_from: datetime | None
    observed_through: datetime | None


class MetricsAggregator:
    """Compute metrics with explicit task and attempt denominators."""

    def aggregate(
        self,
        collected: CollectedMetrics,
        *,
        worker_spec_id: str,
        worker_spec_version: int,
        task_category: str = "overall",
    ) -> AggregatedMetrics:
        category = (
            "overall"
            if task_category == "overall"
            else normalize_task_category(task_category)
        )
        samples = [
            sample
            for sample in collected.samples
            if sample.worker_spec_id == worker_spec_id
            and sample.worker_spec_version == worker_spec_version
            and (category == "overall" or sample.task_category == category)
        ]
        raw = self._raw_metrics(samples)
        timestamps = [
            value
            for sample in samples
            for value in (sample.started_at, sample.finished_at)
            if value is not None
        ]
        return AggregatedMetrics(
            worker_spec_id=worker_spec_id,
            worker_spec_version=worker_spec_version,
            task_category=category,
            raw_metrics=raw,
            sample_count=raw["task_count"],
            watermark=collected.watermark,
            source_event_ids=tuple(sample.source_event_id for sample in samples),
            observed_from=min(timestamps) if timestamps else None,
            observed_through=max(timestamps) if timestamps else None,
        )

    def _raw_metrics(self, samples: list[MetricSample]) -> dict[str, Any]:
        task_ids = {sample.task_id for sample in samples}
        attempts = len(samples)
        attempt_failures = sum(
            sample.attempt_status is AttemptStatus.FAILED for sample in samples
        )
        attempt_unknown = sum(
            sample.attempt_status is AttemptStatus.UNKNOWN for sample in samples
        )
        attempt_cancelled = sum(
            sample.attempt_status is AttemptStatus.CANCELLED for sample in samples
        )
        retry_task_ids = {
            sample.task_id for sample in samples if sample.attempt_no > 1
        }
        reassigned_task_ids = {
            sample.task_id for sample in samples if sample.was_reassigned
        }
        task_success_ids = {
            sample.task_id
            for sample in samples
            if sample.task_status is TaskStatus.SUCCEEDED
            and sample.attempt_status is AttemptStatus.SUCCEEDED
        }
        task_failure_ids = {
            sample.task_id
            for sample in samples
            if sample.is_last_attempt
            and sample.task_status is TaskStatus.FAILED
            and sample.attempt_status is AttemptStatus.FAILED
        }
        task_unknown_ids = {
            sample.task_id
            for sample in samples
            if sample.is_last_attempt and sample.task_status is TaskStatus.UNKNOWN
        }
        task_cancelled_ids = {
            sample.task_id
            for sample in samples
            if sample.is_last_attempt and sample.task_status is TaskStatus.CANCELLED
        }
        task_count = len(task_ids)
        durations = sorted(
            sample.duration_seconds
            for sample in samples
            if sample.duration_seconds is not None
        )
        token_values = [
            sample.token_usage for sample in samples if sample.token_usage is not None
        ]
        cost_values = [
            sample.estimated_cost
            for sample in samples
            if sample.estimated_cost is not None
        ]
        quality_by_task: dict[str, int] = {}
        for sample in samples:
            if sample.quality_score is not None:
                quality_by_task[sample.task_id] = sample.quality_score
        quality_values = list(quality_by_task.values())
        completed = len(task_success_ids) + len(task_failure_ids)
        return {
            "task_count": task_count,
            "task_success_count": len(task_success_ids),
            "task_failure_count": len(task_failure_ids),
            "task_unknown_count": len(task_unknown_ids),
            "task_cancelled_count": len(task_cancelled_ids),
            "task_success_rate": self._ratio(len(task_success_ids), task_count),
            "completion_rate": self._ratio(completed, task_count),
            "attempt_count": attempts,
            "attempt_failure_count": attempt_failures,
            "attempt_unknown_count": attempt_unknown,
            "attempt_cancelled_count": attempt_cancelled,
            "attempt_failure_rate": self._ratio(attempt_failures, attempts),
            "retry_task_count": len(retry_task_ids),
            "retry_rate": self._ratio(len(retry_task_ids), task_count),
            "reassigned_task_count": len(reassigned_task_ids),
            "average_attempts_per_task": self._ratio(attempts, task_count),
            "duration_sample_count": len(durations),
            "average_execution_duration_seconds": (
                statistics.fmean(durations) if durations else None
            ),
            "median_execution_duration_seconds": (
                statistics.median(durations) if durations else None
            ),
            "p95_execution_duration_seconds": (
                durations[math.ceil(len(durations) * 0.95) - 1]
                if len(durations) >= 20
                else None
            ),
            "token_usage": sum(token_values) if token_values else None,
            "token_usage_sample_count": len(token_values),
            "token_usage_availability": self._availability(len(token_values), attempts),
            "estimated_execution_cost": sum(cost_values) if cost_values else None,
            "cost_sample_count": len(cost_values),
            "cost_availability": self._availability(len(cost_values), attempts),
            "cost_per_successful_task": (
                sum(cost_values) / len(task_success_ids)
                if cost_values and task_success_ids
                else None
            ),
            "quality_sample_count": len(quality_values),
            "average_quality_score": (
                statistics.fmean(quality_values) if quality_values else None
            ),
            "acceptance_pass_rate": (
                self._ratio(
                    sum(value >= 70 for value in quality_values), len(quality_values)
                )
                if quality_values
                else None
            ),
            "quality_availability": self._availability(
                len(quality_values), task_count
            ),
        }

    @staticmethod
    def _ratio(numerator: int | float, denominator: int) -> float | None:
        return numerator / denominator if denominator else None

    @staticmethod
    def _availability(known: int, total: int) -> str:
        if known == 0:
            return "unavailable"
        if known < total:
            return "partial"
        return "available"
