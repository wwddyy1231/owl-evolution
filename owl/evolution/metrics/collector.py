"""Read a consistent, replayable metric sample from durable history."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from owl.evolution.domain.enums import AttemptStatus, TaskStatus
from owl.evolution.domain.models import ExecutionEvent
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig

from .policy import normalize_task_category

_TERMINAL_EVENT_TYPES = frozenset(
    {"WORKER_RESULT_RECORDED", "TASK_COMPLETED", "TASK_FAILED"}
)


@dataclass(frozen=True, slots=True)
class MetricSample:
    worker_spec_id: str
    worker_spec_version: int
    task_category: str
    run_id: str
    task_id: str
    attempt_id: str
    attempt_no: int
    attempt_status: AttemptStatus
    task_status: TaskStatus
    is_last_attempt: bool
    was_reassigned: bool
    duration_seconds: Optional[float]
    token_usage: Optional[int]
    estimated_cost: Optional[float]
    quality_score: Optional[int]
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    source_event_id: int


@dataclass(frozen=True, slots=True)
class CollectedMetrics:
    samples: tuple[MetricSample, ...]
    watermark: int
    after_watermark: int
    source_event_ids: tuple[int, ...]


class MetricsCollector:
    """Collect terminal attempt facts without mutating execution state."""

    def __init__(self, config: SQLiteConfig):
        self.config = config

    def collect(
        self,
        *,
        after_watermark: int = 0,
        through_watermark: int | None = None,
    ) -> CollectedMetrics:
        if after_watermark < 0:
            raise ValueError("after_watermark must not be negative")

        def operation(uow: RepositoryUnitOfWork) -> CollectedMetrics:
            watermark = (
                uow.events.max_id()
                if through_watermark is None
                else through_watermark
            )
            if watermark < after_watermark:
                raise ValueError("through_watermark precedes after_watermark")
            events = uow.events.list_through(watermark)
            evidence_by_attempt: dict[str, int] = {}
            for event in events:
                if (
                    event.id is not None
                    and event.attempt_id is not None
                    and self._is_terminal_evidence(event)
                ):
                    evidence_by_attempt.setdefault(event.attempt_id, event.id)

            tasks = {task.id: task for task in uow.tasks.list_all()}
            attempts = uow.attempts.list_terminal()
            workers = {worker.id: worker for worker in uow.workers.list_run_workers()}
            specs = {
                (worker.worker_spec_id, worker.worker_spec_version): uow.workers.get_spec(
                    worker.worker_spec_id, worker.worker_spec_version
                )
                for worker in workers.values()
            }
            attempts_by_task: dict[str, list] = {}
            for attempt in attempts:
                attempts_by_task.setdefault(attempt.task_id, []).append(attempt)

            samples: list[MetricSample] = []
            for attempt in attempts:
                event_id = evidence_by_attempt.get(attempt.id)
                if event_id is None or not after_watermark < event_id <= watermark:
                    continue
                task = tasks.get(attempt.task_id)
                worker = workers.get(attempt.worker_id)
                if task is None or worker is None:
                    continue
                spec = specs[(worker.worker_spec_id, worker.worker_spec_version)]
                if spec is None:
                    continue
                task_attempts = attempts_by_task[attempt.task_id]
                last_attempt_no = max(item.attempt_no for item in task_attempts)
                samples.append(
                    MetricSample(
                        worker_spec_id=worker.worker_spec_id,
                        worker_spec_version=worker.worker_spec_version,
                        task_category=normalize_task_category(task.task_type),
                        run_id=attempt.run_id,
                        task_id=attempt.task_id,
                        attempt_id=attempt.id,
                        attempt_no=attempt.attempt_no,
                        attempt_status=attempt.status,
                        task_status=task.status,
                        is_last_attempt=attempt.attempt_no == last_attempt_no,
                        was_reassigned=len(
                            {item.worker_id for item in task_attempts}
                        ) > 1,
                        duration_seconds=self._duration(
                            attempt.started_at, attempt.finished_at
                        ),
                        token_usage=self._token_usage(attempt.token_usage_json),
                        estimated_cost=self._estimated_cost(
                            attempt.token_usage_json, spec.cost
                        ),
                        quality_score=task.quality_score,
                        started_at=attempt.started_at,
                        finished_at=attempt.finished_at,
                        source_event_id=event_id,
                    )
                )
            samples.sort(key=lambda item: item.source_event_id)
            return CollectedMetrics(
                samples=tuple(samples),
                watermark=watermark,
                after_watermark=after_watermark,
                source_event_ids=tuple(sample.source_event_id for sample in samples),
            )

        return RepositoryUnitOfWork.execute(self.config, operation, write=False)

    @staticmethod
    def _is_terminal_evidence(event: ExecutionEvent) -> bool:
        if event.event_type in _TERMINAL_EVENT_TYPES:
            return True
        if event.event_type == "RECOVERY_APPLIED":
            return event.payload_json.get("determination") == "UNKNOWN"
        status = event.payload_json.get("status")
        return status in {"SUCCEEDED", "FAILED", "CANCELLED", "UNKNOWN"}

    @staticmethod
    def _duration(
        started_at: datetime | None, finished_at: datetime | None
    ) -> float | None:
        if started_at is None or finished_at is None or finished_at < started_at:
            return None
        return (finished_at - started_at).total_seconds()

    @staticmethod
    def _token_usage(token_usage: dict[str, int] | None) -> int | None:
        if token_usage is None:
            return None
        return sum(token_usage.values())

    @staticmethod
    def _estimated_cost(
        token_usage: dict[str, int] | None, cost: dict
    ) -> float | None:
        if token_usage is None:
            return None
        input_rate = cost.get("input_per_million")
        output_rate = cost.get("output_per_million")
        if not isinstance(input_rate, (int, float)) or not isinstance(
            output_rate, (int, float)
        ):
            return None
        input_tokens = token_usage.get(
            "input_tokens", token_usage.get("prompt_tokens", 0)
        )
        output_tokens = token_usage.get(
            "output_tokens", token_usage.get("completion_tokens", 0)
        )
        return (input_tokens * input_rate + output_tokens * output_rate) / 1_000_000
