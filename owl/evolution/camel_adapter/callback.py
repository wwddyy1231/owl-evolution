"""CAMEL WorkforceCallback implementation that only records facts."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Optional, TypeVar

from pydantic import ValidationError

from camel.societies.workforce.events import (
    AllTasksCompletedEvent,
    LogEvent,
    TaskAssignedEvent,
    TaskCompletedEvent,
    TaskCreatedEvent,
    TaskDecomposedEvent,
    TaskFailedEvent,
    TaskStartedEvent,
    TaskUpdatedEvent,
    WorkerCreatedEvent,
    WorkerDeletedEvent,
    WorkforceEventBase,
)
from camel.societies.workforce.workforce_callback import WorkforceCallback

from .facts import (
    CallbackEventType,
    CallbackFact,
    CallbackMappingError,
    FactAppendResult,
    FactBuffer,
    FactValidationError,
)

EventT = TypeVar("EventT", bound=WorkforceEventBase)


def _utc_text(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("callback timestamp must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class PersistenceCallback(WorkforceCallback):
    """Normalize CAMEL lifecycle callbacks without changing durable state."""

    def __init__(self, run_id: str, buffer: Optional[FactBuffer] = None) -> None:
        self.run_id = run_id
        self.buffer = buffer if buffer is not None else FactBuffer()
        self.last_append_result: Optional[FactAppendResult] = None

    def _record(
        self,
        event: WorkforceEventBase,
        expected_type: type[EventT],
        event_type: CallbackEventType,
        *,
        task_id: Optional[str] = None,
        worker_id: Optional[str] = None,
    ) -> None:
        if not isinstance(event, expected_type):
            raise CallbackMappingError(
                f"{event_type.value} requires {expected_type.__name__}",
                context={"received_type": type(event).__name__},
            )
        try:
            payload = event.model_dump(mode="python", exclude={"timestamp"})
            metadata = event.metadata or {}
            attempt_id = metadata.get("attempt_id")
            if attempt_id is not None and not isinstance(attempt_id, str):
                raise ValueError("metadata.attempt_id must be a string")
            occurred_at = event.timestamp
            identity = {
                "version": 1,
                "run_id": self.run_id,
                "event_type": event_type.value,
                "task_id": task_id,
                "worker_id": worker_id,
                "attempt_id": attempt_id,
                "occurred_at": _utc_text(occurred_at),
            }
            canonical = json.dumps(
                identity,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            fact = CallbackFact(
                run_id=self.run_id,
                event_type=event_type,
                task_id=task_id,
                worker_id=worker_id,
                attempt_id=attempt_id,
                occurred_at=occurred_at,
                payload=payload,
                dedupe_key=f"camel-callback:v1:{digest}",
            )
        except (TypeError, ValueError, ValidationError) as exc:
            raise FactValidationError(
                f"invalid {event_type.value} callback fact: {exc}",
                context={
                    "run_id": self.run_id,
                    "event_type": event_type.value,
                    "camel_event_type": getattr(event, "event_type", None),
                },
            ) from exc
        self.last_append_result = self.buffer.append(fact)

    def log_message(self, event: LogEvent) -> None:
        self._record(event, LogEvent, CallbackEventType.LOG_MESSAGE)

    def log_task_created(self, event: TaskCreatedEvent) -> None:
        self._record(
            event,
            TaskCreatedEvent,
            CallbackEventType.TASK_CREATED,
            task_id=getattr(event, "task_id", None),
        )

    def log_task_decomposed(self, event: TaskDecomposedEvent) -> None:
        self._record(
            event,
            TaskDecomposedEvent,
            CallbackEventType.TASK_DECOMPOSED,
            task_id=getattr(event, "parent_task_id", None),
        )

    def log_task_assigned(self, event: TaskAssignedEvent) -> None:
        self._record(
            event,
            TaskAssignedEvent,
            CallbackEventType.TASK_ASSIGNED,
            task_id=getattr(event, "task_id", None),
            worker_id=getattr(event, "worker_id", None),
        )

    def log_task_started(self, event: TaskStartedEvent) -> None:
        self._record(
            event,
            TaskStartedEvent,
            CallbackEventType.TASK_STARTED,
            task_id=getattr(event, "task_id", None),
            worker_id=getattr(event, "worker_id", None),
        )

    def log_task_updated(self, event: TaskUpdatedEvent) -> None:
        self._record(
            event,
            TaskUpdatedEvent,
            CallbackEventType.TASK_UPDATED,
            task_id=getattr(event, "task_id", None),
            worker_id=getattr(event, "worker_id", None),
        )

    def log_task_completed(self, event: TaskCompletedEvent) -> None:
        self._record(
            event,
            TaskCompletedEvent,
            CallbackEventType.TASK_COMPLETED,
            task_id=getattr(event, "task_id", None),
            worker_id=getattr(event, "worker_id", None),
        )

    def log_task_failed(self, event: TaskFailedEvent) -> None:
        self._record(
            event,
            TaskFailedEvent,
            CallbackEventType.TASK_FAILED,
            task_id=getattr(event, "task_id", None),
            worker_id=getattr(event, "worker_id", None),
        )

    def log_worker_created(self, event: WorkerCreatedEvent) -> None:
        self._record(
            event,
            WorkerCreatedEvent,
            CallbackEventType.WORKER_CREATED,
            worker_id=getattr(event, "worker_id", None),
        )

    def log_worker_deleted(self, event: WorkerDeletedEvent) -> None:
        self._record(
            event,
            WorkerDeletedEvent,
            CallbackEventType.WORKER_DELETED,
            worker_id=getattr(event, "worker_id", None),
        )

    def log_all_tasks_completed(self, event: AllTasksCompletedEvent) -> None:
        self._record(
            event,
            AllTasksCompletedEvent,
            CallbackEventType.ALL_TASKS_COMPLETED,
        )
