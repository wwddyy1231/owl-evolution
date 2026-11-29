"""Persist buffered CAMEL callback facts before acknowledging their batch."""

from __future__ import annotations

from typing import Optional

from owl.evolution.domain.models import ExecutionEvent
from owl.evolution.persistence import RepositoryUnitOfWork, SQLiteConfig

from ..facts import CallbackFact, FactBuffer, FactBatch
from .faults import DurabilityFaultController, DurabilityFaultStage
from .task_mapper import TaskMapper


class CallbackFactConflict(RuntimeError):
    pass


class CallbackFactPersister:
    def __init__(
        self,
        config: SQLiteConfig,
        mapper: TaskMapper,
        buffer: FactBuffer,
        *,
        fault_controller: Optional[DurabilityFaultController] = None,
    ) -> None:
        self.config = config
        self.mapper = mapper
        self.buffer = buffer
        self.fault_controller = fault_controller or DurabilityFaultController()

    def flush(self, limit: Optional[int] = None) -> int:
        batch = self.buffer.drain(limit)
        if not batch.facts:
            return 0
        try:
            self._persist(batch)
            self.fault_controller.check(DurabilityFaultStage.BEFORE_CALLBACK_ACK)
        except Exception:
            self.buffer.requeue(batch.batch_id)
            raise
        self.buffer.acknowledge(batch.batch_id)
        return len(batch.facts)

    def _persist(self, batch: FactBatch) -> None:
        events = tuple(self._to_event(fact) for fact in batch.facts)

        def operation(uow: RepositoryUnitOfWork) -> None:
            for event in events:
                row = uow.connection.execute(
                    "SELECT event_id FROM execution_events WHERE dedupe_key=?",
                    (event.dedupe_key,),
                ).fetchone()
                if row is not None:
                    stored = uow.events.get(row["event_id"])
                    if stored is None or self._semantic_event(stored) != self._semantic_event(event):
                        raise CallbackFactConflict(
                            "callback dedupe key is bound to different event data"
                        )
                    continue
                uow.events.append(event)

        RepositoryUnitOfWork.execute(self.config, operation)

    def _to_event(self, fact: CallbackFact) -> ExecutionEvent:
        if fact.run_id != self.mapper.run_id:
            raise CallbackFactConflict(
                "callback fact belongs to a different run"
            )
        task_id = (
            self.mapper.task_id(fact.task_id)
            if fact.task_id is not None
            else None
        )
        worker_id = (
            self.mapper.worker_id(fact.worker_id)
            if fact.worker_id is not None
            else None
        )
        attempt_id = None
        if fact.attempt_id is not None:
            attempt = RepositoryUnitOfWork.execute(
                self.config,
                lambda uow: uow.attempts.get(fact.attempt_id),
                write=False,
            )
            if attempt is not None:
                if (
                    attempt.run_id != self.mapper.run_id
                    or attempt.task_id != task_id
                ):
                    raise CallbackFactConflict(
                        "callback attempt metadata identifies a different task"
                    )
                attempt_id = attempt.id
        return ExecutionEvent(
            event_id=fact.fact_id,
            run_id=fact.run_id,
            task_id=task_id,
            attempt_id=attempt_id,
            worker_id=worker_id,
            event_type=fact.event_type.value,
            source="CAMEL_CALLBACK",
            payload_json={
                "fact_id": fact.fact_id,
                "occurred_at": fact.occurred_at.isoformat(),
                "payload": fact.payload,
            },
            dedupe_key=fact.dedupe_key,
            created_at=fact.occurred_at,
        )

    @staticmethod
    def _semantic_event(event: ExecutionEvent) -> tuple[object, ...]:
        return (
            event.event_id,
            event.run_id,
            event.task_id,
            event.attempt_id,
            event.worker_id,
            event.event_type,
            event.source,
            event.payload_json,
            event.dedupe_key,
            event.created_at,
        )
