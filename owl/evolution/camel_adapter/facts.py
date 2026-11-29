"""Immutable callback facts and the in-process delivery buffer."""

from __future__ import annotations

import hashlib
import json
import threading
from collections import deque
from enum import Enum
from typing import Literal, Optional, Protocol

from pydantic import Field, JsonValue

from owl.evolution.domain.models import (
    DomainModel,
    NonEmptyString,
    UUIDString,
    UtcDateTime,
    new_uuid,
    utc_now,
)


class CallbackEventType(str, Enum):
    LOG_MESSAGE = "LOG_MESSAGE"
    TASK_CREATED = "TASK_CREATED"
    TASK_DECOMPOSED = "TASK_DECOMPOSED"
    TASK_ASSIGNED = "TASK_ASSIGNED"
    TASK_STARTED = "TASK_STARTED"
    TASK_UPDATED = "TASK_UPDATED"
    TASK_COMPLETED = "TASK_COMPLETED"
    TASK_FAILED = "TASK_FAILED"
    WORKER_CREATED = "WORKER_CREATED"
    WORKER_DELETED = "WORKER_DELETED"
    ALL_TASKS_COMPLETED = "ALL_TASKS_COMPLETED"


class CallbackErrorCode(str, Enum):
    CALLBACK_MAPPING_ERROR = "CALLBACK_MAPPING_ERROR"
    FACT_VALIDATION_ERROR = "FACT_VALIDATION_ERROR"
    FACT_BUFFER_FULL = "FACT_BUFFER_FULL"
    DUPLICATE_FACT = "DUPLICATE_FACT"
    FACT_IDEMPOTENCY_CONFLICT = "FACT_IDEMPOTENCY_CONFLICT"


class CallbackFactError(RuntimeError):
    code: CallbackErrorCode

    def __init__(self, message: str, *, context: Optional[dict[str, object]] = None):
        super().__init__(message)
        self.context = context or {}


class CallbackMappingError(CallbackFactError):
    code = CallbackErrorCode.CALLBACK_MAPPING_ERROR


class FactValidationError(CallbackFactError):
    code = CallbackErrorCode.FACT_VALIDATION_ERROR


class FactBufferFullError(CallbackFactError):
    code = CallbackErrorCode.FACT_BUFFER_FULL


class FactIdempotencyConflictError(CallbackFactError):
    code = CallbackErrorCode.FACT_IDEMPOTENCY_CONFLICT


class CallbackFact(DomainModel):
    """A JSON-safe observation emitted by a CAMEL callback."""

    fact_id: UUIDString = Field(default_factory=new_uuid)
    run_id: UUIDString
    event_type: CallbackEventType
    source: Literal["CAMEL_CALLBACK"] = "CAMEL_CALLBACK"
    task_id: Optional[NonEmptyString] = None
    worker_id: Optional[NonEmptyString] = None
    attempt_id: Optional[NonEmptyString] = None
    occurred_at: UtcDateTime = Field(default_factory=utc_now)
    payload: dict[str, JsonValue] = Field(default_factory=dict)
    dedupe_key: NonEmptyString

    def fingerprint(self) -> str:
        """Hash all semantic fields except the generated fact identifier."""

        value = self.model_dump(mode="json", exclude={"fact_id"})
        canonical = json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class FactAppendResult(str, Enum):
    ADDED = "ADDED"
    DUPLICATE = "DUPLICATE_FACT"


class ConsumptionDecision(str, Enum):
    ACK = "ACK"
    RETRY = "RETRY"


class FactBatch(DomainModel):
    batch_id: UUIDString = Field(default_factory=new_uuid)
    facts: tuple[CallbackFact, ...]


class FactConsumer(Protocol):
    """Synchronous consumer used outside CAMEL's callback stack."""

    def consume(self, facts: tuple[CallbackFact, ...]) -> ConsumptionDecision: ...


class FactBuffer:
    """Bounded, thread-safe, in-process fact buffer with explicit ACK/NACK."""

    def __init__(self, capacity: int = 10_000) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be greater than zero")
        self.capacity = capacity
        self._pending: deque[CallbackFact] = deque()
        self._in_flight: dict[str, tuple[CallbackFact, ...]] = {}
        self._fingerprints: dict[str, str] = {}
        self._lock = threading.RLock()

    def append(self, fact: CallbackFact) -> FactAppendResult:
        return self.append_many((fact,))[0]

    def append_many(
        self, facts: tuple[CallbackFact, ...] | list[CallbackFact]
    ) -> tuple[FactAppendResult, ...]:
        """Atomically validate and append a batch without partial mutation."""

        incoming = tuple(facts)
        with self._lock:
            fingerprints = dict(self._fingerprints)
            results: list[FactAppendResult] = []
            additions: list[CallbackFact] = []
            for fact in incoming:
                fingerprint = fact.fingerprint()
                existing = fingerprints.get(fact.dedupe_key)
                if existing is not None:
                    if existing != fingerprint:
                        raise FactIdempotencyConflictError(
                            "dedupe_key already identifies a different fact",
                            context={
                                "dedupe_key": fact.dedupe_key,
                                "fact_id": fact.fact_id,
                            },
                        )
                    results.append(FactAppendResult.DUPLICATE)
                    continue
                fingerprints[fact.dedupe_key] = fingerprint
                additions.append(fact)
                results.append(FactAppendResult.ADDED)

            if self.size() + len(additions) > self.capacity:
                raise FactBufferFullError(
                    "fact buffer capacity would be exceeded",
                    context={
                        "capacity": self.capacity,
                        "current_size": self.size(),
                        "new_facts": len(additions),
                    },
                )
            self._pending.extend(additions)
            self._fingerprints = fingerprints
            return tuple(results)

    def peek(self, limit: Optional[int] = None) -> tuple[CallbackFact, ...]:
        if limit is not None and limit < 0:
            raise ValueError("limit must not be negative")
        with self._lock:
            count = len(self._pending) if limit is None else limit
            return tuple(list(self._pending)[:count])

    def drain(self, limit: Optional[int] = None) -> FactBatch:
        """Move pending facts to an in-flight batch; no fact is ACKed yet."""

        if limit is not None and limit < 0:
            raise ValueError("limit must not be negative")
        with self._lock:
            count = len(self._pending) if limit is None else min(
                limit, len(self._pending)
            )
            facts = tuple(self._pending.popleft() for _ in range(count))
            batch = FactBatch(facts=facts)
            if facts:
                self._in_flight[batch.batch_id] = facts
            return batch

    def acknowledge(self, batch_id: str) -> None:
        with self._lock:
            facts = self._in_flight.pop(batch_id)
            for fact in facts:
                self._fingerprints.pop(fact.dedupe_key, None)

    def requeue(self, batch_id: str) -> None:
        with self._lock:
            facts = self._in_flight.pop(batch_id)
            self._pending.extendleft(reversed(facts))

    def deliver(
        self, consumer: FactConsumer, limit: Optional[int] = None
    ) -> ConsumptionDecision:
        """Deliver one batch and retain it unless the consumer confirms ACK."""

        batch = self.drain(limit)
        if not batch.facts:
            return ConsumptionDecision.ACK
        try:
            decision = consumer.consume(batch.facts)
        except Exception:
            self.requeue(batch.batch_id)
            raise
        if not isinstance(decision, ConsumptionDecision):
            self.requeue(batch.batch_id)
            raise ValueError("consumer must return ACK or RETRY")
        if decision is ConsumptionDecision.ACK:
            self.acknowledge(batch.batch_id)
        else:
            self.requeue(batch.batch_id)
        return decision

    def size(self) -> int:
        with self._lock:
            return len(self._pending) + sum(
                len(facts) for facts in self._in_flight.values()
            )

    def clear(self, *, include_in_flight: bool = False) -> int:
        """Explicitly discard facts, protecting unconfirmed deliveries by default."""

        with self._lock:
            if self._in_flight and not include_in_flight:
                raise RuntimeError("cannot clear while unconfirmed facts are in flight")
            removed = self.size()
            self._pending.clear()
            if include_in_flight:
                self._in_flight.clear()
            self._fingerprints.clear()
            return removed
