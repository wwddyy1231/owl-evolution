"""Tests for JSON-safe facts and the acknowledged in-process buffer."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Lock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from owl.evolution.camel_adapter import (
    CallbackErrorCode,
    CallbackEventType,
    CallbackFact,
    ConsumptionDecision,
    FactAppendResult,
    FactBuffer,
    FactBufferFullError,
    FactIdempotencyConflictError,
)


def uid() -> str:
    return str(uuid4())


def make_fact(
    *,
    dedupe_key: str = "fact:one",
    payload: dict | None = None,
    task_id: str = "task-one",
) -> CallbackFact:
    return CallbackFact(
        run_id=uid(),
        event_type=CallbackEventType.TASK_CREATED,
        task_id=task_id,
        occurred_at=datetime.now(timezone.utc),
        payload=payload or {"description": "work"},
        dedupe_key=dedupe_key,
    )


def test_callback_fact_is_immutable_and_json_round_trips():
    fact = make_fact()
    restored = CallbackFact.model_validate_json(fact.model_dump_json())

    assert restored == fact
    assert restored.source == "CAMEL_CALLBACK"
    assert restored.occurred_at.utcoffset().total_seconds() == 0
    with pytest.raises(ValidationError):
        fact.task_id = "changed"


def test_callback_fact_rejects_naive_time_and_runtime_objects():
    with pytest.raises(ValidationError, match="timezone-aware"):
        CallbackFact(
            run_id=uid(),
            event_type=CallbackEventType.LOG_MESSAGE,
            occurred_at=datetime.now(),
            dedupe_key="naive",
        )
    with pytest.raises(ValidationError):
        CallbackFact(
            run_id=uid(),
            event_type=CallbackEventType.LOG_MESSAGE,
            payload={"lock": Lock()},
            dedupe_key="runtime-object",
        )


def test_buffer_append_peek_drain_and_acknowledge():
    buffer = FactBuffer(capacity=2)
    first = make_fact()
    second = make_fact(dedupe_key="fact:two", task_id="task-two")

    assert buffer.append(first) is FactAppendResult.ADDED
    assert buffer.append_many([second]) == (FactAppendResult.ADDED,)
    assert buffer.peek() == (first, second)
    batch = buffer.drain(limit=1)
    assert batch.facts == (first,)
    assert buffer.peek() == (second,)
    assert buffer.size() == 2
    buffer.acknowledge(batch.batch_id)
    assert buffer.size() == 1


def test_buffer_deduplicates_same_fact_without_raising():
    buffer = FactBuffer()
    fact = make_fact()
    same_fact = fact.model_copy(update={"fact_id": uid()})

    assert buffer.append(fact) is FactAppendResult.ADDED
    assert buffer.append(same_fact) is FactAppendResult.DUPLICATE
    assert buffer.peek() == (fact,)


def test_buffer_rejects_same_key_with_different_payload():
    buffer = FactBuffer()
    buffer.append(make_fact())

    with pytest.raises(FactIdempotencyConflictError) as captured:
        buffer.append(make_fact(payload={"description": "different"}))

    assert captured.value.code is CallbackErrorCode.FACT_IDEMPOTENCY_CONFLICT
    assert captured.value.context["dedupe_key"] == "fact:one"
    assert buffer.size() == 1


def test_append_many_is_atomic_on_conflict():
    buffer = FactBuffer()
    existing = make_fact()
    buffer.append(existing)
    new_fact = make_fact(dedupe_key="new")
    conflict = make_fact(payload={"description": "conflict"})

    with pytest.raises(FactIdempotencyConflictError):
        buffer.append_many([new_fact, conflict])

    assert buffer.peek() == (existing,)


def test_buffer_capacity_error_does_not_drop_existing_facts():
    buffer = FactBuffer(capacity=1)
    fact = make_fact()
    buffer.append(fact)

    with pytest.raises(FactBufferFullError) as captured:
        buffer.append(make_fact(dedupe_key="second"))

    assert captured.value.code is CallbackErrorCode.FACT_BUFFER_FULL
    assert buffer.peek() == (fact,)


def test_requeue_restores_original_arrival_order():
    buffer = FactBuffer()
    facts = tuple(
        make_fact(dedupe_key=f"fact:{index}", task_id=f"task:{index}")
        for index in range(3)
    )
    buffer.append_many(facts)
    batch = buffer.drain(limit=2)
    buffer.requeue(batch.batch_id)

    assert buffer.peek() == facts


class RecordingConsumer:
    def __init__(self, decision=ConsumptionDecision.ACK, error=None):
        self.decision = decision
        self.error = error
        self.received = []

    def consume(self, facts):
        self.received.append(facts)
        if self.error is not None:
            raise self.error
        return self.decision


def test_consumer_ack_removes_confirmed_facts():
    buffer = FactBuffer()
    fact = make_fact()
    buffer.append(fact)
    consumer = RecordingConsumer()

    assert buffer.deliver(consumer) is ConsumptionDecision.ACK
    assert consumer.received == [(fact,)]
    assert buffer.size() == 0


def test_consumer_retry_keeps_facts_for_reprocessing():
    buffer = FactBuffer()
    fact = make_fact()
    buffer.append(fact)
    consumer = RecordingConsumer(ConsumptionDecision.RETRY)

    assert buffer.deliver(consumer) is ConsumptionDecision.RETRY
    assert buffer.peek() == (fact,)


def test_consumer_exception_requeues_before_propagating():
    buffer = FactBuffer()
    fact = make_fact()
    buffer.append(fact)

    with pytest.raises(RuntimeError, match="consumer failed"):
        buffer.deliver(RecordingConsumer(error=RuntimeError("consumer failed")))

    assert buffer.peek() == (fact,)


def test_invalid_consumer_decision_requeues_and_reports_error():
    buffer = FactBuffer()
    fact = make_fact()
    buffer.append(fact)
    consumer = RecordingConsumer(decision=None)

    with pytest.raises(ValueError, match="ACK or RETRY"):
        buffer.deliver(consumer)

    assert buffer.peek() == (fact,)


def test_clear_protects_unconfirmed_in_flight_facts():
    buffer = FactBuffer()
    buffer.append(make_fact())
    buffer.drain()

    with pytest.raises(RuntimeError, match="unconfirmed"):
        buffer.clear()
    assert buffer.size() == 1
    assert buffer.clear(include_in_flight=True) == 1
    assert buffer.size() == 0


def test_multithreaded_append_preserves_every_unique_fact():
    buffer = FactBuffer(capacity=200)
    facts = [
        make_fact(dedupe_key=f"thread:{index}", task_id=f"task:{index}")
        for index in range(100)
    ]

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(buffer.append, facts))

    assert results == [FactAppendResult.ADDED] * 100
    assert buffer.peek() == tuple(facts)


def test_multithreaded_duplicate_append_adds_one_fact():
    buffer = FactBuffer()
    fact = make_fact()
    copies = [fact.model_copy(update={"fact_id": uid()}) for _ in range(50)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(buffer.append, copies))

    assert results.count(FactAppendResult.ADDED) == 1
    assert results.count(FactAppendResult.DUPLICATE) == 49
    assert buffer.size() == 1


@pytest.mark.parametrize("capacity", [0, -1])
def test_buffer_rejects_invalid_capacity(capacity):
    with pytest.raises(ValueError, match="greater than zero"):
        FactBuffer(capacity)
