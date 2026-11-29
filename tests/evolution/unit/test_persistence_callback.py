"""CAMEL 0.2.84 callback contract and event mapping tests."""

import inspect
from collections import deque
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from camel.societies.workforce import Workforce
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
)
from camel.societies.workforce.workforce_callback import WorkforceCallback
from camel.societies.workforce.utils import TaskAssignment, TaskAssignResult
from camel.societies.workforce.workforce import WorkforceMode
from camel.tasks import Task
from camel.tasks.task import TaskState
from owl.evolution.camel_adapter import (
    CallbackEventType,
    CallbackMappingError,
    FactAppendResult,
    FactBuffer,
    FactIdempotencyConflictError,
    FactValidationError,
    PersistenceCallback,
)


def uid() -> str:
    return str(uuid4())


CALLBACK_METHODS = {
    "log_message": LogEvent,
    "log_task_created": TaskCreatedEvent,
    "log_task_decomposed": TaskDecomposedEvent,
    "log_task_assigned": TaskAssignedEvent,
    "log_task_started": TaskStartedEvent,
    "log_task_updated": TaskUpdatedEvent,
    "log_task_completed": TaskCompletedEvent,
    "log_task_failed": TaskFailedEvent,
    "log_worker_created": WorkerCreatedEvent,
    "log_worker_deleted": WorkerDeletedEvent,
    "log_all_tasks_completed": AllTasksCompletedEvent,
}


def test_all_11_abstract_methods_are_synchronous_and_signature_compatible():
    callback = PersistenceCallback(uid())
    assert isinstance(callback, WorkforceCallback)
    assert not PersistenceCallback.__abstractmethods__
    assert set(CALLBACK_METHODS) == WorkforceCallback.__abstractmethods__

    for name in CALLBACK_METHODS:
        implementation = getattr(PersistenceCallback, name)
        contract = getattr(WorkforceCallback, name)
        assert list(inspect.signature(implementation).parameters) == list(
            inspect.signature(contract).parameters
        )
        assert not inspect.iscoroutinefunction(implementation)


def callback_events(timestamp):
    return [
        (
            "log_message",
            LogEvent(message="message", level="info", timestamp=timestamp),
            CallbackEventType.LOG_MESSAGE,
            None,
            None,
        ),
        (
            "log_task_created",
            TaskCreatedEvent(
                task_id="task", description="work", timestamp=timestamp
            ),
            CallbackEventType.TASK_CREATED,
            "task",
            None,
        ),
        (
            "log_task_decomposed",
            TaskDecomposedEvent(
                parent_task_id="parent",
                subtask_ids=["child"],
                timestamp=timestamp,
            ),
            CallbackEventType.TASK_DECOMPOSED,
            "parent",
            None,
        ),
        (
            "log_task_assigned",
            TaskAssignedEvent(
                task_id="task", worker_id="worker", timestamp=timestamp
            ),
            CallbackEventType.TASK_ASSIGNED,
            "task",
            "worker",
        ),
        (
            "log_task_started",
            TaskStartedEvent(
                task_id="task", worker_id="worker", timestamp=timestamp
            ),
            CallbackEventType.TASK_STARTED,
            "task",
            "worker",
        ),
        (
            "log_task_updated",
            TaskUpdatedEvent(
                task_id="task", update_type="manual", timestamp=timestamp
            ),
            CallbackEventType.TASK_UPDATED,
            "task",
            None,
        ),
        (
            "log_task_completed",
            TaskCompletedEvent(
                task_id="task", worker_id="worker", timestamp=timestamp
            ),
            CallbackEventType.TASK_COMPLETED,
            "task",
            "worker",
        ),
        (
            "log_task_failed",
            TaskFailedEvent(
                task_id="task", error_message="failed", timestamp=timestamp
            ),
            CallbackEventType.TASK_FAILED,
            "task",
            None,
        ),
        (
            "log_worker_created",
            WorkerCreatedEvent(
                worker_id="worker",
                worker_type="SingleAgentWorker",
                role="coder",
                timestamp=timestamp,
            ),
            CallbackEventType.WORKER_CREATED,
            None,
            "worker",
        ),
        (
            "log_worker_deleted",
            WorkerDeletedEvent(worker_id="worker", timestamp=timestamp),
            CallbackEventType.WORKER_DELETED,
            None,
            "worker",
        ),
        (
            "log_all_tasks_completed",
            AllTasksCompletedEvent(timestamp=timestamp),
            CallbackEventType.ALL_TASKS_COMPLETED,
            None,
            None,
        ),
    ]


@pytest.mark.parametrize(
    ("method_name", "event", "event_type", "task_id", "worker_id"),
    callback_events(datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc)),
)
def test_every_camel_event_maps_to_a_callback_fact(
    method_name, event, event_type, task_id, worker_id
):
    run_id = uid()
    callback = PersistenceCallback(run_id)

    getattr(callback, method_name)(event)

    fact = callback.buffer.peek()[0]
    assert fact.run_id == run_id
    assert fact.event_type is event_type
    assert fact.task_id == task_id
    assert fact.worker_id == worker_id
    assert fact.occurred_at == event.timestamp
    assert fact.payload["metadata"] is None
    assert event.event_type not in fact.dedupe_key


def test_optional_fields_and_attempt_metadata_are_preserved():
    callback = PersistenceCallback(uid())
    event = TaskFailedEvent(
        task_id="task",
        error_message="boom",
        metadata={"attempt_id": "attempt-2", "failure_count": 2},
    )

    callback.log_task_failed(event)
    fact = callback.buffer.peek()[0]

    assert fact.worker_id is None
    assert fact.attempt_id == "attempt-2"
    assert fact.payload["error_message"] == "boom"
    assert fact.payload["metadata"]["failure_count"] == 2
    assert callback_fact_json_round_trip(fact) == fact


def callback_fact_json_round_trip(fact):
    return type(fact).model_validate_json(fact.model_dump_json())


def test_same_camel_event_is_deduplicated_with_stable_key():
    callback = PersistenceCallback(uid())
    event = TaskCreatedEvent(task_id="task", description="work")

    callback.log_task_created(event)
    first = callback.buffer.peek()[0]
    callback.log_task_created(event)

    assert callback.last_append_result is FactAppendResult.DUPLICATE
    assert callback.buffer.size() == 1
    assert callback.buffer.peek()[0].dedupe_key == first.dedupe_key


def test_same_business_identity_with_changed_payload_is_conflict():
    callback = PersistenceCallback(uid())
    event = TaskCreatedEvent(task_id="task", description="first")
    callback.log_task_created(event)
    changed = event.model_copy(update={"description": "changed"})

    with pytest.raises(FactIdempotencyConflictError):
        callback.log_task_created(changed)

    assert callback.buffer.size() == 1


def test_non_json_metadata_is_rejected_and_not_buffered():
    callback = PersistenceCallback(uid())
    event = TaskCreatedEvent(
        task_id="task", description="work", metadata={"runtime": LockLike()}
    )

    with pytest.raises(FactValidationError) as captured:
        callback.log_task_created(event)

    assert captured.value.context["event_type"] == "TASK_CREATED"
    assert callback.buffer.size() == 0


class LockLike:
    pass


def test_naive_event_timestamp_is_rejected():
    callback = PersistenceCallback(uid())
    event = LogEvent(
        message="bad timestamp", level="warning", timestamp=datetime.now()
    )

    with pytest.raises(FactValidationError, match="timezone-aware"):
        callback.log_message(event)


def test_wrong_event_type_reports_mapping_error():
    callback = PersistenceCallback(uid())

    with pytest.raises(CallbackMappingError) as captured:
        callback.log_message(TaskCreatedEvent(task_id="task", description="work"))

    assert captured.value.context["received_type"] == "TaskCreatedEvent"


def test_invalid_run_id_propagates_fact_validation_error():
    callback = PersistenceCallback("not-a-uuid")

    with pytest.raises(FactValidationError, match="UUID"):
        callback.log_all_tasks_completed(AllTasksCompletedEvent())


def test_real_workforce_worker_creation_callback_path():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    node = SimpleNamespace(node_id="worker-real", description="coder")

    Workforce._notify_worker_created(workforce, node)

    fact = callback.buffer.peek()[0]
    assert fact.event_type is CallbackEventType.WORKER_CREATED
    assert fact.worker_id == "worker-real"
    assert fact.payload["role"] == "coder"


@pytest.mark.asyncio
async def test_real_workforce_pipeline_path_emits_task_created_without_llm():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    workforce._pending_tasks = deque([Task(content="pipeline step")])
    workforce.set_channel = Mock()
    workforce.start = AsyncMock()
    workforce._collect_pipeline_results = Mock(return_value="pipeline done")
    workforce._all_pipeline_tasks_successful = Mock(return_value=True)
    workforce.mode = WorkforceMode.PIPELINE
    workforce._initial_mode = WorkforceMode.AUTO_DECOMPOSE
    task = Task(content="main pipeline task")

    returned = await Workforce._process_task_with_pipeline(workforce, task)

    assert returned is task
    fact = callback.buffer.peek()[0]
    assert fact.event_type is CallbackEventType.TASK_CREATED
    assert fact.task_id == task.id
    assert fact.payload["description"] == "main pipeline task"


@pytest.mark.asyncio
async def test_real_workforce_post_task_emits_started_before_channel_post():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._channel = SimpleNamespace(post_task=AsyncMock())
    workforce._increment_in_flight_tasks = Mock()
    workforce._in_flight_tasks = 0
    workforce.node_id = "workforce"
    task = Task(content="local task")

    await Workforce._post_task(workforce, task, "worker-real")

    fact = callback.buffer.peek()[0]
    assert fact.event_type is CallbackEventType.TASK_STARTED
    assert fact.task_id == task.id
    assert fact.worker_id == "worker-real"
    workforce._channel.post_task.assert_awaited_once_with(
        task, "workforce", "worker-real"
    )


@pytest.mark.asyncio
async def test_real_workforce_assignment_path_emits_assigned_and_started():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    workforce.mode = WorkforceMode.AUTO_DECOMPOSE
    task = Task(content="assigned task")
    workforce._pending_tasks = deque([task])
    workforce._task_dependencies = {}
    workforce._assignees = {}
    workforce._completed_tasks = []
    workforce._find_assignee = AsyncMock(
        return_value=TaskAssignResult(
            assignments=[
                TaskAssignment(
                    task_id=task.id,
                    assignee_id="worker-real",
                    dependencies=[],
                )
            ]
        )
    )
    workforce._channel = SimpleNamespace(
        get_task_by_id=AsyncMock(return_value=None),
        post_task=AsyncMock(),
    )
    workforce._task_start_times = {}
    workforce._increment_in_flight_tasks = Mock()
    workforce._in_flight_tasks = 0
    workforce.node_id = "workforce"

    await Workforce._post_ready_tasks(workforce)

    assert [fact.event_type for fact in callback.buffer.peek()] == [
        CallbackEventType.TASK_ASSIGNED,
        CallbackEventType.TASK_STARTED,
    ]


@pytest.mark.asyncio
async def test_real_workforce_completion_path_emits_completed():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    workforce._task_start_times = {}
    workforce._children = []
    workforce._pending_tasks = deque()
    workforce._assignees = {}
    workforce._completed_tasks = []
    workforce.share_memory = False
    workforce._post_ready_tasks = AsyncMock()
    task = Task(content="completed task", state=TaskState.DONE)
    task.assigned_worker_id = "worker-real"
    task.result = "done"

    await Workforce._handle_completed_task(workforce, task)

    fact = callback.buffer.peek()[0]
    assert fact.event_type is CallbackEventType.TASK_COMPLETED
    assert fact.payload["result_summary"] == "done"


@pytest.mark.asyncio
async def test_real_workforce_failure_path_emits_failed_without_llm():
    callback = PersistenceCallback(uid())
    workforce = object.__new__(Workforce)
    workforce._callbacks = [callback]
    workforce.failure_handling_config = SimpleNamespace(
        max_retries=1,
        halt_on_max_retries=True,
    )
    workforce.mode = WorkforceMode.AUTO_DECOMPOSE
    workforce._pending_tasks = deque()
    workforce._completed_tasks = []
    workforce._assignees = {}
    workforce._cleanup_task_tracking = Mock()
    task = Task(content="failed task", state=TaskState.FAILED)
    task.assigned_worker_id = "worker-real"
    task.result = "boom"

    halt = await Workforce._handle_failed_task(workforce, task)

    assert halt is True
    assert [fact.event_type for fact in callback.buffer.peek()] == [
        CallbackEventType.LOG_MESSAGE,
        CallbackEventType.TASK_FAILED,
    ]


def test_lifecycle_sequence_can_arrive_out_of_order_without_state_assumptions():
    buffer = FactBuffer()
    callback = PersistenceCallback(uid(), buffer)
    events = callback_events(datetime.now(timezone.utc))
    selected = [events[6], events[1], events[7], events[3], events[9]]

    for method_name, event, *_ in selected:
        getattr(callback, method_name)(event)

    assert [fact.event_type for fact in buffer.peek()] == [
        CallbackEventType.TASK_COMPLETED,
        CallbackEventType.TASK_CREATED,
        CallbackEventType.TASK_FAILED,
        CallbackEventType.TASK_ASSIGNED,
        CallbackEventType.WORKER_DELETED,
    ]
