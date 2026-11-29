"""Executable compatibility contract for CAMEL 0.2.84.

The tests exercise the installed package with local doubles only.  They do
not construct a ChatAgent, invoke a model, or perform external I/O.
"""

import asyncio
import inspect
from collections import deque
from importlib.metadata import version
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from camel.societies.workforce import SingleAgentWorker, Workforce
from camel.societies.workforce.events import (
    AllTasksCompletedEvent,
    LogEvent,
    QueueStatusEvent,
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
from camel.societies.workforce.task_channel import PacketStatus, TaskChannel
from camel.societies.workforce.utils import (
    RecoveryStrategy,
    TaskAnalysisResult,
    TaskAssignment,
    TaskAssignResult,
)
from camel.societies.workforce.worker import Worker
from camel.societies.workforce.workforce_callback import WorkforceCallback
from camel.tasks import Task
from camel.tasks.task import TaskState
from camel.toolkits.function_tool import FunctionTool
from owl.evolution import EvolutionConfig, SUPPORTED_CAMEL_VERSION


def _parameter_names(callable_object):
    return list(inspect.signature(callable_object).parameters)


def test_evolution_package_and_config_contract():
    database_path = Path("test-data/evolution.db")
    config = EvolutionConfig(database_path=database_path)

    assert config.database_path == database_path
    assert config.runtime_version == "0.1.0"
    assert config.max_concurrent_tasks == 1
    assert config.task_timeout_seconds == 600.0


def test_installed_camel_version_is_pinned():
    assert version("camel-ai") == SUPPORTED_CAMEL_VERSION == "0.2.84"


def test_workforce_constructor_contract():
    signature = inspect.signature(Workforce.__init__)

    assert _parameter_names(Workforce.__init__) == [
        "self",
        "description",
        "children",
        "coordinator_agent",
        "task_agent",
        "new_worker_agent",
        "default_model",
        "graceful_shutdown_timeout",
        "share_memory",
        "use_structured_output_handler",
        "task_timeout_seconds",
        "mode",
        "callbacks",
        "failure_handling_config",
    ]
    assert signature.parameters["callbacks"].default is None
    assert signature.parameters["failure_handling_config"].default is None


@pytest.mark.parametrize(
    ("method_name", "parameters", "is_async"),
    [
        ("_decompose_task", ["self", "task", "stream_callback"], False),
        ("_post_task", ["self", "task", "assignee_id"], True),
        ("_handle_completed_task", ["self", "task"], True),
        (
            "_apply_recovery_strategy",
            ["self", "task", "recovery_decision", "original_assignee"],
            True,
        ),
        ("_find_assignee", ["self", "tasks"], True),
        ("_get_valid_worker_ids", ["self"], False),
        ("_get_child_nodes_info", ["self"], False),
        ("_handle_task_assignment_fallbacks", ["self", "tasks"], True),
    ],
)
def test_workforce_protected_method_signatures(
    method_name, parameters, is_async
):
    method = getattr(Workforce, method_name)

    assert _parameter_names(method) == parameters
    assert inspect.iscoroutinefunction(method) is is_async


def test_single_agent_worker_process_task_signature():
    assert _parameter_names(SingleAgentWorker._process_task) == [
        "self",
        "task",
        "dependencies",
    ]
    assert inspect.iscoroutinefunction(SingleAgentWorker._process_task)


def test_workforce_callback_abstract_methods():
    assert WorkforceCallback.__abstractmethods__ == {
        "log_message",
        "log_task_created",
        "log_task_decomposed",
        "log_task_assigned",
        "log_task_started",
        "log_task_updated",
        "log_task_completed",
        "log_task_failed",
        "log_worker_created",
        "log_worker_deleted",
        "log_all_tasks_completed",
    }


@pytest.mark.parametrize(
    ("event_class", "fields"),
    [
        (WorkforceEventBase, {"event_type", "metadata", "timestamp"}),
        (LogEvent, {"event_type", "metadata", "timestamp", "message", "level", "color"}),
        (WorkerCreatedEvent, {"event_type", "metadata", "timestamp", "worker_id", "worker_type", "role"}),
        (WorkerDeletedEvent, {"event_type", "metadata", "timestamp", "worker_id", "reason"}),
        (TaskDecomposedEvent, {"event_type", "metadata", "timestamp", "parent_task_id", "subtask_ids"}),
        (TaskCreatedEvent, {"event_type", "metadata", "timestamp", "task_id", "description", "parent_task_id", "task_type"}),
        (TaskAssignedEvent, {"event_type", "metadata", "timestamp", "task_id", "worker_id", "queue_time_seconds", "dependencies"}),
        (TaskStartedEvent, {"event_type", "metadata", "timestamp", "task_id", "worker_id"}),
        (TaskUpdatedEvent, {"event_type", "metadata", "timestamp", "task_id", "worker_id", "update_type", "old_value", "new_value", "parent_task_id"}),
        (TaskCompletedEvent, {"event_type", "metadata", "timestamp", "task_id", "worker_id", "parent_task_id", "result_summary", "processing_time_seconds", "token_usage"}),
        (TaskFailedEvent, {"event_type", "metadata", "timestamp", "task_id", "parent_task_id", "error_message", "worker_id"}),
        (AllTasksCompletedEvent, {"event_type", "metadata", "timestamp"}),
        (QueueStatusEvent, {"event_type", "metadata", "timestamp", "queue_name", "length", "pending_task_ids"}),
    ],
)
def test_workforce_event_field_contract(event_class, fields):
    assert set(event_class.model_fields) == fields


@pytest.mark.asyncio
async def test_function_tool_call_and_async_call():
    def add(left: int, right: int) -> int:
        return left + right

    tool = FunctionTool(add)

    assert tool(2, 3) == 5
    assert await tool.async_call(4, 5) == 9


@pytest.mark.asyncio
async def test_task_channel_claim_return_and_consume_order():
    channel = TaskChannel()
    task = Task(content="local work", state=TaskState.OPEN)

    await channel.post_task(task, "publisher", "worker")
    assert channel._task_dict[task.id].status is PacketStatus.SENT

    claimed = await channel.get_assigned_task_by_assignee("worker")
    assert claimed is task
    assert channel._task_dict[task.id].status is PacketStatus.PROCESSING

    await channel.return_task(task.id)
    await channel.return_task(task.id)
    assert list(channel._task_by_publisher["publisher"]) == [task.id]

    consumed = await channel.get_returned_task_by_publisher("publisher")
    assert consumed is task
    assert task.id not in channel._task_dict


@pytest.mark.asyncio
async def test_task_channel_claim_is_atomic_for_concurrent_consumers():
    channel = TaskChannel()
    tasks = [
        Task(content=f"work-{index}", state=TaskState.OPEN)
        for index in range(2)
    ]
    for task in tasks:
        await channel.post_task(task, "publisher", "worker")

    claimed = await asyncio.gather(
        channel.get_assigned_task_by_assignee("worker"),
        channel.get_assigned_task_by_assignee("worker"),
    )

    assert {task.id for task in claimed} == {task.id for task in tasks}
    assert all(
        channel._task_dict[task.id].status is PacketStatus.PROCESSING
        for task in tasks
    )


class _RecordingWorker(Worker):
    def __init__(self, events, fail=False):
        super().__init__("test worker", node_id="worker")
        self.events = events
        self.fail = fail

    async def _process_task(self, task, dependencies):
        self.events.append("process")
        if self.fail:
            raise RuntimeError("expected failure")
        task.result = "done"
        return TaskState.DONE


class _RecordingChannel(TaskChannel):
    def __init__(self, events):
        super().__init__()
        self.events = events

    async def return_task(self, task_id):
        self.events.append(
            ("return", self._task_dict[task_id].task.state)
        )
        await super().return_task(task_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fail", "expected_state"),
    [(False, TaskState.DONE), (True, TaskState.FAILED)],
)
async def test_worker_processes_sets_state_then_returns(fail, expected_state):
    events = []
    channel = _RecordingChannel(events)
    worker = _RecordingWorker(events, fail=fail)
    worker.set_channel(channel)
    task = Task(content="work", state=TaskState.OPEN)
    await channel.post_task(task, "publisher", worker.node_id)
    claimed = await channel.get_assigned_task_by_assignee(worker.node_id)

    await worker._process_single_task(claimed)

    assert events == ["process", ("return", expected_state)]
    assert task.state is expected_state
    if fail:
        assert task.result == "RuntimeError: expected failure"
    assert not worker._active_task_ids
    assert await channel.get_returned_task_by_publisher("publisher") is task


@pytest.mark.asyncio
async def test_workforce_post_task_callback_precedes_channel_post():
    order = []
    callback = SimpleNamespace(
        log_task_started=lambda event: order.append(
            ("callback", event.worker_id)
        ),
        log_message=lambda event: order.append(("error", event.message)),
    )
    channel = SimpleNamespace(
        post_task=AsyncMock(side_effect=lambda *args: order.append(("post", args[2])))
    )
    workforce = object.__new__(Workforce)
    workforce._task_start_times = {}
    workforce._assignees = {}
    workforce._callbacks = [callback]
    workforce._channel = channel
    workforce.node_id = "publisher"
    workforce._increment_in_flight_tasks = Mock(
        side_effect=lambda task_id: order.append(("increment", task_id))
    )
    workforce._in_flight_tasks = 0
    task = Task(content="work", state=TaskState.OPEN)

    await Workforce._post_task(workforce, task, "worker")

    assert order == [
        ("callback", "worker"),
        ("post", "worker"),
        ("increment", task.id),
    ]
    assert task.assigned_worker_id == "worker"
    assert workforce._assignees[task.id] == "worker"


def _recovery_workforce():
    workforce = object.__new__(Workforce)
    workforce._post_task = AsyncMock()
    workforce._find_assignee = AsyncMock()
    workforce._decompose_task = Mock()
    workforce._post_ready_tasks = AsyncMock()
    workforce._create_worker_node_for_task = AsyncMock()
    workforce._callbacks = []
    workforce._children = []
    workforce._assignees = {}
    workforce._pending_tasks = deque()
    workforce.share_memory = False
    return workforce


@pytest.mark.asyncio
@pytest.mark.parametrize("strategy", list(RecoveryStrategy))
async def test_all_recovery_strategy_execution_paths(strategy):
    workforce = _recovery_workforce()
    task = Task(content="original", state=TaskState.FAILED)
    decision = TaskAnalysisResult(
        reasoning="contract test",
        recovery_strategy=strategy,
        modified_task_content="replanned",
    )
    subtask = Task(content="child", parent=task, state=TaskState.OPEN)
    workforce._decompose_task.return_value = [subtask]
    workforce._find_assignee.return_value = TaskAssignResult(
        assignments=[
            TaskAssignment(task_id=task.id, assignee_id="replacement")
        ]
    )
    workforce._create_worker_node_for_task.return_value = SimpleNamespace(
        node_id="created-worker"
    )

    halt = await Workforce._apply_recovery_strategy(
        workforce, task, decision, "original-worker"
    )

    if strategy is RecoveryStrategy.RETRY:
        workforce._post_task.assert_awaited_once_with(task, "original-worker")
    elif strategy is RecoveryStrategy.REPLAN:
        assert task.content == "replanned"
        workforce._post_task.assert_awaited_once_with(task, "original-worker")
    elif strategy is RecoveryStrategy.REASSIGN:
        workforce._find_assignee.assert_awaited_once_with([task])
        workforce._post_task.assert_awaited_once_with(task, "replacement")
        assert workforce._assignees[task.id] == "replacement"
    elif strategy is RecoveryStrategy.DECOMPOSE:
        workforce._decompose_task.assert_called_once_with(task)
        workforce._post_ready_tasks.assert_awaited_once_with()
        assert list(workforce._pending_tasks) == [subtask]
        assert halt is True
    elif strategy is RecoveryStrategy.CREATE_WORKER:
        workforce._create_worker_node_for_task.assert_awaited_once_with(task)
        workforce._post_task.assert_awaited_once_with(task, "created-worker")

    assert halt is (strategy is RecoveryStrategy.DECOMPOSE)
