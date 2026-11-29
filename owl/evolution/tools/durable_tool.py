"""CAMEL-compatible FunctionTool wrapper backed by the durable ledger."""

from __future__ import annotations

import inspect
import json
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Generator, Optional

from camel.toolkits.function_tool import FunctionTool

from owl.evolution.domain.enums import ToolExecutionStatus, ToolPolicy
from owl.evolution.domain.models import (
    DomainModel,
    NonEmptyString,
    UUIDString,
)

from .ledger import (
    ReconciliationDetermination,
    ToolExecutionInProgress,
    ToolExecutionLedger,
    ToolExecutionPreviouslyFailed,
    ToolReconciler,
)
from .policies import (
    LogicalOperationResolver,
    ToolPolicyConfig,
    build_idempotency_key,
    canonical_json,
    sanitize_arguments,
    sha256_json,
)


class DurableToolError(RuntimeError):
    pass


class MissingToolExecutionContext(DurableToolError):
    pass


class ApprovalRequiredError(DurableToolError):
    def __init__(self, message: str, execution_id: str):
        super().__init__(message)
        self.execution_id = execution_id


class ToolResultPersistenceError(DurableToolError):
    pass


class ToolPostconditionError(DurableToolError):
    pass


class ToolFaultStage(str, Enum):
    AFTER_PLANNED_COMMIT = "AFTER_PLANNED_COMMIT"
    AFTER_RUNNING_COMMIT = "AFTER_RUNNING_COMMIT"
    BEFORE_TOOL_CALL = "BEFORE_TOOL_CALL"
    AFTER_TOOL_CALL = "AFTER_TOOL_CALL"
    AFTER_SUCCEEDED_COMMIT = "AFTER_SUCCEEDED_COMMIT"


class ToolExecutionContext(DomainModel):
    run_id: UUIDString
    task_id: UUIDString
    attempt_id: UUIDString
    logical_operation_id: Optional[NonEmptyString] = None
    approval_granted: bool = False


_TOOL_IDEMPOTENCY_KEY: ContextVar[Optional[str]] = ContextVar(
    "owl_evolution_tool_idempotency_key", default=None
)
_TOOL_CONTEXT: ContextVar[Optional[ToolExecutionContext]] = ContextVar(
    "owl_evolution_tool_execution_context", default=None
)


@contextmanager
def tool_execution_scope(
    context: ToolExecutionContext,
) -> Generator[None, None, None]:
    token = _TOOL_CONTEXT.set(context)
    try:
        yield
    finally:
        _TOOL_CONTEXT.reset(token)


def current_tool_execution_context() -> Optional[ToolExecutionContext]:
    return _TOOL_CONTEXT.get()


def current_tool_idempotency_key() -> Optional[str]:
    """Return the program-generated key for an external idempotent adapter."""
    return _TOOL_IDEMPOTENCY_KEY.get()


@contextmanager
def _idempotency_scope(
    idempotency_key: str,
) -> Generator[None, None, None]:
    token = _TOOL_IDEMPOTENCY_KEY.set(idempotency_key)
    try:
        yield
    finally:
        _TOOL_IDEMPOTENCY_KEY.reset(token)


@dataclass(frozen=True, slots=True)
class _PreparedExecution:
    execution_id: str
    safe_arguments: dict[str, Any]
    idempotency_key: str
    reused_result: Any = None
    reused: bool = False


class DurableFunctionTool(FunctionTool):
    """Execute a FunctionTool only after durable PLANNED/RUNNING commits."""

    def __init__(
        self,
        func: Callable[..., Any],
        *,
        ledger: ToolExecutionLedger,
        policy: ToolPolicyConfig,
        tool_version: str = "1",
        operation_resolver: Optional[LogicalOperationResolver] = None,
        reconciler: Optional[ToolReconciler] = None,
        postcondition_verifier: Optional[
            Callable[[Any, dict[str, Any]], bool]
        ] = None,
        precondition_checker: Optional[Callable[[dict[str, Any]], bool]] = None,
        deterministic_exception_types: tuple[type[Exception], ...] = (),
        external_ref_resolver: Optional[Callable[[Any], Optional[str]]] = None,
        fault_injector: Optional[Callable[[ToolFaultStage, str], None]] = None,
        openai_tool_schema: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(func, openai_tool_schema=openai_tool_schema)
        if policy.policy is ToolPolicy.IDEMPOTENT and (
            precondition_checker is None or postcondition_verifier is None
        ):
            raise ValueError(
                "IDEMPOTENT tools require precondition and postcondition verifiers"
            )
        if any(
            not isinstance(error_type, type)
            or not issubclass(error_type, Exception)
            for error_type in deterministic_exception_types
        ):
            raise TypeError("deterministic_exception_types must contain Exception types")
        if reconciler is not None and not policy.reconciliation_available:
            raise ValueError("reconciler requires reconciliation_available policy")
        self.ledger = ledger
        self.policy_config = policy
        self.tool_version = tool_version
        self.operation_resolver = operation_resolver or LogicalOperationResolver()
        self.reconciler = reconciler
        self.postcondition_verifier = postcondition_verifier
        self.precondition_checker = precondition_checker
        self.deterministic_exception_types = deterministic_exception_types
        self.external_ref_resolver = external_ref_resolver
        self.fault_injector = fault_injector

    def _fault(self, stage: ToolFaultStage, execution_id: str) -> None:
        if self.fault_injector is not None:
            self.fault_injector(stage, execution_id)

    def _bound_arguments(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> dict[str, Any]:
        try:
            bound = inspect.signature(self.func).bind(*args, **kwargs)
            bound.apply_defaults()
        except TypeError as exc:
            raise DurableToolError(f"invalid tool arguments: {exc}") from exc
        return dict(bound.arguments)

    def _prepare(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> _PreparedExecution:
        context = current_tool_execution_context()
        if context is None:
            raise MissingToolExecutionContext(
                "DurableFunctionTool requires a ToolExecutionContext"
            )
        tool_name = self.get_function_name()
        arguments = self._bound_arguments(args, kwargs)
        safe_arguments = sanitize_arguments(arguments)
        args_hash = sha256_json(arguments)
        operation = self.operation_resolver.resolve(
            task_id=context.task_id,
            tool_name=tool_name,
            context_operation_id=context.logical_operation_id,
        )
        idempotency_key = build_idempotency_key(
            run_id=context.run_id,
            task_id=context.task_id,
            logical_operation_id=operation.logical_operation_id,
            tool_name=tool_name,
            tool_version=self.tool_version,
            args_hash=args_hash,
        )
        execution = self.ledger.plan(
            run_id=context.run_id,
            task_id=context.task_id,
            attempt_id=context.attempt_id,
            tool_name=tool_name,
            tool_version=self.tool_version,
            policy=self.policy_config.policy,
            idempotency_key=idempotency_key,
            args_json=safe_arguments,
            args_hash=args_hash,
        )
        self._fault(ToolFaultStage.AFTER_PLANNED_COMMIT, execution.id)

        if execution.status is ToolExecutionStatus.SUCCEEDED:
            return _PreparedExecution(
                execution.id,
                safe_arguments,
                idempotency_key,
                reused_result=self._decode_result(execution.result_json),
                reused=True,
            )
        if execution.status is ToolExecutionStatus.RUNNING:
            raise ToolExecutionInProgress(execution.id)
        if execution.status is ToolExecutionStatus.FAILED:
            raise ToolExecutionPreviouslyFailed(execution.error or execution.id)
        if execution.status is ToolExecutionStatus.UNKNOWN:
            if self.reconciler is not None:
                result = self.ledger.reconcile(execution.id, self.reconciler)
                latest = self.ledger.get_by_id(execution.id)
                if (
                    result.determination
                    is ReconciliationDetermination.CONFIRMED_SUCCEEDED
                    and latest is not None
                ):
                    return _PreparedExecution(
                        execution.id,
                        safe_arguments,
                        idempotency_key,
                        reused_result=self._decode_result(latest.result_json),
                        reused=True,
                    )
            raise ApprovalRequiredError(
                "UNKNOWN tool execution requires reconciliation or approval",
                execution.id,
            )

        approval_reason = self.policy_config.approval_reason(
            has_explicit_operation=operation.explicit,
            approval_granted=context.approval_granted,
        )
        if approval_reason is not None:
            if execution.reconcile_status != "APPROVAL_REQUIRED":
                self.ledger.require_approval(execution.id, approval_reason)
            raise ApprovalRequiredError(approval_reason, execution.id)

        return _PreparedExecution(execution.id, safe_arguments, idempotency_key)

    def _start(self, prepared: _PreparedExecution) -> None:
        started = self.ledger.start(prepared.execution_id)
        self._fault(ToolFaultStage.AFTER_RUNNING_COMMIT, started.id)
        self._fault(ToolFaultStage.BEFORE_TOOL_CALL, started.id)

    def _check_precondition(self, prepared: _PreparedExecution) -> bool:
        if self.precondition_checker is None:
            return False
        try:
            return bool(self.precondition_checker(prepared.safe_arguments))
        except Exception as exc:
            raise DurableToolError(
                f"tool precondition check failed: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _encode_result(result: Any) -> dict[str, Any]:
        canonical = canonical_json({"value": result})
        value = json.loads(canonical)
        if not isinstance(value, dict):
            raise DurableToolError("tool result envelope must be a JSON object")
        return value

    @staticmethod
    def _decode_result(result: Any) -> Any:
        if isinstance(result, dict) and "value" in result:
            return result["value"]
        return result

    def _handle_tool_error(self, execution_id: str, error: Exception) -> None:
        cause = error.__context__ or error
        deterministic = isinstance(cause, self.deterministic_exception_types)
        message = f"{type(cause).__name__}: tool execution reported an error"
        if (
            self.policy_config.policy is ToolPolicy.READ_ONLY
            or deterministic
        ):
            self.ledger.fail(execution_id, message)
        else:
            self.ledger.mark_unknown(execution_id, message)

    def _complete(
        self,
        prepared: _PreparedExecution,
        result: Any,
        *,
        precondition_satisfied: bool = False,
    ) -> Any:
        try:
            self._fault(ToolFaultStage.AFTER_TOOL_CALL, prepared.execution_id)
            if (
                not precondition_satisfied
                and self.postcondition_verifier is not None
                and not self.postcondition_verifier(result, prepared.safe_arguments)
            ):
                raise ToolPostconditionError("tool postcondition was not verified")
            envelope = self._encode_result(result)
            external_ref = (
                self.external_ref_resolver(result)
                if self.external_ref_resolver is not None
                and not precondition_satisfied
                else None
            )
        except Exception as exc:
            self.ledger.mark_unknown(
                prepared.execution_id,
                f"post-execution validation failed: {type(exc).__name__}",
            )
            raise

        try:
            self.ledger.succeed(
                prepared.execution_id,
                envelope,
                external_ref=external_ref,
            )
        except Exception as exc:
            try:
                latest = self.ledger.get_by_id(prepared.execution_id)
            except Exception as read_error:
                raise ToolResultPersistenceError(
                    "tool executed but its result could not be verified in the ledger"
                ) from read_error
            if latest is not None and latest.status is ToolExecutionStatus.SUCCEEDED:
                return self._decode_result(latest.result_json)
            try:
                self.ledger.mark_unknown(
                    prepared.execution_id,
                    f"result persistence failed: {type(exc).__name__}",
                )
            except Exception as recovery_error:
                raise ToolResultPersistenceError(
                    "tool result persistence failed and UNKNOWN could not be committed"
                ) from recovery_error
            raise ToolResultPersistenceError(
                "tool executed but its result was not durably confirmed"
            ) from exc
        self._fault(ToolFaultStage.AFTER_SUCCEEDED_COMMIT, prepared.execution_id)
        return result

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        prepared = self._prepare(args, kwargs)
        if prepared.reused:
            return prepared.reused_result
        if self._check_precondition(prepared):
            self._start(prepared)
            return self._complete(
                prepared, None, precondition_satisfied=True
            )
        self._start(prepared)
        try:
            if inspect.iscoroutinefunction(self.func):
                async def invoke_async():
                    with _idempotency_scope(prepared.idempotency_key):
                        return await self.func(*args, **kwargs)

                result = self._run_async_in_persistent_loop(invoke_async())
            else:
                with _idempotency_scope(prepared.idempotency_key):
                    result = super().__call__(*args, **kwargs)
        except Exception as exc:
            try:
                self._handle_tool_error(prepared.execution_id, exc)
            except Exception as persistence_error:
                raise DurableToolError(
                    "tool failed and its failure state could not be persisted"
                ) from persistence_error
            raise
        return self._complete(prepared, result)

    async def async_call(self, *args: Any, **kwargs: Any) -> Any:
        import asyncio

        prepared = await asyncio.to_thread(self._prepare, args, kwargs)
        if prepared.reused:
            return prepared.reused_result
        if await asyncio.to_thread(self._check_precondition, prepared):
            await asyncio.to_thread(self._start, prepared)
            return await asyncio.to_thread(
                self._complete,
                prepared,
                None,
                precondition_satisfied=True,
            )
        await asyncio.to_thread(self._start, prepared)
        try:
            if inspect.iscoroutinefunction(self.func):
                with _idempotency_scope(prepared.idempotency_key):
                    result = await self.func(*args, **kwargs)
            else:
                def invoke_sync():
                    with _idempotency_scope(prepared.idempotency_key):
                        return self.func(*args, **kwargs)

                result = await asyncio.to_thread(invoke_sync)
                if inspect.isawaitable(result):
                    with _idempotency_scope(prepared.idempotency_key):
                        result = await result
        except Exception as exc:
            try:
                await asyncio.to_thread(
                    self._handle_tool_error, prepared.execution_id, exc
                )
            except Exception as persistence_error:
                raise DurableToolError(
                    "tool failed and its failure state could not be persisted"
                ) from persistence_error
            raise
        return await asyncio.to_thread(self._complete, prepared, result)
