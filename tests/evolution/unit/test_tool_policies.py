"""Tool policy, canonical JSON, and logical operation tests."""

import math
from uuid import uuid4

import pytest

from owl.evolution.domain.enums import ToolPolicy
from owl.evolution.tools import (
    CanonicalArgumentsError,
    LogicalOperationError,
    LogicalOperationResolver,
    ToolPolicyConfig,
    ToolPolicyError,
    build_idempotency_key,
    canonical_json,
    sanitize_arguments,
    sha256_json,
)


def uid() -> str:
    return str(uuid4())


@pytest.mark.parametrize("policy", list(ToolPolicy))
def test_all_three_tool_policies_are_program_configured(policy):
    config = ToolPolicyConfig(policy)
    assert config.policy is policy
    assert config.automatically_retryable is (policy is ToolPolicy.READ_ONLY)


def test_illegal_policy_is_rejected():
    with pytest.raises(ToolPolicyError):
        ToolPolicyConfig("SIDE_EFFECT")


def test_side_effect_without_safeguard_requires_approval():
    config = ToolPolicyConfig(ToolPolicy.SIDE_EFFECT)
    assert "neither external" in config.approval_reason(
        has_explicit_operation=True, approval_granted=False
    )
    assert config.approval_reason(
        has_explicit_operation=True, approval_granted=True
    ) is None


def test_side_effect_explicit_operation_gate_cannot_be_bypassed():
    config = ToolPolicyConfig(
        ToolPolicy.SIDE_EFFECT,
        external_idempotency=True,
        require_explicit_logical_operation=True,
    )
    assert "explicit logical" in config.approval_reason(
        has_explicit_operation=False, approval_granted=False
    )
    assert config.approval_reason(
        has_explicit_operation=True, approval_granted=False
    ) is None


def test_side_effect_requires_explicit_logical_operation_by_default():
    config = ToolPolicyConfig(
        ToolPolicy.SIDE_EFFECT,
        external_idempotency=True,
    )
    assert config.approval_reason(
        has_explicit_operation=False, approval_granted=False
    )


def test_canonical_json_is_key_order_and_unicode_stable():
    decomposed = "e\u0301"
    composed = "é"
    first = {"z": 1.5, "text": decomposed, "nested": {"b": 2, "a": 1}}
    second = {"nested": {"a": 1, "b": 2}, "text": composed, "z": 1.5}

    assert canonical_json(first) == canonical_json(second)
    assert sha256_json(first) == sha256_json(second)


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_canonical_json_rejects_non_finite_numbers(value):
    with pytest.raises(CanonicalArgumentsError):
        canonical_json({"value": value})


def test_sensitive_arguments_are_recursively_excluded():
    safe = sanitize_arguments(
        {
            "query": "hello",
            "api_key": "top-secret",
            "headers": {
                "Authorization": "Bearer secret",
                "trace": "kept",
                "refresh-token": "hidden",
            },
        }
    )

    assert safe == {"query": "hello", "headers": {"trace": "kept"}}
    serialized = canonical_json(safe)
    assert "secret" not in serialized
    assert "Authorization" not in serialized


def test_secret_values_are_redacted_but_still_affect_argument_hash():
    first = {"query": "hello", "api_key": "first-secret"}
    second = {"query": "hello", "api_key": "second-secret"}

    assert sanitize_arguments(first) == sanitize_arguments(second)
    assert sha256_json(first) != sha256_json(second)


def test_non_json_arguments_are_rejected():
    with pytest.raises(CanonicalArgumentsError, match="JSON-safe"):
        sanitize_arguments({"callable": lambda: None})


def test_different_arguments_produce_different_hashes_and_keys():
    run_id, task_id = uid(), uid()
    first_hash = sha256_json({"value": 1})
    second_hash = sha256_json({"value": 2})
    first_key = build_idempotency_key(
        run_id=run_id,
        task_id=task_id,
        logical_operation_id="write:report",
        tool_name="write_file",
        tool_version="1",
        args_hash=first_hash,
    )
    second_key = build_idempotency_key(
        run_id=run_id,
        task_id=task_id,
        logical_operation_id="write:report",
        tool_name="write_file",
        tool_version="1",
        args_hash=second_hash,
    )

    assert first_hash != second_hash
    assert first_key != second_key


def test_same_logical_operation_is_stable_across_attempts():
    values = dict(
        run_id=uid(),
        task_id=uid(),
        logical_operation_id="issue:create:42",
        tool_name="create_issue",
        tool_version="1",
        args_hash=sha256_json({"title": "bug"}),
    )
    assert build_idempotency_key(**values) == build_idempotency_key(**values)
    assert "attempt_id" not in values


def test_logical_operation_resolver_prefers_validated_context_then_config():
    resolver = LogicalOperationResolver("configured:operation")
    contextual = resolver.resolve(
        task_id=uid(),
        tool_name="tool",
        context_operation_id="context:operation",
    )
    configured = resolver.resolve(task_id=uid(), tool_name="tool")

    assert contextual.logical_operation_id == "context:operation"
    assert contextual.explicit
    assert configured.logical_operation_id == "configured:operation"
    assert configured.explicit


def test_default_logical_operation_is_deterministic_and_not_explicit():
    task_id = uid()
    resolver = LogicalOperationResolver()
    first = resolver.resolve(task_id=task_id, tool_name="read_file")
    second = resolver.resolve(task_id=task_id, tool_name="read_file")

    assert first == second
    assert not first.explicit


@pytest.mark.parametrize("operation_id", ["", "has spaces", "!unsafe", "x" * 257])
def test_invalid_logical_operation_ids_are_rejected(operation_id):
    with pytest.raises(LogicalOperationError):
        LogicalOperationResolver(operation_id)
