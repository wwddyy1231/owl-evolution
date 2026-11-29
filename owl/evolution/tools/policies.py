"""Program-controlled tool policies and logical operation identifiers."""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from dataclasses import dataclass
from typing import Any, Mapping, Optional

from pydantic import JsonValue, TypeAdapter, ValidationError

from owl.evolution.domain.enums import ToolPolicy

_JSON_ADAPTER = TypeAdapter(JsonValue)
_LOGICAL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "apikey",
        "access_token",
        "refresh_token",
        "token",
        "password",
        "passwd",
        "secret",
        "client_secret",
        "authorization",
        "cookie",
        "set-cookie",
    }
)


class ToolPolicyError(ValueError):
    pass


class UnsafeToolPolicyError(ToolPolicyError):
    pass


class CanonicalArgumentsError(ToolPolicyError):
    pass


class LogicalOperationError(ToolPolicyError):
    pass


@dataclass(frozen=True, slots=True)
class ToolPolicyConfig:
    policy: ToolPolicy
    external_idempotency: bool = False
    reconciliation_available: bool = False
    require_explicit_logical_operation: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.policy, ToolPolicy):
            raise ToolPolicyError("policy must be a ToolPolicy value")

    @property
    def automatically_retryable(self) -> bool:
        return self.policy is ToolPolicy.READ_ONLY

    def approval_reason(
        self, *, has_explicit_operation: bool, approval_granted: bool
    ) -> Optional[str]:
        if self.policy is not ToolPolicy.SIDE_EFFECT or approval_granted:
            return None
        if self.require_explicit_logical_operation and not has_explicit_operation:
            return "SIDE_EFFECT requires an explicit logical operation id"
        if not self.external_idempotency and not self.reconciliation_available:
            return "SIDE_EFFECT has neither external idempotency nor reconciliation"
        return None


def _is_sensitive(key: str) -> bool:
    normalized = key.strip().lower().replace("-", "_")
    return normalized in _SENSITIVE_KEYS or normalized.endswith("_token") or normalized.endswith("_secret")


def _normalize_json(value: Any, *, redact_sensitive: bool = False) -> JsonValue:
    if isinstance(value, str):
        return unicodedata.normalize("NFC", value)
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise CanonicalArgumentsError("NaN and Infinity are not valid tool arguments")
        return value
    if isinstance(value, (list, tuple)):
        return [
            _normalize_json(item, redact_sensitive=redact_sensitive)
            for item in value
        ]
    if isinstance(value, Mapping):
        normalized: dict[str, JsonValue] = {}
        for raw_key, item in value.items():
            if not isinstance(raw_key, str):
                raise CanonicalArgumentsError("JSON object keys must be strings")
            key = unicodedata.normalize("NFC", raw_key)
            if redact_sensitive and _is_sensitive(key):
                continue
            if key in normalized:
                raise CanonicalArgumentsError("normalized JSON keys collide")
            normalized[key] = _normalize_json(
                item, redact_sensitive=redact_sensitive
            )
        return normalized
    if hasattr(value, "model_dump"):
        return _normalize_json(
            value.model_dump(mode="json"), redact_sensitive=redact_sensitive
        )
    try:
        return _JSON_ADAPTER.validate_python(value)
    except ValidationError as exc:
        raise CanonicalArgumentsError(
            f"tool arguments must be JSON-safe, got {type(value).__name__}"
        ) from exc


def sanitize_arguments(arguments: Mapping[str, Any]) -> dict[str, JsonValue]:
    normalized = _normalize_json(arguments, redact_sensitive=True)
    if not isinstance(normalized, dict):
        raise CanonicalArgumentsError("tool arguments must form a JSON object")
    return normalized


def canonical_json(value: Any) -> str:
    normalized = _normalize_json(value)
    return json.dumps(
        normalized,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def sha256_json(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def build_idempotency_key(
    *,
    run_id: str,
    task_id: str,
    logical_operation_id: str,
    tool_name: str,
    tool_version: str,
    args_hash: str,
) -> str:
    parts = (
        run_id,
        task_id,
        logical_operation_id,
        tool_name,
        tool_version,
        args_hash,
    )
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class ResolvedOperation:
    logical_operation_id: str
    explicit: bool


class LogicalOperationResolver:
    """Resolve stable operation IDs from trusted runtime context/configuration."""

    def __init__(self, configured_operation_id: Optional[str] = None) -> None:
        self.configured_operation_id = configured_operation_id
        if configured_operation_id is not None:
            self._validate(configured_operation_id)

    @staticmethod
    def _validate(value: str) -> str:
        if not _LOGICAL_ID.fullmatch(value):
            raise LogicalOperationError(
                "logical operation id must use 1-256 safe ASCII characters"
            )
        return value

    def resolve(
        self,
        *,
        task_id: str,
        tool_name: str,
        context_operation_id: Optional[str] = None,
    ) -> ResolvedOperation:
        if context_operation_id is not None:
            return ResolvedOperation(self._validate(context_operation_id), True)
        if self.configured_operation_id is not None:
            return ResolvedOperation(self.configured_operation_id, True)
        generated = f"task:{task_id}:tool:{tool_name}"
        return ResolvedOperation(self._validate(generated), False)
