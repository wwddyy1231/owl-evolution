"""WorkerSpec normalization, validation, and immutable version comparison."""

from __future__ import annotations

import re
from typing import Any

from owl.evolution.domain.models import WorkerSpec

from .exceptions import RegistryValidationError

_TAG_ALIASES = {
    "py": "python",
    "python3": "python",
    "python_3": "python",
    "back_end": "backend",
    "front_end": "frontend",
    "sql_database": "database",
    "schema_design": "database_schema",
    "unit_tests": "testing",
    "pytest": "testing",
    "docs": "documentation",
}
_SENSITIVE_KEYS = {
    "api_key",
    "apikey",
    "authorization",
    "password",
    "secret",
    "access_token",
    "refresh_token",
}


def normalize_capability_tag(value: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")
    normalized = _TAG_ALIASES.get(normalized, normalized)
    if not normalized or len(normalized) > 64:
        raise RegistryValidationError("capability tag must contain 1-64 characters")
    if not re.fullmatch(r"[a-z][a-z0-9_]*", normalized):
        raise RegistryValidationError(f"invalid capability tag {value!r}")
    return normalized


def normalize_capabilities(capabilities: dict[str, float]) -> dict[str, float]:
    normalized: dict[str, float] = {}
    for name, proficiency in capabilities.items():
        tag = normalize_capability_tag(name)
        existing = normalized.get(tag)
        if existing is not None and existing != proficiency:
            raise RegistryValidationError(
                f"capability aliases for {tag!r} have conflicting proficiency"
            )
        normalized[tag] = proficiency
    return dict(sorted(normalized.items()))


def validate_safe_config(value: Any, path: str = "config") -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            normalized_key = str(key).strip().lower()
            if normalized_key in _SENSITIVE_KEYS and not normalized_key.endswith(
                ("_ref", "_env")
            ):
                raise RegistryValidationError(
                    f"{path}.{key} must contain a safe reference instead of a secret"
                )
            validate_safe_config(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            validate_safe_config(item, f"{path}[{index}]")
    elif isinstance(value, str) and value.lower().startswith(("sk-", "bearer ")):
        raise RegistryValidationError(f"{path} appears to contain a credential")


def normalize_spec(spec: WorkerSpec) -> WorkerSpec:
    validate_safe_config(spec.tools, "tools")
    validate_safe_config(spec.model, "model")
    validate_safe_config(spec.cost, "cost")
    validate_safe_config(spec.concurrency, "concurrency")
    validate_safe_config(spec.permissions, "permissions")
    max_concurrency(spec)
    return spec.model_copy(
        update={"capabilities": normalize_capabilities(spec.capabilities)}
    )


def max_concurrency(spec: WorkerSpec) -> int:
    value = spec.concurrency.get("max_concurrency", 1)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise RegistryValidationError("max_concurrency must be a positive integer")
    return value


def comparable_spec(spec: WorkerSpec) -> dict[str, Any]:
    return spec.model_dump(exclude={"version", "created_at", "updated_at"})


def diff_specs(previous: WorkerSpec, current: WorkerSpec) -> dict[str, dict[str, Any]]:
    before = comparable_spec(previous)
    after = comparable_spec(current)
    return {
        key: {"before": before.get(key), "after": after.get(key)}
        for key in sorted(set(before) | set(after))
        if before.get(key) != after.get(key)
    }
