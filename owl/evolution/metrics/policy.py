"""Canonical task categories used by capability metrics."""

from __future__ import annotations

import re

CANONICAL_TASK_CATEGORIES = frozenset(
    {
        "python_development",
        "frontend_development",
        "database",
        "testing",
        "debugging",
        "documentation",
        "repo_analysis",
        "architecture",
        "planning",
        "review",
        "general",
    }
)

_ALIASES = {
    "python": "python_development",
    "python_development": "python_development",
    "implementation": "python_development",
    "backend": "python_development",
    "frontend": "frontend_development",
    "frontend_development": "frontend_development",
    "web": "frontend_development",
    "db": "database",
    "database": "database",
    "sql": "database",
    "test": "testing",
    "testing": "testing",
    "qa": "testing",
    "debug": "debugging",
    "debugging": "debugging",
    "docs": "documentation",
    "documentation": "documentation",
    "repo_analysis": "repo_analysis",
    "repository_analysis": "repo_analysis",
    "architect": "architecture",
    "architecture": "architecture",
    "planner": "planning",
    "planning": "planning",
    "reviewer": "review",
    "review": "review",
    "generalist": "general",
    "general": "general",
}


def normalize_task_category(value: str | None) -> str:
    """Map persisted task types onto a stable, bounded vocabulary."""

    if value is None:
        return "general"
    normalized = re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")
    return _ALIASES.get(normalized, "general")
