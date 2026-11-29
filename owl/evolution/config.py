"""Minimal runtime configuration for OWL Evolution."""

from dataclasses import dataclass
from pathlib import Path

EVOLUTION_RUNTIME_VERSION = "0.1.0"
SUPPORTED_CAMEL_VERSION = "0.2.84"


@dataclass(frozen=True, slots=True)
class EvolutionConfig:
    """Configuration shared by the first Evolution runtime components.

    T0 deliberately keeps this object independent of persistence and durable
    execution implementations.  Those concerns are introduced by later
    roadmap tasks.
    """

    database_path: Path = Path(".owl-evolution/evolution.db")
    runtime_version: str = EVOLUTION_RUNTIME_VERSION
    max_concurrent_tasks: int = 1
    task_timeout_seconds: float = 600.0

    def __post_init__(self) -> None:
        object.__setattr__(self, "database_path", Path(self.database_path))
        if not self.runtime_version.strip():
            raise ValueError("runtime_version must not be empty")
        if self.max_concurrent_tasks < 1:
            raise ValueError("max_concurrent_tasks must be at least 1")
        if self.task_timeout_seconds <= 0:
            raise ValueError("task_timeout_seconds must be positive")
