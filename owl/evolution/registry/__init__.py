from .exceptions import (
    CapacityExhaustedError,
    DrainBlockedError,
    RegistrationConflictError,
    RegistryError,
    RegistryValidationError,
    WorkerNotFoundError,
    WorkerUnavailableError,
)
from .queries import DrainProgress
from .versioning import diff_specs, normalize_capability_tag

__all__ = [
    "CapacityExhaustedError",
    "DrainBlockedError",
    "DrainProgress",
    "RegistrationConflictError",
    "RegistryError",
    "RegistryValidationError",
    "WorkerNotFoundError",
    "WorkerRegistry",
    "WorkerUnavailableError",
    "diff_specs",
    "normalize_capability_tag",
]


def __getattr__(name: str):
    if name == "WorkerRegistry":
        from .service import WorkerRegistry

        return WorkerRegistry
    raise AttributeError(name)
