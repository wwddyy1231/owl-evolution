"""OWL Evolution compatibility and runtime foundations."""

from .config import (
    EVOLUTION_RUNTIME_VERSION,
    SUPPORTED_CAMEL_VERSION,
    EvolutionConfig,
)

__all__ = [
    "EVOLUTION_RUNTIME_VERSION",
    "SUPPORTED_CAMEL_VERSION",
    "EvolutionConfig",
]

__version__ = EVOLUTION_RUNTIME_VERSION
