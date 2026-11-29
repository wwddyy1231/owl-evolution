"""Compatibility adapters between CAMEL runtime events and Evolution."""

from .callback import PersistenceCallback
from .facts import (
    CallbackErrorCode,
    CallbackEventType,
    CallbackFact,
    CallbackFactError,
    CallbackMappingError,
    ConsumptionDecision,
    FactAppendResult,
    FactBatch,
    FactBuffer,
    FactBufferFullError,
    FactConsumer,
    FactIdempotencyConflictError,
    FactValidationError,
)

__all__ = [
    "CallbackErrorCode",
    "CallbackEventType",
    "CallbackFact",
    "CallbackFactError",
    "CallbackMappingError",
    "ConsumptionDecision",
    "FactAppendResult",
    "FactBatch",
    "FactBuffer",
    "FactBufferFullError",
    "FactConsumer",
    "FactIdempotencyConflictError",
    "FactValidationError",
    "PersistenceCallback",
]
