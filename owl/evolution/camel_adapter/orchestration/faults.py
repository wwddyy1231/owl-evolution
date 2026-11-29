"""Deterministic fault injection points for durable workforce tests."""

from __future__ import annotations

from enum import Enum
from typing import Optional


class DurabilityFaultStage(str, Enum):
    AFTER_CP1 = "AFTER_CP1"
    AFTER_CP2 = "AFTER_CP2"
    AFTER_CP3 = "AFTER_CP3"
    AFTER_CP4 = "AFTER_CP4"
    AFTER_CP5 = "AFTER_CP5"
    BEFORE_CALLBACK_ACK = "BEFORE_CALLBACK_ACK"


class InjectedDurabilityFault(RuntimeError):
    """Raised when a configured durability boundary is reached."""


class DurabilityFaultController:
    def __init__(
        self, fail_at: Optional[DurabilityFaultStage | str] = None
    ) -> None:
        self.fail_at = (
            DurabilityFaultStage(fail_at) if fail_at is not None else None
        )
        self.triggered = False

    def check(self, stage: DurabilityFaultStage) -> None:
        if self.fail_at is stage and not self.triggered:
            self.triggered = True
            raise InjectedDurabilityFault(
                f"injected durability fault at {stage.value}"
            )
