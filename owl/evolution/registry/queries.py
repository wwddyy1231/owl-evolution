from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from owl.evolution.domain.enums import DrainStatus, RegistryWorkerStatus


@dataclass(frozen=True, slots=True)
class DrainProgress:
    drain_id: str
    worker_id: str
    drain_status: DrainStatus
    worker_status: RegistryWorkerStatus
    active_attempts: int
    active_tasks: int
    pending_approvals: int
    deadline_at: datetime | None

    @property
    def blocked(self) -> bool:
        return (
            self.active_attempts > 0
            or self.active_tasks > 0
            or self.pending_approvals > 0
        )
