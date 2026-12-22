"""models.py — Tipos compartidos entre módulos."""
from __future__ import annotations

import enum
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

# ── Enums ──────────────────────────────────────────────

class TaskStatus(str, enum.Enum):
    PENDING   = "pending"
    RUNNING   = "running"
    SUCCEEDED = "succeeded"
    FAILED    = "failed"
    CANCELLED = "cancelled"
    RETRYING  = "retrying"


class EventType(str, enum.Enum):
    START     = "started"
    OK        = "succeeded"
    FAILED    = "failed_attempt"
    CANCELLED = "cancelled"
    RETRY     = "retrying"
    GIVE_UP   = "gave_up"
    FREEZE    = "freeze_detected"
    HEARTBEAT = "heartbeat_sent"
    # El circuito abierto impidió la llamada (valor permitido por el CHECK).
    CIRCUIT_OPEN = "skip"


# ── Modelos ────────────────────────────────────────────

@dataclass
class TaskRecord:
    """Registro persistente de una tarea."""
    task_id: str
    name: str
    status: TaskStatus = TaskStatus.PENDING
    payload: dict[str, Any] = field(default_factory=dict)
    result: Any | None = None
    error: str | None = None
    attempts: int = 0
    max_attempts: int = 8
    next_retry_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = self.status.value if isinstance(self.status, TaskStatus) else self.status
        for k in ("next_retry_at", "started_at", "finished_at", "created_at"):
            if d.get(k):
                d[k] = d[k].isoformat() if isinstance(d[k], datetime) else d[k]
        return d


@dataclass
class WorkerHeartbeat:
    """Estado de latido de un worker."""
    worker_id: str
    last_seen: datetime = field(default_factory=lambda: datetime.now(UTC))
    pid: int = 0
    active_tasks: int = 0


@dataclass
class AgentTask:
    """Tarea de alto nivel para el orquestador de agentes."""
    task_id: str
    objective: str
    status: TaskStatus = TaskStatus.PENDING
    result: str | None = None
    error: str | None = None
    reasoning_trace: list = field(default_factory=list)
