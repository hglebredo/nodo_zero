"""audit.py - Registro de eventos, métricas derivadas y consulta de trazas."""
from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from persistence import PersistenceLayer

log = logging.getLogger("audit")


class AuditTrail:
    """
    Facade sobre audit_log / trace_events.
    Escribe eventos, los expone para consultas y (opcionalmente) los emite
    a un EventBus para streaming en tiempo real.
    """

    def __init__(self, db: PersistenceLayer, bus: Any = None):
        self._db = db
        self._bus = bus

    def set_bus(self, bus: Any) -> None:
        """Conecta el bus después de la construcción (útil en wiring de arranque)."""
        self._bus = bus

    # -- Escritura -----------------------------------------------------------

    async def log_event(
        self,
        task_id: str,
        agent_name: str,
        event: str,
        detail: dict[str, Any] | None = None,
        duration_ms: int | None = None,
    ) -> None:
        """Registra un evento de auditoría y lo emite al bus en vivo."""
        payload = detail or {}
        await self._db.save_audit(task_id, agent_name, event, payload, duration_ms)
        if duration_ms is not None:
            log.debug(f"AUDIT [{task_id}] {agent_name}/{event} -> {duration_ms}ms")

        # Si la capa de persistencia ya emite via on_audit, evitamos duplicados.
        if self._bus is not None and getattr(self._db, "on_audit", None) is None:
            self._bus.emit({
                "type": "trace_event",
                "task_id": task_id,
                "agent_name": agent_name,
                "event_type": event,
                "payload": payload,
                "duration_ms": duration_ms,
                "ts": datetime.now(UTC).isoformat(),
            })

    # -- Lectura -------------------------------------------------------------

    async def get_task_trace(self, task_id: str) -> list[dict[str, Any]]:
        """Traza completa de una tarea (timeline) ordenada cronológicamente."""
        assert self._db._pool is not None
        async with self._db._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, task_id, agent_name, event_type, payload, duration_ms, created_at
                FROM trace_events
                WHERE task_id = $1
                ORDER BY created_at ASC, id ASC
                """,
                task_id,
            )
        return [self._row_to_event(r) for r in rows]

    async def get_recent_events(self, limit: int = 50) -> list[dict[str, Any]]:
        """Últimos N eventos globales (más reciente primero)."""
        assert self._db._pool is not None
        async with self._db._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id, task_id, agent_name, event_type, payload, duration_ms, created_at
                FROM trace_events
                ORDER BY created_at DESC, id DESC
                LIMIT $1
                """,
                limit,
            )
        return [self._row_to_event(r) for r in rows]

    # -- Métricas agregadas --------------------------------------------------

    async def get_stats(self) -> dict[str, Any]:
        """Estadísticas globales para salud/observabilidad."""
        assert self._db._pool is not None
        async with self._db._pool.acquire() as conn:
            status_rows = await conn.fetch(
                "SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status"
            )
            status_counts = {r["status"]: r["cnt"] for r in status_rows}

            event_rows = await conn.fetch("""
                SELECT event_type, COUNT(*) AS cnt
                FROM audit_log
                WHERE created_at > NOW() - INTERVAL '24 hours'
                GROUP BY event_type
            """)
            event_counts = {r["event_type"]: r["cnt"] for r in event_rows}

            success_rate_row = await conn.fetchrow("""
                SELECT
                    COUNT(*) FILTER (WHERE status = 'succeeded') AS ok,
                    COUNT(*) FILTER (WHERE status = 'failed')    AS fail,
                    COUNT(*)                                       AS total
                FROM tasks
                WHERE finished_at > NOW() - INTERVAL '24 hours'
            """)

        success_rate = 0.0
        if success_rate_row and success_rate_row["total"] > 0:
            success_rate = round(success_rate_row["ok"] / success_rate_row["total"] * 100, 2)

        return {
            "tasks_by_status": status_counts,
            "events_last_24h": event_counts,
            "success_rate_24h_pct": success_rate,
            "generated_at": datetime.now(UTC).isoformat(),
        }

    async def get_agent_performance(self) -> list[dict[str, Any]]:
        """Rendimiento por agente: éxitos, fallos, freezes y duración media."""
        assert self._db._pool is not None
        async with self._db._pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT
                    agent_name,
                    COUNT(*) FILTER (WHERE event_type = 'succeeded')      AS ok_count,
                    COUNT(*) FILTER (WHERE event_type = 'failed_attempt') AS fail_count,
                    COUNT(*) FILTER (WHERE event_type = 'freeze_detected') AS freeze_count,
                    AVG(duration_ms)                                       AS avg_duration_ms
                FROM audit_log
                GROUP BY agent_name
                ORDER BY agent_name
            """)
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            if d.get("avg_duration_ms") is not None:
                d["avg_duration_ms"] = float(d["avg_duration_ms"])
            out.append(d)
        return out

    # -- Helpers -------------------------------------------------------------

    @staticmethod
    def _row_to_event(r: Any) -> dict[str, Any]:
        payload = r["payload"]
        if not isinstance(payload, dict):
            payload = {} if payload is None else payload
        created_at = r["created_at"]
        return {
            "id": r["id"],
            "task_id": str(r["task_id"]),
            "agent_name": r["agent_name"],
            "event_type": r["event_type"],
            "payload": payload,
            "duration_ms": r["duration_ms"],
            "ts": created_at.isoformat() if created_at else None,
        }
