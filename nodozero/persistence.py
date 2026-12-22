"""persistence.py — Capa de persistencia asíncrona con asyncpg."""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC

import asyncpg

from config import CONFIG
from models import TaskRecord, TaskStatus

log = logging.getLogger("persistence")


class PersistenceLayer:
    """Gestiona la conexión a PostgreSQL, migraciones y CRUD de tareas."""

    def __init__(self, dsn: str | None = None):
        self._dsn = dsn or CONFIG.dsn
        self._pool: asyncpg.Pool | None = None
        # Callback opcional: (task_id, agent_name, event, payload, duration_ms) -> None
        # Permite que la capa de observabilidad (bus) reciba eventos sin acoplarse.
        self.on_audit: Callable[..., None] | None = None

    async def connect(self) -> None:
        self._pool = await asyncpg.create_pool(
            self._dsn, min_size=2, max_size=10, command_timeout=30
        )
        log.info("Conexión a PostgreSQL establecida.")
        await self._migrate()

    async def close(self) -> None:
        if self._pool:
            await self._pool.close()
            log.info("Pool de conexiones cerrado.")

    # ── Migraciones ────────────────────────────────────

    async def _migrate(self) -> None:
        """
        Crea el esquema CANÓNICO del proyecto (ver init.sql) de forma idempótica.

        Este migrator es la fuente de verdad para el runtime: usa CREATE TABLE
        IF NOT EXISTS y columnas explícitas, así que nunca entra en conflicto
        con el esquema cargado por init.sql en el contenedor de PostgreSQL.
        """
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    id               UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
                    correlation_id   TEXT        NOT NULL,
                    name             TEXT        NOT NULL,
                    status           TEXT        NOT NULL DEFAULT 'pending'
                                    CHECK (status IN (
                                        'pending', 'running', 'succeeded', 'failed',
                                        'cancelled', 'retrying', 'timeout')),
                    input_payload    JSONB NOT NULL DEFAULT '{}',
                    output_payload   JSONB,
                    error_message    TEXT,
                    next_retry_at    TIMESTAMPTZ,
                    retry_count      INTEGER     NOT NULL DEFAULT 0,
                    max_retries      INTEGER     NOT NULL DEFAULT 8,
                    started_at       TIMESTAMPTZ,
                    finished_at      TIMESTAMPTZ,
                    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

                    duration_ms      INTEGER GENERATED ALWAYS AS (
                        EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000
                    ) STORED
                );

                CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status);
                CREATE INDEX IF NOT EXISTS idx_tasks_next_retry
                    ON tasks (next_retry_at)
                    WHERE status = 'failed' AND next_retry_at IS NOT NULL;

                CREATE TABLE IF NOT EXISTS audit_log (
                    id              BIGSERIAL,
                    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
                    agent_name      TEXT NOT NULL,
                    event_type      TEXT NOT NULL
                                    CHECK (event_type IN (
                                        'started', 'output', 'succeeded', 'failed_attempt',
                                        'gave_up', 'cancelled', 'retrying', 'freeze_detected',
                                        'heartbeat_sent', 'error', 'skip')),
                    payload         JSONB NOT NULL DEFAULT '{}',
                    duration_ms     INTEGER,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
                );

                CREATE TABLE IF NOT EXISTS trace_events (
                    id              BIGSERIAL PRIMARY KEY,
                    task_id         UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
                    agent_name      TEXT NOT NULL,
                    event_type      TEXT NOT NULL
                                    CHECK (event_type IN (
                                        'started', 'output', 'succeeded', 'failed_attempt',
                                        'gave_up', 'cancelled', 'retrying', 'freeze_detected',
                                        'heartbeat_sent', 'error', 'skip')),
                    payload         JSONB NOT NULL DEFAULT '{}',
                    duration_ms     INTEGER,
                    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
                );

                CREATE TABLE IF NOT EXISTS heartbeats (
                    worker_id    TEXT PRIMARY KEY,
                    status      TEXT NOT NULL DEFAULT 'alive',
                    last_seen    TIMESTAMPTZ NOT NULL DEFAULT now(),
                    pid          INTEGER NOT NULL DEFAULT 0,
                    active_tasks INT  NOT NULL DEFAULT 0,
                    metadata     JSONB NOT NULL DEFAULT '{}'
                );

                CREATE INDEX IF NOT EXISTS idx_audit_task_agent_ts ON audit_log (task_id, agent_name, created_at);
                CREATE INDEX IF NOT EXISTS idx_audit_agent         ON audit_log (agent_name);
                CREATE INDEX IF NOT EXISTS idx_trace_task_time     ON trace_events (task_id, created_at);
                CREATE INDEX IF NOT EXISTS idx_heartbeats_last_seen ON heartbeats (last_seen);
            """)
            await conn.execute("""
                CREATE OR REPLACE FUNCTION create_monthly_partition(
                    parent_table  TEXT,
                    months_ahead  INTEGER DEFAULT 3
                ) RETURNS VOID AS $$
                DECLARE
                    start_date DATE;
                    end_date   DATE;
                    part_name  TEXT;
                BEGIN
                    FOR i IN 0..months_ahead LOOP
                        start_date := date_trunc('month', now()) + (i || ' months')::INTERVAL;
                        end_date   := start_date + INTERVAL '1 month';
                        part_name  := parent_table || '_' || to_char(start_date, 'YYYY_MM');
                        IF NOT EXISTS (SELECT 1 FROM pg_tables WHERE tablename = part_name) THEN
                            EXECUTE format(
                                'CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
                                part_name, parent_table, start_date, end_date
                            );
                        END IF;
                    END LOOP;
                END $$ LANGUAGE plpgsql;
            """)
            await conn.execute("SELECT create_monthly_partition('audit_log', 3);")
        log.info("Migraciones aplicadas.")

    # ── CRUD de tareas ────────────────────────────────

    async def save_task(self, record: TaskRecord) -> None:
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO tasks (id, correlation_id, name, status, input_payload, output_payload, error_message,
                                   next_retry_at, retry_count, max_retries, started_at, finished_at, created_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
                ON CONFLICT (id) DO UPDATE SET
                    status          = EXCLUDED.status,
                    input_payload   = EXCLUDED.input_payload,
                    output_payload  = EXCLUDED.output_payload,
                    error_message   = EXCLUDED.error_message,
                    next_retry_at   = EXCLUDED.next_retry_at,
                    retry_count     = EXCLUDED.retry_count,
                    max_retries     = EXCLUDED.max_retries,
                    started_at      = EXCLUDED.started_at,
                    finished_at     = EXCLUDED.finished_at
            """,
                record.task_id,
                # correlation_id 1:1 con task_id en el runtime async
                # (init.sql la define NOT NULL sin default).
                record.task_id,
                record.name, record.status.value,
                json.dumps(record.payload),
                json.dumps(record.result) if record.result is not None else None,
                record.error, record.attempts, record.max_attempts,
                record.next_retry_at, record.started_at, record.finished_at,
                record.created_at,
            )

    async def load_task(self, task_id: str) -> TaskRecord | None:
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM tasks WHERE id = $1", task_id)
        if not row:
            return None
        return TaskRecord(
            task_id=row["id"], name=row["name"],
            status=TaskStatus(row["status"]),
            payload=(
                json.loads(row["input_payload"])
                if isinstance(row["input_payload"], str)
                else (row["input_payload"] or {})
            ),
            result=json.loads(row["output_payload"]) if row["output_payload"] else None,
            error=row["error_message"], attempts=row["retry_count"], max_attempts=row["max_retries"],
            next_retry_at=row["next_retry_at"], started_at=row["started_at"],
            finished_at=row["finished_at"], created_at=row["created_at"],
        )

    async def load_pending_tasks(self) -> list[TaskRecord]:
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM tasks WHERE status IN ('pending','retrying') ORDER BY created_at"
            )
        return [self._row_to_record(r) for r in rows]

    def _row_to_record(self, row) -> TaskRecord:
        return TaskRecord(
            task_id=row["id"], name=row["name"],
            status=TaskStatus(row["status"]),
            payload=(
                json.loads(row["input_payload"])
                if isinstance(row["input_payload"], str)
                else (row["input_payload"] or {})
            ),
            result=json.loads(row["output_payload"]) if row["output_payload"] else None,
            error=row["error_message"], attempts=row["retry_count"], max_attempts=row["max_retries"],
            next_retry_at=row["next_retry_at"], started_at=row["started_at"],
            finished_at=row["finished_at"], created_at=row["created_at"],
        )

    # ── Heartbeats ────────────────────────────────────

    async def beat(self, worker_id: str, active_tasks: int = 0) -> None:
        import os
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO heartbeats (worker_id, last_seen, pid, active_tasks, metadata, status)
                VALUES ($1, NOW(), $2, $3, $4::jsonb, 'alive')
                ON CONFLICT (worker_id) DO UPDATE SET
                    last_seen    = NOW(),
                    pid          = EXCLUDED.pid,
                    active_tasks = EXCLUDED.active_tasks,
                    metadata     = EXCLUDED.metadata,
                    status       = 'alive'
            """, worker_id, os.getpid(), active_tasks, '{"queue_size": 0}')

    async def get_heartbeats(self) -> list[dict]:
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM heartbeats")
        from datetime import datetime
        return [
            {
                "worker_id": r["worker_id"],
                "status": r["status"],
                "last_seen": r["last_seen"].isoformat(),
                "pid": r["pid"],
                "active_tasks": r["active_tasks"],
                "age_seconds": (datetime.now(UTC) - r["last_seen"]).total_seconds(),
            }
            for r in rows
        ]

    async def get_dead_workers(self, timeout: float | None = None) -> list[str]:
        t = timeout or CONFIG.heartbeat_timeout
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT worker_id FROM heartbeats WHERE last_seen < NOW() - INTERVAL '1 second' * $1",
                t,
            )
        return [r["worker_id"] for r in rows]

    async def mark_dead_workers(self, timeout: float | None = None) -> list[str]:
        """Marca como ``dead`` los workers sin latido reciente.

        La vista ``v_system_summary`` lee ``heartbeats.status``: si el
        watchdog solo detecta caídos con ``get_dead_workers`` (SELECT), la
        columna queda desincronizada. Este UPDATE mantiene la vista fiel al
        estado real. Un worker que vuelve a latir es marcado ``alive`` por
        ``beat()``. Devuelve los worker_id caídos (idempotente).
        """
        t = timeout or CONFIG.heartbeat_timeout
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                """
                UPDATE heartbeats SET status = 'dead'
                WHERE last_seen < NOW() - INTERVAL '1 second' * $1
                RETURNING worker_id
                """,
                t,
            )
        return [r["worker_id"] for r in rows]

    # ── Auditoría ────────────────────────────────────────

    async def save_audit(
        self,
        task_id: str,
        agent_name: str,
        event: str,
        detail: dict,
        duration_ms: int | None = None,
    ) -> None:
        assert self._pool is not None
        safe_detail = detail or {}
        payload = json.dumps(safe_detail)
        async with self._pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO audit_log (task_id, agent_name, event_type, payload, duration_ms)
                VALUES ($1, $2, $3, $4::jsonb, $5)
            """, task_id, agent_name, event, payload, duration_ms)
            await conn.execute("""
                INSERT INTO trace_events (task_id, agent_name, event_type, payload, duration_ms)
                VALUES ($1, $2, $3, $4::jsonb, $5)
            """, task_id, agent_name, event, payload, duration_ms)

        if self.on_audit is not None:
            try:
                self.on_audit(task_id, agent_name, event, safe_detail, duration_ms)
            except Exception:
                pass
