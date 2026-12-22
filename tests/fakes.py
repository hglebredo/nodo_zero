"""fakes.py — Dobles de prueba (fakes) puros, sin dependencias externos.

Estos objetos simulan las fronteras de E/S del sistema (asyncpg, psycopg2,
LLM) para que la suite pueda ejercitar la lógica de negocio sin PostgreSQL,
sin red y sin tiempo de espera real.
"""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

from models import TaskRecord

# ══════════════════════════════════════════════════════════
#  Frontera asyncpg (persistence.py)
# ══════════════════════════════════════════════════════════

class FakeConn:
    """Simula una conexión asyncpg: registra execute y sirve fetch/fetchrow."""

    def __init__(self):
        self.executed: list[tuple[str, tuple]] = []
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.fetchrow_calls: list[tuple[str, tuple]] = []
        self._fetch_queue: list[list] = []
        self._fetchrow_queue: list[Any] = []
        self._fetch_rules: list[tuple[str, list]] = []
        self._fetchrow_rules: list[tuple[str, Any]] = []

    # ── configuración de respuestas ──────────────────────────
    def queue_fetch(self, *results: list) -> None:
        """Encola resultados FIFO para las próximas llamadas a fetch()."""
        self._fetch_queue.extend(results)

    def queue_fetchrow(self, *results: Any) -> None:
        self._fetchrow_queue.extend(results)

    def on_fetch(self, substring: str, results: list) -> None:
        """Responde a fetch() cuya SQL contenga `substring`."""
        self._fetch_rules.append((substring, results))

    def on_fetchrow(self, substring: str, result: Any) -> None:
        self._fetchrow_rules.append((substring, result))

    # ── API asyncpg ─────────────────────────────────────────
    async def execute(self, sql: str, *params: Any) -> str:
        self.executed.append((" ".join(sql.split()), params))
        return "OK"

    async def fetch(self, sql: str, *params: Any) -> list:
        self.fetch_calls.append((" ".join(sql.split()), params))
        for sub, res in self._fetch_rules:
            if sub in sql:
                return res
        return self._fetch_queue.pop(0) if self._fetch_queue else []

    async def fetchrow(self, sql: str, *params: Any) -> Any:
        self.fetchrow_calls.append((" ".join(sql.split()), params))
        for sub, res in self._fetchrow_rules:
            if sub in sql:
                return res
        return self._fetchrow_queue.pop(0) if self._fetchrow_queue else None

    # ── helpers de aserción ─────────────────────────────────
    @property
    def sql_log(self) -> str:
        return " || ".join(sql for sql, _ in self.executed)

    def params_for(self, substring: str) -> tuple:
        for sql, params in self.executed:
            if substring in sql:
                return params
        raise AssertionError(f"Ninguna ejecución contiene: {substring!r}")


class _AcquireCtx:
    """Contexto async de pool.acquire() (async with pool.acquire() as conn)."""

    def __init__(self, conn: FakeConn):
        self._conn = conn

    async def __aenter__(self) -> FakeConn:
        return self._conn

    async def __aexit__(self, *exc) -> bool:
        return False


class FakePool:
    """Simula asyncpg.Pool con una única FakeConn subyacente."""

    def __init__(self):
        self.conn = FakeConn()
        self.closed = False
        self.acquire_count = 0

    def acquire(self) -> _AcquireCtx:
        self.acquire_count += 1
        return _AcquireCtx(self.conn)

    async def close(self) -> None:
        self.closed = True


# ══════════════════════════════════════════════════════════
#  PersistenceLayer simulado (para capas superiores)
# ══════════════════════════════════════════════════════════

class FakeDB:
    """Persistencia en memoria: guarda tareas/audits/heartbeats en listas.

    Expone el mismo contrato asíncrono que PersistenceLayer para los
    métodos usados por TaskWorker, TaskScheduler, HeartbeatLoop,
    Watchdog, SubAgent y AuditTrail.
    """

    def __init__(self):
        self.saved: list[TaskRecord] = []          # referencias (identidad)
        self.save_log: list[tuple[str, Any]] = []  # snapshots (task_id, status, attempts)
        self.pending: list[TaskRecord] = []
        self.audits: list[dict] = []
        self.beats: list[tuple[str, int]] = []
        self.heartbeats: list[dict] = []
        self.dead_workers: list[str] = []
        self.mark_dead_calls: list[float | None] = []
        self.tasks_by_id: dict[str, TaskRecord] = {}
        self.on_audit = None
        self.raise_on_save_audit: Exception | None = None
        # Necesario para AuditTrail (lee db._pool directamente en consultas).
        self._pool = FakePool()

    async def save_task(self, record: TaskRecord) -> None:
        self.saved.append(record)
        # Snapshot inmutable: `saved` guarda la referencia, que luego muta.
        self.save_log.append((record.task_id, record.status, record.attempts))
        self.tasks_by_id[record.task_id] = record

    async def load_task(self, task_id: str) -> TaskRecord | None:
        return self.tasks_by_id.get(task_id)

    async def load_pending_tasks(self) -> list[TaskRecord]:
        return list(self.pending)

    async def beat(self, worker_id: str, active_tasks: int = 0) -> None:
        self.beats.append((worker_id, active_tasks))

    async def get_heartbeats(self) -> list[dict]:
        return list(self.heartbeats)

    async def get_dead_workers(self, timeout: float | None = None) -> list[str]:
        return list(self.dead_workers)

    async def mark_dead_workers(self, timeout: float | None = None) -> list[str]:
        """Sincroniza `status` de los heartbeats con los workers caídos."""
        self.mark_dead_calls.append(timeout)
        newly_dead = []
        for hb in self.heartbeats:
            if hb.get("status") == "alive":
                hb["status"] = "dead"
                newly_dead.append(hb["worker_id"])
        if newly_dead:
            self.dead_workers = list(
                dict.fromkeys([*self.dead_workers, *newly_dead])
            )
        return list(self.dead_workers)

    async def save_audit(
        self,
        task_id: str,
        agent_name: str,
        event: str,
        detail: dict,
        duration_ms: int | None = None,
    ) -> None:
        if self.raise_on_save_audit is not None:
            raise self.raise_on_save_audit
        self.audits.append({
            "task_id": task_id,
            "agent_name": agent_name,
            "event": event,
            "detail": detail or {},
            "duration_ms": duration_ms,
        })
        if self.on_audit is not None:
            try:
                self.on_audit(task_id, agent_name, event, detail or {}, duration_ms)
            except Exception:
                pass


# ══════════════════════════════════════════════════════════
#  Frontera LLM / agentes
# ══════════════════════════════════════════════════════════

class FakeLLM:
    """LLM determinista: devuelve una secuencia guionizada sin dormir.

    `script` es una lista de str (resultado) o Exception (fallo);
    cuando se agota, devuelve `default`.
    """

    def __init__(self, script: list | None = None, default: str = "llm-ok"):
        self.calls: list[dict] = []
        self._script: list[Any] = list(script or [])
        self._default = default

    async def infer(self, input_text: str, role: str) -> str:
        self.calls.append({"input": input_text, "role": role})
        if self._script:
            item = self._script.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item
        return self._default


class ScriptedAgent:
    """Agente con guion para TaskWorker: resultados/errores en orden.

    Si se pasa `block` (asyncio.Event), run_task espera a que se setee
    antes de continuar (útil para simular trabajo en vuelo).
    """

    def __init__(self, script: list | None = None,
                 block: asyncio.Event | None = None):
        self.calls: list[tuple[str, str]] = []
        self._script: list[Any] = list(script or [])
        self._block = block

    async def run_task(self, task_id: str, objective: str) -> str:
        self.calls.append((task_id, objective))
        if self._block is not None:
            await self._block.wait()
        if self._script:
            item = self._script.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item
        return "ok"


class FakeWorker:
    """Worker mínimo para probar TaskScheduler (start/stop)."""

    def __init__(self, worker_id: str = "worker-fake"):
        self.worker_id = worker_id
        self.started = 0
        self.stopped = 0

    async def start(self) -> None:
        self.started += 1

    async def stop(self) -> None:
        self.stopped += 1


# ══════════════════════════════════════════════════════════
#  Frontera psycopg2 (run_agent.py)
# ══════════════════════════════════════════════════════════

class FakePGCursor:
    """Cursor psycopg2 que registra cada execute()."""

    def __init__(self, conn: FakePGConn, cursor_factory=None):
        self._conn = conn
        self.cursor_factory = cursor_factory
        self.executed: list[tuple[str, Any]] = []

    def execute(self, sql: str, params: Any = None) -> int:
        self.executed.append((" ".join(sql.split()), params))
        self._conn.executed.append((" ".join(sql.split()), params))
        return 1

    def __enter__(self) -> FakePGCursor:
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def close(self) -> None:
        pass


class FakePGConn:
    """Conexión psycopg2 simulada: cursor, commit/rollback, context manager."""

    def __init__(self, fail_on: str | None = None):
        self.executed: list[tuple[str, Any]] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.fail_on = fail_on  # substring SQL que dispara error

    def cursor(self, cursor_factory=None) -> FakePGCursor:
        return _FailingCursor(self, cursor_factory) if self.fail_on else FakePGCursor(self, cursor_factory)

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> FakePGConn:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        # psycopg2: commit si no hubo excepción, rollback si la hubo.
        if exc_type is None:
            self.commit()
        else:
            self.rollback()
        return False  # no suprime excepciones


class _FailingCursor(FakePGCursor):
    """Cursor que falla al ejecutar SQL que contiene `conn.fail_on`."""

    def execute(self, sql: str, params: Any = None) -> int:
        if self.fail_on and self.fail_on in " ".join(sql.split()):
            raise RuntimeError(f"fallo simulado en SQL: {self.fail_on}")
        return super().execute(sql, params)


class FakePGPool:
    """SimpleConnectionPool simulado para run_agent."""

    def __init__(self, minconn: int = 1, maxconn: int = 5, **dsn):
        self.minconn = minconn
        self.maxconn = maxconn
        self.dsn = dsn
        self._conns: list[FakePGConn] = []
        self.putconn_calls = 0
        self.closed_all = False
        self.fail_on: str | None = None

    def getconn(self) -> FakePGConn:
        conn = FakePGConn(fail_on=self.fail_on)
        self._conns.append(conn)
        return conn

    def putconn(self, conn: FakePGConn) -> None:
        self.putconn_calls += 1

    def closeall(self) -> None:
        self.closed_all = True
        for c in self._conns:
            c.close()


# ══════════════════════════════════════════════════════════
#  Fábricas de filas (shape de asyncpg.Record / RealDictRow)
# ══════════════════════════════════════════════════════════

def task_row(**over: Any) -> dict:
    """Fila con el shape de `SELECT * FROM tasks`."""
    row = {
        "id": "task-abc123",
        "correlation_id": "corr-abc123",
        "name": "tarea-demo",
        "status": "pending",
        "input_payload": "{}",
        "output_payload": None,
        "error_message": None,
        "next_retry_at": None,
        "retry_count": 0,
        "max_retries": 8,
        "started_at": None,
        "finished_at": None,
        "created_at": datetime.now(UTC),
    }
    row.update(over)
    return row


def trace_row(**over: Any) -> dict:
    """Fila con el shape de `SELECT ... FROM trace_events`."""
    row = {
        "id": 1,
        "task_id": "task-abc123",
        "agent_name": "planner",
        "event_type": "started",
        "payload": {"objective": "x"},
        "duration_ms": None,
        "created_at": datetime.now(UTC),
    }
    row.update(over)
    return row


def hb_row(**over: Any) -> dict:
    """Fila con el shape de `SELECT * FROM heartbeats` (last_seen tz-aware)."""
    row = {
        "worker_id": "worker-alpha",
        "last_seen": datetime.now(UTC),
        "pid": 1234,
        "active_tasks": 0,
        "status": "alive",
        "metadata": {},
    }
    row.update(over)
    return row
