"""Tests de persistence.py — capa de persistencia con asyncpg simulado.

La frontera asyncpg se sustituye por FakePool/FakeConn (ver tests/fakes.py):
no hay base de datos real en la suite.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from config import CONFIG
from fakes import FakePool, hb_row, task_row
from models import TaskRecord, TaskStatus
from persistence import PersistenceLayer


def make_db(pool: FakePool | None = None, dsn: str | None = None) -> PersistenceLayer:
    db = PersistenceLayer(dsn=dsn)
    db._pool = pool or FakePool()
    return db


# ── Constructor / connect / close ──────────────────────

def test_default_dsn_is_config_dsn():
    db = PersistenceLayer()
    assert db._dsn == CONFIG.dsn
    assert db._pool is None
    assert db.on_audit is None


def test_custom_dsn():
    db = PersistenceLayer(dsn="postgresql://x/y")
    assert db._dsn == "postgresql://x/y"


async def test_connect_creates_pool_and_migrates(monkeypatch):
    """connect() crea el pool vía asyncpg y aplica las migraciones."""
    pool = FakePool()
    created = {}

    async def fake_create_pool(dsn, **kwargs):
        created["dsn"] = dsn
        created["kwargs"] = kwargs
        return pool

    import asyncpg
    monkeypatch.setattr(asyncpg, "create_pool", fake_create_pool)

    db = PersistenceLayer(dsn="postgresql://test/db")
    await db.connect()

    assert db._pool is pool
    assert created["dsn"] == "postgresql://test/db"
    assert created["kwargs"]["min_size"] == 2
    assert created["kwargs"]["max_size"] == 10
    # Migraciones: DDL ejecutado
    sql = pool.conn.sql_log
    assert "CREATE TABLE IF NOT EXISTS tasks" in sql
    assert "CREATE TABLE IF NOT EXISTS audit_log" in sql
    assert "CREATE TABLE IF NOT EXISTS trace_events" in sql
    assert "CREATE TABLE IF NOT EXISTS heartbeats" in sql
    assert "create_monthly_partition" in sql


async def test_close_closes_pool():
    pool = FakePool()
    db = make_db(pool)
    await db.close()
    assert pool.closed is True


async def test_close_without_pool_is_noop():
    db = PersistenceLayer()
    await db.close()  # no lanza


async def test_methods_without_pool_assert():
    db = PersistenceLayer()
    with pytest.raises(AssertionError):
        await db.save_task(TaskRecord(task_id="t", name="x"))


# ── save_task ──────────────────────────────────────────

async def test_save_task_sends_all_columns():
    """El INSERT envía 13 parámetros alineados con las 13 columnas."""
    pool = FakePool()
    db = make_db(pool)
    now = datetime(2025, 6, 1, tzinfo=UTC)
    rec = TaskRecord(
        task_id="task-1", name="demo",
        status=TaskStatus.RUNNING,
        payload={"k": "v"}, result={"ok": 1},
        error="e", attempts=2, max_attempts=5,
        next_retry_at=now, started_at=now, finished_at=now, created_at=now,
    )
    await db.save_task(rec)

    assert len(pool.conn.executed) == 1
    sql, params = pool.conn.executed[0]
    assert "INSERT INTO tasks" in sql
    assert "ON CONFLICT (id) DO UPDATE" in sql
    # columnas: id, correlation_id, name, status, input_payload, output_payload,
    #           error_message, next_retry_at, retry_count, max_retries,
    #           started_at, finished_at, created_at  → 13
    assert len(params) == 13
    assert params[0] == "task-1"
    assert params[1] == "task-1"          # correlation_id = task_id
    assert params[2] == "demo"
    assert params[3] == "running"
    assert json.loads(params[4]) == {"k": "v"}
    assert json.loads(params[5]) == {"ok": 1}
    assert params[6] == "e"
    assert params[7] == 2
    assert params[8] == 5


async def test_save_task_null_result_sends_none():
    pool = FakePool()
    db = make_db(pool)
    await db.save_task(TaskRecord(task_id="t", name="x"))
    _, params = pool.conn.executed[0]
    assert params[5] is None  # output_payload NULL


async def test_save_task_requires_pool():
    db = PersistenceLayer()
    with pytest.raises(AssertionError):
        await db.save_task(TaskRecord(task_id="t", name="x"))


# ── load_task / load_pending_tasks ─────────────────────

async def test_load_task_missing_returns_none():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetchrow(None)
    assert await db.load_task("nope") is None


async def test_load_task_maps_row_with_json_string_payload():
    pool = FakePool()
    db = make_db(pool)
    created = datetime(2025, 1, 2, tzinfo=UTC)
    pool.conn.queue_fetchrow(task_row(
        id="task-1", name="demo", status="succeeded",
        input_payload='{"a": 1}', output_payload='{"r": true}',
        error_message="boom", retry_count=3, max_retries=10,
        created_at=created,
    ))
    rec = await db.load_task("task-1")

    assert isinstance(rec, TaskRecord)
    assert rec.task_id == "task-1"
    assert rec.name == "demo"
    assert rec.status == TaskStatus.SUCCEEDED
    assert rec.payload == {"a": 1}         # str JSON → dict
    assert rec.result == {"r": True}
    assert rec.error == "boom"
    assert rec.attempts == 3
    assert rec.max_attempts == 10
    assert rec.created_at == created


async def test_load_task_payload_already_dict():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetchrow(task_row(input_payload={"x": 2}))
    rec = await db.load_task("task-1")
    assert rec.payload == {"x": 2}


async def test_load_task_null_payload_becomes_empty_dict():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetchrow(task_row(input_payload=None))
    rec = await db.load_task("task-1")
    assert rec.payload == {}
    assert rec.result is None


async def test_load_pending_tasks_maps_and_orders():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([
        task_row(id="a", status="pending"),
        task_row(id="b", status="retrying", retry_count=2),
    ])
    records = await db.load_pending_tasks()

    assert [r.task_id for r in records] == ["a", "b"]
    assert records[0].status == TaskStatus.PENDING
    assert records[1].status == TaskStatus.RETRYING
    assert records[1].attempts == 2
    # La query filtra solo pending/retrying y ordena por created_at
    sql, _ = pool.conn.fetch_calls[0]
    assert "status IN ('pending','retrying')" in sql
    assert "ORDER BY created_at" in sql


# ── Heartbeats ─────────────────────────────────────────

async def test_beat_upserts_worker():
    pool = FakePool()
    db = make_db(pool)
    await db.beat("worker-alpha", active_tasks=3)

    sql, params = pool.conn.executed[0]
    assert "INSERT INTO heartbeats" in sql
    assert "ON CONFLICT (worker_id) DO UPDATE" in sql
    assert params[0] == "worker-alpha"
    assert params[2] == 3          # active_tasks
    assert isinstance(params[1], int)  # pid


async def test_get_heartbeats_serializes_rows():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([
        hb_row(worker_id="w1", pid=11, active_tasks=2),
        hb_row(worker_id="w2", pid=22, active_tasks=0),
    ])
    beats = await db.get_heartbeats()

    assert len(beats) == 2
    assert beats[0]["worker_id"] == "w1"
    assert beats[0]["pid"] == 11
    assert beats[0]["active_tasks"] == 2
    assert isinstance(beats[0]["last_seen"], str)      # isoformat
    assert isinstance(beats[0]["age_seconds"], float)
    assert beats[0]["age_seconds"] >= 0


async def test_get_dead_workers_uses_config_timeout_by_default():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([{"worker_id": "w-dead"}])
    dead = await db.get_dead_workers()

    assert dead == ["w-dead"]
    sql, params = pool.conn.fetch_calls[0]
    assert "last_seen < NOW()" in sql
    assert params[0] == CONFIG.heartbeat_timeout


async def test_get_dead_workers_custom_timeout():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([])
    assert await db.get_dead_workers(timeout=5.0) == []
    _, params = pool.conn.fetch_calls[0]
    assert params[0] == 5.0


async def test_beat_keeps_status_in_sync_with_alive_worker():
    """El runtime write status='alive' en el INSERT y en el UPSERT."""
    pool = FakePool()
    db = make_db(pool)
    await db.beat("worker-alpha", active_tasks=1)

    sql, _ = pool.conn.executed[0]
    assert sql.count("'alive'") == 2  # INSERT + ON CONFLICT UPDATE


async def test_get_heartbeats_exposes_status():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([hb_row(worker_id="w1", status="degraded")])

    beats = await db.get_heartbeats()

    assert beats[0]["status"] == "degraded"


async def test_mark_dead_workers_updates_status_column():
    """La vista v_system_summary consume `status`, no solo `last_seen`."""
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([{"worker_id": "w1"}, {"worker_id": "w2"}])

    dead = await db.mark_dead_workers(timeout=7.0)

    assert dead == ["w1", "w2"]
    sql, params = pool.conn.fetch_calls[0]
    assert "UPDATE heartbeats SET status = 'dead'" in sql
    assert "last_seen < NOW()" in sql
    assert params[0] == 7.0


async def test_mark_dead_workers_uses_config_timeout_by_default():
    pool = FakePool()
    db = make_db(pool)
    pool.conn.queue_fetch([])

    assert await db.mark_dead_workers() == []
    _, params = pool.conn.fetch_calls[0]
    assert params[0] == CONFIG.heartbeat_timeout


# ── Auditoría ──────────────────────────────────────────

async def test_save_audit_writes_both_tables():
    pool = FakePool()
    db = make_db(pool)
    await db.save_audit("task-1", "planner", "started", {"objective": "x"}, 42)

    assert len(pool.conn.executed) == 2
    sql1, params1 = pool.conn.executed[0]
    sql2, params2 = pool.conn.executed[1]
    assert "INSERT INTO audit_log" in sql1
    assert "INSERT INTO trace_events" in sql2
    assert params1 == params2
    assert params1[0] == "task-1"
    assert params1[1] == "planner"
    assert params1[2] == "started"
    assert json.loads(params1[3]) == {"objective": "x"}
    assert params1[4] == 42


async def test_save_audit_none_detail_becomes_empty_json():
    pool = FakePool()
    db = make_db(pool)
    await db.save_audit("t", "a", "started", None)  # type: ignore[arg-type]
    _, params = pool.conn.executed[0]
    assert params[3] == "{}"
    assert params[4] is None


async def test_save_audit_invokes_on_audit_callback():
    pool = FakePool()
    db = make_db(pool)
    seen = []
    db.on_audit = lambda *args: seen.append(args)

    await db.save_audit("t1", "agent", "succeeded", {"ok": 1}, 7)

    assert seen == [("t1", "agent", "succeeded", {"ok": 1}, 7)]


async def test_save_audit_swallows_callback_errors():
    """Un callback que lanza no rompe la escritura de auditoría."""
    pool = FakePool()
    db = make_db(pool)

    def bad_callback(*args):
        raise RuntimeError("callback roto")

    db.on_audit = bad_callback
    await db.save_audit("t1", "agent", "started", {})  # no lanza
    assert len(pool.conn.executed) == 2  # ambas escrituras ocurrieron
