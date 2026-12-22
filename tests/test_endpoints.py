"""Tests de endpoints.py — API FastAPI (REST + WebSocket) con fakes.

No se arranca ningún servidor de red: TestClient de FastAPI ejecuta la app
en memoria. aiohttp no está instalado en el entorno de test, así que se
ejercita el branch de fallback.
"""
from __future__ import annotations

import sys
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from audit import AuditTrail
from config import CONFIG
from endpoints import create_fastapi_app, run_servers, start_aiohttp
from events_bus import create_event_bus
from fakes import FakeDB, trace_row
from models import TaskRecord, TaskStatus
from tasks import TaskScheduler


@pytest.fixture
def env() -> SimpleNamespace:
    db = FakeDB()
    audit = AuditTrail(db)
    scheduler = TaskScheduler(db)
    bus = create_event_bus()
    app = create_fastapi_app(scheduler, audit, db, bus=bus)
    assert app is not None  # fastapi instalado en el entorno de test
    return SimpleNamespace(db=db, audit=audit, scheduler=scheduler, bus=bus, app=app)


@pytest.fixture
def client(env):
    with TestClient(env.app) as c:
        yield c


# ── Construcción de la app ─────────────────────────────

def test_create_fastapi_app_returns_app_and_sets_bus(env):
    assert env.app is not None
    assert env.app.state.bus is env.bus
    assert env.app.title == "Async Agent System"


def test_create_fastapi_app_returns_none_without_fastapi(monkeypatch):
    """Sin fastapi disponible la factory devuelve None (degradación)."""
    monkeypatch.setitem(sys.modules, "fastapi", None)
    app = create_fastapi_app(None, None, None)
    assert app is None


# ── POST /tasks ────────────────────────────────────────

def test_submit_task_returns_201(client, env):
    resp = client.post("/tasks", json={"name": "analizar", "payload": {"a": 1}})

    assert resp.status_code == 201
    body = resp.json()
    assert body["task_id"].startswith("task-")
    assert body["name"] == "analizar"
    assert body["status"] == "pending"
    assert body["result"] is None
    assert body["error"] is None
    assert body["attempts"] == 0
    # Quedó persistida
    assert len(env.db.saved) == 1
    assert env.db.saved[0].payload == {"a": 1}


def test_submit_task_without_payload(client, env):
    resp = client.post("/tasks", json={"name": "solo-nombre"})
    assert resp.status_code == 201
    assert env.db.saved[0].payload == {}


def test_submit_task_requires_name(client):
    resp = client.post("/tasks", json={"payload": {}})
    assert resp.status_code == 422  # validación pydantic


# ── GET /tasks/{id} ────────────────────────────────────

def test_get_task_404_when_missing(client):
    resp = client.get("/tasks/task-noexiste")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "Tarea no encontrada"


def test_get_task_200_when_exists(client, env):
    env.db.tasks_by_id["task-1"] = TaskRecord(
        task_id="task-1", name="demo",
        status=TaskStatus.SUCCEEDED, result={"ok": True}, attempts=2,
    )
    resp = client.get("/tasks/task-1")

    assert resp.status_code == 200
    body = resp.json()
    assert body["task_id"] == "task-1"
    assert body["status"] == "succeeded"
    assert body["result"] == {"ok": True}
    assert body["attempts"] == 2


# ── GET /tasks/{id}/trace ──────────────────────────────

def test_task_trace_404_when_no_events(client):
    resp = client.get("/tasks/task-1/trace")
    assert resp.status_code == 404
    assert resp.json()["detail"] == "Sin trazas para esta tarea"


def test_task_trace_200_with_events(client, env):
    env.db._pool.conn.queue_fetch([
        trace_row(id=1, event_type="started"),
        trace_row(id=2, event_type="succeeded"),
    ])
    resp = client.get("/tasks/task-abc123/trace")

    assert resp.status_code == 200
    body = resp.json()
    assert body["task_id"] == "task-abc123"
    assert [e["event_type"] for e in body["events"]] == ["started", "succeeded"]


# ── GET /health ────────────────────────────────────────

def test_health_ok_when_no_dead_workers(client, env):
    resp = client.get("/health")

    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["dead_workers"] == []
    assert body["active_workers"] == 0
    assert "stats" in body
    assert "success_rate_24h_pct" in body["stats"]


def test_health_degraded_when_dead_workers(client, env):
    env.db.dead_workers = ["worker-gamma"]
    resp = client.get("/health")

    body = resp.json()
    assert body["status"] == "degraded"
    assert body["dead_workers"] == ["worker-gamma"]


# ── GET /agents/performance ────────────────────────────

def test_agent_performance(client, env):
    env.db._pool.conn.queue_fetch([
        {"agent_name": "planner", "ok_count": 3, "fail_count": 1,
         "freeze_count": 0, "avg_duration_ms": 12.5},
    ])
    resp = client.get("/agents/performance")

    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == 1
    assert body[0]["agent_name"] == "planner"


# ── GET /heartbeats y /workers/dead ────────────────────

def test_heartbeats_endpoint(client, env):
    now = datetime.now(UTC)
    env.db.heartbeats = [
        {"worker_id": "w1", "last_seen": now.isoformat(),
         "pid": 1, "active_tasks": 2, "age_seconds": 0.1},
    ]
    env.db.dead_workers = ["w2"]

    resp = client.get("/heartbeats")

    assert resp.status_code == 200
    body = resp.json()
    assert len(body["workers"]) == 1
    assert body["dead_workers"] == ["w2"]
    # alive = len(workers) - len(dead) (cálculo literal del endpoint)
    assert body["alive_workers"] == 0
    assert body["timeout_seconds"] == CONFIG.heartbeat_timeout
    assert isinstance(body["generated_at"], str)


def test_workers_dead_endpoint(client, env):
    env.db.dead_workers = ["w9"]
    resp = client.get("/workers/dead")

    body = resp.json()
    assert body["dead_workers"] == ["w9"]
    assert body["timeout_seconds"] == CONFIG.heartbeat_timeout


# ── GET /events/recent ─────────────────────────────────

def test_recent_events_default_limit(client, env):
    resp = client.get("/events/recent")
    assert resp.status_code == 200
    sql, params = env.db._pool.conn.fetch_calls[0]
    assert "LIMIT $1" in sql
    assert params == (50,)


def test_recent_events_clamps_limit(client, env):
    client.get("/events/recent?limit=9999")
    _, params = env.db._pool.conn.fetch_calls[0]
    assert params == (500,)  # tope máximo

    client.get("/events/recent?limit=0")
    _, params = env.db._pool.conn.fetch_calls[1]
    assert params == (1,)  # mínimo 1


# ── WebSocket /ws/trace ────────────────────────────────

def test_ws_trace_sends_snapshot_then_history(client, env):
    """El WS envía snapshot (stats) + history (backlog reciente) al conectar."""
    # Reglas para get_stats + cola para get_recent_events
    conn = env.db._pool.conn
    conn.on_fetch("FROM tasks GROUP BY", [])
    conn.on_fetch("FROM audit_log", [])
    conn.on_fetchrow("FILTER", None)
    conn.queue_fetch([trace_row(id=1, event_type="started"),
                      trace_row(id=2, event_type="succeeded")])

    with client.websocket_connect("/ws/trace") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot"
        assert "tasks_by_status" in snap["data"]
        assert "success_rate_24h_pct" in snap["data"]

        hist = ws.receive_json()
        assert hist["type"] == "history"
        # reversed(recientes) → el más viejo primero en el timeline
        assert [e["event_type"] for e in hist["events"]] == ["succeeded", "started"]


def test_ws_trace_without_bus_uses_local_fallback():
    """Si no hay bus inyectado, el handler crea uno local (no rompe)."""
    db = FakeDB()
    audit = AuditTrail(db)
    app = create_fastapi_app(TaskScheduler(db), audit, db, bus=None)

    with TestClient(app) as client, client.websocket_connect("/ws/trace") as ws:
        snap = ws.receive_json()
        assert snap["type"] == "snapshot"


# ── aiohttp / run_servers (degradación) ────────────────

async def test_start_aiohttp_returns_none_when_not_installed(monkeypatch):
    """Sin aiohttp disponible: warning + None (el sistema sigue con FastAPI)."""
    monkeypatch.setitem(sys.modules, "aiohttp", None)
    db = FakeDB()
    audit = AuditTrail(db)
    scheduler = TaskScheduler(db)

    runner = await start_aiohttp(scheduler, audit, db)

    assert runner is None


async def test_run_servers_without_servers_returns_immediately():
    assert await run_servers(None, None) is None
