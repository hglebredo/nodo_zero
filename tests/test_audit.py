"""Tests de audit.py — AuditTrail: escritura, emisión al bus y consultas."""
from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from audit import AuditTrail
from events_bus import create_event_bus
from fakes import FakeDB, trace_row

# ══════════════════════════════════════════════════════════
#  Escritura / emisión
# ══════════════════════════════════════════════════════════

async def test_log_event_saves_to_db():
    db = FakeDB()
    audit = AuditTrail(db)

    await audit.log_event("t1", "planner", "started", {"objective": "x"}, 5)

    assert db.audits == [{
        "task_id": "t1",
        "agent_name": "planner",
        "event": "started",
        "detail": {"objective": "x"},
        "duration_ms": 5,
    }]


async def test_log_event_emits_trace_event_to_bus():
    db = FakeDB()
    bus = create_event_bus()
    q = bus.subscribe()
    audit = AuditTrail(db, bus=bus)

    await audit.log_event("t1", "planner", "succeeded", {"attempt": 1}, 120)

    evt = q.get_nowait()
    assert evt["type"] == "trace_event"
    assert evt["task_id"] == "t1"
    assert evt["agent_name"] == "planner"
    assert evt["event_type"] == "succeeded"
    assert evt["payload"] == {"attempt": 1}
    assert evt["duration_ms"] == 120
    assert evt["ts"].endswith("+00:00")  # isoformat tz-aware


async def test_log_event_without_bus_does_not_emit():
    db = FakeDB()
    audit = AuditTrail(db)  # bus=None

    await audit.log_event("t1", "a", "started", {})  # no lanza
    assert len(db.audits) == 1


async def test_log_event_skips_bus_when_on_audit_hook_set():
    """Si PersistenceLayer ya emite vía on_audit, AuditTrail no duplica."""
    db = FakeDB()
    db.on_audit = lambda *args: None  # hook activo
    bus = create_event_bus()
    q = bus.subscribe()
    audit = AuditTrail(db, bus=bus)

    await audit.log_event("t1", "a", "started", {})

    assert q.empty()  # no emitió
    assert len(db.audits) == 1  # pero sí persistió


async def test_set_bus_after_construction():
    db = FakeDB()
    audit = AuditTrail(db)
    bus = create_event_bus()
    q = bus.subscribe()

    audit.set_bus(bus)
    await audit.log_event("t1", "a", "started", {})

    assert not q.empty()


async def test_log_event_none_detail_becomes_empty_payload():
    db = FakeDB()
    audit = AuditTrail(db)
    await audit.log_event("t1", "a", "started", None)
    assert db.audits[0]["detail"] == {}


# ══════════════════════════════════════════════════════════
#  Consultas
# ══════════════════════════════════════════════════════════

async def test_get_task_trace_ordered_and_mapped():
    db = FakeDB()  # expone _pool (FakePool) para las consultas
    db._pool.conn.queue_fetch([
        trace_row(id=1, event_type="started"),
        trace_row(id=2, event_type="succeeded", duration_ms=300),
    ])
    audit = AuditTrail(db)

    events = await audit.get_task_trace("task-abc123")

    assert len(events) == 2
    assert events[0]["event_type"] == "started"
    assert events[1]["duration_ms"] == 300
    assert events[0]["task_id"] == "task-abc123"
    assert isinstance(events[0]["ts"], str)
    assert isinstance(events[0]["payload"], dict)

    sql, params = db._pool.conn.fetch_calls[0]
    assert "FROM trace_events" in sql
    assert "ORDER BY created_at ASC, id ASC" in sql
    assert params == ("task-abc123",)


async def test_get_recent_events_respects_limit():
    db = FakeDB()
    audit = AuditTrail(db)

    await audit.get_recent_events(limit=10)

    sql, params = db._pool.conn.fetch_calls[0]
    assert "ORDER BY created_at DESC" in sql
    assert "LIMIT $1" in sql
    assert params == (10,)


async def test_get_stats_aggregates_counts():
    db = FakeDB()
    conn = db._pool.conn
    conn.on_fetch("FROM tasks GROUP BY", [
        {"status": "pending", "cnt": 3},
        {"status": "succeeded", "cnt": 7},
    ])
    conn.on_fetch("FROM audit_log", [
        {"event_type": "started", "cnt": 5},
        {"event_type": "succeeded", "cnt": 4},
    ])
    conn.on_fetchrow("FILTER (WHERE status", {"ok": 7, "fail": 3, "total": 10})
    audit = AuditTrail(db)

    stats = await audit.get_stats()

    assert stats["tasks_by_status"] == {"pending": 3, "succeeded": 7}
    assert stats["events_last_24h"] == {"started": 5, "succeeded": 4}
    assert stats["success_rate_24h_pct"] == 70.0  # 7/10
    assert isinstance(stats["generated_at"], str)


async def test_get_stats_zero_tasks_gives_zero_rate():
    db = FakeDB()  # fetch → [], fetchrow → None
    audit = AuditTrail(db)

    stats = await audit.get_stats()

    assert stats["tasks_by_status"] == {}
    assert stats["events_last_24h"] == {}
    assert stats["success_rate_24h_pct"] == 0.0


async def test_get_stats_total_zero_row_gives_zero_rate():
    db = FakeDB()
    db._pool.conn.on_fetchrow("FILTER", {"ok": 0, "fail": 0, "total": 0})
    audit = AuditTrail(db)

    stats = await audit.get_stats()

    assert stats["success_rate_24h_pct"] == 0.0  # sin ZeroDivisionError


async def test_get_agent_performance_converts_avg_to_float():
    db = FakeDB()
    db._pool.conn.queue_fetch([
        {"agent_name": "planner", "ok_count": 5, "fail_count": 1,
         "freeze_count": 0, "avg_duration_ms": Decimal("12.5")},
        {"agent_name": "reviewer", "ok_count": 0, "fail_count": 0,
         "freeze_count": 2, "avg_duration_ms": None},
    ])
    audit = AuditTrail(db)

    perf = await audit.get_agent_performance()

    assert len(perf) == 2
    assert perf[0]["agent_name"] == "planner"
    assert perf[0]["avg_duration_ms"] == 12.5
    assert isinstance(perf[0]["avg_duration_ms"], float)
    assert perf[1]["avg_duration_ms"] is None  # sin mediciones
    assert perf[1]["freeze_count"] == 2


# ══════════════════════════════════════════════════════════
#  _row_to_event
# ══════════════════════════════════════════════════════════

def test_row_to_event_maps_fields():
    created = datetime(2025, 6, 1, 12, 0, tzinfo=UTC)
    ev = AuditTrail._row_to_event(trace_row(
        task_id=uuid4(), created_at=created, payload={"k": "v"},
    ))
    assert isinstance(ev["task_id"], str)      # UUID → str
    assert ev["payload"] == {"k": "v"}
    assert ev["ts"] == created.isoformat()


def test_row_to_event_none_payload_becomes_dict():
    ev = AuditTrail._row_to_event(trace_row(payload=None))
    assert ev["payload"] == {}


def test_row_to_event_none_created_at_gives_none_ts():
    ev = AuditTrail._row_to_event(trace_row(created_at=None))
    assert ev["ts"] is None
