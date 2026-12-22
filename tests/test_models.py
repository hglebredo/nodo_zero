"""Tests de models.py — enums, TaskRecord y serialización."""
from __future__ import annotations

from datetime import UTC, datetime

from models import AgentTask, EventType, TaskRecord, TaskStatus, WorkerHeartbeat

# ── Enums ──────────────────────────────────────────────

def test_task_status_values():
    assert TaskStatus.PENDING.value == "pending"
    assert TaskStatus.RUNNING.value == "running"
    assert TaskStatus.SUCCEEDED.value == "succeeded"
    assert TaskStatus.FAILED.value == "failed"
    assert TaskStatus.CANCELLED.value == "cancelled"
    assert TaskStatus.RETRYING.value == "retrying"


def test_task_status_is_str_enum():
    """TaskStatus es str-Enum: comparable con strings y con su value."""
    assert TaskStatus.PENDING == "pending"
    assert TaskStatus.RUNNING.value == "running"
    assert ("estado=" + TaskStatus.RUNNING.value) == "estado=running"


def test_event_type_values():
    assert EventType.START.value == "started"
    assert EventType.OK.value == "succeeded"
    assert EventType.FAILED.value == "failed_attempt"
    assert EventType.CANCELLED.value == "cancelled"
    assert EventType.RETRY.value == "retrying"
    assert EventType.GIVE_UP.value == "gave_up"
    assert EventType.FREEZE.value == "freeze_detected"
    assert EventType.HEARTBEAT.value == "heartbeat_sent"


# ── TaskRecord ─────────────────────────────────────────

def test_task_record_defaults():
    rec = TaskRecord(task_id="t1", name="demo")
    assert rec.status == TaskStatus.PENDING
    assert rec.payload == {}
    assert rec.result is None
    assert rec.error is None
    assert rec.attempts == 0
    assert rec.max_attempts == 8
    assert rec.next_retry_at is None
    assert rec.started_at is None
    assert rec.finished_at is None
    assert isinstance(rec.created_at, datetime)
    assert rec.created_at.tzinfo == UTC


def test_task_record_payload_not_shared_between_instances():
    """default_factory: cada registro tiene su propio dict."""
    a = TaskRecord(task_id="a", name="x")
    b = TaskRecord(task_id="b", name="x")
    a.payload["k"] = 1
    assert b.payload == {}


def test_task_record_to_dict_serializes_status_and_datetimes():
    now = datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)
    rec = TaskRecord(
        task_id="t1", name="demo",
        status=TaskStatus.SUCCEEDED,
        payload={"a": 1}, result={"ok": True},
        attempts=2, max_attempts=5,
        next_retry_at=now, started_at=now, finished_at=now, created_at=now,
    )
    d = rec.to_dict()

    assert d["status"] == "succeeded"          # enum → str
    assert d["next_retry_at"] == now.isoformat()
    assert d["started_at"] == now.isoformat()
    assert d["finished_at"] == now.isoformat()
    assert d["created_at"] == now.isoformat()
    assert d["payload"] == {"a": 1}
    assert d["result"] == {"ok": True}
    assert d["attempts"] == 2
    assert d["max_attempts"] == 5


def test_task_record_to_dict_without_datetimes():
    """to_dict tolera campos datetime nulos."""
    rec = TaskRecord(task_id="t1", name="demo")
    d = rec.to_dict()
    assert d["next_retry_at"] is None
    assert d["started_at"] is None
    assert d["finished_at"] is None
    assert isinstance(d["created_at"], str)  # created_at siempre presente


# ── WorkerHeartbeat / AgentTask ────────────────────────

def test_worker_heartbeat_defaults():
    hb = WorkerHeartbeat(worker_id="w1")
    assert hb.worker_id == "w1"
    assert hb.pid == 0
    assert hb.active_tasks == 0
    assert isinstance(hb.last_seen, datetime)
    assert hb.last_seen.tzinfo == UTC


def test_agent_task_defaults():
    t = AgentTask(task_id="t1", objective="objetivo")
    assert t.status == TaskStatus.PENDING
    assert t.result is None
    assert t.error is None
    assert t.reasoning_trace == []


def test_agent_task_reasoning_trace_not_shared():
    a = AgentTask(task_id="a", objective="x")
    b = AgentTask(task_id="b", objective="x")
    a.reasoning_trace.append("paso")
    assert b.reasoning_trace == []
