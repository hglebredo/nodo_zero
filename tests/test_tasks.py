"""Tests de tasks.py — TaskWorker (ejecución/reintentos) y TaskScheduler."""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

from config import CONFIG
from fakes import FakeDB, FakeWorker, ScriptedAgent
from models import TaskRecord, TaskStatus
from tasks import TaskScheduler, TaskWorker

# ══════════════════════════════════════════════════════════
#  TaskWorker._execute
# ══════════════════════════════════════════════════════════

async def test_execute_success_path():
    db = FakeDB()
    agent = ScriptedAgent(script=["resultado-ok"])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo")

    await worker._execute(rec)

    # Estados: primero RUNNING, luego SUCCEEDED (2 guardados del mismo objeto)
    assert len(db.saved) == 2
    assert db.save_log[0] == ("t1", TaskStatus.RUNNING, 1)
    assert db.save_log[1] == ("t1", TaskStatus.SUCCEEDED, 1)
    assert rec.status == TaskStatus.SUCCEEDED
    assert rec.result == "resultado-ok"
    assert rec.started_at is not None
    assert rec.finished_at is not None
    assert rec.error is None
    # Limpieza: sin tareas en vuelo
    assert worker.active_count == 0
    assert agent.calls == [("t1", "demo")]


async def test_execute_failure_schedules_retry_with_backoff():
    """Fallo con intentos restantes → RETRYING + next_retry_at con backoff."""
    db = FakeDB()
    agent = ScriptedAgent(script=[RuntimeError("fallo 1")])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo", max_attempts=8)

    before = datetime.now(UTC)
    await worker._execute(rec)
    after = datetime.now(UTC)

    assert rec.status == TaskStatus.RETRYING
    assert rec.attempts == 1
    assert rec.error == "fallo 1"
    assert rec.finished_at is None  # sigue vivo
    # delay = retry_base_delay * 2^(1-1) = 1.0s
    assert rec.next_retry_at is not None
    assert before + timedelta(seconds=0.9) <= rec.next_retry_at <= after + timedelta(seconds=1.1)


async def test_execute_backoff_grows_exponentially():
    """El delay se duplica por intento: intento 3 → 4s (1 * 2^2)."""
    db = FakeDB()
    agent = ScriptedAgent(script=[RuntimeError("x")])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo", attempts=2, max_attempts=8)

    before = datetime.now(UTC)
    await worker._execute(rec)

    assert rec.attempts == 3
    # delay = 1.0 * 2^(3-1) = 4.0s
    assert rec.next_retry_at is not None
    delay = (rec.next_retry_at - before).total_seconds()
    assert 3.5 <= delay <= 4.5


async def test_execute_backoff_is_capped_at_max_delay():
    """El backoff nunca supera CONFIG.retry_max_delay (60s)."""
    db = FakeDB()
    agent = ScriptedAgent(script=[RuntimeError("x")])
    worker = TaskWorker(db, agent, worker_id="w1")
    # intento resultante 12 → 2^11 = 2048s → cap 60s
    rec = TaskRecord(task_id="t1", name="demo", attempts=11, max_attempts=100)

    before = datetime.now(UTC)
    await worker._execute(rec)

    assert rec.next_retry_at is not None
    delay = (rec.next_retry_at - before).total_seconds()
    assert delay <= CONFIG.retry_max_delay + 0.5


async def test_execute_exhausts_attempts_and_fails():
    """Al agotar max_attempts → FAILED con finished_at."""
    db = FakeDB()
    agent = ScriptedAgent(script=[RuntimeError("fin")])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo", attempts=7, max_attempts=8)

    await worker._execute(rec)

    assert rec.status == TaskStatus.FAILED
    assert rec.attempts == 8
    assert rec.error == "fin"
    assert rec.finished_at is not None
    assert rec.next_retry_at is None


async def test_execute_cancellation_marks_cancelled():
    """Cancelación (shutdown del worker) → CANCELLED con error estandarizado."""
    db = FakeDB()
    agent = ScriptedAgent(script=[asyncio.CancelledError()])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo")

    await worker._execute(rec)

    assert rec.status == TaskStatus.CANCELLED
    assert rec.error == "cancelled_by_worker_shutdown"
    assert rec.finished_at is not None
    assert worker.active_count == 0


async def test_execute_always_saves_even_if_agent_raises():
    """El finally guarda el estado final pase lo que pase."""
    db = FakeDB()
    agent = ScriptedAgent(script=[ValueError("boom")])
    worker = TaskWorker(db, agent, worker_id="w1")
    rec = TaskRecord(task_id="t1", name="demo", max_attempts=1)

    await worker._execute(rec)

    assert rec.status == TaskStatus.FAILED
    assert len(db.saved) == 2  # RUNNING + FAILED


# ══════════════════════════════════════════════════════════
#  TaskWorker loop principal
# ══════════════════════════════════════════════════════════

async def test_worker_spawns_pending_tasks():
    """El loop levanta tareas pendientes y las ejecuta."""
    db = FakeDB()
    block = asyncio.Event()
    agent = ScriptedAgent(block=block)
    rec = TaskRecord(task_id="t1", name="demo")
    db.pending = [rec]

    worker = TaskWorker(db, agent, worker_id="w1")
    await worker.start()
    await asyncio.sleep(0.05)

    assert worker.active_count == 1
    assert agent.calls == [("t1", "demo")]

    block.set()
    await asyncio.sleep(0.05)
    assert worker.active_count == 0
    assert rec.status == TaskStatus.SUCCEEDED
    await worker.stop()


async def test_worker_does_not_double_spawn_running_task():
    """Una tarea ya en vuelo no se relanza en ciclos posteriores."""
    db = FakeDB()
    block = asyncio.Event()
    agent = ScriptedAgent(block=block)
    db.pending = [TaskRecord(task_id="t1", name="demo")]

    worker = TaskWorker(db, agent, worker_id="w1")
    await worker.start()
    await asyncio.sleep(0.05)
    assert len(agent.calls) == 1

    # Un ciclo completo de polling (~1.0s) sin completar la tarea
    await asyncio.sleep(1.1)
    assert len(agent.calls) == 1  # no re-lanzada

    block.set()
    await asyncio.sleep(0.05)
    await worker.stop()


async def test_worker_stop_cancels_inflight_tasks():
    db = FakeDB()
    block = asyncio.Event()  # nunca se setea → tarea queda en vuelo
    agent = ScriptedAgent(block=block)
    rec = TaskRecord(task_id="t1", name="demo")
    db.pending = [rec]

    worker = TaskWorker(db, agent, worker_id="w1")
    await worker.start()
    await asyncio.sleep(0.05)
    assert worker.active_count == 1

    await worker.stop()
    await asyncio.sleep(0.05)  # deja terminar la cancelación

    assert worker.active_count == 0
    assert rec.status == TaskStatus.CANCELLED
    assert rec.error == "cancelled_by_worker_shutdown"


async def test_worker_handles_empty_queue():
    """Sin pendientes el loop no truena ni lanza nada."""
    db = FakeDB()
    agent = ScriptedAgent()
    worker = TaskWorker(db, agent, worker_id="w1")
    await worker.start()
    await asyncio.sleep(0.05)  # duerme 2.0s internamente: no debe explotar
    assert worker.active_count == 0
    assert agent.calls == []
    await worker.stop()


async def test_worker_default_worker_id():
    db = FakeDB()
    agent = ScriptedAgent()
    worker = TaskWorker(db, agent)
    assert worker.worker_id.startswith("worker-")
    assert len(worker.worker_id) == len("worker-") + 8


# ══════════════════════════════════════════════════════════
#  TaskScheduler
# ══════════════════════════════════════════════════════════

async def test_submit_creates_pending_task():
    db = FakeDB()
    sched = TaskScheduler(db)

    task_id = await sched.submit("analizar feedback", {"src": "api"})

    assert task_id.startswith("task-")
    assert len(task_id) == len("task-") + 12  # uuid4 hex[:12]
    assert len(db.saved) == 1
    rec = db.saved[0]
    assert rec.task_id == task_id
    assert rec.name == "analizar feedback"
    assert rec.status == TaskStatus.PENDING
    assert rec.payload == {"src": "api"}
    assert rec.max_attempts == CONFIG.retry_max_attempts
    assert rec.attempts == 0


async def test_submit_without_payload_uses_empty_dict():
    db = FakeDB()
    sched = TaskScheduler(db)
    task_id = await sched.submit("sin payload")
    assert db.saved[0].payload == {}
    assert db.saved[0].task_id == task_id


async def test_submit_generates_unique_ids():
    db = FakeDB()
    sched = TaskScheduler(db)
    ids = {await sched.submit("t") for _ in range(5)}
    assert len(ids) == 5


async def test_register_start_and_stop_workers():
    db = FakeDB()
    sched = TaskScheduler(db)
    w1, w2 = FakeWorker("w-a"), FakeWorker("w-b")

    sched.register_worker(w1)
    sched.register_worker(w2)
    assert sched._workers == [w1, w2]

    await sched.start_all()
    assert w1.started == 1 and w2.started == 1

    await sched.stop_all()
    assert w1.stopped == 1 and w2.stopped == 1
