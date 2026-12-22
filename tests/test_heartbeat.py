"""Tests de heartbeat.py — HeartbeatLoop y Watchdog."""
from __future__ import annotations

import asyncio

from config import CONFIG
from fakes import FakeDB, hb_row
from heartbeat import HeartbeatLoop, Watchdog

# ── HeartbeatLoop ──────────────────────────────────────

async def test_heartbeat_sends_beats_with_active_counter():
    """El loop late inmediatamente al arrancar usando el contador inyectado."""
    db = FakeDB()
    hb = HeartbeatLoop(db, "worker-alpha")
    hb.set_active_counter(lambda: 3)

    await hb.start()
    await asyncio.sleep(0.05)
    await hb.stop()

    assert db.beats, "debió enviar al menos un heartbeat"
    assert db.beats[0] == ("worker-alpha", 3)


async def test_heartbeat_stop_terminates_loop():
    db = FakeDB()
    hb = HeartbeatLoop(db, "worker-1")

    await hb.start()
    await asyncio.sleep(0.02)
    await hb.stop()  # debe esperar la tarea y terminar

    assert hb._task is not None
    assert hb._task.done()
    count = len(db.beats)
    await asyncio.sleep(0.05)
    # Tras stop ya no late
    assert len(db.beats) == count


async def test_heartbeat_default_counter_is_zero():
    db = FakeDB()
    hb = HeartbeatLoop(db, "worker-2")  # sin set_active_counter
    await hb.start()
    await asyncio.sleep(0.02)
    await hb.stop()
    assert db.beats[0] == ("worker-2", 0)


async def test_heartbeat_stop_without_start_is_safe():
    db = FakeDB()
    hb = HeartbeatLoop(db, "worker-3")
    await hb.stop()  # sin task creada: no lanza


# ── Watchdog ───────────────────────────────────────────

async def test_watchdog_detects_dead_workers_and_calls_on_dead():
    db = FakeDB()
    db.dead_workers = ["worker-gamma"]
    detected: list[list[str]] = []

    async def on_dead(dead_ids):
        detected.append(list(dead_ids))

    wd = Watchdog(db, on_dead=on_dead)
    await wd.start()
    await asyncio.sleep(0.05)
    await wd.stop()

    assert detected == [["worker-gamma"]]


async def test_watchdog_no_dead_workers_skips_callback():
    db = FakeDB()
    db.dead_workers = []
    called = []

    async def on_dead(dead_ids):
        called.append(dead_ids)

    wd = Watchdog(db, on_dead=on_dead)
    await wd.start()
    await asyncio.sleep(0.05)
    await wd.stop()

    assert called == []


async def test_watchdog_without_callback_does_not_crash():
    db = FakeDB()
    db.dead_workers = ["w1", "w2"]
    wd = Watchdog(db)  # on_dead=None
    await wd.start()
    await asyncio.sleep(0.05)
    await wd.stop()  # no lanza aunque haya muertos


async def test_watchdog_uses_config_timeout():
    """El watchdog consulta la BD con CONFIG.heartbeat_timeout."""
    db = FakeDB()
    timeouts: list[float | None] = []

    original = db.get_dead_workers

    async def spy(timeout=None):
        timeouts.append(timeout)
        return await original(timeout)

    db.get_dead_workers = spy  # type: ignore[method-assign]

    wd = Watchdog(db)
    await wd.start()
    await asyncio.sleep(0.05)
    await wd.stop()

    assert timeouts and timeouts[0] == CONFIG.heartbeat_timeout


async def test_watchdog_syncs_status_before_detecting_dead_workers():
    """v_system_summary lee `status`: se marca 'dead' antes de notificar."""
    db = FakeDB()
    db.heartbeats = [hb_row(worker_id="w-stale", status="alive")]
    detected: list[list[str]] = []

    async def on_dead(dead_ids):
        detected.append(list(dead_ids))

    wd = Watchdog(db, on_dead=on_dead)
    await wd.start()
    await asyncio.sleep(0.05)
    await wd.stop()

    assert db.mark_dead_calls and db.mark_dead_calls[0] == CONFIG.heartbeat_timeout
    assert db.heartbeats[0]["status"] == "dead"
    assert detected == [["w-stale"]]
