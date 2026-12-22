"""main.py — Punto de entrada: inicialización, arranque y apagado limpio."""
from __future__ import annotations

import asyncio
import logging
import signal
import sys

from audit import AuditTrail
from endpoints import create_fastapi_app, run_servers, start_aiohttp
from events_bus import create_event_bus
from heartbeat import HeartbeatLoop, Watchdog
from models import TaskStatus
from persistence import PersistenceLayer
from subagents import AgentPool, AsyncLLM, SubAgent
from tasks import TaskScheduler, TaskWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s │ %(name)-14s │ %(levelname)-7s │ %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("main")


async def main():
    log.info("═══ Async Agent System — Arranque ═══")

    # ── 1. Persistencia ─────────────────────────────────
    db = PersistenceLayer()
    await db.connect()

    # ── 2. LLM + Subagentes ─────────────────────────────
    llm = AsyncLLM()  # reemplazar por cliente real (OpenAI, Anthropic, local…)

    agent_planner = SubAgent("planner", "planning", llm, db)
    agent_executor = SubAgent("executor", "execution", llm, db)
    agent_reviewer = SubAgent("reviewer", "review", llm, db)

    pool = AgentPool([agent_planner, agent_executor, agent_reviewer], db)

    # ── 3. Auditoría + Observabilidad ───────────────────
    bus = create_event_bus()
    # Hook único: cualquier save_audit (SubAgent o AuditTrail) alimenta el timeline en vivo.
    db.on_audit = lambda task_id, agent_name, event, payload, duration_ms: bus.emit({
        "type": "trace_event",
        "task_id": task_id,
        "agent_name": agent_name,
        "event_type": event,
        "payload": payload or {},
        "duration_ms": duration_ms,
        "ts": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
    })
    audit = AuditTrail(db, bus=bus)

    # ── 4. Scheduler + Workers ──────────────────────────
    scheduler = TaskScheduler(db)
    worker1 = TaskWorker(db, agent_planner, worker_id="worker-alpha")
    worker2 = TaskWorker(db, agent_executor, worker_id="worker-beta")
    scheduler.register_worker(worker1)
    scheduler.register_worker(worker2)

    # ── 5. Heartbeat + Watchdog ─────────────────────────
    hb1 = HeartbeatLoop(db, "worker-alpha")
    hb1.set_active_counter(lambda: worker1.active_count)
    hb2 = HeartbeatLoop(db, "worker-beta")
    hb2.set_active_counter(lambda: worker2.active_count)

    watchdog = Watchdog(
        db,
        on_dead=lambda dead_ids: _on_dead_workers(dead_ids, pool),
    )

    await asyncio.gather(hb1.start(), hb2.start(), watchdog.start())

    # ── 6. Workers + Servidores HTTP ────────────────────
    await scheduler.start_all()

    fastapi_app = create_fastapi_app(scheduler, audit, db, bus=bus, pool=pool)
    aiohttp_runner = await start_aiohttp(scheduler, audit, db)

    # Servir también FastAPI (uvicorn). aiohttp ya está escuchando desde
    # start_aiohttp(); run_servers mantiene ambos vivos hasta cancelación.
    servers_task = asyncio.create_task(run_servers(fastapi_app, aiohttp_runner))

    # ── 7. Señales de shutdown ──────────────────────────
    shutdown_event = asyncio.Event()

    def _handle_signal(sig_name: str):
        log.info(f"Señal {sig_name} recibida → iniciando shutdown graceful…")
        shutdown_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig.name)

    # ── 8. Tareas de demostración ───────────────────────
    demo_tasks = [
        ("Analizar sentiment del feedback usuario-123", {"source": "api"}),
        ("Generar resumen ejecutivo Q4", {"depth": "brief"}),
        ("Validar esquema JSON de entrada", {}),
    ]
    for name, payload in demo_tasks:
        await scheduler.submit(name, payload)

    log.info(f"Workers activos: {worker1.worker_id}, {worker2.worker_id}")
    log.info("Sistema listo. Esperando señales…")

    # ── 9. Bloquear hasta señal ─────────────────────────
    await shutdown_event.wait()

    # ── 10. Shutdown graceful ───────────────────────────
    log.info("Deteniendo workers…")
    await scheduler.stop_all()

    log.info("Deteniendo agentes…")
    await pool.shutdown_all()

    log.info("Deteniendo heartbeat + watchdog…")
    await asyncio.gather(hb1.stop(), hb2.stop(), watchdog.stop())

    log.info("Cerrando servidores HTTP…")
    servers_task.cancel()
    try:
        await servers_task
    except asyncio.CancelledError:
        pass
    if aiohttp_runner:
        await aiohttp_runner.cleanup()

    log.info("Cerrando pool de conexiones…")
    await db.close()

    log.info("═══ Shutdown completo. Adiós. ═══")


async def _on_dead_workers(dead_ids: list[str], pool: AgentPool):
    """Callback del watchdog: reinicia agentes cuyo worker murió."""
    log.warning(f"Watchdog: workers muertos → {dead_ids}. Reiniciando agentes…")
    for _ in dead_ids:
        # Buscar agente asociado y re-ejecutar sus tareas pendientes
        for agent in pool.agents.values():
            pending = await agent.db.load_pending_tasks()
            for t in pending:
                if t.status == TaskStatus.RUNNING:
                    log.info(f"  Re-enquestrando tarea huérfana {t.task_id}")
                    t.status = TaskStatus.PENDING
                    await agent.db.save_task(t)


# ── Entry point síncrono ────────────────────────────────

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Interrupción manual (Ctrl+C).")
        sys.exit(0)
