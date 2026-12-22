"""endpoints.py — Capa HTTP: FastAPI para API moderna, aiohttp para compatibilidad."""
from __future__ import annotations

import asyncio
import logging
import secrets
from datetime import UTC
from typing import Any

from audit import AuditTrail
from config import CONFIG
from persistence import PersistenceLayer
from tasks import TaskScheduler

log = logging.getLogger("endpoints")

# ── FastAPI opcional (degradación si no está instalado) ──
# Importante: los modelos Pydantic y los tipos WebSocket deben vivir a
# NIVEL DE MÓDULO. Con `from __future__ import annotations` las
# anotaciones son strings que FastAPI resuelve contra los globals del
# módulo; definirlos dentro de la factory los haría invisibles (el body
# se interpretaría como query y el WS fallaría al conectar).
try:
    from fastapi import (
        Depends,
        FastAPI,
        HTTPException,
        Request,
        WebSocket,
        WebSocketDisconnect,
    )
    from pydantic import BaseModel

    _FASTAPI_AVAILABLE = True
except ImportError:  # pragma: no cover — entorno sin fastapi
    Depends = FastAPI = HTTPException = Request = WebSocket = WebSocketDisconnect = None  # type: ignore[assignment]
    BaseModel = None  # type: ignore[assignment]
    _FASTAPI_AVAILABLE = False


if _FASTAPI_AVAILABLE:

    class SubmitRequest(BaseModel):
        name: str
        payload: dict[str, Any] | None = None

    class TaskResponse(BaseModel):
        task_id: str
        name: str
        status: str
        result: Any | None = None
        error: str | None = None
        attempts: int

    class APIKeyGuard:
        """Dependencia FastAPI: exige la API key configurada.

        Si ``CONFIG.api_key`` está vacía la autenticación queda desactivada
        (modo desarrollo / suite de tests). La comparación es de tiempo
        constante para no filtrar la clave por timing.
        """

        def __init__(self, key: str, header: str):
            self.key = key
            self.header = header

        async def __call__(self, request: Request) -> None:
            provided = request.headers.get(self.header)
            if not provided or not secrets.compare_digest(provided, self.key):
                raise HTTPException(
                    status_code=401,
                    detail="API key ausente o inválida",
                    headers={"WWW-Authenticate": "ApiKey"},
                )


def _aiohttp_authorized(request: Any) -> bool:
    """Comprueba la API key en el servidor aiohttp de compatibilidad."""
    if not CONFIG.api_key:
        return True
    provided = request.headers.get(CONFIG.api_key_header, "")
    return bool(provided) and secrets.compare_digest(provided, CONFIG.api_key)


# ════════════════════════════════════════════════════════
#  FastAPI — API REST asíncrona
# ════════════════════════════════════════════════════════

def create_fastapi_app(
    scheduler: TaskScheduler,
    audit: AuditTrail,
    db: PersistenceLayer,
    bus: Any = None,
    pool: Any = None,
):
    """Factory que construye la app FastAPI con dependencias inyectadas."""
    try:
        import fastapi  # noqa: F401  (verificación en tiempo de llamada)
    except ImportError:
        log.warning("FastAPI no instalado — saltando creación de app FastAPI.")
        return None

    app = FastAPI(title="Async Agent System", version="1.0.0")
    app.state.bus = bus

    # ── Autenticación (API_KEY vacía → desactivada) ─────
    protected = (
        [Depends(APIKeyGuard(CONFIG.api_key, CONFIG.api_key_header))]
        if CONFIG.api_key else []
    )
    app.state.auth_enabled = bool(protected)

    # ── Endpoints ───────────────────────────────────────

    @app.post("/tasks", response_model=TaskResponse, status_code=201,
              dependencies=protected)
    async def submit_task(req: SubmitRequest):
        task_id = await scheduler.submit(req.name, req.payload)
        return TaskResponse(
            task_id=task_id, name=req.name,
            status="pending", result=None, error=None, attempts=0,
        )

    @app.get("/tasks/{task_id}", response_model=TaskResponse, dependencies=protected)
    async def get_task(task_id: str):
        record = await db.load_task(task_id)
        if not record:
            raise HTTPException(status_code=404, detail="Tarea no encontrada")
        return TaskResponse(
            task_id=record.task_id, name=record.name,
            status=record.status.value, result=record.result,
            error=record.error, attempts=record.attempts,
        )

    @app.get("/tasks/{task_id}/trace", dependencies=protected)
    async def get_task_trace(task_id: str):
        trace = await audit.get_task_trace(task_id)
        if not trace:
            raise HTTPException(status_code=404, detail="Sin trazas para esta tarea")
        return {"task_id": task_id, "events": trace}

    @app.get("/health")
    async def health():
        stats = await audit.get_stats()
        heartbeats = await db.get_heartbeats()
        dead = await db.get_dead_workers(CONFIG.heartbeat_timeout)
        return {
            "status": "ok" if not dead else "degraded",
            "dead_workers": dead,
            "active_workers": len(heartbeats),
            "stats": stats,
        }

    @app.get("/agents/performance", dependencies=protected)
    async def agent_performance():
        return await audit.get_agent_performance()

    @app.get("/agents/circuit-breakers", dependencies=protected)
    async def circuit_breakers():
        """Estado de los circuit breakers (observabilidad de agentes caídos)."""
        if pool is None:
            return []
        return pool.breaker_states()

    @app.get("/heartbeats", dependencies=protected)
    async def heartbeats():
        """Estado de los workers (vivos/caídos) en tiempo real para el dashboard."""
        from datetime import datetime

        hb_all = await db.get_heartbeats()
        dead_ids = await db.get_dead_workers(CONFIG.heartbeat_timeout)
        return {
            "workers": hb_all,
            "dead_workers": dead_ids,
            "alive_workers": len(hb_all) - len(dead_ids),
            "timeout_seconds": CONFIG.heartbeat_timeout,
            "generated_at": datetime.now(UTC).isoformat(),
        }

    @app.get("/workers/dead", dependencies=protected)
    async def dead_workers():
        """Solo los workers caídos (últimos N) para el indicador de salud."""
        dead = await db.get_dead_workers(CONFIG.heartbeat_timeout)
        return {"dead_workers": dead, "timeout_seconds": CONFIG.heartbeat_timeout}

    # -- WebSocket: timeline en vivo ----------------------------------------
    # (WebSocket / WebSocketDisconnect se importan a nivel de módulo arriba)

    @app.get("/events/recent", dependencies=protected)
    async def recent_events(limit: int = 50):
        """Ultimos eventos de traza (fallback REST para el timeline)."""
        limit = max(1, min(limit, 500))
        return {"events": await audit.get_recent_events(limit)}

    if WebSocket is not None:

        @app.websocket("/ws/trace")
        async def trace_ws(websocket: WebSocket):
            # Un WebSocket del navegador no puede fijar headers arbitrarios:
            # la clave se envía como query param ?api_key=...
            if CONFIG.api_key:
                provided = websocket.query_params.get("api_key", "")
                if not provided or not secrets.compare_digest(provided, CONFIG.api_key):
                    await websocket.close(code=1008)  # policy violation
                    return

            await websocket.accept()
            event_bus = bus or getattr(app.state, "bus", None)
            if event_bus is None:
                # Fallback seguro: bus local (no recibira eventos externos, pero no rompe).
                from events_bus import create_event_bus
                event_bus = create_event_bus()
                app.state.bus = event_bus

            # Snapshot inicial para pintar el estado actual del dashboard.
            try:
                await websocket.send_json({
                    "type": "snapshot",
                    "data": await audit.get_stats(),
                })
            except Exception:
                pass

            # Backlog reciente para que el timeline no arranque vacio.
            try:
                recent = await audit.get_recent_events(limit=50)
                await websocket.send_json({"type": "history", "events": list(reversed(recent))})
            except Exception:
                pass

            # Stream en vivo.
            queue = event_bus.subscribe()
            try:
                while True:
                    event = await queue.get()
                    await websocket.send_json(event)
            except WebSocketDisconnect:
                return
            except Exception as exc:
                log.debug(f"TraceWS cerrado: {exc}")
            finally:
                event_bus.unsubscribe(queue)

    log.info(f"FastAPI app creada (puerto {CONFIG.fastapi_port}).")
    return app


# ════════════════════════════════════════════════════════
#  aiohttp — Servidor alternativo / compatibilidad
# ════════════════════════════════════════════════════════

async def start_aiohttp(
    scheduler: TaskScheduler,
    audit: AuditTrail,
    db: PersistenceLayer,
):
    """Arranca el servidor aiohttp en un background task."""
    try:
        from aiohttp import web
    except ImportError:
        log.warning("aiohttp no instalado — saltando servidor aiohttp.")
        return None

    async def handle_submit(request):
        if not _aiohttp_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        data = await request.json()
        task_id = await scheduler.submit(data.get("name", "unnamed"), data.get("payload"))
        return web.json_response({"task_id": task_id, "status": "pending"}, status=201)

    async def handle_get_task(request):
        if not _aiohttp_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        tid = request.match_info["task_id"]
        record = await db.load_task(tid)
        if not record:
            return web.json_response({"error": "not found"}, status=404)
        return web.json_response(record.to_dict())

    async def handle_health(request):
        stats = await audit.get_stats()
        return web.json_response({"status": "ok", "stats": stats})

    app = web.Application()
    app.router.add_post("/tasks", handle_submit)
    app.router.add_get("/tasks/{task_id}", handle_get_task)
    app.router.add_get("/health", handle_health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", CONFIG.aiohttp_port)
    await site.start()
    log.info(f"aiohttp escuchando en puerto {CONFIG.aiohttp_port}.")
    return runner


# ════════════════════════════════════════════════════════
#  Helper: arrancar ambos servidores concurrentemente
# ════════════════════════════════════════════════════════

async def run_servers(
    fastapi_app,
    aiohttp_runner,
):
    """Mantiene vivos ambos servidores hasta cancelación."""
    tasks = []
    if fastapi_app:
        import uvicorn
        config = uvicorn.Config(fastapi_app, host="0.0.0.0", port=CONFIG.fastapi_port, log_level="info")
        server = uvicorn.Server(config)
        tasks.append(asyncio.create_task(server.serve()))
    if aiohttp_runner:
        # aiohttp ya está corriendo tras setup+start; solo mantener referencia
        pass
    if tasks:
        await asyncio.gather(*tasks)
