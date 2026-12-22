"""heartbeat.py — Loop de heartbeat y watchdog para detección de workers muertos."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine
from typing import Any

from config import CONFIG
from persistence import PersistenceLayer

log = logging.getLogger("heartbeat")


class HeartbeatLoop:
    """Envía heartbeats periódicos desde un worker hacia PostgreSQL."""

    def __init__(self, db: PersistenceLayer, worker_id: str):
        self._db = db
        self._worker_id = worker_id
        self._active_tasks_fn: Callable[[], int] = lambda: 0
        self._shutdown_event = asyncio.Event()
        self._task: asyncio.Task | None = None

    def set_active_counter(self, fn: Callable[[], int]) -> None:
        """Inyecta una función que devuelve el número de tareas activas."""
        self._active_tasks_fn = fn

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())
        log.info(f"[{self._worker_id}] Heartbeat loop iniciado.")

    async def stop(self) -> None:
        self._shutdown_event.set()
        if self._task:
            await self._task
        log.info(f"[{self._worker_id}] Heartbeat loop detenido.")

    async def _loop(self) -> None:
        while not self._shutdown_event.is_set():
            await self._db.beat(self._worker_id, self._active_tasks_fn())
            log.debug(f"[{self._worker_id}] heartbeat enviado.")
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=CONFIG.heartbeat_interval,
                )
            except TimeoutError:
                pass  # sigue el loop


class Watchdog:
    """Monitorea los workers y detecta muertos por falta de heartbeat."""

    def __init__(self, db: PersistenceLayer, on_dead: Callable[[list[str]], Coroutine[Any, Any, None]] | None = None):
        self._db = db
        self._on_dead = on_dead
        self._shutdown_event = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())
        log.info("Watchdog iniciado.")

    async def stop(self) -> None:
        self._shutdown_event.set()
        if self._task:
            await self._task

    async def _loop(self) -> None:
        while not self._shutdown_event.is_set():
            # Sincronizar la columna `status` con `last_seen` (la vista
            # v_system_summary la consume) antes de detectar caídos.
            mark_dead = getattr(self._db, "mark_dead_workers", None)
            if mark_dead is not None:
                await mark_dead(CONFIG.heartbeat_timeout)

            dead_workers = await self._db.get_dead_workers(CONFIG.heartbeat_timeout)
            if dead_workers and self._on_dead:
                log.warning(f"Watchdog: workers muertos detectados → {dead_workers}")
                await self._on_dead(dead_workers)
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=CONFIG.watchdog_check_interval,
                )
            except TimeoutError:
                pass
