"""tasks.py — Ejecución de tareas, cola de trabajo, backoff y auto-healing."""
from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from config import CONFIG
from models import TaskRecord, TaskStatus
from persistence import PersistenceLayer
from subagents import SubAgent

log = logging.getLogger("tasks")


class TaskWorker:
    """
    Worker que consume tareas de la BD, las ejecuta vía un SubAgent,
    gestiona reintentos con backoff exponencial y reporta estado.
    """

    def __init__(self, db: PersistenceLayer, agent: SubAgent, worker_id: str | None = None):
        self._db = db
        self._agent = agent
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self._running_tasks: dict[str, asyncio.Task] = {}
        self._shutdown_event = asyncio.Event()
        self._loop_task: asyncio.Task | None = None

    @property
    def active_count(self) -> int:
        return len(self._running_tasks)

    async def start(self) -> None:
        """Inicia el loop principal del worker."""
        self._loop_task = asyncio.create_task(self._main_loop())
        log.info(f"[{self.worker_id}] Worker iniciado.")

    async def stop(self) -> None:
        """Apaga el worker limpiamente."""
        self._shutdown_event.set()
        # Cancelar tareas en vuelo
        for tid, task in self._running_tasks.items():
            task.cancel()
            log.info(f"[{self.worker_id}] Tarea {tid} cancelada por shutdown.")
        if self._loop_task:
            await self._loop_task
        log.info(f"[{self.worker_id}] Worker detenido.")

    async def _main_loop(self) -> None:
        """Loop principal: busca tareas pendientes/retrying y las ejecuta."""
        while not self._shutdown_event.is_set():
            try:
                pending = await self._db.load_pending_tasks()
                if not pending:
                    # No hay trabajo → esperar antes de reintentar
                    await asyncio.sleep(2.0)
                    continue

                for record in pending[:5]:  # límite de concurrencia por worker
                    if record.task_id in self._running_tasks:
                        continue  # ya en ejecución
                    await self._spawn_task(record)

            except Exception as exc:
                log.error(f"[{self.worker_id}] Error en main loop: {exc}")

            # Pausa entre ciclos de polling
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(), timeout=1.0
                )
            except TimeoutError:
                pass

    async def _spawn_task(self, record: TaskRecord) -> None:
        """Lanza una tarea como asyncio.Task independiente."""
        log.info(f"[{self.worker_id}] ▶ Ejecutando {record.task_id} ({record.name})")
        task = asyncio.create_task(
            self._execute(record),
            name=f"task-{record.task_id}",
        )
        self._running_tasks[record.task_id] = task

    async def _execute(self, record: TaskRecord) -> None:
        """Ejecuta la tarea completa con manejo de errores y reintentos."""
        now = datetime.now(UTC)
        record.status = TaskStatus.RUNNING
        record.started_at = now
        record.attempts += 1
        await self._db.save_task(record)

        try:
            result = await self._agent.run_task(record.task_id, record.name)
            record.result = result
            record.status = TaskStatus.SUCCEEDED
            record.finished_at = datetime.now(UTC)
            log.info(f"[{self.worker_id}] ✅ {record.task_id} → OK")

        except asyncio.CancelledError:
            record.status = TaskStatus.CANCELLED
            record.error = "cancelled_by_worker_shutdown"
            record.finished_at = datetime.now(UTC)
            log.info(f"[{self.worker_id}] ⏹ {record.task_id} cancelada.")

        except Exception as exc:
            record.error = str(exc)
            if record.attempts >= record.max_attempts:
                record.status = TaskStatus.FAILED
                record.finished_at = datetime.now(UTC)
                log.error(f"[{self.worker_id}] ❌ {record.task_id} → FAILED tras {record.attempts} intentos")
            else:
                record.status = TaskStatus.RETRYING
                delay = min(CONFIG.retry_base_delay * (2 ** (record.attempts - 1)), CONFIG.retry_max_delay)
                record.next_retry_at = datetime.now(UTC) + timedelta(seconds=delay)
                log.warning(
                    f"[{self.worker_id}] 🔁 {record.task_id} → RETRY en {delay:.1f}s "
                    f"(intento {record.attempts}/{record.max_attempts})"
                )

        finally:
            self._running_tasks.pop(record.task_id, None)
            await self._db.save_task(record)


class TaskScheduler:
    """
    Scheduler de alto nivel: recibe solicitudes de tarea, las persiste,
    y delega ejecución al primer worker disponible.
    """

    def __init__(self, db: PersistenceLayer):
        self._db = db
        self._workers: list[TaskWorker] = []

    def register_worker(self, worker: TaskWorker) -> None:
        self._workers.append(worker)
        log.info(f"Scheduler: worker {worker.worker_id} registrado.")

    async def submit(self, name: str, payload: dict[str, Any] | None = None) -> str:
        """Crea una nueva tarea y la persiste. Devuelve el task_id."""
        task_id = f"task-{uuid.uuid4().hex[:12]}"
        record = TaskRecord(
            task_id=task_id,
            name=name,
            payload=payload or {},
            status=TaskStatus.PENDING,
            max_attempts=CONFIG.retry_max_attempts,
        )
        await self._db.save_task(record)
        log.info(f"Scheduler: tarea {task_id} creada → '{name}'")
        return task_id

    async def start_all(self) -> None:
        for w in self._workers:
            await w.start()

    async def stop_all(self) -> None:
        await asyncio.gather(*(w.stop() for w in self._workers))
