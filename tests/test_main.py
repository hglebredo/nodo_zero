"""Tests de main.py — wiring del orquestador (sin arrancar el sistema).

El arranque completo de main() exige PostgreSQL, puertos y señales del
sistema operativo; aquí se cubren las piezas unitarias testables:
callback del watchdog, estructura de exports y wiring básico.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

from fakes import FakeDB
from models import TaskRecord, TaskStatus


async def test_on_dead_workers_reenqueues_running_tasks():
    """El watchdog re-encola como PENDING las tareas RUNNING huérfanas."""
    from main import _on_dead_workers

    db = FakeDB()
    running = TaskRecord(task_id="t1", name="x", status=TaskStatus.RUNNING)
    pending = TaskRecord(task_id="t2", name="y", status=TaskStatus.PENDING)
    db.pending = [running, pending]

    pool = SimpleNamespace(agents={"planner": SimpleNamespace(db=db)})

    await _on_dead_workers(["worker-gamma"], pool)

    # La huérfana vuelve a la cola y se persiste…
    assert running.status == TaskStatus.PENDING
    assert running in db.saved
    # …la que ya estaba pendiente no se toca ni se re-guarda
    assert pending.status == TaskStatus.PENDING
    assert pending not in db.saved


async def test_on_dead_workers_empty_list_is_noop():
    from main import _on_dead_workers

    db = FakeDB()
    pool = SimpleNamespace(agents={"a": SimpleNamespace(db=db)})

    await _on_dead_workers([], pool)

    assert db.saved == []


async def test_on_dead_workers_checks_every_dead_worker():
    """Cada id muerto dispara una pasada de re-enqueue por agente."""
    from main import _on_dead_workers

    db = FakeDB()
    running = TaskRecord(task_id="t1", name="x", status=TaskStatus.RUNNING)
    db.pending = [running]

    # Espía: ¿cuántas veces consulta la cola por agente?
    loads = []
    original_load = db.load_pending_tasks

    async def spy_load():
        loads.append(1)
        return await original_load()

    db.load_pending_tasks = spy_load  # type: ignore[method-assign]

    pool = SimpleNamespace(agents={"a": SimpleNamespace(db=db)})

    await _on_dead_workers(["w1", "w2"], pool)

    # Una consulta por worker muerto…
    assert len(loads) == 2
    # …y la re-enqueue solo ocurre la primera vez (ya no está RUNNING)
    assert db.save_log == [("t1", TaskStatus.PENDING, 0)]
    assert running.status == TaskStatus.PENDING


def test_main_module_exposes_coroutine_entrypoint():
    """main.main es la corrutina de arranque invocable con asyncio.run()."""
    import main as main_mod

    assert asyncio.iscoroutinefunction(main_mod.main)


def test_main_module_wiring_imports():
    """Los símbolos de wiring existen y son importables desde main."""
    import main as main_mod

    assert callable(main_mod._on_dead_workers)
    assert asyncio.iscoroutinefunction(main_mod._on_dead_workers)
