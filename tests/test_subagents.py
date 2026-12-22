"""Tests de subagents.py — AsyncLLM, heartbeats de intento, SubAgent y AgentPool."""
from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from types import SimpleNamespace

import pytest

import subagents
from circuit_breaker import CircuitBreaker, CircuitBreakerOpen
from config import CONFIG
from fakes import FakeDB, FakeLLM
from subagents import AgentPool, AsyncLLM, SubAgent, SubAgentHeartbeat

# ══════════════════════════════════════════════════════════
#  AsyncLLM
# ══════════════════════════════════════════════════════════

async def test_async_llm_infer_simulates_response():
    llm = AsyncLLM()
    out = await llm.infer("hola mundo", "planning")
    assert out == "[planning] Resultado para: hola mundo"


async def test_async_llm_truncates_input_to_80_chars():
    llm = AsyncLLM()
    out = await llm.infer("x" * 200, "role")
    assert out == "[role] Resultado para: " + "x" * 80


# ══════════════════════════════════════════════════════════
#  SubAgentHeartbeat
# ══════════════════════════════════════════════════════════

def test_heartbeat_beat_resets_timer():
    hb = SubAgentHeartbeat("agent", threshold=30.0)
    hb._last_beat = time.perf_counter() - 100
    hb.beat()
    assert time.perf_counter() - hb._last_beat < 1.0


async def test_heartbeat_watch_logs_freeze(caplog):
    """watch() avisa si no hay latido en el umbral."""
    hb = SubAgentHeartbeat("agent", threshold=0.0)
    hb._last_beat = time.perf_counter() - 10  # congelado hace rato

    with caplog.at_level(logging.WARNING, logger="subagents"):
        task = asyncio.create_task(hb.watch())
        await asyncio.sleep(1.2)  # el watcher chequea cada 1.0s
        task.cancel()

    assert any("Freeze detectado" in r.message for r in caplog.records)


# ══════════════════════════════════════════════════════════
#  SubAgent.run_task
# ══════════════════════════════════════════════════════════

async def test_run_task_success_audits_start_and_ok():
    db = FakeDB()
    llm = FakeLLM(script=["hola"])
    agent = SubAgent("planner", "planning", llm, db)

    result = await agent.run_task("t1", "objetivo")

    assert result == "hola"
    assert llm.calls == [{"input": "objetivo", "role": "planning"}]
    assert [a["event"] for a in db.audits] == ["started", "succeeded"]
    assert db.audits[0]["detail"] == {"objective": "objetivo"}
    assert db.audits[1]["detail"] == {"attempt": 1}
    assert db.audits[0]["agent_name"] == "planner"


async def test_run_task_retries_after_failure_with_backoff():
    """Fallo transitorio → FAILED audited + reintento → éxito (≈1s de backoff)."""
    db = FakeDB()
    llm = FakeLLM(script=[RuntimeError("llm caído"), "recuperado"])
    agent = SubAgent("executor", "execution", llm, db)

    result = await agent.run_task("t1", "obj")

    assert result == "recuperado"
    assert [a["event"] for a in db.audits] == [
        "started", "failed_attempt", "succeeded",
    ]
    assert db.audits[1]["detail"]["error"] == "llm caído"
    assert db.audits[1]["detail"]["attempt"] == 1
    assert db.audits[2]["detail"] == {"attempt": 2}


async def test_run_task_gives_up_after_max_attempts():
    db = FakeDB()
    llm = FakeLLM(script=[RuntimeError("a"), RuntimeError("b")])
    agent = SubAgent("reviewer", "review", llm, db)
    agent._max_attempts = 2  # instance override

    with pytest.raises(RuntimeError, match="agotados 2 intentos para t1"):
        await agent.run_task("t1", "obj")

    assert [a["event"] for a in db.audits] == [
        "started", "failed_attempt", "failed_attempt", "gave_up",
    ]
    assert db.audits[-1]["detail"] == {"attempts": 2}
    assert len(llm.calls) == 2


async def test_run_task_aborts_after_shutdown():
    db = FakeDB()
    llm = FakeLLM()
    agent = SubAgent("planner", "planning", llm, db)
    await agent.shutdown()

    with pytest.raises(asyncio.CancelledError):
        await agent.run_task("t1", "obj")

    # Audita el start pero nunca llama al LLM
    assert [a["event"] for a in db.audits] == ["started"]
    assert llm.calls == []


async def test_audit_failure_is_not_critical():
    """Si la BD de auditoría está caída, la tarea igual se ejecuta."""
    db = FakeDB()
    db.raise_on_save_audit = RuntimeError("bd caida")
    llm = FakeLLM(script=["ok"])
    agent = SubAgent("planner", "planning", llm, db)

    result = await agent.run_task("t1", "obj")

    assert result == "ok"


def test_set_freeze_threshold():
    agent = SubAgent("p", "r", FakeLLM(), FakeDB())
    assert agent._freeze_threshold == 30.0
    agent.set_freeze_threshold(5.0)
    assert agent._freeze_threshold == 5.0


async def test_run_task_retries_after_freeze():
    """Un LLM colgado pierde la carrera ante el watcher → freeze + reintento."""
    db = FakeDB()
    calls = 0

    async def infer(input_text, role):
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.sleep(60)  # se cuelga: nunca responde a tiempo
        return "recuperado"

    agent = SubAgent("planner", "planning", SimpleNamespace(infer=infer), db)
    agent.set_freeze_threshold(0.0)

    result = await agent.run_task("t1", "obj")

    assert result == "recuperado"
    assert calls == 2  # el primer intento se canceló y se reintentó
    assert [a["event"] for a in db.audits] == ["started", "freeze_detected", "succeeded"]
    assert db.audits[1]["detail"] == {"attempt": 1}


# ══════════════════════════════════════════════════════════
#  AgentPool
# ══════════════════════════════════════════════════════════

def _make_pool(db, defaults):
    agents = [
        SubAgent(name, f"role-{name}", FakeLLM(default=res), db)
        for name, res in defaults
    ]
    return AgentPool(agents, db), agents


async def test_pipeline_chains_agents_sequentially():
    db = FakeDB()
    pool, (a1, a2) = _make_pool(db, [("researcher", "r1"), ("summarizer", "r2")])

    out = await pool.run_pipeline("t1", "objetivo")

    assert out == "researcher: r1 | summarizer: r2"
    # El 1º recibe el objetivo; el 2º recibe la salida del 1º
    assert a1.llm.calls[0]["input"] == "objetivo"
    assert a2.llm.calls[0]["input"] == "r1"


async def test_pipeline_agents_indexed_by_name():
    db = FakeDB()
    pool, _ = _make_pool(db, [("a", "x"), ("b", "y")])
    assert set(pool.agents) == {"a", "b"}


async def test_shutdown_all_signals_every_agent():
    db = FakeDB()
    pool, (a1, a2) = _make_pool(db, [("a", "x"), ("b", "y")])

    await pool.shutdown_all()

    assert a1._shutdown_event.is_set()
    assert a2._shutdown_event.is_set()
    # Tras shutdown, run_task aborta con CancelledError
    with pytest.raises(asyncio.CancelledError):
        await a1.run_task("t1", "obj")


# ══════════════════════════════════════════════════════════
#  Circuit breaker integrado en SubAgent / AgentPool
# ══════════════════════════════════════════════════════════

async def test_run_task_rejected_when_breaker_is_open():
    """Agente caído: ni se llama al LLM; se audita el evento 'skip'."""
    db = FakeDB()
    llm = FakeLLM(script=["ok"])
    breaker = CircuitBreaker(
        "planner", failure_threshold=1, recovery_timeout=10.0,
        clock=lambda: 0.0,
    )
    breaker.before_call()
    breaker.record_failure("caído")
    agent = SubAgent("planner", "planning", llm, db, breaker=breaker)

    with pytest.raises(CircuitBreakerOpen) as exc:
        await agent.run_task("t1", "obj")

    assert exc.value.name == "planner"
    assert llm.calls == []
    assert [a["event"] for a in db.audits] == ["started", "skip"]
    assert db.audits[-1]["detail"]["state"] == "open"


async def test_run_task_updates_breaker_on_failure_and_success():
    db = FakeDB()
    llm = FakeLLM(script=[RuntimeError("boom"), "recuperado"])
    breaker = CircuitBreaker("planner", failure_threshold=5, clock=lambda: 0.0)
    agent = SubAgent("planner", "planning", llm, db, breaker=breaker)

    result = await agent.run_task("t1", "obj")

    assert result == "recuperado"
    assert breaker.state == "closed"     # éxito reinicia el contador
    assert breaker.failures == 0
    assert agent.circuit_state() == "closed"


def test_subagent_breaker_can_be_disabled(monkeypatch):
    monkeypatch.setattr(
        subagents, "CONFIG",
        dataclasses.replace(CONFIG, circuit_breaker_failure_threshold=0),
    )
    agent = SubAgent("p", "r", FakeLLM(), FakeDB())
    assert agent.circuit_state() == "disabled"


def test_agent_pool_exposes_breaker_states():
    db = FakeDB()
    pool, _ = _make_pool(db, [("a", "x"), ("b", "y")])

    states = pool.breaker_states()

    assert [s["agent_name"] for s in states] == ["a", "b"]
    assert all(s["state"] == "closed" for s in states)
