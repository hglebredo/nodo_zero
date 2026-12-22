"""Tests de run_agent.py — TraceWriter, agentes síncronos y pipeline.

psycopg2 no está instalado: conftest.py instala un stub en sys.modules y
la frontera real se sustituye por FakePGPool (tests/fakes.py).
"""
from __future__ import annotations

import importlib
import sys

import pytest

import run_agent
from fakes import FakePGPool


@pytest.fixture(autouse=True)
def _fast_agents(monkeypatch):
    """Elimina los time.sleep() de los agentes simulados (0.6s → 0)."""
    monkeypatch.setattr(run_agent.time, "sleep", lambda s: None)


# ══════════════════════════════════════════════════════════
#  create_pool
# ══════════════════════════════════════════════════════════

def test_create_pool_passes_db_config(monkeypatch):
    captured = {}

    class SpyPool:
        def __init__(self, minconn, maxconn, **dsn):
            captured.update(dsn)
            captured["minconn"] = minconn
            captured["maxconn"] = maxconn

    monkeypatch.setattr(run_agent, "SimpleConnectionPool", SpyPool)
    run_agent.create_pool(minconn=2, maxconn=9)

    assert captured["minconn"] == 2
    assert captured["maxconn"] == 9
    assert captured == {
        "minconn": 2, "maxconn": 9,
        "host": "localhost", "port": 5432, "dbname": "nodocero",
        "user": "nodocero_app", "password": "",
    }


def test_db_config_documents_current_defaults():
    """Sin DB_PASSWORD definida la credencial queda vacía (nunca hardcoded)."""
    assert run_agent.DB_CONFIG["dbname"] == "nodocero"
    assert run_agent.DB_CONFIG["user"] == "nodocero_app"
    assert run_agent.DB_CONFIG["password"] == ""
    assert "cambiar_en_produccion" not in repr(run_agent.DB_CONFIG)


def test_db_config_reads_credentials_from_environment(monkeypatch):
    """Las credenciales se leen del entorno, sin secretos en el código."""
    env = {
        "DB_HOST": "db.produccion",
        "DB_PORT": "6543",
        "DB_NAME": "nodo_prod",
        "DB_USER": "app_prod",
        "DB_PASSWORD": "s3cr3t-seguro",
    }
    with monkeypatch.context() as mp:
        for key, value in env.items():
            mp.setenv(key, value)
        importlib.reload(run_agent)
        assert run_agent.DB_CONFIG == {
            "host": "db.produccion",
            "port": 6543,
            "dbname": "nodo_prod",
            "user": "app_prod",
            "password": "s3cr3t-seguro",
        }
    # Restaurar la configuración por defecto para el resto de la suite.
    importlib.reload(run_agent)
    assert run_agent.DB_CONFIG["password"] == ""


def test_db_config_invalid_port_falls_back(monkeypatch):
    with monkeypatch.context() as mp:
        mp.setenv("DB_PORT", "no-es-un-puerto")
        importlib.reload(run_agent)
        assert run_agent.DB_CONFIG["port"] == 5432
    importlib.reload(run_agent)


# ══════════════════════════════════════════════════════════
#  TraceWriter
# ══════════════════════════════════════════════════════════

def test_trace_writer_writes_each_event_to_both_tables():
    pool = FakePGPool()
    writer = run_agent.TraceWriter(pool)

    with writer.trace("task-1", "researcher") as t:
        t.start(payload={"topic": "x"})
        t.output({"findings": 3}, duration_ms=300)

    conn = pool._conns[0]
    # 2 eventos × 2 tablas = 4 inserts
    assert len(conn.executed) == 4
    events = [params[2] for _, params in conn.executed]
    assert events == ["started", "started", "output", "output"]
    # Cada evento va a trace_events Y audit_log
    tables = [("trace_events" if "trace_events" in sql else "audit_log")
              for sql, _ in conn.executed]
    assert tables == ["trace_events", "audit_log", "trace_events", "audit_log"]
    # duration_ms del output
    assert conn.executed[2][1][4] == 300
    # Commit al salir limpio + devolución de la conexión
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert pool.putconn_calls == 1


def test_trace_writer_error_path_writes_error_and_rollbacks():
    pool = FakePGPool()
    writer = run_agent.TraceWriter(pool)

    with pytest.raises(ValueError, match="fallo"), writer.trace("task-1", "researcher") as t:
        t.start()
        raise ValueError("fallo")

    conn = pool._conns[0]
    events = [params[2] for _, params in conn.executed]
    # started (2 tablas) + error automático (2 tablas)
    assert events == ["started", "started", "error", "error"]
    # El error incluye el motivo
    error_params = conn.executed[2][1]
    assert error_params[2] == "error"
    # Rollback por excepción, sin commit
    assert conn.rollbacks == 1
    assert conn.commits == 0
    assert pool.putconn_calls == 1


def test_trace_writer_retry_and_error_methods():
    pool = FakePGPool()
    writer = run_agent.TraceWriter(pool)

    with writer.trace("task-1", "validator") as t:
        t.retry(attempt=2, delay_seconds=1.5)
        t.error("boom", duration_ms=10)

    conn = pool._conns[0]
    events = [params[2] for _, params in conn.executed]
    assert events == ["retrying", "retrying", "error", "error"]
    retry_params = conn.executed[0][1]
    assert retry_params[4] is None  # retry sin duration_ms
    error_params = conn.executed[2][1]
    assert error_params[4] == 10


def test_trace_writer_returns_context_with_ids():
    pool = FakePGPool()
    writer = run_agent.TraceWriter(pool)
    ctx = writer.trace("task-9", "agent-x")
    assert ctx.task_id == "task-9"
    assert ctx.agent_name == "agent-x"


# ══════════════════════════════════════════════════════════
#  Agentes síncronos de ejemplo
# ══════════════════════════════════════════════════════════

def test_researcher_agent_returns_findings():
    agent = run_agent.ResearcherAgent()
    out = agent.run("orquestación de agentes")

    assert agent.name == "researcher"
    assert len(out["findings"]) == 3
    assert out["confidence"] == 0.92
    assert "orquestación de agentes" in out["findings"][0]


def test_summarizer_agent_condenses_findings():
    agent = run_agent.SummarizerAgent()
    out = agent.run(["a", "b", "c"])

    assert agent.name == "summarizer"
    assert out["word_count"] == 42
    assert "3 hallazgos" in out["summary"]


def test_validator_agent_accepts_long_summary():
    agent = run_agent.ValidatorAgent()
    out = agent.run("x" * 50)
    assert out["valid"] is True
    assert out["checks_passed"] == ["length", "coherence"]


def test_validator_agent_rejects_short_summary():
    agent = run_agent.ValidatorAgent()
    out = agent.run("corto")
    assert out["valid"] is False


# ══════════════════════════════════════════════════════════
#  run_pipeline
# ══════════════════════════════════════════════════════════

def _all_executions(pool: FakePGPool):
    return [e for conn in pool._conns for e in conn.executed]


def test_run_pipeline_success_marks_running_then_succeeded():
    pool = FakePGPool()

    correlation_id = run_agent.run_pipeline(pool, "tema de prueba")

    assert correlation_id.startswith("corr-")
    assert len(correlation_id) == len("corr-") + 8

    execs = _all_executions(pool)
    sqls = [s for s, _ in execs]

    # 1. Alta de la tarea en 'running'
    insert = next(s for s in sqls if "INSERT INTO tasks" in s)
    assert "'running'" in insert
    # 2. Tres pasos con traza (researcher, summarizer, validator)
    traced_agents = {p[1] for s, p in execs if "trace_events" in s}
    assert traced_agents == {"researcher", "summarizer", "validator"}
    # 3. Marcado final como 'succeeded' (valor del CHECK de la BD)
    update = next(s for s in sqls if "UPDATE tasks" in s)
    assert "'succeeded'" in update
    # Conexiones devueltas al pool
    assert pool.putconn_calls >= 3
    assert all(c.commits >= 1 for c in pool._conns)


def test_run_pipeline_writes_start_and_output_per_step():
    pool = FakePGPool()

    run_agent.run_pipeline(pool, "tema")

    trace_events = [p[2] for s, p in _all_executions(pool) if "trace_events" in s]
    # 3 pasos × (started + output), ambos valores permitidos por el CHECK
    assert trace_events == ["started", "output", "started", "output", "started", "output"]


def test_run_pipeline_error_marks_failed_and_reraises(monkeypatch):
    def boom(self, topic):
        raise RuntimeError("sin red")

    monkeypatch.setattr(run_agent.ResearcherAgent, "run", boom)
    pool = FakePGPool()

    with pytest.raises(RuntimeError, match="sin red"):
        run_agent.run_pipeline(pool, "tema")

    sqls = [s for s, _ in _all_executions(pool)]
    update = next(s for s in sqls if "UPDATE tasks" in s)
    assert "'failed'" in update
    assert "retry_count = retry_count + 1" in update
    assert "INTERVAL '2 minutes'" in update


# ══════════════════════════════════════════════════════════
#  main() (CLI)
# ══════════════════════════════════════════════════════════

def test_main_runs_pipeline_and_closes_pool(monkeypatch):
    pool = FakePGPool()
    monkeypatch.setattr(run_agent, "create_pool", lambda minconn=1, maxconn=5: pool)
    monkeypatch.setattr(sys, "argv", ["run_agent.py", "--topic", "asunto"])

    run_agent.main()

    assert pool.closed_all is True
    sqls = [s for s, _ in _all_executions(pool)]
    assert any("INSERT INTO tasks" in s for s in sqls)


def test_main_uses_default_topic(monkeypatch):
    pool = FakePGPool()
    monkeypatch.setattr(run_agent, "create_pool", lambda minconn=1, maxconn=5: pool)
    monkeypatch.setattr(sys, "argv", ["run_agent.py"])

    run_agent.main()

    insert = next(e for e in _all_executions(pool)
                  if "INSERT INTO tasks" in e[0])
    # topic[:30] truncado → "Ventajas de la orquestación de"
    assert insert[1][2] == "pipeline-Ventajas de la orquestación de"
