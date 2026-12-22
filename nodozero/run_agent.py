"""
📡 NodoCero — Ejecución de un subagente con trazabilidad completa.

Demuestra el patrón: cada vez que un subagente procesa una tarea,
escribe en `trace_events` (timeline para el dashboard) y en
`audit_log` (registro inmutable para auditoría).

Uso:
    python run_agent.py --task-id <uuid> --agent researcher
"""

import argparse
import json
import logging
import os
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import psycopg2
import psycopg2.extras
from psycopg2.pool import SimpleConnectionPool

# ------------------------------------------------------------------ #
# Configuración
# ------------------------------------------------------------------ #

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("nodocero.agent")

def _env_int(name: str, default: int) -> int:
    """Lee un entero del entorno con fallback seguro."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        log.warning("%s=%r no es un entero; usando %d", name, raw, default)
        return default


# Las credenciales nunca se fijan en el código: se leen del entorno.
# DB_PASSWORD sin valor por defecto deliberado → fallo de conexión claro
# en producción si no se configuró, en vez de usar una clave conocida.
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": _env_int("DB_PORT", 5432),
    "dbname": os.getenv("DB_NAME", "nodocero"),
    "user": os.getenv("DB_USER", "nodocero_app"),
    "password": os.getenv("DB_PASSWORD", ""),
}


# ------------------------------------------------------------------ #
# Pool de conexiones (una por worker, reutilizable)
# ------------------------------------------------------------------ #

def create_pool(minconn: int = 1, maxconn: int = 5) -> SimpleConnectionPool:
    return SimpleConnectionPool(minconn, maxconn, **DB_CONFIG)


# ------------------------------------------------------------------ #
# Escritura en trazabilidad y auditoría
# ------------------------------------------------------------------ #

class TraceWriter:
    """
    Escribe eventos de trazabilidad (trace_events) y auditoría
    (audit_log) dentro de una misma transacción.

    Uso:
        writer = TraceWriter(pool)
        with writer.trace(task_id, agent_name) as t:
            t.start(payload={"topic": "..."})
            result = do_work(...)
            t.output(result)
    """

    def __init__(self, pool: SimpleConnectionPool):
        self._pool = pool

    class _TraceContext:
        def __init__(self, writer: "TraceWriter", task_id: str, agent_name: str):
            self._writer = writer
            self.task_id = task_id
            self.agent_name = agent_name
            self._conn = None
            self._cur = None

        def __enter__(self):
            self._conn = self._writer._pool.getconn()
            self._cur = self._conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            try:
                if exc_type is not None:
                    # Excepción no capturada → registrar error y hacer rollback
                    self._write_event(
                        event_type="error",
                        payload={"reason": str(exc_val)},
                        duration_ms=None,
                    )
                    self._conn.rollback()
                else:
                    self._conn.commit()
            finally:
                self._writer._pool.putconn(self._conn)
            return False  # no suppress exceptions

        def start(self, payload: dict[str, Any] | None = None):
            self._write_event("started", payload)

        def output(self, result: Any, duration_ms: int | None = None):
            self._write_event("output", {"result": result}, duration_ms)

        def error(self, reason: str, duration_ms: int | None = None):
            self._write_event("error", {"reason": reason}, duration_ms)

        def retry(self, attempt: int, delay_seconds: float):
            self._write_event(
                "retrying",
                {"attempt": attempt, "delay_s": delay_seconds},
            )

        def _write_event(
            self,
            event_type: str,
            payload: dict[str, Any] | None,
            duration_ms: int | None = None,
        ):
            """Inserta en trace_events y audit_log atómicamente."""
            now = datetime.now(UTC)

            # 1. trace_events — timeline para el dashboard
            self._cur.execute(
                """
                INSERT INTO trace_events (task_id, agent_name, event_type, payload, duration_ms, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (self.task_id, self.agent_name, event_type,
                 psycopg2.extras.Json(payload), duration_ms, now),
            )

            # 2. audit_log — registro inmutable para auditoría
            #    (misma estructura, pero la tabla está particionada por mes)
            self._cur.execute(
                """
                INSERT INTO audit_log (task_id, agent_name, event_type, payload, duration_ms, created_at)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (self.task_id, self.agent_name, event_type,
                 psycopg2.extras.Json(payload), duration_ms, now),
            )

            log.debug(
                "trace[%s/%s] → %s | payload=%s",
                self.task_id[:8], self.agent_name, event_type,
                json.dumps(payload, ensure_ascii=False) if payload else "null",
            )

    def trace(self, task_id: str, agent_name: str) -> "_TraceContext":
        return self._TraceContext(self, task_id, agent_name)


# ------------------------------------------------------------------ #
# Subagentes de ejemplo
# ------------------------------------------------------------------ #

class ResearcherAgent:
    """Simula un subagente que busca información."""

    name = "researcher"

    def run(self, topic: str) -> dict[str, Any]:
        # Simula trabajo (I/O, LLM, etc.)
        time.sleep(0.3)
        return {
            "findings": [
                f"Información sobre: {topic}",
                "Fuente 1: documentación oficial",
                "Fuente 2: análisis de la comunidad",
            ],
            "confidence": 0.92,
        }


class SummarizerAgent:
    """Simula un subagente que condensa texto."""

    name = "summarizer"

    def run(self, findings: list[str]) -> dict[str, Any]:
        time.sleep(0.2)
        return {
            "summary": f"Resumen de {len(findings)} hallazgos: " + "; ".join(findings[:2]),
            "word_count": 42,
        }


class ValidatorAgent:
    """Simula un subagente que valida el resultado final."""

    name = "validator"

    def run(self, summary: str) -> dict[str, Any]:
        time.sleep(0.1)
        is_valid = len(summary) > 10
        return {
            "valid": is_valid,
            "checks_passed": ["length", "coherence"],
        }


# ------------------------------------------------------------------ #
# Orquestación: ejecuta la cadena de agentes con trazabilidad
# ------------------------------------------------------------------ #

def run_pipeline(pool: SimpleConnectionPool, topic: str) -> str:
    """
    Ejecuta la cadena researcher → summarizer → validator.
    Cada paso escribe en trace_events y audit_log.
    Devuelve el correlation_id del run completo.
    """
    correlation_id = f"corr-{uuid.uuid4().hex[:8]}"
    task_id = str(uuid.uuid4())

    log.info(" Iniciando pipeline | correlation=%s | topic='%s'", correlation_id, topic)

    # Marcar la tarea como 'running' en la tabla tasks
    with pool.getconn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO tasks (id, correlation_id, name, status, input_payload, started_at)
                VALUES (%s, %s, %s, 'running', %s, now())
                """,
                (task_id, correlation_id, f"pipeline-{topic[:30]}",
                 psycopg2.extras.Json({"topic": topic})),
            )
        conn.commit()

    writer = TraceWriter(pool)

    try:
        # --- Paso 1: Researcher ---
        researcher = ResearcherAgent()
        with writer.trace(task_id, researcher.name) as t:
            t.start(payload={"topic": topic})
            findings = researcher.run(topic)
            t.output(findings, duration_ms=300)

        log.info("   %s completado → %d hallazgos", researcher.name, len(findings["findings"]))

        # --- Paso 2: Summarizer ---
        summarizer = SummarizerAgent()
        with writer.trace(task_id, summarizer.name) as t:
            t.start(payload={"findings_count": len(findings["findings"])})
            summary = summarizer.run(findings["findings"])
            t.output(summary, duration_ms=200)

        log.info("   %s completado → %d palabras", summarizer.name, summary["word_count"])

        # --- Paso 3: Validator ---
        validator = ValidatorAgent()
        with writer.trace(task_id, validator.name) as t:
            t.start(payload={"summary_preview": summary["summary"][:50]})
            validation = validator.run(summary["summary"])
            t.output(validation, duration_ms=100)

        log.info("   %s completado → valid=%s", validator.name, validation["valid"])

        # --- Marcar tarea como 'succeeded' (valor permitido por el CHECK) ---
        with pool.getconn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE tasks
                    SET status = 'succeeded', output_payload = %s, finished_at = now()
                    WHERE id = %s
                    """,
                    (psycopg2.extras.Json({"summary": summary["summary"], "validation": validation}), task_id),
                )
            conn.commit()

        log.info(" Pipeline completado | correlation=%s", correlation_id)
        return correlation_id

    except Exception as exc:
        # Marcar como 'failed' (valor permitido por el CHECK) y programar reintento
        log.error("   Error en pipeline: %s", exc)
        with pool.getconn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed', error_message = %s,
                        next_retry_at = now() + INTERVAL '2 minutes',
                        retry_count = retry_count + 1
                    WHERE id = %s
                    """,
                    (str(exc), task_id),
                )
            conn.commit()
        raise


# ------------------------------------------------------------------ #
# Punto de entrada
# ------------------------------------------------------------------ #

def main():
    parser = argparse.ArgumentParser(description="Ejecuta un pipeline de subagentes con trazabilidad")
    parser.add_argument("--topic", default="Ventajas de la orquestación de agentes",
                        help="Tema a investigar")
    args = parser.parse_args()

    pool = create_pool()
    try:
        run_pipeline(pool, args.topic)
    finally:
        pool.closeall()


if __name__ == "__main__":
    main()
