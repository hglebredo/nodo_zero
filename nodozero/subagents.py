"""subagents.py — Subagentes que ejecutan inferencia LLM con freeze detection."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from circuit_breaker import CircuitBreaker, CircuitBreakerOpen
from config import CONFIG
from models import EventType
from persistence import PersistenceLayer

log = logging.getLogger("subagents")


class AsyncLLM:
    """Interfaz mínima para un LLM asíncrono (simulable o real)."""

    async def infer(self, input_text: str, role: str) -> str:
        # ── SIMULACIÓN: reemplazar por llamada real al modelo ──
        await asyncio.sleep(0.5)
        return f"[{role}] Resultado para: {input_text[:80]}"


class SubAgentHeartbeat:
    """Heartbeat específico de un intento de subagente."""

    def __init__(self, name: str, threshold: float = 30.0):
        self.name = name
        self.threshold = threshold
        self._last_beat = time.perf_counter()

    def beat(self) -> None:
        self._last_beat = time.perf_counter()

    async def watch(self) -> bool:
        """Detecta freeze si no hay latido en el umbral.

        Retorna ``True`` en cuanto detecta el congelamiento: así puede ganar
        la carrera contra la inferencia en ``SubAgent.run_task`` (antes era
        un bucle infinito que nunca terminaba y la rama de freeze era
        inalcanzable).
        """
        while True:
            await asyncio.sleep(1.0)
            elapsed = time.perf_counter() - self._last_beat
            if elapsed > self.threshold:
                log.warning(f"  ⚠️ [{self.name}] Freeze detectado ({elapsed:.1f}s sin latido)")
                return True


class SubAgent:
    """
    Un agente que ejecuta trabajo, late (heartbeat),
    muere con gracia y pide reintentos si el LLM falla o se congela.
    """

    # ── Propiedades de control ────────────────────────────
    _max_attempts: int = 8
    _max_delay: float = 60.0

    def __init__(
        self,
        name: str,
        role: str,
        llm: AsyncLLM,
        db: PersistenceLayer,
        breaker: CircuitBreaker | None = None,
    ):
        self.name = name
        self.role = role
        self.llm = llm
        self.db = db
        self._shutdown_event = asyncio.Event()
        self._freeze_threshold = 30.0

        # Circuit breaker por agente. Se puede inyectar (tests / ajustes finos)
        # o se construye con los valores de CONFIG. Threshold 0 lo desactiva.
        if breaker is not None:
            self.breaker = breaker
            self._breaker_enabled = True
        else:
            self._breaker_enabled = CONFIG.circuit_breaker_failure_threshold > 0
            self.breaker = CircuitBreaker(
                name=name,
                failure_threshold=max(1, CONFIG.circuit_breaker_failure_threshold),
                recovery_timeout=CONFIG.circuit_breaker_recovery_timeout,
                half_open_max_calls=CONFIG.circuit_breaker_half_open_calls,
            )

    def set_freeze_threshold(self, seconds: float) -> None:
        """Ajusta el umbral de detección de freeze en runtime."""
        self._freeze_threshold = seconds

    async def run_task(self, task_id: str, objective: str) -> str:
        """
        Ejecuta una tarea con auto-healing completo:
          1. Registra el inicio en auditoría.
          2. Consulta el circuit breaker (rechaza agentes caídos al instante).
          3. Lanza inferencia + watcher de freeze en paralelo.
          4. Reintenta con backoff exponencial si falla o se congela.
          5. Devuelve el resultado o lanza RuntimeError tras agotar intentos.
        """
        await self._audit(task_id, EventType.START, {"objective": objective})

        # ── Circuit breaker: no gastar un intento si el agente está caído ──
        if self._breaker_enabled and not self.breaker.before_call():
            retry_after = self.breaker.retry_after()
            await self._audit(task_id, EventType.CIRCUIT_OPEN, {
                "state": self.breaker.state,
                "retry_after": round(retry_after, 2),
            })
            log.warning(
                f"  🚫 [{self.name}] Circuito abierto: llamada rechazada "
                f"(reintente en {retry_after:.1f}s)."
            )
            raise CircuitBreakerOpen(self.name, retry_after)

        try:
            attempt = 0

            while True:
                if self._shutdown_event.is_set():
                    log.info(f"  [{self.name}] Shutdown solicitado → abortando.")
                    raise asyncio.CancelledError(f"{self.name}: shutdown")

                attempt += 1
                hb = SubAgentHeartbeat(self.name, threshold=self._freeze_threshold)
                try:
                    # ── Inferencia con watchdog de freeze en paralelo ──
                    infer_task = asyncio.create_task(
                        self.llm.infer(objective, self.role),
                        name=f"{self.name}-infer-{attempt}",
                    )
                    watch_task = asyncio.create_task(hb.watch())

                    # Race: quien termine primero gana (inferencia o freeze)
                    done, pending = await asyncio.wait(
                        {infer_task, watch_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )

                    # Cancelar y recoger al perdedor de la carrera para no dejar
                    # tareas colgadas (ni inferencias zombi tras un freeze).
                    if pending:
                        for task in pending:
                            task.cancel()
                        await asyncio.gather(*pending, return_exceptions=True)

                    if infer_task in done:
                        result = infer_task.result()
                        if self._breaker_enabled:
                            self.breaker.record_success()
                        await self._audit(task_id, EventType.OK, {"attempt": attempt})
                        log.info(f"  ✅ [{self.name}] Tarea {task_id} completada (intento {attempt}).")
                        return result

                    # El watcher ganó → freeze detectado (watch() ya retornó).
                    if self._breaker_enabled:
                        self.breaker.record_failure("freeze_detected")
                    await self._audit(task_id, EventType.FREEZE, {"attempt": attempt})
                    log.warning(f"  🧊 [{self.name}] Freeze en intento {attempt}. Reintentando...")

                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self._breaker_enabled:
                        self.breaker.record_failure(str(exc))
                    await self._audit(
                        task_id, EventType.FAILED,
                        {"attempt": attempt, "error": str(exc)},
                    )
                    log.error(f"  ❌ [{self.name}] Error en intento {attempt}: {exc}")

                # ── ¿El circuito se abrió durante los reintentos? ──
                if self._breaker_enabled and self.breaker.state == "open":
                    retry_after = self.breaker.retry_after()
                    await self._audit(task_id, EventType.CIRCUIT_OPEN, {
                        "state": "open",
                        "attempt": attempt,
                        "retry_after": round(retry_after, 2),
                    })
                    raise CircuitBreakerOpen(self.name, retry_after)

                # ── Backoff exponencial antes del siguiente intento ──
                delay = min(2 ** (attempt - 1), self._max_delay)
                if attempt >= self._max_attempts:
                    await self._audit(task_id, EventType.GIVE_UP, {"attempts": attempt})
                    raise RuntimeError(f"{self.name}: agotados {attempt} intentos para {task_id}")

                log.info(
                    f"  ⏳ [{self.name}] Reintentando en {delay:.1f}s "
                    f"(intento {attempt + 1}/{self._max_attempts})"
                )
                await asyncio.sleep(delay)
        finally:
            # Si la llamada fue admitida en half-open y terminó sin éxito ni
            # fallo registrado (shutdown), liberar la prueba en vuelo.
            if self._breaker_enabled:
                self.breaker.release()

    def circuit_state(self) -> str:
        """Estado del circuito de este agente (para observabilidad)."""
        return self.breaker.state if self._breaker_enabled else "disabled"

    async def shutdown(self) -> None:
        """Señal de apagado graceful para el agente."""
        self._shutdown_event.set()
        log.info(f"  [{self.name}] Shutdown señalizado.")

    # ── Auditoría interna ─────────────────────────────────

    async def _audit(self, task_id: str, event: EventType, detail: dict[str, Any]) -> None:
        """Escribe un evento en la tabla audit_log vía PersistenceLayer."""
        try:
            await self.db.save_audit(task_id, self.name, event.value, detail)
        except Exception as exc:
            log.debug(f"  [{self.name}] Audit falló (no crítico): {exc}")


class AgentPool:
    """
    Gestiona un conjunto de SubAgentes y los distribuye en pipeline.
    Cada agente recibe la tarea anterior como input del siguiente.
    """

    def __init__(self, agents: list[SubAgent], db: PersistenceLayer):
        self.agents = {a.name: a for a in agents}
        self.db = db

    async def run_pipeline(self, task_id: str, objective: str) -> str:
        """Ejecuta todos los agentes en secuencia, encadenando resultados."""
        current_input = objective
        trace: list[str] = []

        for agent in self.agents.values():
            log.info(f"  🔄 Pipeline [{task_id}] → {agent.name}")
            result = await agent.run_task(task_id, current_input)
            trace.append(f"{agent.name}: {result[:60]}")
            current_input = result

        return " | ".join(trace)

    def breaker_states(self) -> list[dict]:
        """Estado de los circuit breakers del pool (para el dashboard)."""
        return [a.breaker.to_dict() for a in self.agents.values()]

    async def shutdown_all(self) -> None:
        """Apaga todos los agentes del pool."""
        await asyncio.gather(*(a.shutdown() for a in self.agents.values()))
        log.info("  Todos los agentes señalizados para shutdown.")
