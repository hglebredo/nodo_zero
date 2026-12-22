"""circuit_breaker.py — Interruptor automático para agentes que fallan.

Patrón *circuit breaker* clásico con tres estados:

    CLOSED ── N fallos ──► OPEN ── recovery_timeout ──► HALF_OPEN
      ▲                                                    │
      └────────────── éxito de la prueba ──────────────────┘
                                  │
                    otro fallo ───┴──► OPEN

Evita seguir invocando un agente que está caído: tras ``failure_threshold``
fallos consecutivos el circuito se abre y las llamadas se rechazan de inmediato
sin gastar un intento LLM. Pasado ``recovery_timeout`` se permite una llamada
de prueba (half-open); si tiene éxito el circuito se cierra y se reinicia el
contador, si falla vuelve a abrirse.

Sin dependencias externas: solo ``time`` y ``enum``.
"""
from __future__ import annotations

import enum
import time
from collections.abc import Callable


class CircuitState(str, enum.Enum):
    """Estados posibles de un circuito."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerOpen(RuntimeError):
    """Se lanza cuando se intenta usar un agente con el circuito abierto."""

    def __init__(self, name: str, retry_after: float):
        self.name = name
        self.retry_after = retry_after
        super().__init__(
            f"{name}: circuito abierto, reintentar en {retry_after:.1f}s"
        )


class CircuitBreaker:
    """Interruptor por agente; no es thread-safe (se usa en un event loop)."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] | None = None,
    ):
        self.name = name
        self.failure_threshold = max(1, int(failure_threshold))
        self.recovery_timeout = max(0.0, float(recovery_timeout))
        self.half_open_max_calls = max(1, int(half_open_max_calls))
        self._clock = clock or time.monotonic

        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0
        self._last_error: str | None = None

    # ── Consulta ─────────────────────────────────────────

    @property
    def state(self) -> str:
        """Estado actual (``closed`` / ``open`` / ``half_open``)."""
        return self._state.value

    @property
    def failures(self) -> int:
        """Fallos consecutivos acumulados en el estado actual."""
        return self._failures

    @property
    def last_error(self) -> str | None:
        """Motivo del último fallo registrado (para diagnóstico)."""
        return self._last_error

    def retry_after(self) -> float:
        """Segundos restantes para volver a intentar (0 si no está abierto)."""
        if self._state is not CircuitState.OPEN or self._opened_at is None:
            return 0.0
        return max(0.0, self.recovery_timeout - (self._clock() - self._opened_at))

    def to_dict(self) -> dict:
        """Snapshot para el dashboard / endpoint de observabilidad."""
        return {
            "agent_name": self.name,
            "state": self.state,
            "failures": self._failures,
            "failure_threshold": self.failure_threshold,
            "retry_after_seconds": round(self.retry_after(), 2),
            "last_error": self._last_error,
        }

    # ── Ciclo de vida ────────────────────────────────────

    def before_call(self) -> bool:
        """Decide si se permite una llamada. Efectúa la transición OPEN→HALF_OPEN.

        Returns:
            ``True`` si la llamada puede proceder; ``False`` si el circuito
            está abierto (o ya hay suficientes pruebas en half-open).
        """
        if self._state is CircuitState.OPEN:
            if self._opened_at is None or self.retry_after() > 0:
                return False
            # Tiempo de recuperación cumplido → permitir una prueba.
            self._state = CircuitState.HALF_OPEN
            self._half_open_in_flight = 0

        if self._state is CircuitState.HALF_OPEN:
            if self._half_open_in_flight >= self.half_open_max_calls:
                return False
            self._half_open_in_flight += 1

        return True

    def record_success(self) -> None:
        """Éxito: cierra el circuito y reinicia el contador de fallos."""
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at = None
        self._half_open_in_flight = 0
        self._last_error = None

    def record_failure(self, error: str | None = None) -> None:
        """Fallo: incrementa el contador y abre el circuito si corresponde."""
        self._last_error = error
        if self._state is CircuitState.HALF_OPEN:
            # La prueba de recuperación falló → volver a abrir de inmediato.
            self._trip()
            return

        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._trip()

    def release(self) -> None:
        """Libera una prueba en vuelo al terminar la llamada sin éxito/fallo."""
        if self._half_open_in_flight > 0:
            self._half_open_in_flight -= 1

    def reset(self) -> None:
        """Recuperación manual: vuelve al estado CLOSED."""
        self.record_success()

    # ── Internos ─────────────────────────────────────────

    def _trip(self) -> None:
        self._state = CircuitState.OPEN
        self._opened_at = self._clock()
        self._half_open_in_flight = 0
