"""Tests de circuit_breaker.py — patrón circuit breaker sin dependencias."""
from __future__ import annotations

import pytest

from circuit_breaker import (
    CircuitBreaker,
    CircuitBreakerOpen,
    CircuitState,
)


class FakeClock:
    """Reloj inyectable: avanza solo cuando el test lo pide."""

    def __init__(self, now: float = 0.0):
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


# ══════════════════════════════════════════════════════════
#  CircuitBreaker
# ══════════════════════════════════════════════════════════

def test_breaker_starts_closed_and_allows_calls():
    cb = CircuitBreaker("researcher", failure_threshold=2, clock=FakeClock())
    assert cb.state == CircuitState.CLOSED.value
    assert cb.failures == 0
    assert cb.before_call() is True
    assert cb.retry_after() == 0.0


def test_breaker_opens_after_consecutive_failures():
    clock = FakeClock()
    cb = CircuitBreaker("researcher", failure_threshold=2,
                        recovery_timeout=10.0, clock=clock)

    cb.before_call()
    cb.record_failure("timeout")
    assert cb.state == CircuitState.CLOSED.value
    assert cb.failures == 1

    cb.before_call()
    cb.record_failure("timeout")
    assert cb.state == CircuitState.OPEN.value
    assert cb.last_error == "timeout"
    assert cb.retry_after() == 10.0


def test_breaker_rejects_calls_while_open():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=1, recovery_timeout=10.0, clock=clock)
    cb.before_call()
    cb.record_failure("caído")

    assert cb.before_call() is False
    with pytest.raises(CircuitBreakerOpen) as exc:
        raise CircuitBreakerOpen("x", cb.retry_after())
    assert exc.value.retry_after == 10.0
    assert "circuito abierto" in str(exc.value)


def test_breaker_half_open_probe_success_closes_and_resets():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=2, recovery_timeout=10.0, clock=clock)
    cb.before_call()
    cb.record_failure("a")
    cb.before_call()
    cb.record_failure("b")
    assert cb.state == CircuitState.OPEN.value

    clock.advance(10.0)
    assert cb.before_call() is True
    assert cb.state == CircuitState.HALF_OPEN.value

    cb.record_success()
    assert cb.state == CircuitState.CLOSED.value
    assert cb.failures == 0
    assert cb.last_error is None
    assert cb.before_call() is True


def test_breaker_half_open_probe_failure_reopens():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=2, recovery_timeout=5.0, clock=clock)
    cb.before_call()
    cb.record_failure("a")
    cb.before_call()
    cb.record_failure("b")

    clock.advance(6.0)
    assert cb.before_call() is True
    cb.record_failure("sigue caido")

    assert cb.state == CircuitState.OPEN.value
    assert cb.failures == 2  # se conserva el historial de fallos
    assert cb.retry_after() == 5.0
    assert cb.before_call() is False


def test_breaker_half_open_limits_concurrent_probes():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=1, recovery_timeout=1.0,
                        half_open_max_calls=1, clock=clock)
    cb.before_call()
    cb.record_failure()

    clock.advance(2.0)
    assert cb.before_call() is True
    assert cb.before_call() is False  # prueba ya en vuelo
    cb.release()
    assert cb.before_call() is True   # slot liberado


def test_breaker_reset_manual_and_to_dict():
    clock = FakeClock()
    cb = CircuitBreaker("summarizer", failure_threshold=2,
                        recovery_timeout=10.0, clock=clock)
    cb.before_call()
    cb.record_failure("boom")
    cb.before_call()
    cb.record_failure("boom")

    snap = cb.to_dict()
    assert snap["agent_name"] == "summarizer"
    assert snap["state"] == "open"
    assert snap["failures"] == 2
    assert snap["failure_threshold"] == 2
    assert snap["retry_after_seconds"] == 10.0
    assert snap["last_error"] == "boom"

    cb.reset()
    assert cb.state == CircuitState.CLOSED.value


def test_breaker_thresholds_are_normalized():
    cb = CircuitBreaker("x", failure_threshold=0,
                        recovery_timeout=-5.0, half_open_max_calls=0)
    assert cb.failure_threshold == 1
    assert cb.recovery_timeout == 0.0
    assert cb.half_open_max_calls == 1
