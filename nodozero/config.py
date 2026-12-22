# nodozero/config.py
"""config.py — Parámetros globales inmutables, sobreescribibles por entorno.

docker-compose.yml inyecta DB_DSN / FASTAPI_PORT / AIOHTTP_PORT (y el
Dockerfile también HEARTBEAT_INTERVAL / HEARTBEAT_TIMEOUT). Los valores por
defecto siguen siendo los de desarrollo local; cualquier variable presente
en ``os.environ`` gana. Un valor numérico inválido se ignora silenciosamente
para no tumbar el arranque por una mala configuración.
"""
from __future__ import annotations

import os
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TypeVar

T = TypeVar("T")


def _env(name: str, default: T, cast: Callable[[str], T]) -> T:
    """Lee una variable de entorno y la convierte, con fallback al default."""
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return cast(raw)
    except (TypeError, ValueError):
        return default


def _env_str(name: str, default: str) -> str:
    return _env(name, default, str)


def _env_float(name: str, default: float) -> float:
    return _env(name, default, float)


def _env_int(name: str, default: int) -> int:
    return _env(name, default, int)


@dataclass(frozen=True)
class Config:
    # ── PostgreSQL ──
    dsn: str = field(default_factory=lambda: _env_str(
        "DB_DSN", "postgresql://postgres:postgres@localhost:5432/async_db"
    ))

    # ── Heartbeat / Watchdog ──
    heartbeat_interval: float = field(
        default_factory=lambda: _env_float("HEARTBEAT_INTERVAL", 10.0)
    )
    heartbeat_timeout: float = field(
        default_factory=lambda: _env_float("HEARTBEAT_TIMEOUT", 30.0)
    )
    watchdog_check_interval: float = field(
        default_factory=lambda: _env_float("WATCHDOG_CHECK_INTERVAL", 5.0)
    )

    # ── Auto-healing (backoff exponencial) ──
    retry_base_delay: float = field(
        default_factory=lambda: _env_float("RETRY_BASE_DELAY", 1.0)
    )
    retry_max_delay: float = field(
        default_factory=lambda: _env_float("RETRY_MAX_DELAY", 60.0)
    )
    retry_max_attempts: int = field(
        default_factory=lambda: _env_int("RETRY_MAX_ATTEMPTS", 8)
    )

    # ── Servidores HTTP ──
    fastapi_port: int = field(default_factory=lambda: _env_int("FASTAPI_PORT", 8180))
    aiohttp_port: int = field(default_factory=lambda: _env_int("AIOHTTP_PORT", 8280))

    # ── Circuit breaker (agentes fallidos) ──
    # Threshold de fallos consecutivos para abrir el circuito. 0 lo desactiva.
    circuit_breaker_failure_threshold: int = field(
        default_factory=lambda: _env_int("CIRCUIT_BREAKER_FAILURE_THRESHOLD", 5)
    )
    # Segundos que el circuito permanece abierto antes de permitir una prueba.
    circuit_breaker_recovery_timeout: float = field(
        default_factory=lambda: _env_float("CIRCUIT_BREAKER_RECOVERY_TIMEOUT", 30.0)
    )
    # Llamadas de prueba concurrentes permitidas en estado half-open.
    circuit_breaker_half_open_calls: int = field(
        default_factory=lambda: _env_int("CIRCUIT_BREAKER_HALF_OPEN_CALLS", 1)
    )

    # ── Autenticación de la API ──
    # API_KEY vacía desactiva la autenticación (modo desarrollo/tests).
    api_key: str = field(default_factory=lambda: _env_str("API_KEY", ""))
    api_key_header: str = field(
        default_factory=lambda: _env_str("API_KEY_HEADER", "X-API-Key")
    )

    # ── Shutdown graceful ──
    shutdown_timeout: float = field(
        default_factory=lambda: _env_float("SHUTDOWN_TIMEOUT", 15.0)
    )


CONFIG = Config()
