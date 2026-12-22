"""Tests de config.py — parámetros globales inmutables."""
from __future__ import annotations

import dataclasses

import pytest

from config import CONFIG, Config


def test_config_defaults():
    """CONFIG expone los valores por defecto documentados."""
    assert CONFIG.dsn == "postgresql://postgres:postgres@localhost:5432/async_db"
    assert CONFIG.heartbeat_interval == 10.0
    assert CONFIG.heartbeat_timeout == 30.0
    assert CONFIG.watchdog_check_interval == 5.0
    assert CONFIG.retry_base_delay == 1.0
    assert CONFIG.retry_max_delay == 60.0
    assert CONFIG.retry_max_attempts == 8
    assert CONFIG.fastapi_port == 8180
    assert CONFIG.aiohttp_port == 8280
    assert CONFIG.shutdown_timeout == 15.0
    assert CONFIG.circuit_breaker_failure_threshold == 5
    assert CONFIG.circuit_breaker_recovery_timeout == 30.0
    assert CONFIG.circuit_breaker_half_open_calls == 1
    # Sin API_KEY la autenticación está desactivada (tests / desarrollo).
    assert CONFIG.api_key == ""
    assert CONFIG.api_key_header == "X-API-Key"


def test_config_is_frozen():
    """La dataclass es frozen: no se puede mutar en runtime."""
    with pytest.raises(dataclasses.FrozenInstanceError):
        CONFIG.fastapi_port = 9999  # type: ignore[misc]


def test_config_custom_instance_keeps_other_defaults():
    """Una instancia personalizada no altera los defaults ni el CONFIG global."""
    custom = Config(dsn="postgresql://db:5432/otra", heartbeat_interval=1.0)
    assert custom.dsn == "postgresql://db:5432/otra"
    assert custom.heartbeat_interval == 1.0
    assert custom.heartbeat_timeout == 30.0  # default intacto
    # El global no se ve afectado.
    assert CONFIG.heartbeat_interval == 10.0


def test_config_is_singleton_instance():
    """Existe una única instancia global CONFIG del tipo Config."""
    assert isinstance(CONFIG, Config)


def test_config_reads_environment(monkeypatch):
    """Las variables que inyecta docker-compose ganan sobre los defaults."""
    monkeypatch.setenv("DB_DSN", "postgresql://postgres:postgres@db:5432/async_db")
    monkeypatch.setenv("FASTAPI_PORT", "9000")
    monkeypatch.setenv("AIOHTTP_PORT", "9001")
    monkeypatch.setenv("HEARTBEAT_INTERVAL", "2.5")
    monkeypatch.setenv("HEARTBEAT_TIMEOUT", "12")
    monkeypatch.setenv("RETRY_MAX_ATTEMPTS", "3")

    cfg = Config()

    assert cfg.dsn == "postgresql://postgres:postgres@db:5432/async_db"
    assert cfg.fastapi_port == 9000
    assert cfg.aiohttp_port == 9001
    assert cfg.heartbeat_interval == 2.5
    assert cfg.heartbeat_timeout == 12.0
    assert cfg.retry_max_attempts == 3
    # Lo que no se inyecta conserva su default.
    assert cfg.watchdog_check_interval == 5.0
    assert cfg.shutdown_timeout == 15.0


def test_config_ignores_invalid_numeric_env(monkeypatch):
    """Un valor numérico inválido no tumba el arranque: cae al default."""
    monkeypatch.setenv("FASTAPI_PORT", "no-es-un-numero")
    monkeypatch.setenv("HEARTBEAT_TIMEOUT", "")

    cfg = Config()

    assert cfg.fastapi_port == 8180
    assert cfg.heartbeat_timeout == 30.0


def test_config_reads_api_key_and_circuit_breaker_env(monkeypatch):
    monkeypatch.setenv("API_KEY", "secreto")
    monkeypatch.setenv("API_KEY_HEADER", "Authorization")
    monkeypatch.setenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD", "3")
    monkeypatch.setenv("CIRCUIT_BREAKER_RECOVERY_TIMEOUT", "12.5")
    monkeypatch.setenv("CIRCUIT_BREAKER_HALF_OPEN_CALLS", "2")

    cfg = Config()

    assert cfg.api_key == "secreto"
    assert cfg.api_key_header == "Authorization"
    assert cfg.circuit_breaker_failure_threshold == 3
    assert cfg.circuit_breaker_recovery_timeout == 12.5
    assert cfg.circuit_breaker_half_open_calls == 2
