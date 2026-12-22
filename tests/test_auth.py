"""Tests de autenticación en la API (API key + WebSocket + aiohttp)."""
from __future__ import annotations

import dataclasses
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import endpoints
from audit import AuditTrail
from config import CONFIG
from endpoints import _aiohttp_authorized, create_fastapi_app
from events_bus import create_event_bus
from fakes import FakeDB
from tasks import TaskScheduler

KEY = "clave-super-secreta"
HEADER = CONFIG.api_key_header


def _build_app(monkeypatch=None, db=None):
    db = db or FakeDB()
    if monkeypatch is not None:
        monkeypatch.setattr(
            endpoints, "CONFIG", dataclasses.replace(CONFIG, api_key=KEY)
        )
    app = create_fastapi_app(
        TaskScheduler(db), AuditTrail(db), db, bus=create_event_bus()
    )
    assert app is not None
    return app, db


@pytest.fixture
def secured_app(monkeypatch):
    app, _ = _build_app(monkeypatch)
    return app


@pytest.fixture
def secured_client(secured_app):
    with TestClient(secured_app) as c:
        yield c


# ── Configuración por defecto ──────────────────────────

def test_auth_disabled_by_default():
    """API_KEY vacía → modo desarrollo, sin fricción."""
    app, db = _build_app()
    assert app.state.auth_enabled is False

    with TestClient(app) as client:
        resp = client.post("/tasks", json={"name": "sin-key"})
    assert resp.status_code == 201
    assert len(db.saved) == 1


def test_secured_app_marks_auth_enabled(secured_app):
    assert secured_app.state.auth_enabled is True


# ── REST ───────────────────────────────────────────────

def test_protected_endpoint_requires_key(secured_client, secured_app):
    resp = secured_client.post("/tasks", json={"name": "sin-key"})
    assert resp.status_code == 401
    assert resp.json()["detail"] == "API key ausente o inválida"
    assert resp.headers["www-authenticate"] == "ApiKey"


def test_invalid_key_is_rejected(secured_client):
    resp = secured_client.post(
        "/tasks", json={"name": "x"}, headers={HEADER: "incorrecta"}
    )
    assert resp.status_code == 401


def test_valid_key_allows_request(secured_client):
    resp = secured_client.post(
        "/tasks", json={"name": "con-key"}, headers={HEADER: KEY}
    )
    assert resp.status_code == 201
    assert resp.json()["status"] == "pending"


def test_health_endpoint_is_public(secured_client):
    resp = secured_client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.parametrize("path", [
    "/agents/performance",
    "/heartbeats",
    "/workers/dead",
    "/events/recent",
    "/agents/circuit-breakers",
])
def test_every_other_endpoint_requires_key(secured_client, path):
    assert secured_client.get(path).status_code == 401
    assert secured_client.get(path, headers={HEADER: KEY}).status_code == 200


# ── WebSocket ──────────────────────────────────────────

def test_websocket_accepts_valid_api_key(secured_client):
    with secured_client.websocket_connect(f"/ws/trace?api_key={KEY}") as ws:
        # Basta con que acepte la conexión y envíe el snapshot inicial:
        # demuestra que la clave de la query fue validada.
        assert '"snapshot"' in ws.receive_text()


def test_websocket_rejects_missing_api_key(secured_client):
    with pytest.raises(WebSocketDisconnect), secured_client.websocket_connect("/ws/trace") as ws:
        ws.receive_text()


# ── aiohttp (helper sin el paquete instalado) ──────────

def test_aiohttp_helper_honours_api_key(monkeypatch):
    monkeypatch.setattr(
        endpoints, "CONFIG", dataclasses.replace(CONFIG, api_key=KEY)
    )
    assert _aiohttp_authorized(SimpleNamespace(headers={HEADER: KEY})) is True
    assert _aiohttp_authorized(SimpleNamespace(headers={HEADER: "mala"})) is False
    assert _aiohttp_authorized(SimpleNamespace(headers={})) is False

    monkeypatch.setattr(
        endpoints, "CONFIG", dataclasses.replace(CONFIG, api_key="")
    )
    assert _aiohttp_authorized(SimpleNamespace(headers={})) is True
