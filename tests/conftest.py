"""conftest.py — Stubs de drivers ausentes + fixtures compartidas.

Los drivers reales (asyncpg, psycopg2) pueden no estar instalados en el
entorno de test. Este módulo se importa ANTES que cualquier módulo de
prueba, e instala stubs mínimos en sys.modules para que `import
persistence` / `import run_agent` funcione igualmente.
"""
from __future__ import annotations

import sys
import types

import pytest

# ══════════════════════════════════════════════════════════
#  Stubs de drivers (solo si el driver real no está instalado)
# ══════════════════════════════════════════════════════════

def _install_asyncpg_stub() -> None:
    try:
        import asyncpg  # noqa: F401  (¿real instalado?)
        return
    except ModuleNotFoundError:
        pass

    stub = types.ModuleType("asyncpg")

    class Pool:  # sólo para anotaciones (no se evalúan: from __future__ import annotations)
        ...

    async def create_pool(dsn, **kwargs):
        raise RuntimeError(
            "Stub asyncpg: los tests no usan una base de datos real. "
            "Inyecta un FakePool en PersistenceLayer._pool."
        )

    stub.Pool = Pool
    stub.create_pool = create_pool
    sys.modules["asyncpg"] = stub


def _install_psycopg2_stub() -> None:
    try:
        import psycopg2  # noqa: F401  (¿real instalado?)
        return
    except ModuleNotFoundError:
        pass

    pkg = types.ModuleType("psycopg2")
    pkg.__path__ = []  # marca de paquete

    extras = types.ModuleType("psycopg2.extras")

    class RealDictCursor:
        ...

    def Json(obj):
        # Devuelve el objeto tal cual: los tests solo inspeccionan params.
        return obj

    extras.RealDictCursor = RealDictCursor
    extras.Json = Json

    pool_mod = types.ModuleType("psycopg2.pool")

    class SimpleConnectionPool:
        def __init__(self, minconn=0, maxconn=0, **dsn):
            self.minconn = minconn
            self.maxconn = maxconn
            self.dsn = dsn

        def getconn(self):
            raise RuntimeError("Stub psycopg2: usa FakePGPool en los tests.")

        def putconn(self, conn):
            ...

        def closeall(self):
            ...

    pool_mod.SimpleConnectionPool = SimpleConnectionPool

    pkg.extras = extras
    pkg.pool = pool_mod
    sys.modules["psycopg2"] = pkg
    sys.modules["psycopg2.extras"] = extras
    sys.modules["psycopg2.pool"] = pool_mod


_install_asyncpg_stub()
_install_psycopg2_stub()


# ══════════════════════════════════════════════════════════
#  Fixtures compartidas
# ══════════════════════════════════════════════════════════

@pytest.fixture
def fake_pool():
    """FakePool recién creado (una FakeConn vacía)."""
    from fakes import FakePool
    return FakePool()


@pytest.fixture
def fake_db():
    """FakeDB en memoria para tests de capas superiores."""
    from fakes import FakeDB
    return FakeDB()
