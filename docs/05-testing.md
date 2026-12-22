# 05 · Testing

Suite unitaria completa del paquete `nodozero/`: sin PostgreSQL, sin red y
sin sleeps largos. 173 tests, ~12 segundos.

## Cómo ejecutar

```bash
# desde la raíz del repositorio
python -m pytest                # todo (pytest.ini ya apunta a tests/)
python -m pytest -v             # verboso
python -m pytest tests/test_tasks.py -k backoff   # un archivo / filtro
python -m pytest --tb=short     # solo fallos, traceback corto
make test                       # alias del Makefile (python3 -m pytest)
```

Requisitos: `pytest`, `pytest-asyncio` (ambos en `requirements.txt`).

## Configuración — `pytest.ini`

```ini
[pytest]
testpaths = tests
pythonpath = nodozero          # los imports del paquete son de nivel superior
asyncio_mode = auto           # todo test async corre sin decorator
asyncio_default_fixture_loop_scope = function
```

`pythonpath = nodozero` es imprescindible: el paquete no tiene
`__init__.py` y sus módulos se importan como `from config import CONFIG`.

## Estrategia de dobles: por qué no hay BD real

Las fronteras de E/S se sustituyen por fakes puros (`tests/fakes.py`):

| Frontera real | Doble | Dónde |
|---|---|---|
| `asyncpg.Pool` | `FakePool` + `FakeConn` (registra `execute`, sirve `fetch/fetchrow`) | tests de `persistence`, `audit` |
| `PersistenceLayer` completo | `FakeDB` (listas en memoria, mismo contrato async) | tests de `tasks`, `heartbeat`, `subagents`, `endpoints`, `main` |
| LLM (`AsyncLLM.infer`) | `FakeLLM` (guion de resultados/errores, sin dormir) | tests de `subagents` |
| Agente (`SubAgent.run_task`) | `ScriptedAgent` (resultados/errores en orden, bloqueo opcional) | tests de `tasks` |
| `psycopg2` / `SimpleConnectionPool` | `FakePGPool` + `FakePGConn` + `FakePGCursor` | tests de `run_agent` |
| FastAPI HTTP/WS | `fastapi.testclient.TestClient` (en memoria, sin puerto) | tests de `endpoints` y `auth` |
| Reloj del circuit breaker | `FakeClock` (inyectable, avanza manualmente) | tests de `circuit_breaker` |

**Drivers ausentes:** `asyncpg` y `psycopg2` pueden no estar instalados en el
entorno de test. `tests/conftest.py` detecta la ausencia e instala **stubs en
`sys.modules`** antes de que cualquier test importe el paquete, para que
`import persistence` / `import run_agent` funcione igualmente. Si el driver
real está instalado, se usa el real (los tests no lo tocan: inyectan fakes).

**Tiempo:** los `time.sleep` de los agentes síncronos de `run_agent` se
eliminan con un fixture `autouse` (`monkeypatch.setattr(run_agent.time, "sleep", …)`).
Los tests con backoff real esperan ~1s a propósito (validan el delay).

## Cobertura por archivo

| Archivo de test | Módulo | Cubre |
|---|---|---|
| `test_config.py` | `config.py` | Defaults, `frozen`, instancias custom |
| `test_models.py` | `models.py` | Enums, `TaskRecord.to_dict()`, defaults no compartidos |
| `test_events_bus.py` | `events_bus.py` | Fan-out, unsubscribe silencioso, colisión de cola (drop-oldest), `stream()` y su limpieza |
| `test_persistence.py` | `persistence.py` | connect+ `_migrate` (DDL), `save_task` (13 params), `load_task` (JSON→dict), pending, `beat` (status alive), `mark_dead_workers`, `get_heartbeats` con status, `save_audit` (doble insert + callback) |
| `test_heartbeat.py` | `heartbeat.py` | Latido con contador inyectado, stop limpio, watchdog con/sin callback, timeout de CONFIG, sincronización de `status` vía `mark_dead_workers` |
| `test_circuit_breaker.py` | `circuit_breaker.py` | CLOSED→OPEN→HALF_OPEN, rechazo con `retry_after`, límite de pruebas, `reset`, `to_dict`, reloj inyectable |
| `test_tasks.py` | `tasks.py` | `_execute`: éxito, retry+backoff (1s→2s→4s, cap 60), agotado→failed, cancelación; loop: spawn, dedupe, cola vacía; `TaskScheduler.submit/register/start_all/stop_all` |
| `test_subagents.py` | `subagents.py` | `AsyncLLM` (formato, truncado 80), freeze watcher (log), `run_task`: éxito/retry/give-up/shutdown, auditoría no crítica, breaker rechaza/audita `skip`, breaker desactivable, `AgentPool` pipeline + `breaker_states` |
| `test_audit.py` | `audit.py` | `log_event` (persiste + emite / no duplica con hook), trazas ordenadas, stats (rate 70%, ceros, `Decimal→float`), `_row_to_event` |
| `test_endpoints.py` | `endpoints.py` | REST completo (201/404/422, clamps de limit, health ok/degraded), WS snapshot+history y fallback sin bus, degradación sin fastapi/aiohttp, `run_servers` vacío |
| `test_auth.py` | `endpoints.py` | API key desactivada/activada, 401 en REST, `/health` público, WS con/sin `api_key`, helper de aiohttp |
| `test_run_agent.py` | `run_agent.py` | `create_pool`+`DB_CONFIG` desde entorno (sin password hardcodeado), `TraceWriter` (doble tabla, commit/rollback/error automático), agentes, `run_pipeline` (success y error), CLI `main()` |
| `test_main.py` | `main.py` | `_on_dead_workers` (re-encola RUNNING→PENDING, noop, multi-worker), exports |

### Qué NO se cubre (y por qué)

- **`main()` completo**: exige PostgreSQL, puertos y señales OS
  (`loop.add_signal_handler` no soportado igual en Windows). El wiring
  unitario sí está cubierto; el arranque es manual/integración.
- **Handlers aiohttp**: `aiohttp` no está instalado en el entorno; solo se
  prueba la rama de degradación (`start_aiohttp → None`) y el helper puro de
  autorización `_aiohttp_authorized` (en `test_auth.py`).
- **`main()` con circuitos abiertos**: el estado se expone por endpoint y se
  testea a nivel de `CircuitBreaker`/`SubAgent`, no con un pipeline real.

## Convenciones

- Un archivo de test por módulo de `nodozero/`.
- Tests async con `asyncio_mode = auto` (sin `@pytest.mark.asyncio`).
- Fakes en `tests/fakes.py`; fixtures ligeras en `conftest.py`
  (`fake_pool`, `fake_db`).
- Los tests afirman **comportamiento observable** (estados, SQL ejecutado,
  eventos emitidos), no implementación interna, salvo que el contrato lo
  exija (p. ej. número de parámetros del upsert).

---

Anterior: [04 · Observabilidad](04-observabilidad.md) · Siguiente: [06 · Hallazgos](06-hallazgos.md)
