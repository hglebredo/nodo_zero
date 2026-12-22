# 01 · Arquitectura

Visión general de cómo está construido NodoZero y por qué.

## Principios de diseño

| Principio | Aplicación en el código |
|---|---|
| **Hub & Spoke** | `TaskScheduler` es el único punto de entrada; los workers solo hablan con la BD. |
| **Contratos pequeños** | Cada módulo expone una clase con un puñado de métodos; la BD es la frontera. |
| **Degradación explícita** | Si falta `fastapi` o `aiohttp`, la app sigue funcionando (la factory devuelve `None` y el sistema continúa con lo disponible). |
| **Observabilidad como hook** | Un único callback `db.on_audit` alimenta el timeline en vivo; no hay acoplamiento entre auditoría y bus. |
| **Config inmutable** | `config.Config` es una dataclass `frozen`: no hay estado global mutable. |

## Módulos

```text
nodozero/
├── config.py        # Parámetros globales inmutables (Config frozen)
├── models.py        # Tipos compartidos: TaskStatus, EventType, TaskRecord…
├── events_bus.py    # EventBus: fan-out asíncrono para el timeline en vivo
├── persistence.py   # PersistenceLayer: pool asyncpg, migraciones, CRUD
├── heartbeat.py     # HeartbeatLoop (latido) + Watchdog (detección de caídos)
├── circuit_breaker.py # CircuitBreaker por agente (closed/open/half_open)
├── subagents.py     # AsyncLLM, SubAgent (retry+freeze+breaker), AgentPool
├── tasks.py         # TaskWorker (ejecución/backoff) + TaskScheduler (cola)
├── audit.py         # AuditTrail: escritura, métricas y consultas de trazas
├── endpoints.py     # API FastAPI (REST+WS) y servidor aiohttp alternativo
├── main.py          # Wiring completo + shutdown graceful + señales
└── run_agent.py     # Demo síncrona con psycopg2 y trazabilidad por transacción
```

### Dependencias entre módulos

```text
config ◄── models ◄── persistence ◄──┬── heartbeat
                                     ├── circuit_breaker ◄── subagents ◄── tasks ◄── audit
                                     └── endpoints ◄── main

(config también es leído directamente por subagents, tasks, heartbeat y endpoints)
```

`models` y `config` no importan nada del dominio (hojas del grafo). `persistence`
es la única frontera con PostgreSQL vía `asyncpg`; `run_agent` usa `psycopg2`
por separado (camino síncrono demostrativo).

## Ciclo de vida de una tarea

```text
 cliente POST /tasks
        │
        ▼
 TaskScheduler.submit() ──► tasks (status=pending)
        │
        │   polling cada ~1s
        ▼
 TaskWorker._main_loop()  (máx. 5 tareas en vuelo por worker)
        │
        ▼
 TaskWorker._execute()
   1. status=running, attempts+=1  ──► save_task
   2. agent.run_task()  (SubAgent)
        │
        ├─► SubAgent: audita "started"
        │     ├─ circuit breaker abierto ──► audita "skip" → CircuitBreakerOpen
        │     ├─ asyncio.wait(inferencia, freeze-watcher)
        │     ├─ éxito ──► record_success + "succeeded" → devuelve resultado
        │     └─ fallo ──► record_failure + "failed_attempt"
        │           ├─ circuito abierto ──► "skip" → CircuitBreakerOpen
        │           ├─ intentos restantes ──► backoff exponencial → reintenta
        │           └─ agotados ──► audita "gave_up" → RuntimeError
        │
   3. resultado:
        ├─ OK       → status=succeeded, finished_at
        ├─ Cancel   → status=cancelled, error=cancelled_by_worker_shutdown
        ├─ Fallo c/ intentos → status=retrying, next_retry_at = now + min(1·2ⁿ⁻¹, 60)
        └─ Fallo s/ intentos → status=failed, finished_at
   4. finally: save_task (siempre se persiste el estado final)
```

## Backoff exponencial

Fórmula compartida por `TaskWorker` (tareas) y `SubAgent` (intentos de LLM):

```text
delay = min(base_delay · 2^(intento-1), max_delay)
      = min(1.0 · 2^(n-1), 60.0)          # CONFIG
```

| Intento | 1 | 2 | 3 | 4 | 5 | 6 | 7 | ≥8 |
|---|---|---|---|---|---|---|---|---|
| Segundos | 1 | 2 | 4 | 8 | 16 | 32 | 60* | 60 |

\* El techo `retry_max_delay = 60s` corta la progresión.

## Circuit breaker por agente

El backoff evita saturar al agente; el *circuit breaker* evita seguir
llamándolo cuando está caído:

```text
CLOSED ── failure_threshold fallos ──► OPEN ── recovery_timeout ──► HALF_OPEN
  ▲                                                               │
  └────────────────── éxito de la prueba ──────────────────────────┘
                       (otro fallo → OPEN)
```

- `CIRCUIT_BREAKER_FAILURE_THRESHOLD = 5` fallos consecutivos abren el circuito
  (`0` lo desactiva). El contador se reinicia con cada éxito.
- En `OPEN` la llamada se rechaza **sin gastar inferencia**, se audita `skip`
  y se lanza `CircuitBreakerOpen(name, retry_after)`.
- En `HALF_OPEN` se permiten `CIRCUIT_BREAKER_HALF_OPEN_CALLS = 1` prueba:
  si tiene éxito se cierra, si falla vuelve a abrir.
- `GET /agents/circuit-breakers` publica estado, fallos y segundos restantes.

## Heartbeat y auto-healing

```text
 HeartbeatLoop (por worker)          Watchdog (uno por sistema)
   cada 10s:                           cada 5s:
   beat(worker_id, activas) ──►        mark_dead_workers(30) →
   heartbeats.last_seen = NOW()        UPDATE status='dead' si last_seen < NOW()-30s
   heartbeats.status = 'alive'         │
                                       ├─ get_dead_workers(30)
                                       └─ si hay caídos → on_dead(ids)
                                            └─ main._on_dead_workers():
                                               RUNNING → PENDING (re-encola)
```

- `beat()` mantiene `status='alive'` en el INSERT y en el UPSERT; el watchdog
  marca `status='dead'` antes de detectar caídos, así la vista
  `v_system_summary` refleja el estado real (no solo `last_seen`).
- `heartbeat_interval = 10s` → `heartbeat_timeout = 30s` (3 latidos perdidos = caído).
- El watchdog no mata procesos: **re-encola** las tareas huérfanas para que
  cualquier worker vivo las retome.

## Shutdown graceful

`main.main()` instala handlers de `SIGINT`/`SIGTERM` que solo setean un
`asyncio.Event`. El apagado en orden es:

1. `scheduler.stop_all()` — cancela tareas en vuelo (→ `cancelled`).
2. `pool.shutdown_all()` — señala a cada `SubAgent` (siguiente `run_task` aborta).
3. `hb.stop()` + `watchdog.stop()` — esperan a su tarea interna.
4. `aiohttp_runner.cleanup()` si existe.
5. `db.close()` — cierra el pool.

## Dos caminos de ejecución

| | Runtime asíncrono (`main.py`) | Demo síncrona (`run_agent.py`) |
|---|---|---|
| Driver | `asyncpg` (pool) | `psycopg2` (SimpleConnectionPool) |
| Trazas | `PersistenceLayer.save_audit` | `TraceWriter` (transacción por paso) |
| Estados | `pending/running/succeeded/…` | escribe `'succeeded'/'failed'` (conforme al CHECK) |
| Credenciales | entorno (`DB_DSN`) | entorno (`DB_HOST`/`DB_PORT`/`DB_NAME`/`DB_USER`/`DB_PASSWORD`) |
| Uso | orquestador real | demo del patrón de trazabilidad |

---

Siguiente: [02 · API](02-api.md) · Índice: [README](../README.md)
