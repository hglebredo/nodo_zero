# 06 · Hallazgos conocidos

Registro honesto de bugs detectados durante la creación de la suite de tests
(diciembre 2025) y corregidos posteriormente. Ver
[05 · Testing](05-testing.md) para el detalle de la suite.

## Ya corregidos

### ✅ `save_task` enviaba 12 parámetros para 13 placeholders

**Archivo:** `nodozero/persistence.py`
**Síntoma:** con `asyncpg` real, *cada* `save_task` lanzaba
`the number of parameters ($13) does not match number of columns` — es decir,
el sistema no podía persistir ninguna tarea (el INSERT de `correlation_id`
tenía placeholder pero el parámetro no se pasaba).

**Corrección:** se envía `correlation_id = task_id` (relación 1:1 en el
runtime async; `init.sql` la define `NOT NULL` sin default). Cubierto por
`test_persistence.py::test_save_task_sends_all_columns` (aserción de 13
parámetros alineados con las columnas).

### ✅ FastAPI no resolvía los modelos ni el WebSocket (422 + WS cerrado)

**Archivo:** `nodozero/endpoints.py`
**Síntoma:**

- `POST /tasks` devolvía **siempre 422** con
  `{"type":"missing","loc":["query","req"]}` — el body se interpretaba como
  query param.
- `WS /ws/trace` se desconectaba **inmediatamente** al conectar.

**Causa raíz:** el módulo usa `from __future__ import annotations`, así que
toda anotación es un *string* que FastAPI resuelve contra los **globals del
módulo**. Las clases `SubmitRequest`, `TaskResponse` y el import de
`WebSocket` vivían *dentro* de `create_fastapi_app()`, invisibles para el
resolutor → FastAPI degradaba el parámetro a query y el handler de WS
fallaba al tipar `websocket: WebSocket`.

**Corrección:** modelos Pydantic e import de `fastapi` movidos a nivel de
módulo (con guardia de degradación si fastapi falta). Cubierto por
`test_endpoints.py` (201 real, WS snapshot+history).

### ✅ `run_agent.py` escribía estados y eventos que violan los CHECK

**Archivo:** `nodozero/run_agent.py`
**Síntoma:** `run_pipeline` marcaba `'running' → 'success' → 'error'`, pero el
CHECK de `init.sql` (y del migrador) solo permite
`pending, running, succeeded, failed, cancelled, retrying, timeout`. Además,
`TraceWriter` emitía `start`/`retry`, que tampoco están en el CHECK de
`audit_log` / `trace_events` (`started`, `retrying`, ...).

**Corrección:** estados → `'succeeded'` / `'failed'` y eventos → `started` /
`retrying`. La suite usa un pool fake (sin constraints), así que ahora
verifica también la conformidad con el esquema, no solo el flujo.

### ✅ `config.py` ignoraba las variables de entorno

**Archivo:** `nodozero/config.py`
**Síntoma:** `docker-compose.yml` inyecta `DB_DSN`, `FASTAPI_PORT` y
`AIOHTTP_PORT` al contenedor (y el Dockerfile `HEARTBEAT_*`), pero `Config`
era una dataclass con defaults fijos: el DSN apuntaba siempre a `localhost`
y nunca al host `db` del compose.

**Corrección:** cada campo usa `field(default_factory=...)` leyendo
`os.environ`; un valor numérico inválido cae al default. Los defaults siguen
siendo los de desarrollo local. Cubierto por `test_config.py`.

### ✅ `requirements.txt` no incluía el driver síncrono

**Archivo:** `requirements.txt`
`run_agent.py` hace `import psycopg2` pero el paquete no estaba declarado →
`ModuleNotFoundError`. Añadido `psycopg2-binary>=2.9.9`.

### ✅ `make dev` apuntaba a una corrutina, no a una app ASGI

**Archivo:** `Makefile`
`uvicorn nodozero.main:main` rechazaba el target: `main` es una corrutina y
no hay una app `app` a nivel de módulo.

**Corrección:** `dev` invoca `python -m nodozero.main`, el entrypoint
síncrono que hace el wiring y levanta sus propios servidores (FastAPI +
aiohttp). Se pierde `--reload`, pero el arranque es el mismo que en producción.

### ✅ `init.sql`: variable mal escrita en `cleanup_old_tasks()`

**Archivo:** `init.sql`
En la rama de DROP PARTITION se usaba `part_name`, variable no declarada
(declarada como `partition_name`) → `undefined variable` en plpgsql.

**Corrección:** `EXECUTE format('DROP TABLE IF EXISTS %I', partition_name)`.

### ✅ La rama de 'freeze' en `SubAgent.run_task` era inalcanzable

**Archivo:** `nodozero/subagents.py`
`SubAgentHeartbeat.watch()` era un bucle infinito que nunca retornaba, así
que `asyncio.wait(..., FIRST_COMPLETED)` solo podía completarse por la
inferencia. Un freeze real dejaba la tarea colgada hasta el shutdown.

**Corrección:** `watch()` retorna `True` al detectar el freeze; `run_task`
cancela y recoge la tarea perdedora de la carrera, audita
`freeze_detected` y reintenta con backoff. Cubierto por
`test_subagents.py::test_run_task_retries_after_freeze`.

### ✅ `main()` creaba la app FastAPI pero nunca la servía

**Archivo:** `nodozero/main.py`
Se creaba `fastapi_app` y se importaba `run_servers`, pero nunca se llamaba:
solo escuchaba aiohttp (y `ruff` señalaba `F841`).

**Corrección:** `run_servers(fastapi_app, aiohttp_runner)` se lanza como
`asyncio.Task` y se cancela (con `await` y `CancelledError` suprimido) durante
el shutdown graceful, antes de limpiar el runner de aiohttp.

### ✅ La columna `heartbeats.status` la mantiene el runtime

**Archivos:** `nodozero/persistence.py`, `nodozero/heartbeat.py`
**Síntoma:** `beat()` solo actualizaba `last_seen/pid/active_tasks/metadata`.
El CHECK permite `alive/dead/degraded` y la vista `v_system_summary` consume
`status`, pero nadie lo escribía en el camino async → workers caídos seguían
contabilizados como vivos.

**Corrección:** `beat()` escribe `status='alive'` en el INSERT y en el UPSERT;
`PersistenceLayer.mark_dead_workers(timeout)` ejecuta
`UPDATE heartbeats SET status='dead' WHERE last_seen < NOW() - interval*$1
RETURNING worker_id`; el watchdog lo invoca antes de `get_dead_workers()`.
`get_heartbeats()` expone el campo. Cubierto por `test_persistence.py` y
`test_heartbeat.py`.

### ✅ Credencial fija en el código

**Archivo:** `nodozero/run_agent.py`
**Síntoma:** `DB_CONFIG["password"] = "cambiar_en_produccion"` — placeholder
conocido embebido en el código.

**Corrección:** `DB_CONFIG` se construye desde `DB_HOST`, `DB_PORT`, `DB_NAME`,
`DB_USER` y `DB_PASSWORD` (password por defecto `''`, sin secreto en el
código; un puerto inválido cae al default). `.env.example` y
`docker-compose.yml` documentan e inyectan las variables. Cubierto por
`test_run_agent.py`.

## Deudas abiertas

Ninguna pendiente. El roadmap del README quedó completo con este cierre.

---

Anterior: [05 · Testing](05-testing.md) · Índice: [README](../README.md)
