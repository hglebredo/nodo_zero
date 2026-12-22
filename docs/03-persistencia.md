# 03 · Persistencia

Fuentes de verdad del esquema y cómo las usa el código.

## Dos orígenes, un esquema

| Fuente | Quién la ejecuta | Uso |
|---|---|---|
| [`init.sql`](../init.sql) | Contenedor PostgreSQL (`/docker-entrypoint-initdb.d/`) | **Canónica**: esquema + índices + vista + funciones + datos semilla |
| `persistence.PersistenceLayer._migrate()` | El orquestador al arrancar (`connect()`) | Idempotente (`CREATE TABLE IF NOT EXISTS`): arranque sin Docker |

Ambos usan DDL equivalente; nunca entran en conflicto porque el migrator de
Python no altera nada existente.

> Nota: `init.sql` incluye `uuid-ossp` y `cleanup_old_tasks()` que el migrador
> Python no crea (solo tablas + `create_monthly_partition`).

## Tablas

### `tasks` — unidad de trabajo

| Columna | Tipo | Notas |
|---|---|---|
| `id` | UUID PK | `uuid_generate_v4()` |
| `correlation_id` | TEXT NOT NULL | Agrupa la petición original. El runtime async usa `task_id` 1:1 |
| `name` | TEXT NOT NULL | Nombre legible (lo que envía `POST /tasks`) |
| `status` | TEXT + **CHECK** | `pending, running, succeeded, failed, cancelled, retrying, timeout` |
| `input_payload` / `output_payload` | JSONB | Entrada / resultado |
| `error_message` | TEXT | Último error |
| `next_retry_at` | TIMESTAMPTZ | Cuándo reintentar (backoff) |
| `retry_count` / `max_retries` | INTEGER | Intentos usados / techo (default 8) |
| `started_at` / `finished_at` / `created_at` | TIMESTAMPTZ | |
| `duration_ms` | INTEGER **generado** | `EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000` — calculado en BD |

**Índices:**

- `idx_tasks_status (status)` — el worker consulta `status IN ('pending','retrying')` cada segundo.
- `idx_tasks_next_retry (next_retry_at) WHERE status='failed' AND next_retry_at IS NOT NULL` —
  **índice parcial**: las filas terminadas no lo ensucian.

### `audit_log` — registro inmutable particionado

- Misma forma que `trace_events` pero **`PARTITION BY RANGE (created_at)`**;
  la PK es `(id, created_at)` (requisito de particiones).
- `task_id → tasks(id) ON DELETE CASCADE`: borrar la tarea borra su auditoría.
- Índices: `(task_id, agent_name, created_at)` y `(agent_name)`.
- Particiones: `create_monthly_partition('audit_log', 3)` crea el mes actual + 3.
  Borrar datos viejos = `DROP PARTITION` en O(1).

### `trace_events` — timeline del dashboard

- PK `BIGSERIAL`, mismas columnas que `audit_log` **sin particionar**.
- Índice `(task_id, created_at)`: el dashboard reconstruye el timeline con
  `SELECT … WHERE task_id = $1 ORDER BY created_at`.
- Cada evento se escribe **en ambas tablas** (`save_audit` / `TraceWriter`):
  `audit_log` para auditoría a largo plazo, `trace_events` para lectura rápida.

### `heartbeats` — salud de workers

| Columna | Notas |
|---|---|
| `worker_id` PK | Ej. `worker-alpha` |
| `status` CHECK | `alive / dead / degraded` (el runtime no lo actualiza; deriva de `last_seen`) |
| `last_seen` | Lo escribe `PersistenceLayer.beat()` en cada latido |
| `pid` | `os.getpid()` del proceso que late |
| `active_tasks` | Tareas en vuelo del worker |
| `metadata` | JSONB libre (default `{"queue_size": 0}`) |

Índice en `last_seen` → el watchdog detecta caídos con:
`WHERE last_seen < NOW() - INTERVAL '1 second' * $timeout`.

### Vista `v_system_summary`

Una consulta para el dashboard: agrupa `tasks` por status con
`avg(duration_ms)`, cuenta eventos de auditoría por tarea y suma workers
vivos/caídos.

## Tipos de Python ↔ columnas

```text
TaskRecord.status  (TaskStatus enum)  ── .value ──►  tasks.status (str)
TaskRecord.payload (dict)             ── json.dumps ─► input_payload (JSONB)
TaskRecord.*_at    (datetime tz-utc)  ── directo ──►  TIMESTAMPTZ
load_task/_row_to_record              ◄─ json.loads ─ input_payload (str|dict)
EventType.value   (str enum)          ── directo ──►  event_type (CHECK)
```

`TaskRecord.to_dict()` serializa `status` a string y los datetimes a
`isoformat()` — es lo que sirve el endpoint aiohttp `GET /tasks/{id}`.

## Escrituras clave

| Método | SQL | Detalle |
|---|---|---|
| `save_task` | `INSERT … ON CONFLICT (id) DO UPDATE` | Upsert completo; envía 13 parámetros (incluye `correlation_id`) |
| `load_pending_tasks` | `WHERE status IN ('pending','retrying') ORDER BY created_at` | El polling del worker |
| `beat` | `INSERT … ON CONFLICT (worker_id) DO UPDATE` | Upsert por worker |
| `save_audit` | 2× `INSERT` (audit_log + trace_events) | Dispara `on_audit` si está fijado (errores del callback se tragan) |

---

Siguiente: [04 · Observabilidad](04-observabilidad.md) · Anterior: [02 · API](02-api.md)
