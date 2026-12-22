# 04 · Observabilidad

NodoZero registra *todo* lo que pasa y lo expone por tres vías: SQL
(consultas agregadas), REST (fallback) y WebSocket (timeline en vivo).

## Eventos: vocabulario común

`models.EventType` define los eventos que comparten ambas tablas:

| Evento | value | Cuándo |
|---|---|---|
| `START` | `started` | El agente empieza una tarea |
| `OK` | `succeeded` | Inferencia completada |
| `FAILED` | `failed_attempt` | Un intento falló (habrá retry) |
| `RETRY` | `retrying` | Reintento programado |
| `GIVE_UP` | `gave_up` | Se agotaron los intentos |
| `CANCELLED` | `cancelled` | Shutdown del worker |
| `FREEZE` | `freeze_detected` | Watchdog de freeze (ver nota) |
| `HEARTBEAT` | `heartbeat_sent` | Latido de worker |
| `CIRCUIT_OPEN` | `skip` | Circuito abierto: la llamada se rechaza sin invocar al LLM |

Ambos caminos de ejecución usan solo valores válidos para el CHECK de
`event_type` (`started`, `succeeded`, `failed_attempt`, `retrying`, ...).

## Ruta de un evento

```text
SubAgent._audit()  ─────────────┐
AuditTrail.log_event() ─────────┤
                                ▼
                  PersistenceLayer.save_audit()
                    ├── INSERT audit_log      (auditoría particionada)
                    ├── INSERT trace_events   (timeline rápido)
                    └── on_audit callback ──► EventBus.emit()  [si está fijado]
                                                  │
                                    ┌─────────────┴─────────────┐
                                    ▼                           ▼
                          WS /ws/trace (en vivo)      AuditTrail (si no hay hook)
```

**Regla anti-duplicados:** `AuditTrail.log_event` solo emite al bus si
`db.on_audit is None`. En `main.py` el hook está siempre fijado, así que la
fuente única de eventos en vivo es `on_audit`; en tests/uso directo sin hook,
emite `AuditTrail`.

### Payload del evento en vivo (WS)

```json
{
  "type": "trace_event",
  "task_id": "task-…",
  "agent_name": "executor",
  "event_type": "failed_attempt",
  "payload": {"attempt": 1, "error": "…"},
  "duration_ms": 1500,
  "ts": "2025-06-01T12:00:00+00:00"
}
```

## EventBus (`events_bus.py`)

Fan-out puro, sin dependencias:

- `subscribe()` → `asyncio.Queue(maxsize=1024)` por cliente.
- `emit(data)` → `put_nowait` a todos; si una cola está llena **descarta el
  evento más viejo** en lugar de bloquear al emisor (el timeline pierde
  gracia, nunca el productor).
- `stream()` → async-generator que se suscribe al entrar y se desuscribe en
  el `finally` (cierre de cliente incluido).

## Tres vías de consulta

### 1. SQL directo (dashboard nativo)

```sql
-- Resumen operativo de una consulta
SELECT * FROM v_system_summary;

-- Tasa de éxito últimas 24h
SELECT COUNT(*) FILTER (WHERE status = 'succeeded') * 100.0 / COUNT(*)
FROM tasks WHERE finished_at > NOW() - INTERVAL '24 hours';

-- Workers caídos (`status` lo sincroniza el watchdog con mark_dead_workers)
SELECT worker_id, status FROM heartbeats
WHERE status = 'dead' OR last_seen < NOW() - INTERVAL '30 seconds';
```

### 2. REST (la que usa el dashboard)

| Endpoint | Métrica |
|---|---|
| `GET /health` | `tasks_by_status`, `events_last_24h`, `success_rate_24h_pct`, dead/active workers |
| `GET /agents/performance` | ok/fail/freeze y `avg_duration_ms` por agente |
| `GET /agents/circuit-breakers` | estado/fallos/`retry_after` por agente |
| `GET /heartbeats` | latidos con `status` y `age_seconds` calculado |
| `GET /tasks/{id}/trace` | timeline de una tarea |
| `GET /events/recent?limit=50` | últimos eventos globales (límite 1–500) |

`AuditTrail.get_stats()` calcula la tasa de éxito como
`round(ok / total * 100, 2)` con salvaguardas para `total = 0` (→ `0.0`).

### 3. WebSocket `/ws/trace` (en vivo)

Ver [02 · API](02-api.md#websocket-wstrace) para el protocolo
(snapshot → history → stream).

## Métricas de rendimiento por agente

`get_agent_performance()` agrupa `audit_log` por `agent_name`:

```sql
SELECT agent_name,
       COUNT(*) FILTER (WHERE event_type = 'succeeded')      AS ok_count,
       COUNT(*) FILTER (WHERE event_type = 'failed_attempt') AS fail_count,
       COUNT(*) FILTER (WHERE event_type = 'freeze_detected') AS freeze_count,
       AVG(duration_ms) AS avg_duration_ms
FROM audit_log GROUP BY agent_name ORDER BY agent_name;
```

`avg_duration_ms` llega como `Decimal` desde asyncpg; `AuditTrail` lo
convierte a `float` (o lo deja en `null` sin mediciones).

---

Siguiente: [05 · Testing](05-testing.md) · Anterior: [03 · Persistencia](03-persistencia.md)
