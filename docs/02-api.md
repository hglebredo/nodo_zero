# 02 · API HTTP

Dos servidores conviven en el runtime (ambos opcionales):

- **FastAPI** — API REST + WebSocket (`endpoints.create_fastapi_app`), puerto `8180`.
- **aiohttp** — API REST mínima de compatibilidad (`endpoints.start_aiohttp`), puerto `8280`.

Si falta alguna librería, esa capa se omite con un warning y el resto sigue vivo.

## Autenticación

Si `API_KEY` está definida (variable de entorno), **todos** los endpoints
excepto `GET /health` exigen la clave:

```bash
curl -H "X-API-Key: $API_KEY" http://localhost:8180/tasks/task-123
```

- Cabecera configurable con `API_KEY_HEADER` (default `X-API-Key`).
- Sin clave o con clave inválida → `401 {"detail": "API key ausente o inválida"}`.
- `API_KEY` vacía desactiva la autenticación (desarrollo y tests).
- La comparación usa `secrets.compare_digest` (tiempo constante).
- WebSocket: la clave viaja como query param, `?api_key=...` (un navegador
  no puede fijar headers arbitrarios al abrir un WS); sin clave se cierra con
  código `1008`.
- aiohttp (`POST/GET /tasks`): misma cabecera; `/health` sigue público.

## FastAPI — REST

### `POST /tasks` — crear tarea

```bash
curl -X POST http://localhost:8180/tasks \
  -H "Content-Type: application/json" \
  -d '{"name": "Analizar sentiment", "payload": {"source": "api"}}'
```

**201 Created**

```json
{
  "task_id": "task-a1b2c3d4e5f6",
  "name": "Analizar sentiment",
  "status": "pending",
  "result": null,
  "error": null,
  "attempts": 0
}
```

| Error | Condición |
|---|---|
| `401` | Falta o es inválida la API key (cuando `API_KEY` está definida) |
| `422` | Falta `name` o body inválido (validación Pydantic) |

### `GET /tasks/{task_id}` — estado

```bash
curl http://localhost:8180/tasks/task-a1b2c3d4e5f6
```

**200** → mismo shape que la respuesta de creación, con `status` real
(`pending / running / succeeded / failed / cancelled / retrying`), `result`,
`error` y `attempts`.

| Error | Condición |
|---|---|
| `404` | `detail: "Tarea no encontrada"` |

### `GET /tasks/{task_id}/trace` — traza cronológica

```bash
curl http://localhost:8180/tasks/task-a1b2c3d4e5f6/trace
```

**200**

```json
{
  "task_id": "task-a1b2c3d4e5f6",
  "events": [
    {
      "id": 1,
      "task_id": "task-a1b2c3d4e5f6",
      "agent_name": "planner",
      "event_type": "started",
      "payload": {"objective": "…"},
      "duration_ms": null,
      "ts": "2025-06-01T12:00:00+00:00"
    }
  ]
}
```

| Error | Condición |
|---|---|
| `404` | `detail: "Sin trazas para esta tarea"` |

### `GET /health` — salud del sistema

```json
{
  "status": "ok",
  "dead_workers": [],
  "active_workers": 2,
  "stats": {
    "tasks_by_status": {"pending": 3, "succeeded": 7},
    "events_last_24h": {"started": 12, "succeeded": 9},
    "success_rate_24h_pct": 70.0,
    "generated_at": "2025-06-01T12:00:00+00:00"
  }
}
```

`status` pasa a `"degraded"` cuando `dead_workers` no está vacío.

### `GET /agents/performance` — rendimiento por agente

```json
[
  {
    "agent_name": "planner",
    "ok_count": 5,
    "fail_count": 1,
    "freeze_count": 0,
    "avg_duration_ms": 123.4
  }
]
```

`avg_duration_ms` puede ser `null` si el agente no tiene mediciones.

### `GET /agents/circuit-breakers` — salud de agentes

```json
[
  {
    "agent_name": "researcher",
    "state": "open",
    "failures": 5,
    "failure_threshold": 5,
    "retry_after_seconds": 18.4,
    "last_error": "timeout"
  }
]
```

`state` es `closed`, `open` o `half_open`. `retry_after_seconds` indica cuándo
se permitirá la próxima prueba. Devuelve `[]` si la app se creó sin `pool`.

### `GET /heartbeats` — estado de workers

```json
{
  "workers": [
    {"worker_id": "worker-alpha", "status": "alive", "last_seen": "…", "pid": 123,
     "active_tasks": 1, "age_seconds": 2.5}
  ],
  "dead_workers": [],
  "alive_workers": 1,
  "timeout_seconds": 30.0,
  "generated_at": "…"
}
```

### `GET /workers/dead` — solo caídos

```json
{"dead_workers": ["worker-gamma"], "timeout_seconds": 30.0}
```

### `GET /events/recent` — fallback REST del timeline

- Query param `limit` (default `50`), recortado al rango `[1, 500]`.
- `200` → `{"events": [...]}` ordenado del más reciente al más antiguo.

## FastAPI — WebSocket `/ws/trace`

Timeline en vivo sin polling. Al conectar se reciben, en orden:

1. `{"type": "snapshot", "data": {…stats…}}` — estado actual para pintar.
2. `{"type": "history", "events": [ordenadas antiguas→recientes]}` — backlog de 50.
3. Eventos en vivo, uno por mensaje:

```json
{
  "type": "trace_event",
  "task_id": "task-…",
  "agent_name": "executor",
  "event_type": "failed_attempt",
  "payload": {"attempt": 1, "error": "…"},
  "duration_ms": null,
  "ts": "2025-06-01T12:00:00+00:00"
}
```

```python
import asyncio, websockets, json

async def main():
    async with websockets.connect("ws://localhost:8180/ws/trace?api_key=secreto") as ws:
        print(await ws.recv())  # snapshot
        print(await ws.recv())  # history
        async for msg in ws:
            print("evento:", json.loads(msg))

asyncio.run(main())
```

> Si la app se construye sin `bus`, el handler crea un bus local de
> respaldo: el WS conecta y emite snapshot/history, pero no recibirá
> eventos externos.

## aiohttp — endpoints de compatibilidad

| Método | Ruta | Respuesta |
|---|---|---|
| `POST` | `/tasks` | `201 {"task_id", "status": "pending"}` — body `{"name", "payload"}` |
| `GET` | `/tasks/{task_id}` | `200` record completo (`to_dict()`) o `404 {"error": "not found"}` |
| `GET` | `/health` | `200 {"status": "ok", "stats": {...}}` |

```bash
curl -X POST http://localhost:8280/tasks \
  -H "Content-Type: application/json" -H "X-API-Key: $API_KEY" \
  -d '{"name": "hola"}'
```

Cuando `API_KEY` está definida, `POST/GET /tasks` responden
`401 {"error": "unauthorized"}` sin la cabecera; `/health` permanece público.

---

Anterior: [01 · Arquitectura](01-arquitectura.md) · Siguiente: [03 · Persistencia](03-persistencia.md)
