
# NODOZERO

## Orquestador de subagentes con persistencia en PostgreSQL, observabilidad nativa y métricas en tiempo real


<div align="center">

[![Python](https://img.shields.io/badge/Python-3.11%2B-blue?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B-31648C?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![FastAPI](https://img.shields.io/badge/FastAPI-API-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![CI](https://img.shields.io/badge/CI-pytest%20%2B%20ruff-32A852?style=for-the-badge&logo=githubactions&logoColor=white)](../../actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](LICENSE)

</div>


## Sobre el proyecto

**NodoZero** es el punto de control central de un sistema distribuido. Su propósito es orquestar a un enjambre de subagentes especializados, gestionar su ciclo de vida, persistir su estado en PostgreSQL y exponer una capa de observabilidad completa para auditar qué hace cada agente y con qué rendimiento.

Nació como proyecto para estudiar patrones de **arquitectura de sistemas**, **orquestación de agentes** y **diseño de bases de datos relacionales** aplicados a IA.

### ✨ Características principales

- **Orquestación:** Enrutamiento y coordinación de subagentes desde un único punto de entrada.
- **Persistencia robusta:** Estado, trazas y resultados almacenados en PostgreSQL (no en memoria).
- **Resiliencia:** Reintentos con backoff exponencial y *circuit breakers* por agente.
- **API segura:** Autenticación por API key (REST y WebSocket) activable con `API_KEY`.
- **Observabilidad:** Dashboard con métricas de ejecución, tiempos de respuesta y estadísticas agregadas directamente desde la BD.
- **Infraestructura como código:** Despliegue reproducible con Docker y Docker Compose.

---

## Arquitectura

El sistema sigue un patrón de *Hub & Spoke* (Rueda): el orquestador central coordina a los agentes, y cada interacción queda registrada en la base de datos.

```text
                         ┌─────────────────────┐
                         │      Cliente        │
                         │  (API / Dashboard)  │
                         └──────────┬──────────┘
                                    │
                         ┌──────────▼──────────┐
                         │      NodoZero       │
                         │    (Orquestador)    │
                         └──────────┬──────────┘
                                    │
                   ┌────────────────┼────────────────┐
                   │                │                │
          ┌────────▼───────┐ ┌──────▼───────┐ ┌──────▼───────┐
          │    Worker A    │ │    Worker B  │ │    Worker C  │
          │  (heartbeat)   │ │  (heartbeat) │ │  (heartbeat) │
          └────────┬───────┘ └──────┬───────┘ └──────┬───────┘
                   │                │                │
                   └────────────────┼────────────────┘
                                    │
                         ┌──────────▼──────────┐
                         │     PostgreSQL      │
                         │                     │
                         │  ┌───────────────┐  │
                         │  │    tasks      │  │  ← Estado + reintentos
                         │  │  (status,     │  │    (índice parcial en
                         │  │   next_retry) │  │     next_retry_at)
                         │  └───────┬───────┘  │
                         │          │          │
                         │  ┌───────▼───────┐  │
                         │  │  trace_events │  │  ← Timeline paso a paso
                         │  │  (idx: task_id│  │    (índice compuesto
                         │  │   + created)  │  │     para el dashboard)
                         │  └───────┬───────┘  │
                         │          │          │
                         │  ┌───────▼───────┐  │
                         │  │  audit_log    │  │  ← Auditoría particionada
                         │  │  PARTITION BY │  │    por mes (RANGE)
                         │  │  RANGE(       │  │
                         │  │   created_at) │  │
                         │  │  ┌───────────┐│  │
                         │  │  │2025_01    ││  │  ← DROP PARTITION = O(1)
                         │  │  │2025_02    ││  │
                         │  │  │2025_03    ││  │
                         │  │  └───────────┘│  │
                         │  └───────┬───────┘  │
                         │          │          │
                         │  ┌───────▼───────┐  │
                         │  │  heartbeats   │  │  ← Salud de workers
                         │  │  (last_seen)  │  │    (idx para detectar caídos)
                         │  └───────────────┘  │
                         │                     │
                         │  ┌────────────────┐ │
                         │  │v_system_summary│ │  ← Vista unificada:
                         │  │  (tasks +      │ │    una sola consulta para
                         │  │   audit +      │ │    el dashboard
                         │  │   workers)     │ │
                         │  └────────────────┘ │
                         └─────────────────────┘
```   

## Dashboard de Observabilidad
Las estadísticas se calculan en tiempo real consultando directamente PostgreSQL, sin capas intermedias.

<!-- TODO: reemplazar por una captura real del dashboard -->
*Métricas disponibles:* tasa de éxito por subagente, latencia media, volumen de tareas orquestadas y trazas de ejecución.

## Puesta en marcha
Requisitos previos
Docker y Docker Compose
make (opcional, para usar los atajos)
Instalación rápida

```bash  
# 1. Clona el repositorio
git clone https://github.com/hglebredo/nodozero.git
cd nodozero

# 2. Copia y configura las variables de entorno
cp .env.example .env
# Edita .env con tus credenciales (DB_*, API_KEY, etc.)

# 3. Levanta la infraestructura completa
make up
# o equivalente: docker compose up --build -d
```  

## Componentes principales

| Componente | Responsabilidad |
|---|---|
| `AsyncLLM` | Interfaz mock para inferencia asíncrona (reemplazable por cliente real) |
| `SubAgentHeartbeat` | Sistema de heartbeat para detección de subagentes 'colgados' si supera umbral |
| `SubAgent` | Ejecuta tarea con retry, backoff exponencial, circuit breaker, audit trail y shutdown graceful |
| `CircuitBreaker` | Abre el circuito de un agente tras N fallos; prueba de recuperación en half-open |
| `AgentPool` | Orquesta pipeline secuencial de agentes encadenando inputs/outputs |
| `TaskScheduler` | Único punto de entrada de tareas: las persiste en `pending` |
| `TaskWorker` | Consume la cola, ejecuta agentes y aplica backoff/reintentos |
| `HeartbeatLoop` / `Watchdog` | Latido por worker + detección y re-encolado de huérfanos |
| `AuditTrail` / `EventBus` | Auditoría, métricas y timeline en vivo (WebSocket) |

## Comandos útiles (Makefile)

| Comando | Qué hace |
|---|---|
| `make help` | Lista todos los objetivos |
| `make up` / `make down` | Levanta / para el stack con Docker Compose |
| `make logs` | Logs en vivo de los contenedores |
| `make shell` | Shell dentro del contenedor de la app |
| `make db-migrate` | Aplica el esquema de `init.sql` |
| `make db-reset` | Reinicia la base de datos (¡borra datos!) |
| `make test` | Ejecuta la suite de tests (`pytest tests/ -v`) |
| `make lint` / `make format` | Ruff: revisión / formato de `nodozero/` y `tests/` |
| `make build` / `make multi-arch` | Construye la imagen Docker (simple / multi-arquitectura) |
| `make gpu` | Construye la imagen variante GPU |

## Testing

La suite unitaria es completamente autocontenida: no necesita PostgreSQL,
ni red, ni los drivers `asyncpg`/`psycopg2` instalados (hay stubs en
`tests/conftest.py` y la frontera de BD se simula con fakes).

```bash
python -m pytest            # 173 tests, ~12 segundos
python -m pytest -v         # detalle por test
python -m pytest tests/test_tasks.py -k backoff
make test
```

Cubre todos los módulos: `config`, `models`, `events_bus`, `persistence`,
`heartbeat`, `circuit_breaker`, `tasks`, `subagents`, `audit`, `endpoints`
(REST + WebSocket + autenticación), `run_agent` y `main`.
Detalle en [docs/05-testing.md](docs/05-testing.md).

## Documentación

| Documento | Contenido |
|---|---|
| [docs/01-arquitectura.md](docs/01-arquitectura.md) | Módulos, ciclo de vida de una tarea, backoff, watchdog, shutdown |
| [docs/02-api.md](docs/02-api.md) | Endpoints REST + WebSocket con ejemplos `curl` |
| [docs/03-persistencia.md](docs/03-persistencia.md) | Esquema (`init.sql`), índices, particionado, vista resumen |
| [docs/04-observabilidad.md](docs/04-observabilidad.md) | Auditoría, métricas y timeline en vivo |
| [docs/05-testing.md](docs/05-testing.md) | Cómo ejecutar la suite y qué cubre cada archivo |
| [docs/06-hallazgos.md](docs/06-hallazgos.md) | Bugs corregidos y deudas conocidas |

## Stack tecnológico

| Capa | Tecnología | Por qué |
| :--- | :--- | :--- |
| **Lenguaje** | Python 3.11+ | Tipado estático y ecosistema de IA |
| **Base de datos** | PostgreSQL | Integridad relacional, JSONB para trazas, ventanas analíticas para métricas |
| **Contenedores** | Docker + Compose | Entorno reproducible y despliegue en un comando |
| **API** | FastAPI | Documentación automática (OpenAPI) y async nativo |


## Estructura del proyecto

```text
agent_orchestrator/
├── docker-compose.yml      # Orquestación de contenedores (db + app)
├── Dockerfile              # Imagen del orquestador
├── Dockerfile.gpu          # Variante GPU
├── Makefile                # Atajos de desarrollo
├── init.sql                # Esquema canónico + datos semilla de PostgreSQL
├── requirements.txt        # Dependencias de Python
├── pytest.ini              # Configuración de la suite de tests
├── .env.example            # Plantilla de variables de entorno
├── nodozero/               # Paquete de la aplicación (imports de nivel superior)
│   ├── config.py           # Parámetros globales inmutables
│   ├── models.py           # TaskRecord, enums de estado y eventos
│   ├── events_bus.py       # Fan-out de eventos para el timeline en vivo
│   ├── persistence.py      # Pool asyncpg, migraciones y CRUD
│   ├── heartbeat.py        # HeartbeatLoop + Watchdog
│   ├── circuit_breaker.py  # Interruptor por agente (closed/open/half_open)
│   ├── subagents.py        # AsyncLLM, SubAgent, AgentPool
│   ├── tasks.py            # TaskWorker (backoff) + TaskScheduler
│   ├── audit.py            # Auditoría, métricas y consultas de trazas
│   ├── endpoints.py        # API FastAPI (REST+WS) + servidor aiohttp
│   ├── main.py             # Wiring, señales y shutdown graceful
│   └── run_agent.py        # Demo síncrona con trazabilidad psycopg2
├── tests/                  # Suite unitaria (sin BD real)
└── docs/                   # Documentación del proyecto
```

## Roadmap

- [x] Orquestación básica de subagentes
- [x] Persistencia en PostgreSQL con init.sql
- [x] Dashboard de estadísticas desde BD
- [x] Suite de tests unitarios (173 tests)
- [x] Autenticación en la API (API key en REST/WebSocket/Aiohttp)
- [x] Reintentos y circuit breakers para agentes fallidos
- [x] Corrección de los hallazgos abiertos en [docs/06-hallazgos.md](docs/06-hallazgos.md)

📫 **Contacto**
H.G.Lebredo — LinkedIn · GitHub · hg.lebredo@protonmail.com

💡 Este proyecto forma parte de mi portfolio. Si encuentras algún fallo o tienes feedback, no dudes... ¡abre ese ISSUE!

