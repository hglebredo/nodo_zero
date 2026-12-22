# ════════════════════════════════════════════════════════
#  Stage 1: builder — instala dependencias compiladas
# ════════════════════════════════════════════════════════
FROM python:3.12-slim AS builder

WORKDIR /build

# Dependencias del sistema necesarias para compilar asyncpg y uvloop
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt


# ════════════════════════════════════════════════════════
#  Stage 2: runtime — imagen final mínima
# ════════════════════════════════════════════════════════
FROM python:3.12-slim AS runtime

# Metadata OCI
LABEL org.opencontainers.image.title="async-agent-system" \
      org.opencontainers.image.description="Sistema de agentes asíncronos con auto-healing" \
      org.opencontainers.image.version="1.0.0"

WORKDIR /app

# Solo las librerías del sistema necesarias en runtime (libpq para asyncpg)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copiar dependencias instaladas desde el builder
COPY --from=builder /install /usr/local

# Copiar código fuente
COPY nodozero/ ./nodozero/

# Variables de entorno configurables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app/nodozero \
    # ── Configuración por defecto (sobrescribir con -e en docker run) ──
    DB_DSN="postgresql://postgres:postgres@db:5432/async_db" \
    FASTAPI_PORT=8000 \
    AIOHTTP_PORT=8080 \
    HEARTBEAT_INTERVAL=10 \
    HEARTBEAT_TIMEOUT=30

# Healthcheck contra el endpoint /health de FastAPI
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -f http://localhost:${FASTAPI_PORT}/health || exit 1

# Puerto expuesto (FastAPI)
EXPOSE 8000 8080

# Usuario no-root por seguridad
RUN groupadd -r appuser && useradd -r -g appuser appuser
USER appuser

# Entry point
CMD ["python", "-m", "nodozero.main"]