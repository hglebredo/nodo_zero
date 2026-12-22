# ════════════════════════════════════════════════════════
#  Makefile — Atajos para desarrollo y despliegue
# ════════════════════════════════════════════════════════

.PHONY: help build up down logs test lint format clean shell \
        db-migrate db-reset dev prod multi-arch gpu

# ── Variables ───────────────────────────────────────────
IMAGE_NAME     := async-agent-system
IMAGE_TAG      := latest
COMPOSE_FILE   := docker-compose.yml
PYTHON         := python3
SRC_DIR        := nodozero
TEST_DIR       := tests

.DEFAULT_GOAL := help

# ── Ayuda ───────────────────────────────────────────────
help: ## Muestra esta ayuda
    @grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
        awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ════════════════════════════════════════════════════════
#  Docker — Construcción y ejecución
# ════════════════════════════════════════════════════════

build: ## Construye la imagen Docker
    docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .

up: ## Levanta todos los servicios (db + app)
    docker compose -f $(COMPOSE_FILE) up -d
    @echo "✅ App en http://localhost:8000 | aiohttp en http://localhost:8080"

down: ## Detiene y elimina contenedores
    docker compose -f $(COMPOSE_FILE) down

logs: ## Muestra logs de la app en tiempo real
    docker compose -f $(COMPOSE_FILE) logs -f app

shell: ## Abre un shell interactivo dentro del contenedor
    docker compose -f $(COMPOSE_FILE) exec app bash

# ════════════════════════════════════════════════════════
#  Multi-arch & GPU (ajustes al Dockerfile)
# ════════════════════════════════════════════════════════

multi-arch: ## Construye para linux/amd64 + linux/arm64
    docker buildx create --use --name multiarch 2>/dev/null || true
    docker buildx build \
        --platform linux/amd64,linux/arm64 \
        -t $(IMAGE_NAME):$(IMAGE_TAG) \
        --push .

gpu: ## Construye con soporte CUDA para LLM local
    docker build \
        -f Dockerfile.gpu \
        -t $(IMAGE_NAME):gpu-$(IMAGE_TAG) .
    @echo "✅ Imagen GPU lista. Ejecutar con: docker run --gpus all ..."

# ════════════════════════════════════════════════════════
#  Base de datos
# ════════════════════════════════════════════════════════

db-migrate: ## Aplica migraciones manualmente
    docker compose -f $(COMPOSE_FILE) exec app python -c "\
        import asyncio; from nodozero.persistence import PersistenceLayer; \
        db = PersistenceLayer(); asyncio.run(db.connect()); \
        print('Migraciones aplicadas.')"

db-reset: ## Elimina el volumen de PostgreSQL y reinicia
    docker compose -f $(COMPOSE_FILE) down db
    docker volume rm $$(docker compose -f $(COMPOSE_FILE) ps -q db | xargs docker inspect --format '{{range .Mounts}}{{.Name}}{{end}}' 2>/dev/null || echo pgdata) 2>/dev/null || true
    docker compose -f $(COMPOSE_FILE) up -d db

# ════════════════════════════════════════════════════════
#  Desarrollo local (sin Docker)
# ════════════════════════════════════════════════════════

dev: ## Arranca el orquestador localmente (main.main() levanta FastAPI + aiohttp)
    PYTHONPATH=$(SRC_DIR) $(PYTHON) -m nodozero.main

test: ## Ejecuta todos los tests
    $(PYTHON) -m pytest $(TEST_DIR)/ -v --tb=short

lint: ## Linter con ruff
    ruff check $(SRC_DIR)/ $(TEST_DIR)/

format: ## Formatea código con ruff
    ruff format $(SRC_DIR)/ $(TEST_DIR)/

# ════════════════════════════════════════════════════════
#  Limpieza
# ════════════════════════════════════════════════════════

clean: ## Elimina artefactos de build y caché
    find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
    find . -type f -name "*.pyc" -delete 2>/dev/null || true
    rm -rf .pytest_cache .ruff_cache .mypy_cache htmlcov coverage.xml dist build *.egg-info
    @echo " Limpieza completa."

clean-all: clean ## Limpia también imágenes y contenedores Docker
    docker compose -f $(COMPOSE_FILE) down --rmi local --volumes --remove-orphans 2>/dev/null || true