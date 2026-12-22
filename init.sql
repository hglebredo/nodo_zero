-- ============================================================
-- 📡 NodoCero — init.sql (v2)
-- Orquestación de subagentes con trazabilidad paso a paso,
-- auditoría particionada por mes y observabilidad operativa.
-- Se ejecuta automáticamente al arrancar el contenedor de
-- PostgreSQL por primera vez (/docker-entrypoint-initdb.d/).
--
-- Este esquema es el CANÓNICO. La capa de persistencia en
-- Python (nodozero/persistence.py) lo crea idempóticamente
-- con `CREATE TABLE IF NOT EXISTS`, así que esta carpeta y
-- el migrator nunca entran en conflicto.
-- ============================================================

-- ------------------------------------------------------------
-- 0. EXTENSIONES
-- ------------------------------------------------------------
CREATE EXTENSION IF NOT EXISTS uuid-ossp;   -- uuid_generate_v4()

-- ------------------------------------------------------------
-- 1. TABLA: tasks — unidad de trabajo orquestada
-- ------------------------------------------------------------
CREATE TABLE tasks (
    id               UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    correlation_id   TEXT        NOT NULL,                 -- traza de la petición original
    name             TEXT        NOT NULL,                 -- identificador legible de la tarea
    status           TEXT        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled', 'retrying', 'timeout')),
    input_payload    JSONB,                                -- lo que recibió el orquestador
    output_payload   JSONB,                                -- resultado final
    error_message    TEXT,
    next_retry_at    TIMESTAMPTZ,                          -- cuándo reintentar (solo si status = 'failed')
    retry_count      INTEGER     NOT NULL DEFAULT 0,
    max_retries      INTEGER     NOT NULL DEFAULT 8,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Duración calculada en BD: columna generada, sin lógica en Python
    duration_ms      INTEGER GENERATED ALWAYS AS (
        EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000
    ) STORED
);

-- Índice por status: el orquestador busca tareas pendientes/reintentando constantemente
CREATE INDEX idx_tasks_status ON tasks (status);

-- Índice PARCIAL en next_retry_at: solo indexa filas con reintento pendiente.
-- Las tareas terminadas no penalizan el índice → reencolado rápido sin escanear todo.
CREATE INDEX idx_tasks_next_retry
    ON tasks (next_retry_at)
    WHERE status = 'failed' AND next_retry_at IS NOT NULL;


-- ------------------------------------------------------------
-- 2. TABLA: audit_log — particionada por mes (RANGE sobre created_at)
--    Cada evento de cada subagente queda registrado aquí.
-- ------------------------------------------------------------
CREATE TABLE audit_log (
    id              BIGSERIAL,
    task_id         UUID        NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    agent_name      TEXT        NOT NULL,                 -- 'researcher', 'executor'...
    event_type      TEXT        NOT NULL
                    CHECK (event_type IN ('started', 'output', 'succeeded', 'failed_attempt', 'gave_up', 'cancelled', 'retrying', 'freeze_detected', 'heartbeat_sent', 'error', 'skip')),
    payload         JSONB,                                -- input/output del paso
    duration_ms     INTEGER,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- La PK debe incluir la clave de partición (requisito de PostgreSQL)
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

-- Índice compuesto para trazado: reconstruir el flujo de una tarea
-- en una sola lectura de índice (index scan, no sequential scan).
CREATE INDEX idx_audit_task_agent_ts
    ON audit_log (task_id, agent_name, created_at);

-- Índice por agente: métricas de actividad por subagente
CREATE INDEX idx_audit_agent ON audit_log (agent_name);


-- ------------------------------------------------------------
-- 3. TABLA: trace_events — timeline paso a paso para el dashboard
--    Cada entrada es un "punto" en la secuencia de ejecución.
-- ------------------------------------------------------------
CREATE TABLE trace_events (
    id              BIGSERIAL   PRIMARY KEY,
    task_id         UUID        NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    agent_name      TEXT        NOT NULL,
    event_type      TEXT        NOT NULL
                    CHECK (event_type IN ('started', 'output', 'succeeded', 'failed_attempt', 'gave_up', 'cancelled', 'retrying', 'freeze_detected', 'heartbeat_sent', 'error', 'skip')),
    payload         JSONB,                                -- datos del paso (input/output)
    duration_ms     INTEGER,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Índice compuesto: el dashboard reconstruye el timeline con una consulta:
--   SELECT * FROM trace_events WHERE task_id = $1 ORDER BY created_at;
CREATE INDEX idx_trace_task_time ON trace_events (task_id, created_at);


-- ------------------------------------------------------------
-- 4. TABLA: heartbeats — estado vivo de los workers
--    Cada worker reporta periódicamente; si last_seen se queda
--    viejo, el dashboard lo marca como caído.
-- ------------------------------------------------------------
CREATE TABLE heartbeats (
    worker_id       TEXT        PRIMARY KEY,
    status          TEXT        NOT NULL DEFAULT 'alive'
                    CHECK (status IN ('alive', 'dead', 'degraded')),
    last_seen       TIMESTAMPTZ NOT NULL DEFAULT now(),
    pid             INTEGER,                              -- proceso del worker (debug)
    active_tasks    INTEGER     NOT NULL DEFAULT 0,
    metadata        JSONB                                -- métricas extra: cola, memoria...
);

-- Índice por last_seen: detectar workers caídos rápidamente
CREATE INDEX idx_heartbeats_last_seen ON heartbeats (last_seen);


-- ------------------------------------------------------------
-- 5. VISTA: v_system_summary — resumen operativo unificado
--    Una sola consulta para el dashboard: tasks + audit + workers.
-- ------------------------------------------------------------
CREATE OR REPLACE VIEW v_system_summary AS
SELECT
    t.status                                              AS task_status,
    COUNT(*)                                              AS total_tasks,
    ROUND(AVG(t.duration_ms), 0)                          AS avg_duration_ms,

    -- --- Eventos de auditoría ---
    (SELECT COUNT(*) FROM audit_log a WHERE a.task_id = t.id)  AS audit_events,

    -- --- Workers vivos ---
    (SELECT COUNT(*) FROM heartbeats h WHERE h.status = 'alive') AS alive_workers,
    (SELECT COUNT(*) FROM heartbeats h WHERE h.status != 'alive') AS dead_workers

FROM tasks t
GROUP BY t.status;


-- ------------------------------------------------------------
-- 6. FUNCIÓN: create_monthly_partition() — crea particiones automáticamente
--    Llama a esta función mensualmente (cron, pg_cron o manualmente).
--    Crea la partición del mes actual + N meses de anticipación.
-- ------------------------------------------------------------
CREATE OR REPLACE FUNCTION create_monthly_partition(
    parent_table  TEXT,
    months_ahead  INTEGER DEFAULT 3
) RETURNS VOID AS $$
DECLARE
    start_date  DATE;
    end_date    DATE;
    part_name   TEXT;
BEGIN
    FOR i IN 0..months_ahead LOOP
        start_date := date_trunc('month', now()) + (i || ' months')::INTERVAL;
        end_date   := start_date + INTERVAL '1 month';
        part_name  := parent_table || '_' || to_char(start_date, 'YYYY_MM');

        IF NOT EXISTS (
            SELECT 1 FROM pg_tables WHERE tablename = part_name
        ) THEN
            EXECUTE format(
                'CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
                part_name, parent_table, start_date, end_date
            );
            RAISE NOTICE 'Partición creada: %', part_name;
        END IF;
    END LOOP;
END $$ LANGUAGE plpgsql;

-- Crear las particiones iniciales (mes actual + 3 meses más)
SELECT create_monthly_partition('audit_log', 3);


-- ------------------------------------------------------------
-- 7. FUNCIÓN: cleanup_old_tasks() — limpieza programable
--    Borra tareas terminadas antiguas. Estrategia híbrida:
--      - Si la tarea tiene partición propia en audit_log → DROP PARTITION (O(1))
--      - Si no → DELETE normal con LIMIT por lotes
-- ------------------------------------------------------------
CREATE OR REPLACE FUNCTION cleanup_old_tasks(
    older_than  INTERVAL DEFAULT INTERVAL '30 days',
    batch_size  INTEGER  DEFAULT 1000
) RETURNS INTEGER AS $$
DECLARE
    deleted_count   INTEGER := 0;
    batch_deleted   INTEGER;
    v_task          RECORD;
    partition_name  TEXT;
BEGIN
    -- Fase 1: tareas terminadas hace más de "older_than"
    FOR v_task IN
        SELECT id, created_at
        FROM tasks
        WHERE status IN ('succeeded', 'failed', 'timeout')
          AND finished_at < now() - older_than
        ORDER BY finished_at
        LIMIT batch_size
    LOOP
        -- Intentar DROP de partición si existe una específica para esa fecha
        partition_name := 'audit_log_' || to_char(v_task.created_at, 'YYYY_MM');

        IF EXISTS (SELECT 1 FROM pg_tables WHERE tablename = partition_name) THEN
            EXECUTE format('DROP TABLE IF EXISTS %I', partition_name);
            deleted_count := deleted_count + 1;
        ELSE
            -- Fallback: DELETE de las filas huérfanas
            DELETE FROM audit_log WHERE task_id = v_task.id;
            DELETE FROM trace_events WHERE task_id = v_task.id;
            DELETE FROM tasks WHERE id = v_task.id;
            deleted_count := deleted_count + 1;
        END IF;
    END LOOP;

    RETURN deleted_count;
END $$ LANGUAGE plpgsql;


-- ------------------------------------------------------------
-- 8. DATOS SEMILLA — desarrollo inmediato sin lanzar el orquestador
-- ------------------------------------------------------------

-- 8.1 Tarea de ejemplo: éxito completo con trazabilidad
DO $$
DECLARE
    v_task_id UUID;
BEGIN
    INSERT INTO tasks (correlation_id, name, status, input_payload, output_payload, started_at, finished_at)
    VALUES (
        'corr-0001-demo',
        'resumen-orquestacion-agentes',
        'succeeded',
        '{"topic": "Ventajas de la orquestación de agentes"}'::jsonb,
        '{"summary": "Tres agentes coordinados reducen latencia y mejoran la trazabilidad."}'::jsonb,
        now() - INTERVAL '5 minutes',
        now() - INTERVAL '4 minutes 30 seconds'
    ) RETURNING id INTO v_task_id;

    -- Trace events: flujo paso a paso
    INSERT INTO trace_events (task_id, agent_name, event_type, payload, duration_ms, created_at) VALUES
        (v_task_id, 'researcher',  'started',  '{"topic": "Ventajas de la orquestación de agentes"}'::jsonb, NULL,   now() - INTERVAL '5 minutes'),
        (v_task_id, 'researcher',  'output',   '{"findings": ["reutilización", "observabilidad", "escalado"]}'::jsonb, 20000, now() - INTERVAL '4 minutes 50 seconds'),
        (v_task_id, 'executor',   'started',   '{"task": "resumen-orquestacion-agentes"}'::jsonb, NULL,   now() - INTERVAL '4 minutes 50 seconds'),
        (v_task_id, 'executor',   'output',    '{"ok": true}'::jsonb, 15000, now() - INTERVAL '4 minutes 35 seconds'),
        (v_task_id, 'reviewer',   'started',   '{"summary": "Tres agentes coordinados..."}'::jsonb, NULL,               now() - INTERVAL '4 minutes 35 seconds'),
        (v_task_id, 'reviewer',   'output',    '{"approved": true}'::jsonb, 5000,                                 now() - INTERVAL '4 minutes 30 seconds');

    -- Audit log: eventos correspondientes
    INSERT INTO audit_log (task_id, agent_name, event_type, payload, duration_ms, created_at) VALUES
        (v_task_id, 'researcher',  'started',  '{"topic": "Ventajas de la orquestación de agentes"}'::jsonb, NULL,   now() - INTERVAL '5 minutes'),
        (v_task_id, 'researcher',  'output',   '{"findings": ["reutilización", "observabilidad", "escalado"]}'::jsonb, 20000, now() - INTERVAL '4 minutes 50 seconds'),
        (v_task_id, 'executor',   'started',   '{"task": "resumen-orquestacion-agentes"}'::jsonb, NULL,   now() - INTERVAL '4 minutes 50 seconds'),
        (v_task_id, 'executor',   'output',    '{"ok": true}'::jsonb, 15000, now() - INTERVAL '4 minutes 35 seconds'),
        (v_task_id, 'reviewer',   'started',   '{"summary": "Tres agentes coordinados..."}'::jsonb, NULL,               now() - INTERVAL '4 minutes 35 seconds'),
        (v_task_id, 'reviewer',   'output',    '{"approved": true}'::jsonb, 5000,                                 now() - INTERVAL '4 minutes 30 seconds');
END $$;

-- 8.2 Tarea de ejemplo: fallo con reintento pendiente
DO $$
DECLARE
    v_task_id UUID;
BEGIN
    INSERT INTO tasks (correlation_id, name, status, input_payload, error_message, next_retry_at, retry_count, started_at)
    VALUES (
        'corr-0002-demo',
        'analisis-sentimiento-lote',
        'failed',
        '{"batch_id": "lote-42", "items": 150}'::jsonb,
        'Timeout del subagente researcher: no respondió en 30s',
        now() + INTERVAL '2 minutes',   -- se reintentará en 2 minutos
        1,                              -- primer reintento ya usado
        now() - INTERVAL '3 minutes'
    ) RETURNING id INTO v_task_id;

    INSERT INTO trace_events (task_id, agent_name, event_type, payload, duration_ms, created_at) VALUES
        (v_task_id, 'researcher', 'started', '{"batch_id": "lote-42"}'::jsonb, NULL,  now() - INTERVAL '3 minutes'),
        (v_task_id, 'researcher', 'failed_attempt', '{"reason": "timeout_30s"}'::jsonb, 30000, now() - INTERVAL '2 minutes 30 seconds');

    INSERT INTO audit_log (task_id, agent_name, event_type, payload, duration_ms, created_at) VALUES
        (v_task_id, 'researcher', 'started', '{"batch_id": "lote-42"}'::jsonb, NULL,  now() - INTERVAL '3 minutes'),
        (v_task_id, 'researcher', 'failed_attempt', '{"reason": "timeout_30s"}'::jsonb, 30000, now() - INTERVAL '2 minutes 30 seconds');
END $$;

-- 8.3 Heartbeats: workers vivos y uno caído (para probar el dashboard)
INSERT INTO heartbeats (worker_id, status, last_seen, pid, active_tasks, metadata) VALUES
    ('worker-alpha', 'alive', now(), 1, 0, '{"queue_size": 0, "memory_mb": 128}'),
    ('worker-beta',  'alive', now() - INTERVAL '5 seconds', 2, 2, '{"queue_size": 2, "memory_mb": 96}'),
    ('worker-gamma', 'dead',  now() - INTERVAL '4 minutes', 0, 0, '{"last_error": "connection_refused"}');
