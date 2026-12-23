    CREATE TABLE IF NOT EXISTS worker_status (
    worker_id VARCHAR(100) PRIMARY KEY,
    worker_type VARCHAR(20) NOT NULL, -- 'producer' ou 'consumer'
    status VARCHAR(20) NOT NULL,      -- 'running', 'completed', 'error', 'stopped'
    departments TEXT,
    records_fetched BIGINT DEFAULT 0,
    messages_published BIGINT DEFAULT 0,
    messages_consumed BIGINT DEFAULT 0,
    records_stored_raw BIGINT DEFAULT 0,
    errors_count BIGINT DEFAULT 0,
    last_heartbeat TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS throughput_samples (
    id SERIAL PRIMARY KEY,
    sampled_at TIMESTAMP DEFAULT NOW(),
    worker_id VARCHAR(100) NOT NULL,
    worker_type VARCHAR(20) NOT NULL,
    records_delta BIGINT NOT NULL,
    duration_sec DOUBLE PRECISION NOT NULL,
    rate_per_sec DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id SERIAL PRIMARY KEY,
    layer VARCHAR(20) NOT NULL,       -- 'bronze', 'silver', 'gold'
    status VARCHAR(20) NOT NULL,
    records_processed BIGINT DEFAULT 0,
    started_at TIMESTAMP DEFAULT NOW(),
    finished_at TIMESTAMP,
    details TEXT
);