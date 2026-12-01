-- Self-Healing Data Plane — PostgreSQL schema
-- Run: psql -U postgres -d self_healing_db -f db/init.sql

CREATE TABLE IF NOT EXISTS raw_transactions (
    id           SERIAL PRIMARY KEY,
    batch_id     VARCHAR(32)  NOT NULL,
    run_id       VARCHAR(32),
    customer_id  VARCHAR(20),
    amount       DECIMAL(10,2),
    category     VARCHAR(50),
    store_id     VARCHAR(10),
    ts           TIMESTAMPTZ  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS clean_transactions (
    id           SERIAL PRIMARY KEY,
    batch_id     VARCHAR(32)  NOT NULL,
    run_id       VARCHAR(32),
    customer_id  VARCHAR(20),
    amount       DECIMAL(10,2),
    category     VARCHAR(50),
    store_id     VARCHAR(10),
    processed_at TIMESTAMPTZ  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS quarantine_transactions (
    id               SERIAL PRIMARY KEY,
    batch_id         VARCHAR(32)  NOT NULL,
    run_id           VARCHAR(32),
    customer_id      VARCHAR(20),
    amount           DECIMAL(10,2),
    category         VARCHAR(50),
    store_id         VARCHAR(10),
    quarantine_reason TEXT,
    quarantined_at   TIMESTAMPTZ  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS healing_log (
    id                 SERIAL PRIMARY KEY,
    run_id             VARCHAR(32),
    pipeline_name      VARCHAR(100),
    failure_type       VARCHAR(50),
    recommended_action VARCHAR(50),
    action_taken       VARCHAR(50),
    final_status       VARCHAR(50),
    severity           INT,
    confidence         FLOAT,
    llm_used           BOOLEAN,
    details            JSONB,
    elapsed_ms         INT,
    tokens_used        INT,
    created_at         TIMESTAMPTZ  DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS approval_queue (
    id             SERIAL PRIMARY KEY,
    run_id         VARCHAR(32)  UNIQUE,
    pipeline_name  VARCHAR(100),
    task_name      VARCHAR(100),
    failure_type   VARCHAR(50),
    error_message  TEXT,
    reasoning      TEXT,
    severity       INT,
    confidence     FLOAT,
    status         VARCHAR(20)  DEFAULT 'pending',
    resolution     VARCHAR(20),
    resolved_at    TIMESTAMPTZ,
    created_at     TIMESTAMPTZ  DEFAULT NOW(),
    proposal       JSONB
);

CREATE INDEX IF NOT EXISTS idx_healing_log_run_id     ON healing_log(run_id);
CREATE INDEX IF NOT EXISTS idx_healing_log_created    ON healing_log(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_approval_queue_status  ON approval_queue(status);
CREATE INDEX IF NOT EXISTS idx_clean_run              ON clean_transactions(run_id);
CREATE INDEX IF NOT EXISTS idx_quarantine_run         ON quarantine_transactions(run_id);
