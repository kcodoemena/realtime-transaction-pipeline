-- ---------------------------------------------------------------------------
-- Real-Time Transaction Pipeline: Warehouse Schema
-- Target: PostgreSQL 16
-- ---------------------------------------------------------------------------

-- Create the Airflow metadata database (Postgres entrypoint runs as superuser)
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec

-- ---------------------------------------------------------------------------
-- Scored transactions: every event with its computed features and fraud score
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS scored_transactions (
    transaction_id      UUID PRIMARY KEY,
    account_id          VARCHAR(20) NOT NULL,
    event_time          TIMESTAMPTZ NOT NULL,
    amount              NUMERIC(12, 2) NOT NULL,
    currency            VARCHAR(3) NOT NULL,
    merchant_category   VARCHAR(50) NOT NULL,
    merchant_name       VARCHAR(100) NOT NULL,
    location_lat        NUMERIC(9, 6),
    location_lng        NUMERIC(9, 6),
    location_country    VARCHAR(5),
    card_type           VARCHAR(20),
    is_online           BOOLEAN DEFAULT FALSE,

    -- Injected labels (ground truth for evaluation)
    fraud_label         BOOLEAN DEFAULT FALSE,
    fraud_type          VARCHAR(30),

    -- Computed streaming features
    window_txn_count    INTEGER,
    window_txn_sum      NUMERIC(14, 2),
    rolling_avg_amount  NUMERIC(12, 2),
    rolling_std_amount  NUMERIC(12, 2),
    geo_distance_km     NUMERIC(10, 2),

    -- Fraud score (0.0 = clean, 1.0 = definitely fraud)
    fraud_score         NUMERIC(5, 4) DEFAULT 0.0,
    is_alert            BOOLEAN DEFAULT FALSE,

    -- Metadata
    scored_at           TIMESTAMPTZ DEFAULT NOW(),
    ingested_at         TIMESTAMPTZ DEFAULT NOW()
);

-- Index for time-range queries (dashboard, batch reconciliation)
CREATE INDEX IF NOT EXISTS idx_scored_txn_event_time
    ON scored_transactions (event_time);

-- Index for per-account lookups
CREATE INDEX IF NOT EXISTS idx_scored_txn_account
    ON scored_transactions (account_id, event_time);

-- Index for alert queries
CREATE INDEX IF NOT EXISTS idx_scored_txn_alerts
    ON scored_transactions (is_alert, event_time)
    WHERE is_alert = TRUE;

-- ---------------------------------------------------------------------------
-- Alerts: high-score transactions surfaced for review
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS alerts (
    alert_id            SERIAL PRIMARY KEY,
    transaction_id      UUID NOT NULL REFERENCES scored_transactions(transaction_id),
    account_id          VARCHAR(20) NOT NULL,
    event_time          TIMESTAMPTZ NOT NULL,
    amount              NUMERIC(12, 2) NOT NULL,
    fraud_score         NUMERIC(5, 4) NOT NULL,
    fraud_type          VARCHAR(30),
    alert_reason        TEXT,
    created_at          TIMESTAMPTZ DEFAULT NOW(),

    CONSTRAINT uq_alert_txn UNIQUE (transaction_id)
);

CREATE INDEX IF NOT EXISTS idx_alerts_time
    ON alerts (event_time);

-- ---------------------------------------------------------------------------
-- Daily aggregates: batch-computed metrics for reconciliation
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS daily_aggregates (
    agg_date            DATE PRIMARY KEY,
    total_transactions  INTEGER NOT NULL DEFAULT 0,
    total_amount        NUMERIC(16, 2) NOT NULL DEFAULT 0.0,
    fraud_count         INTEGER NOT NULL DEFAULT 0,
    fraud_amount        NUMERIC(16, 2) NOT NULL DEFAULT 0.0,
    alert_count         INTEGER NOT NULL DEFAULT 0,
    avg_fraud_score     NUMERIC(5, 4) DEFAULT 0.0,
    avg_amount          NUMERIC(12, 2) DEFAULT 0.0,
    computed_at         TIMESTAMPTZ DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Dead letter events: messages that failed parsing or validation
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dead_letter_events (
    dlq_id              SERIAL PRIMARY KEY,
    source_topic        VARCHAR(100) NOT NULL,
    source_partition    INTEGER,
    source_offset       BIGINT,
    original_message    TEXT NOT NULL,
    error_type          VARCHAR(50) NOT NULL,
    error_reason        TEXT NOT NULL,
    pipeline_component  VARCHAR(100) NOT NULL DEFAULT 'unknown',
    event_timestamp     TIMESTAMPTZ,
    created_at          TIMESTAMPTZ DEFAULT NOW()
);

-- Index for time-range queries on DLQ events
CREATE INDEX IF NOT EXISTS idx_dlq_created_at
    ON dead_letter_events (created_at);

-- Index for filtering by error type
CREATE INDEX IF NOT EXISTS idx_dlq_error_type
    ON dead_letter_events (error_type, created_at);

-- ---------------------------------------------------------------------------
-- Reconciliation log: drift between stream and batch scoring
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reconciliation_log (
    recon_id            SERIAL PRIMARY KEY,
    recon_date          DATE NOT NULL,
    stream_alert_count  INTEGER,
    batch_alert_count   INTEGER,
    drift_count         INTEGER,
    drift_pct           NUMERIC(5, 2),
    details             JSONB,
    run_at              TIMESTAMPTZ DEFAULT NOW()
);
