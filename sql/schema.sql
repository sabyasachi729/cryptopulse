-- CryptoPulse schema (PostgreSQL-flavoured reference DDL).
-- Mirrors src/cryptopulse/storage/models.py exactly. The application
-- creates these tables itself via SQLAlchemy (init_db); this file is
-- for reference, manual setup, and review. Portable types only:
-- NUMERIC for money, TIMESTAMPTZ, JSONB, VARCHAR, INTEGER.
-- No PostgreSQL-only types are used.

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id              VARCHAR(64) PRIMARY KEY,
    started_at          TIMESTAMPTZ NOT NULL,
    finished_at         TIMESTAMPTZ,
    status              VARCHAR(32) NOT NULL,  -- RUNNING / SUCCESS / PARTIAL_SUCCESS / FAILED
    source              VARCHAR(32) NOT NULL,
    coins               JSONB,
    records_extracted   INTEGER NOT NULL DEFAULT 0,
    records_transformed INTEGER NOT NULL DEFAULT 0,
    records_accepted    INTEGER NOT NULL DEFAULT 0,
    records_rejected    INTEGER NOT NULL DEFAULT 0,
    duplicates          INTEGER NOT NULL DEFAULT 0,
    records_inserted    INTEGER NOT NULL DEFAULT 0,
    duration_seconds    DOUBLE PRECISION,
    error_message       TEXT,
    config_snapshot     JSONB
);

CREATE TABLE IF NOT EXISTS cryptocurrencies (
    id            VARCHAR PRIMARY KEY,  -- e.g. 'bitcoin'
    symbol        VARCHAR(32) NOT NULL,
    name          VARCHAR(128),
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_ingestion (
    id             SERIAL PRIMARY KEY,
    run_id         VARCHAR(64) NOT NULL REFERENCES pipeline_runs (run_id),
    source         VARCHAR(32) NOT NULL,
    payload        JSONB NOT NULL,  -- the FULL original response
    record_count   INTEGER NOT NULL,
    ingested_at    TIMESTAMPTZ NOT NULL,
    raw_file_path  VARCHAR(512)
);

CREATE TABLE IF NOT EXISTS crypto_prices (
    id                              SERIAL PRIMARY KEY,
    coin_id                         VARCHAR NOT NULL REFERENCES cryptocurrencies (id),
    symbol                          VARCHAR(32) NOT NULL,
    name                            VARCHAR(128),
    price                           NUMERIC(20, 8),
    market_cap                      NUMERIC(24, 2),
    total_volume                    NUMERIC(24, 2),
    price_change_24h                NUMERIC(20, 8),
    price_change_percentage_24h     NUMERIC(10, 4),
    high_24h                        NUMERIC(20, 8),
    low_24h                         NUMERIC(20, 8),
    currency                        VARCHAR(16) NOT NULL DEFAULT 'usd',
    observed_at                     TIMESTAMPTZ NOT NULL,
    collected_at                    TIMESTAMPTZ NOT NULL,
    source                          VARCHAR(32) NOT NULL,
    run_id                          VARCHAR(64) NOT NULL REFERENCES pipeline_runs (run_id),
    CONSTRAINT uq_price_source_coin_observed
        UNIQUE (source, coin_id, observed_at)
);

CREATE INDEX IF NOT EXISTS ix_crypto_prices_coin_observed
    ON crypto_prices (coin_id, observed_at);
CREATE INDEX IF NOT EXISTS ix_crypto_prices_observed_at
    ON crypto_prices (observed_at);

CREATE TABLE IF NOT EXISTS rejected_records (
    id           SERIAL PRIMARY KEY,
    run_id       VARCHAR(64) NOT NULL REFERENCES pipeline_runs (run_id),
    source       VARCHAR(32) NOT NULL,
    coin_id      VARCHAR,
    raw_payload  JSONB NOT NULL,
    reason       TEXT NOT NULL,
    rule_id      VARCHAR(32),
    detected_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS data_quality_results (
    id            SERIAL PRIMARY KEY,
    run_id        VARCHAR(64) NOT NULL REFERENCES pipeline_runs (run_id),
    rule_id       VARCHAR(32) NOT NULL,
    checked_count INTEGER NOT NULL,
    failed_count  INTEGER NOT NULL,
    warned_count  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_errors (
    id             SERIAL PRIMARY KEY,
    run_id         VARCHAR(64) NOT NULL REFERENCES pipeline_runs (run_id),
    stage          VARCHAR(64) NOT NULL,
    error_type     VARCHAR(128) NOT NULL,
    message        TEXT NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    traceback_text TEXT
);
