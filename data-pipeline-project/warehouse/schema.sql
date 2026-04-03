-- warehouse/schema.sql
-- Data Warehouse DDL: Raw, Bronze, Silver, Gold schemas

-- ─── Schemas ──────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- ─── Raw Layer ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS raw.orders (
    id              TEXT,
    user_id         TEXT,
    product_id      TEXT,
    status          TEXT,
    amount          NUMERIC,
    quantity        INTEGER,
    currency        TEXT,
    created_at      TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ,
    _ingested_at    TEXT,
    _source         TEXT,
    _pipeline_version TEXT,
    _loaded_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.users (
    id              TEXT,
    email           TEXT,
    name            TEXT,
    country         TEXT,
    created_at      TIMESTAMPTZ,
    _ingested_at    TEXT,
    _source         TEXT,
    _loaded_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ─── Silver Layer ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS silver.orders (
    order_id            VARCHAR PRIMARY KEY,
    user_id             VARCHAR NOT NULL,
    product_id          VARCHAR NOT NULL,
    order_status        VARCHAR(50) NOT NULL,
    order_amount_local  NUMERIC(18, 4),
    order_currency      VARCHAR(10),
    order_amount_usd    NUMERIC(18, 4),
    order_quantity      INTEGER,
    order_date          DATE,
    order_year          INTEGER,
    order_month         INTEGER,
    order_created_at    TIMESTAMPTZ,
    order_updated_at    TIMESTAMPTZ,
    is_unknown_status           BOOLEAN DEFAULT FALSE,
    is_zero_or_negative_amount  BOOLEAN DEFAULT FALSE,
    is_zero_quantity            BOOLEAN DEFAULT FALSE,
    _ingested_at        TEXT,
    _bronze_loaded_at   TIMESTAMPTZ,
    _silver_loaded_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_silver_orders_date    ON silver.orders(order_date);
CREATE INDEX IF NOT EXISTS idx_silver_orders_user    ON silver.orders(user_id);
CREATE INDEX IF NOT EXISTS idx_silver_orders_status  ON silver.orders(order_status);

-- ─── Gold Layer ───────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.daily_revenue (
    order_date              DATE PRIMARY KEY,
    order_year              INTEGER,
    order_month             INTEGER,
    total_orders            BIGINT,
    unique_customers        BIGINT,
    gross_revenue_usd       NUMERIC(18, 4),
    avg_order_value_usd     NUMERIC(18, 4),
    min_order_value_usd     NUMERIC(18, 4),
    max_order_value_usd     NUMERIC(18, 4),
    total_units_sold        BIGINT,
    avg_units_per_order     NUMERIC(10, 2),
    delivered_orders        BIGINT,
    shipped_orders          BIGINT,
    pending_orders          BIGINT,
    confirmed_orders        BIGINT,
    unknown_status_count    BIGINT,
    prev_day_revenue_usd    NUMERIC(18, 4),
    prev_day_orders         BIGINT,
    revenue_growth_pct      NUMERIC(8, 2),
    revenue_7d_rolling_avg  NUMERIC(18, 4),
    revenue_mtd_usd         NUMERIC(18, 4),
    _max_silver_loaded_at   TIMESTAMPTZ,
    _gold_loaded_at         TIMESTAMPTZ DEFAULT NOW()
);

-- ─── Pipeline Audit Log ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS raw.pipeline_runs (
    run_id          VARCHAR PRIMARY KEY,
    dag_id          VARCHAR,
    stage           VARCHAR,
    status          VARCHAR,
    records_in      BIGINT,
    records_out     BIGINT,
    error_message   TEXT,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    duration_secs   NUMERIC(10, 2)
);
