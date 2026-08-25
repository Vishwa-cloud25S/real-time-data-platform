-- ---------------------------------------------------------------------------
-- Retail real-time platform schema
--
-- Design notes:
--  * store_window_metrics / category_window_metrics are UPSERTED by the
--    streaming job on their primary keys. That is what makes reprocessing
--    idempotent (see README -> "Exactly-once semantics").
--  * raw_events is the append-only event log of *clean* events
--    (UNIQUE on order_id, so duplicate resends are absorbed).
--  * late_events / dlq_events are audit tables mirroring the
--    retail.transactions.late / retail.transactions.dlq Kafka topics
--    (the topics remain the source of truth; the tables power the API).
--  * dq_summary stores per-batch data-quality counts, powering the
--    /api/v1/quality/latest endpoint.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS store_window_metrics (
    store_id        TEXT NOT NULL,
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    revenue         NUMERIC(14,2) NOT NULL DEFAULT 0,
    orders          BIGINT NOT NULL DEFAULT 0,
    unique_orders   BIGINT NOT NULL DEFAULT 0,
    units           BIGINT NOT NULL DEFAULT 0,
    avg_order_value NUMERIC(14,2),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, window_start)
);

CREATE TABLE IF NOT EXISTS category_window_metrics (
    window_start  TIMESTAMPTZ NOT NULL,
    window_end    TIMESTAMPTZ NOT NULL,
    category      TEXT NOT NULL,
    revenue       NUMERIC(14,2) NOT NULL DEFAULT 0,
    orders        BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (window_start, category)
);

CREATE TABLE IF NOT EXISTS raw_events (
    id           BIGSERIAL PRIMARY KEY,
    order_id     TEXT NOT NULL UNIQUE,
    event_time   TIMESTAMPTZ,
    store_id     TEXT,
    category     TEXT,
    quantity     BIGINT,
    unit_price   NUMERIC(14,2),
    revenue      NUMERIC(14,2),
    channel      TEXT,
    customer_id  TEXT,
    payload      JSONB,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS raw_events_event_time_idx ON raw_events (event_time DESC);

CREATE TABLE IF NOT EXISTS late_events (
    id           BIGSERIAL PRIMARY KEY,
    order_id     TEXT,
    event_time   TIMESTAMPTZ,
    store_id     TEXT,
    revenue      NUMERIC(14,2),
    lag_seconds  DOUBLE PRECISION,
    payload      JSONB,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS late_events_received_idx ON late_events (received_at DESC);

CREATE TABLE IF NOT EXISTS dlq_events (
    id            BIGSERIAL PRIMARY KEY,
    error_type    TEXT NOT NULL,
    error_message TEXT,
    payload       JSONB,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dlq_events_received_idx ON dlq_events (received_at DESC);

CREATE TABLE IF NOT EXISTS dq_summary (
    id         BIGSERIAL PRIMARY KEY,
    batch_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    error_type TEXT NOT NULL,   -- 'ok' or one (or a comma-joined list of) rule codes
    events     BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS dq_summary_batch_idx ON dq_summary (batch_at DESC);
