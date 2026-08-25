"""Batch backfill: recompute store window metrics from raw + late events.

This is the runbook action for late-arriving data. Events that arrived after
their window had already been closed by the watermark are captured on the
`retail.transactions.late` topic (and mirrored into `late_events`). They were
excluded from the streaming aggregates by design - to correct the numbers,
run this job: it recomputes every closed window from the full event population
(raw_events + late_events, deduplicated on order_id) and upserts the result.

Because the target tables are upserted on (store_id, window_start), the job is
idempotent and safe to run any number of times.

Usage:  python backfill.py          (inside the spark container / image)
        make backfill               (from the repo root)
"""
from __future__ import annotations

import logging
import os

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s backfill :: %(message)s"
)
log = logging.getLogger("backfill")

DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://stream:stream@localhost:5432/retail"
)

# Rebuild of the streaming store-window computation in plain SQL.
# - windows align with the minute (same as Spark's 60s tumbling windows)
# - dedup on order_id: raw_events already has UNIQUE(order_id); late_events
#   may overlap it, and no order legitimately appears twice.
# - only fully closed windows are touched (event_time older than 90s =
#   window of 60s + watermark of 30s), so the live stream is never clobbered.
RECOMPUTE_SQL = """
WITH src AS (
    SELECT 'raw' AS src, store_id, event_time, revenue, quantity, order_id
    FROM raw_events
    UNION ALL
    SELECT 'late' AS src, store_id, event_time, revenue, quantity, order_id
    FROM late_events
),
dedup AS (
    SELECT DISTINCT ON (order_id) store_id, event_time, revenue, quantity, order_id
    FROM src
    WHERE order_id IS NOT NULL
      AND store_id IS NOT NULL
      AND event_time IS NOT NULL
    ORDER BY order_id, src
)
SELECT
    store_id,
    date_trunc('minute', event_time)                              AS window_start,
    date_trunc('minute', event_time) + interval '1 minute'        AS window_end,
    COALESCE(sum(revenue), 0)::numeric(14,2)                      AS revenue,
    count(*)::bigint                                              AS orders,
    count(DISTINCT order_id)::bigint                              AS unique_orders,
    COALESCE(sum(quantity), 0)::bigint                            AS units,
    COALESCE(avg(revenue), 0)::numeric(14,2)                      AS avg_order_value
FROM dedup
WHERE event_time <= now() - interval '90 seconds'
GROUP BY 1, 2
"""

STORE_UPSERT_SQL = """
INSERT INTO store_window_metrics
    (store_id, window_start, window_end, revenue, orders, unique_orders, units, avg_order_value)
VALUES %s
ON CONFLICT (store_id, window_start) DO UPDATE SET
    window_end      = EXCLUDED.window_end,
    revenue         = EXCLUDED.revenue,
    orders          = EXCLUDED.orders,
    unique_orders   = EXCLUDED.unique_orders,
    units           = EXCLUDED.units,
    avg_order_value = EXCLUDED.avg_order_value,
    updated_at      = now()
"""


def main() -> None:
    conn = psycopg2.connect(DSN, connect_timeout=5)
    try:
        with conn.cursor() as cur:
            cur.execute(RECOMPUTE_SQL)
            windows = cur.fetchall()
            psycopg2.extras.execute_values(cur, STORE_UPSERT_SQL, windows, page_size=500)
        conn.commit()
        log.info("backfill complete: %d store-windows upserted", len(windows))
        if windows:
            newest = max(w[1] for w in windows)
            log.info("newest window recomputed: %s", newest)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
