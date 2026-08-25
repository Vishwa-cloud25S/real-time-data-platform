"""Batch sinks for the streaming pipeline.

Every function returned by the `make_*` factories is executed *inside a Spark
executor* (`writeStream.foreachBatch`). Two consequences drive the design:

1. **Postgres writes are idempotent.** Each micro-batch is persisted in a
   single transaction using `INSERT ... ON CONFLICT ... DO UPDATE` (or
   `DO NOTHING` for append-only tables). Replaying a batch - e.g. after a
   crash where the checkpoint was not yet committed - therefore cannot
   corrupt state. This is what turns at-least-once delivery into effectively
   exactly-once results (see README -> "Exactly-once semantics").

2. **Prometheus updates go back to the driver.** Counters/gauges must live in
   the process that serves `/metrics`. Executors send a small JSON report to
   the driver's ingestion endpoint (see `pipeline.metrics.report`); the call
   is best-effort so a monitoring outage can never stop the pipeline.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from confluent_kafka import Producer
from psycopg2.extras import Json

from pipeline import metrics

log = logging.getLogger("sinks")


# ---------------------------------------------------------------------------
# SQL (idempotent by design)
# ---------------------------------------------------------------------------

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

CATEGORY_UPSERT_SQL = """
INSERT INTO category_window_metrics
    (window_start, window_end, category, revenue, orders)
VALUES %s
ON CONFLICT (window_start, category) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    revenue    = EXCLUDED.revenue,
    orders     = EXCLUDED.orders
"""

RAW_INSERT_SQL = """
INSERT INTO raw_events
    (order_id, event_time, store_id, category, quantity, unit_price, revenue, channel, customer_id, payload)
VALUES %s
ON CONFLICT (order_id) DO NOTHING
"""

LATE_INSERT_SQL = """
INSERT INTO late_events (order_id, event_time, store_id, revenue, lag_seconds, payload)
VALUES %s
"""

DLQ_INSERT_SQL = """
INSERT INTO dlq_events (error_type, error_message, payload)
VALUES %s
"""

DQ_SUMMARY_SQL = """
INSERT INTO dq_summary (error_type, events)
VALUES %s
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _connect(cfg):
    return psycopg2.connect(
        cfg.postgres_dsn, connect_timeout=5, options="-c statement_timeout=30000"
    )


def _persist(cfg, sink_name: str, sql: str, rows: list) -> None:
    """Execute `sql` for `rows` in one transaction and report metrics."""
    if not rows:
        return
    started = time.perf_counter()
    conn = _connect(cfg)
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, rows, page_size=500)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    metrics.report(
        inc=[
            {"name": "batches", "labels": {"sink": sink_name}, "value": 1},
            {"name": "pg_rows_written", "labels": {"sink": sink_name}, "value": len(rows)},
        ],
        observe=[
            {
                "name": "pg_batch_duration",
                "labels": {"sink": sink_name},
                "value": time.perf_counter() - started,
            }
        ],
    )


def _persist_best_effort(cfg, sink_name: str, sql: str, rows: list) -> None:
    """Persist but never let a failure kill the stream (Kafka topics remain
    the source of truth for DLQ/late events)."""
    try:
        _persist(cfg, sink_name, sql, rows)
    except Exception:  # noqa: BLE001
        log.exception(
            "best-effort postgres write failed for sink=%s; "
            "the Kafka topic remains the source of truth",
            sink_name,
        )


def _as_jsonb(raw: str):
    try:
        return Json(json.loads(raw))
    except Exception:  # noqa: BLE001 - payload may be unparseable
        return Json({"raw": raw})


_producer_lock = threading.Lock()
_producers: dict[str, Producer] = {}


def _kafka_producer(bootstrap: str) -> Producer:
    with _producer_lock:
        prod = _producers.get(bootstrap)
        if prod is None:
            prod = Producer(
                {
                    "bootstrap.servers": bootstrap,
                    "acks": "all",
                    "retries": 5,
                    "retry.backoff.ms": "200",
                    "message.timeout.ms": "15000",
                    "linger.ms": "5",
                }
            )
            _producers[bootstrap] = prod
        return prod


def _make_producer_state():
    return {"state": None, "lock": threading.Lock()}


def _get_producer(state, cfg):
    with state["lock"]:
        if state["state"] is None:
            state["state"] = _kafka_producer(cfg.kafka_bootstrap)
        return state["state"]


# ---------------------------------------------------------------------------
# Aggregation sinks (idempotent upserts)
# ---------------------------------------------------------------------------

def make_store_upsert(cfg):
    """Upsert 1-minute store windows. Full recomputation per window -> replay-safe."""

    def sink(batch_df, _batch_id):
        rows = batch_df.select(
            "store_id", "window_start", "window_end", "revenue",
            "orders", "unique_orders", "units", "avg_order_value",
        ).collect()
        if not rows:
            return
        payload_rows = [
            (
                r.store_id,
                r.window_start,
                r.window_end,
                float(r.revenue or 0),
                int(r.orders),
                int(r.unique_orders),
                int(r.units or 0),
                None if r.avg_order_value is None else float(r.avg_order_value),
            )
            for r in rows
        ]
        _persist(cfg, "store_1m", STORE_UPSERT_SQL, payload_rows)

        inc = [
            {"name": "store_revenue", "labels": {"store_id": r.store_id}, "value": float(r.revenue or 0)}
            for r in rows
        ]
        inc += [
            {"name": "events_dedup", "value": max(int(r.orders) - int(r.unique_orders), 0)}
            for r in rows
        ]
        newest = max((r.window_start.timestamp() for r in rows if r.window_start), default=0.0)
        metrics.report(inc=inc, set=[{"name": "last_window_start", "value": newest}])

    return sink


def make_category_upsert(cfg):
    """Upsert 5-minute category windows."""

    def sink(batch_df, _batch_id):
        rows = batch_df.select(
            "window_start", "window_end", "category", "revenue", "orders"
        ).collect()
        if not rows:
            return
        payload_rows = [
            (r.window_start, r.window_end, r.category, float(r.revenue or 0), int(r.orders))
            for r in rows
        ]
        _persist(cfg, "cat_5m", CATEGORY_UPSERT_SQL, payload_rows)

    return sink


def make_raw_sink(cfg):
    """Append clean events (UNIQUE order_id absorbs duplicate resends)."""

    def sink(batch_df, _batch_id):
        rows = batch_df.select(
            "order_id", "event_time", "store_id", "category", "quantity",
            "unit_price", "revenue", "channel", "customer_id", "payload",
        ).collect()
        if not rows:
            return
        payload_rows = [
            (
                r.order_id,
                r.event_time,
                r.store_id,
                r.category,
                r.quantity,
                None if r.unit_price is None else float(r.unit_price),
                None if r.revenue is None else float(r.revenue),
                r.channel,
                r.customer_id,
                _as_jsonb(r.payload),
            )
            for r in rows
        ]
        _persist(cfg, "raw_events", RAW_INSERT_SQL, payload_rows)

    return sink


# ---------------------------------------------------------------------------
# Side-channel sinks: DLQ, late, DQ accounting
# ---------------------------------------------------------------------------

def make_dlq_sink(cfg):
    """Route parse/DQ failures to the DLQ topic (+ best-effort Postgres mirror)."""
    state = _make_producer_state()

    def sink(batch_df, _batch_id):
        rows = batch_df.select("payload", "error_type", "error_message", "kafka_ts").collect()
        if not rows:
            return
        prod = _get_producer(state, cfg)
        now = datetime.now(timezone.utc).isoformat()
        failed = 0

        def on_delivery(err, _msg):
            nonlocal failed
            if err is not None:
                failed += 1
                log.error("DLQ produce failed: %s", err)

        pg_rows = []
        for r in rows:
            try:
                key = str(json.loads(r.payload).get("order_id") or "")
            except Exception:  # noqa: BLE001
                key = ""
            record = {
                "original_topic": cfg.topic_transactions,
                "error_type": r.error_type,
                "error_message": r.error_message,
                "kafka_timestamp": r.kafka_ts.isoformat() if r.kafka_ts else None,
                "received_at": now,
                "payload": r.payload,
            }
            if not key:
                key = f"bad-{int(r.kafka_ts.timestamp() * 1000) if r.kafka_ts else 'x'}"
            try:
                prod.produce(
                    cfg.topic_dlq, key=key, value=json.dumps(record), callback=on_delivery
                )
            except Exception as exc:  # noqa: BLE001
                failed += 1
                log.error("DLQ produce exception: %s", exc)
            pg_rows.append((r.error_type, r.error_message, _as_jsonb(r.payload)))

        prod.flush(timeout=20)
        _persist_best_effort(cfg, "dlq_events", DLQ_INSERT_SQL, pg_rows)
        metrics.report(inc=[{"name": "events_produce_failed", "value": failed}])
        log.info("dlq: %d events routed to %s (produce_failed=%d)", len(rows), cfg.topic_dlq, failed)

    return sink


def make_late_sink(cfg):
    """Route late-flagged (but clean) events to the late topic (+ PG mirror)."""
    state = _make_producer_state()

    def sink(batch_df, _batch_id):
        rows = batch_df.select(
            "order_id", "event_time", "store_id", "revenue", "payload", "kafka_ts"
        ).collect()
        if not rows:
            return
        prod = _get_producer(state, cfg)
        now = datetime.now(timezone.utc).isoformat()
        failed = 0

        def on_delivery(err, _msg):
            nonlocal failed
            if err is not None:
                failed += 1
                log.error("late produce failed: %s", err)

        pg_rows = []
        for r in rows:
            lag = (
                (r.kafka_ts - r.event_time).total_seconds()
                if (r.kafka_ts and r.event_time)
                else None
            )
            record = {
                "order_id": r.order_id,
                "event_time": r.event_time.isoformat() if r.event_time else None,
                "store_id": r.store_id,
                "revenue": None if r.revenue is None else float(r.revenue),
                "lag_seconds": None if lag is None else round(lag, 1),
                "flagged_at": now,
                "payload": r.payload,
            }
            try:
                prod.produce(
                    cfg.topic_late, key=r.order_id, value=json.dumps(record),
                    callback=on_delivery,
                )
            except Exception as exc:  # noqa: BLE001
                failed += 1
                log.error("late produce exception: %s", exc)
            pg_rows.append(
                (
                    r.order_id,
                    r.event_time,
                    r.store_id,
                    None if r.revenue is None else float(r.revenue),
                    lag,
                    _as_jsonb(r.payload),
                )
            )

        prod.flush(timeout=20)
        _persist_best_effort(cfg, "late_events", LATE_INSERT_SQL, pg_rows)
        metrics.report(inc=[
            {"name": "events_late", "value": len(rows)},
            {"name": "events_produce_failed", "value": failed},
        ])
        log.info("late: %d events routed to %s", len(rows), cfg.topic_late)

    return sink


def make_accounting_sink(cfg):
    """Per-batch DQ accounting: Prometheus counters + dq_summary table + lag gauges."""

    def sink(batch_df, _batch_id):
        from pyspark.sql import functions as F  # local import: runs in executor

        counts = batch_df.groupBy("dq_status").count().collect()
        # NB: row["count"] is mandatory - `row.count` resolves to tuple.count
        # because Row subclasses tuple and the field name collides.
        total = sum(c["count"] for c in counts)
        if total == 0:
            return
        ok = sum(c["count"] for c in counts if c.dq_status == "ok")
        parse_failed = sum(c["count"] for c in counts if c.dq_status == "parse_failed")
        dq_failed = total - ok - parse_failed

        set_updates = []
        lag_df = (
            batch_df.withColumn(
                # NOTE: date_diff takes the unit as a bare keyword, not a string literal.
            "lag_s", F.expr("date_diff(SECOND, event_time, kafka_ts)"),
            )
            .filter(F.col("event_time").isNotNull())
        )
        lag_row = lag_df.agg(
            F.max("lag_s").alias("mx"),
            F.avg("lag_s").alias("av"),
            F.max("event_time").alias("et"),
        ).first()
        if lag_row is not None and lag_row.mx is not None:
            set_updates = [
                {"name": "event_lag", "value": float(lag_row.mx)},
                {"name": "event_lag_avg", "value": float(lag_row.av or 0)},
            ]
            if lag_row.et is not None:
                set_updates.append(
                    {"name": "last_event_time", "value": lag_row.et.timestamp()}
                )

        metrics.report(
            inc=[
                {"name": "events_received", "value": total},
                {"name": "events_valid", "value": ok},
                {"name": "events_dq_failed", "value": dq_failed},
                {"name": "events_parse_failed", "value": parse_failed},
            ],
            set=set_updates,
        )
        _persist_best_effort(
            cfg,
            "dq_summary",
            DQ_SUMMARY_SQL,
            [(c.dq_status, int(c["count"])) for c in counts],
        )

    return sink
