"""Prometheus metrics for the pipeline.

Design note
-----------
`foreachBatch` sink functions run in Spark *executor* processes, while the
Prometheus HTTP server must live in the *driver* process (the one that is
scraped). Executors therefore send their counter/gauge/histogram updates to a
small ingestion endpoint (`POST /ingest`) served alongside `GET /metrics`.
The report is best-effort: a monitoring outage can never stop the pipeline.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

log = logging.getLogger("metrics")

# --- event flow -----------------------------------------------------------
events_received = Counter(
    "pipeline_events_received", "Events seen by the pipeline (before validation)."
)
events_valid = Counter(
    "pipeline_events_valid", "Events that passed all data-quality checks."
)
events_dq_failed = Counter(
    "pipeline_events_dq_failed", "Events rejected by data-quality rules."
)
events_parse_failed = Counter(
    "pipeline_events_parse_failed", "Events that could not be parsed (bad JSON / missing order_id)."
)
events_late = Counter(
    "pipeline_events_late", "Clean events flagged as late (lag above threshold)."
)
events_dedup = Counter(
    "pipeline_events_deduplicated", "Duplicate order events detected in window aggregates."
)
events_produce_failed = Counter(
    "pipeline_events_produce_failed", "DLQ/late messages that failed to produce to Kafka."
)

# --- sinks -----------------------------------------------------------------
batches = Counter(
    "pipeline_batches_processed", "Micro-batches persisted per sink.", ["sink"]
)
store_revenue = Counter(
    "pipeline_store_revenue", "Revenue (currency units) written to Postgres per store.",
    ["store_id"],
)
pg_rows_written = Counter(
    "pipeline_postgres_rows_written", "Rows upserted/inserted into Postgres.", ["sink"]
)
pg_batch_duration = Histogram(
    "pipeline_postgres_batch_duration_seconds",
    "Seconds to persist one micro-batch to Postgres.",
    ["sink"],
)

# --- freshness / lag gauges -------------------------------------------------
event_lag = Gauge(
    "pipeline_event_lag_seconds",
    "Max (kafka_ts - event_time) observed in the latest micro-batch.",
)
event_lag_avg = Gauge(
    "pipeline_avg_event_lag_seconds",
    "Mean (kafka_ts - event_time) observed in the latest micro-batch.",
)
last_event_time = Gauge(
    "pipeline_last_event_time_timestamp", "Unix time of the newest event_time seen."
)
last_window_start = Gauge(
    "pipeline_last_window_start_timestamp",
    "Unix time of the newest window_start persisted to Postgres.",
)

_BY_NAME = {
    "events_received": events_received,
    "events_valid": events_valid,
    "events_dq_failed": events_dq_failed,
    "events_parse_failed": events_parse_failed,
    "events_late": events_late,
    "events_dedup": events_dedup,
    "events_produce_failed": events_produce_failed,
    "batches": batches,
    "store_revenue": store_revenue,
    "pg_rows_written": pg_rows_written,
    "pg_batch_duration": pg_batch_duration,
    "event_lag": event_lag,
    "event_lag_avg": event_lag_avg,
    "last_event_time": last_event_time,
    "last_window_start": last_window_start,
}


class _Handler(BaseHTTPRequestHandler):
    """GET /metrics -> exposition; POST /ingest -> executor metric updates."""

    @staticmethod
    def _target(metric, labels: dict):
        # prometheus_client raises if .labels() is called on a metric that
        # was constructed without label names, so only route through
        # .labels() when the update actually carries labels.
        return metric.labels(**labels) if labels else metric

    def do_GET(self):  # noqa: N802
        body = generate_latest(REGISTRY)
        self.send_response(200)
        self.send_header("Content-Type", CONTENT_TYPE_LATEST)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):  # noqa: N802
        if self.path != "/ingest":
            self.send_response(404)
            self.end_headers()
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            payload = json.loads(self.rfile.read(length) or b"{}")
            for m in payload.get("inc", []):
                metric = _BY_NAME.get(m.get("name", ""))
                if metric is not None:
                    self._target(metric, m.get("labels")).inc(m.get("value", 1))
            for m in payload.get("set", []):
                metric = _BY_NAME.get(m.get("name", ""))
                if metric is not None:
                    self._target(metric, m.get("labels")).set(m.get("value", 0))
            for m in payload.get("observe", []):
                metric = _BY_NAME.get(m.get("name", ""))
                if metric is not None:
                    self._target(metric, m.get("labels")).observe(m.get("value", 0.0))
            self.send_response(204)
            self.end_headers()
        except Exception as exc:  # noqa: BLE001 - never break the scrape port
            log.warning("metric ingestion error: %s", exc)
            self.send_response(400)
            self.end_headers()

    def log_message(self, _fmt, *_args):  # silence per-request logging
        pass


def start(port: int) -> None:
    """Start the metrics HTTP server (driver side only)."""
    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True, name="metrics-http").start()
    log.info("prometheus metrics available on :%d/metrics", port)


def report(inc=(), set=(), observe=()) -> None:
    """Send metric updates from an executor to the driver's ingestion endpoint.

    Best-effort by design: any failure is swallowed (debug-logged) so that a
    metrics problem can never stop data processing.
    """
    payload = {"inc": list(inc), "set": list(set), "observe": list(observe)}
    if not (payload["inc"] or payload["set"] or payload["observe"]):
        return
    try:
        port = int(os.environ.get("METRICS_PORT", "8090"))
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/ingest",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        urllib.request.urlopen(req, timeout=3).read()
    except Exception as exc:  # noqa: BLE001
        log.debug("metric report failed (non-fatal): %s", exc)
