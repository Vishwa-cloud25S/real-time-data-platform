"""Read-only queries over the platform's Postgres tables."""
from __future__ import annotations

from typing import Any

from app.db import db_cursor


def db_ok() -> bool:
    with db_cursor("SELECT 1 AS ok") as cur:
        cur.fetchone()
    return True


def latest_store_metrics() -> list[dict[str, Any]]:
    sql = """
        SELECT DISTINCT ON (store_id)
            store_id, window_start, window_end, revenue, orders,
            unique_orders, units, avg_order_value
        FROM store_window_metrics
        ORDER BY store_id, window_start DESC
    """
    with db_cursor(sql) as cur:
        return list(cur.fetchall())


def store_timeseries(store_id: str, minutes: int) -> list[dict[str, Any]]:
    # NB: store_id MUST be selected — Timeseries validates rows against
    # StoreWindow, where store_id is a required field (dropping it turns
    # every call into a FastAPI ResponseValidationError -> HTTP 500).
    sql = """
        SELECT store_id, window_start, window_end, revenue, orders, unique_orders, units, avg_order_value
        FROM store_window_metrics
        WHERE store_id = %(store_id)s
          AND window_start >= now() - make_interval(mins => %(minutes)s)
        ORDER BY window_start
    """
    with db_cursor(sql, {"store_id": store_id, "minutes": minutes}) as cur:
        return list(cur.fetchall())


def latest_category_metrics() -> list[dict[str, Any]]:
    sql = """
        SELECT DISTINCT ON (category)
            window_start, window_end, category, revenue, orders
        FROM category_window_metrics
        ORDER BY category, window_start DESC
    """
    with db_cursor(sql) as cur:
        return list(cur.fetchall())


def quality_summary(window_minutes: int = 10) -> dict[str, Any]:
    sql = """
        SELECT error_type, SUM(events) AS events
        FROM dq_summary
        WHERE batch_at > now() - make_interval(mins => %(minutes)s)
        GROUP BY error_type
        ORDER BY events DESC
    """
    with db_cursor(sql, {"minutes": window_minutes}) as cur:
        rows = list(cur.fetchall())
    total = sum(int(r["events"]) for r in rows)
    passed = next((int(r["events"]) for r in rows if r["error_type"] == "ok"), 0)
    return {
        "window_minutes": window_minutes,
        "total": total,
        "passed": passed,
        "pass_rate": round(passed / total, 4) if total else None,
        "by_check": [
            {"error_type": r["error_type"], "events": int(r["events"])} for r in rows
        ],
    }


def dlq_recent(limit: int = 20) -> list[dict[str, Any]]:
    sql = """
        SELECT id, error_type, error_message, payload::text AS payload, received_at
        FROM dlq_events
        ORDER BY id DESC
        LIMIT %(limit)s
    """
    with db_cursor(sql, {"limit": limit}) as cur:
        return list(cur.fetchall())


def late_recent(limit: int = 20) -> list[dict[str, Any]]:
    sql = """
        SELECT id, order_id, event_time, store_id, revenue, lag_seconds, received_at
        FROM late_events
        ORDER BY id DESC
        LIMIT %(limit)s
    """
    with db_cursor(sql, {"limit": limit}) as cur:
        return list(cur.fetchall())


def _count_since(table: str, column: str, interval: str) -> int:
    sql = (
        f"SELECT COUNT(*) AS n FROM {table} "
        f"WHERE {column} > now() - (%(interval)s)::interval"
    )
    with db_cursor(sql, {"interval": interval}) as cur:
        return int(cur.fetchone()["n"])


def dlq_count_since(interval: str = "1 hour") -> int:
    return _count_since("dlq_events", "received_at", interval)


def late_count_since(interval: str = "1 hour") -> int:
    return _count_since("late_events", "received_at", interval)


def pipeline_freshness_seconds() -> float | None:
    """How far behind real time the newest persisted window is (None = no data yet)."""
    sql = """
        SELECT EXTRACT(EPOCH FROM now() - MAX(window_end)) AS freshness
        FROM store_window_metrics
        WHERE window_start >= now() - interval '2 hours'
    """
    with db_cursor(sql) as cur:
        row = cur.fetchone()
    if not row or row["freshness"] is None:
        return None
    return float(row["freshness"])
