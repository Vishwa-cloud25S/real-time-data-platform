from __future__ import annotations

import logging
import time
from contextlib import contextmanager

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app import config, metrics

log = logging.getLogger("retail-api.db")

_pool: ConnectionPool | None = None


def get_pool() -> ConnectionPool:
    global _pool
    if _pool is None:
        _pool = ConnectionPool(
            conninfo=config.DATABASE_URL,
            min_size=config.POOL_MIN,
            max_size=config.POOL_MAX,
            timeout=5,
            name="retail-api",
            kwargs={"connect_timeout": 3},
        )
    return _pool


@contextmanager
def db_cursor(sql: str = "", params: dict | None = None):
    """Yield a dict-row cursor. Commits on success, times every query."""
    started = time.perf_counter()
    try:
        with get_pool().connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                if sql:
                    cur.execute(sql, params)
                yield cur
                conn.commit()
    finally:
        metrics.db_queries.inc()
        metrics.db_query_duration.observe(time.perf_counter() - started)
