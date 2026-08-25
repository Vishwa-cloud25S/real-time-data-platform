"""Data-quality rules, shared by the Spark UDF and the pytest suite.

`evaluate_event` is *pure python* (no Spark imports) so it can be unit-tested
without a Spark runtime. The Spark UDF (`dq_error_udf`) and the payload schema
(`transaction_schema`) are thin, lazily-imported wrappers around pyspark.
"""
from __future__ import annotations

KNOWN_STORES = frozenset({"store-01", "store-02", "store-03", "store-04", "store-05"})
KNOWN_CATEGORIES = frozenset({"electronics", "grocery", "apparel", "home", "toys"})


def _is_number(v: object) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def evaluate_event(e: dict) -> list[str]:
    """Return violated data-quality rule codes for one event (empty = valid).

    Rule codes:
      missing_store_id / unknown_store_id
      missing_quantity / invalid_quantity / non_positive_quantity
      missing_unit_price / invalid_unit_price / negative_unit_price
      missing_revenue / invalid_revenue / negative_revenue
      missing_category / unknown_category
      missing_event_time
    """
    errors: list[str] = []

    store = e.get("store_id")
    if store is None or (isinstance(store, str) and not store.strip()):
        errors.append("missing_store_id")
    elif store not in KNOWN_STORES:
        errors.append("unknown_store_id")

    q = e.get("quantity")
    if q is None:
        errors.append("missing_quantity")
    elif not _is_number(q):
        errors.append("invalid_quantity")
    elif q <= 0:
        errors.append("non_positive_quantity")

    p = e.get("unit_price")
    if p is None:
        errors.append("missing_unit_price")
    elif not _is_number(p):
        errors.append("invalid_unit_price")
    elif p < 0:
        errors.append("negative_unit_price")

    r = e.get("revenue")
    if r is None:
        errors.append("missing_revenue")
    elif not _is_number(r):
        errors.append("invalid_revenue")
    elif r < 0:
        errors.append("negative_revenue")

    c = e.get("category")
    if c is None or (isinstance(c, str) and not c.strip()):
        errors.append("missing_category")
    elif c not in KNOWN_CATEGORIES:
        errors.append("unknown_category")

    t = e.get("event_time")
    if t is None or (isinstance(t, str) and not t.strip()):
        errors.append("missing_event_time")

    return errors


def transaction_schema():
    """Spark schema for the transaction JSON payload (lazy pyspark import)."""
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("event_time", TimestampType(), True),
            StructField("store_id", StringType(), True),
            StructField("category", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("customer_id", StringType(), True),
            StructField("quantity", LongType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("revenue", DoubleType(), True),
        ]
    )


def dq_error_udf():
    """UDF: parsed event struct -> comma-joined rule codes (or None if valid)."""
    from pyspark.sql.functions import udf
    from pyspark.sql.types import StringType

    @udf(returnType=StringType())
    def _dq(e):
        if e is None:
            return "unparseable_payload"
        errs = evaluate_event(e.asDict())
        return ",".join(errs) if errs else None

    return _dq
