"""Windowed aggregations (tumbling windows + watermark for late data)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def store_window_agg(clean: DataFrame, cfg) -> DataFrame:
    """Per-store tumbling window: revenue, orders, dedupe check, units, AOV.

    The watermark allows up to `cfg.watermark` of event-time disorder; events
    arriving after a window has closed are excluded from these aggregates by
    Spark (that is the correctness guarantee; they are captured on the side
    `late` stream instead).
    """
    return (
        clean
        .withWatermark("event_time", cfg.watermark)
        .groupBy(F.window(F.col("event_time"), cfg.window_size), F.col("store_id"))
        .agg(
            F.sum(F.col("revenue")).alias("revenue"),
            F.count(F.lit(1)).alias("orders"),
            # approx_count_distinct (HyperLogLog): exact count(DISTINCT ...)
            # is NOT supported by Structured Streaming, HLL is mergeable
            # across micro-batches. Exact dedup is still guaranteed by the
            # UNIQUE(order_id) constraint on raw_events.
            F.approx_count_distinct(F.col("order_id")).alias("unique_orders"),
            F.sum(F.col("quantity")).cast("long").alias("units"),
            F.avg(F.col("revenue")).alias("avg_order_value"),
        )
        .select(
            F.col("store_id").alias("store_id"),
            F.col("window.start").cast("timestamp").alias("window_start"),
            F.col("window.end").cast("timestamp").alias("window_end"),
            F.round(F.col("revenue"), 2).alias("revenue"),
            F.col("orders").alias("orders"),
            F.col("unique_orders").alias("unique_orders"),
            F.col("units").alias("units"),
            F.round(F.col("avg_order_value"), 2).alias("avg_order_value"),
        )
    )


def category_window_agg(clean: DataFrame, cfg) -> DataFrame:
    """Per-category rolling view on a slower (5-minute) window."""
    return (
        clean
        .withWatermark("event_time", cfg.watermark)
        .groupBy(F.window(F.col("event_time"), cfg.category_window), F.col("category"))
        .agg(
            F.sum(F.col("revenue")).alias("revenue"),
            F.count(F.lit(1)).alias("orders"),
        )
        .select(
            F.col("window.start").cast("timestamp").alias("window_start"),
            F.col("window.end").cast("timestamp").alias("window_end"),
            F.col("category").alias("category"),
            F.round(F.col("revenue"), 2).alias("revenue"),
            F.col("orders").alias("orders"),
        )
    )
