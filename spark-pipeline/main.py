"""Real-time retail transactions pipeline (PySpark Structured Streaming).

Topology
--------
retail.transactions (Kafka)
  |
  +-- from_json + rule checks (pipeline.quality)
  |
  +-- parse_failed ----+
  +-- dq_failed -------+--> retail.transactions.dlq  (+ dlq_events table)
  +-- clean (valid)    |
  |      +-- late flag (lag > LATE_LAG_THRESHOLD_S)
  |      |     --> retail.transactions.late  (+ late_events table)
  |      +-- window("event_time", WINDOW) by store  --> store_window_metrics
  |      +-- window("event_time", CATEGORY_WINDOW) by category
  |      |                                           --> category_window_metrics
  |      +-- append                                  --> raw_events
  +-- accounting (all events)  --> Prometheus counters + dq_summary table

Guarantees: Kafka source offsets are checkpointed per stream; Postgres sinks
are idempotent upserts, so restarts/replays converge to the same state.
"""
from __future__ import annotations

import logging
import signal
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import Config
from pipeline import metrics
from pipeline.quality import dq_error_udf, transaction_schema
from pipeline.sinks import (
    make_accounting_sink,
    make_category_upsert,
    make_dlq_sink,
    make_late_sink,
    make_raw_sink,
    make_store_upsert,
)
from pipeline.source import kafka_source
from pipeline.windowing import category_window_agg, store_window_agg

log = logging.getLogger("retail.pipeline")


def build_spark(cfg: Config) -> SparkSession:
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-realtime-pipeline")
        .config("spark.sql.streaming.schemaInference", "true")
        # Ensure executor python workers can import this codebase.
        .config("spark.executorEnv.PYTHONPATH", "/opt/app")
        .getOrCreate()
    )


def build_streams(spark: SparkSession, cfg: Config) -> dict:
    """Assemble the DAG; returns named DataFrames for each branch."""
    raw = kafka_source(spark, cfg)

    parsed = (
        raw.withColumn("e", F.from_json(F.col("payload"), transaction_schema()))
        .withColumn("parse_ok", F.col("e.order_id").isNotNull())
    )

    # 1) Parse failures: not valid JSON, or missing order_id.
    parse_failed = (
        parsed.filter(~F.col("parse_ok"))
        .select(
            F.col("payload").alias("payload"),
            F.col("kafka_ts").alias("kafka_ts"),
            F.col("e.event_time").alias("event_time"),
            F.lit("parse_failed").alias("error_type"),
            F.lit("payload is not valid JSON or order_id is missing").alias("error_message"),
            F.lit("parse_failed").alias("dq_status"),
        )
    )

    ok = parsed.filter(F.col("parse_ok"))
    validated = ok.withColumn("dq_error", dq_error_udf()(F.col("e")))

    # 2) Data-quality failures: valid JSON, rule violations.
    dq_failed = (
        validated.filter(F.col("dq_error").isNotNull())
        .select(
            F.col("payload").alias("payload"),
            F.col("kafka_ts").alias("kafka_ts"),
            F.col("e.event_time").alias("event_time"),
            F.col("dq_error").alias("error_type"),
            F.concat(F.lit("data quality violation(s): "), F.col("dq_error"))
            .alias("error_message"),
            F.col("dq_error").alias("dq_status"),
        )
    )

    # 3) Clean events: flat projection for windowing + side streams.
    clean = (
        validated.filter(F.col("dq_error").isNull())
        .select(
            F.col("e.order_id").alias("order_id"),
            F.col("e.event_time").alias("event_time"),
            F.col("e.store_id").alias("store_id"),
            F.col("e.category").alias("category"),
            F.col("e.quantity").alias("quantity"),
            F.col("e.unit_price").alias("unit_price"),
            F.col("e.revenue").alias("revenue"),
            F.col("e.channel").alias("channel"),
            F.col("e.customer_id").alias("customer_id"),
            F.col("payload").alias("payload"),
            F.col("kafka_ts").alias("kafka_ts"),
        )
        .withColumn(
            "is_late",
            F.expr(
                # NOTE: date_diff takes the unit as a bare keyword, not a string literal.
            f"date_diff(SECOND, event_time, kafka_ts) > {int(cfg.late_lag_threshold_s)}"
            ),
        )
    )

    late = clean.filter(F.col("is_late"))
    dlq = parse_failed.unionAll(dq_failed)

    # 4) Accounting stream: every event, tagged with its DQ outcome.
    accounting = (
        clean.select(F.lit("ok").alias("dq_status"), F.col("kafka_ts"), F.col("event_time"))
        .unionAll(parse_failed.select("dq_status", "kafka_ts", "event_time"))
        .unionAll(dq_failed.select("dq_status", "kafka_ts", "event_time"))
    )

    store_agg = store_window_agg(clean, cfg)
    category_agg = category_window_agg(clean, cfg)

    return {
        "store_agg": store_agg,
        "category_agg": category_agg,
        "clean": clean,
        "late": late,
        "dlq": dlq,
        "accounting": accounting,
    }


def start_queries(df: dict, cfg: Config) -> list:
    cp = cfg.checkpoint_base
    queries = [
        df["store_agg"]
        .writeStream.outputMode("update")
        .foreachBatch(make_store_upsert(cfg))
        .option("checkpointLocation", f"{cp}/store_1m")
        .trigger(processingTime=cfg.batch_duration)
        .start("store-window-metrics"),
        df["category_agg"]
        .writeStream.outputMode("update")
        .foreachBatch(make_category_upsert(cfg))
        .option("checkpointLocation", f"{cp}/cat_5m")
        .trigger(processingTime=cfg.batch_duration)
        .start("category-window-metrics"),
    ]

    if cfg.raw_sink_enabled:
        queries.append(
            df["clean"]
            .writeStream.outputMode("append")
            .foreachBatch(make_raw_sink(cfg))
            .option("checkpointLocation", f"{cp}/raw_events")
            .trigger(processingTime=cfg.batch_duration)
            .start("raw-events")
        )

    queries += [
        df["dlq"]
        .writeStream.outputMode("append")
        .foreachBatch(make_dlq_sink(cfg))
        .option("checkpointLocation", f"{cp}/dlq")
        .trigger(processingTime=cfg.batch_duration)
        .start("dead-letter"),
        df["late"]
        .writeStream.outputMode("append")
        .foreachBatch(make_late_sink(cfg))
        .option("checkpointLocation", f"{cp}/late")
        .trigger(processingTime=cfg.batch_duration)
        .start("late-events"),
        df["accounting"]
        .writeStream.outputMode("append")
        .foreachBatch(make_accounting_sink(cfg))
        .option("checkpointLocation", f"{cp}/accounting")
        .trigger(processingTime=cfg.batch_duration)
        .start("dq-accounting"),
    ]
    return queries


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
    )
    cfg = Config()
    log.info("config: %s", cfg)
    metrics.start(cfg.metrics_port)

    spark = build_spark(cfg)
    df = build_streams(spark, cfg)
    queries = start_queries(df, cfg)
    log.info("started %d streaming queries; awaiting events", len(queries))

    def _shutdown(signum, _frame):
        log.info("received signal %s - stopping queries gracefully", signum)
        for q in queries:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        spark.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    # Block until all queries terminate (SIGTERM triggers graceful stop).
    queries[0].awaitTermination()


if __name__ == "__main__":
    main()
