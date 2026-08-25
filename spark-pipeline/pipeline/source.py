"""Kafka source for the streaming pipeline."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def kafka_source(spark, cfg) -> DataFrame:
    """Unstructured Kafka source, flattened to (payload, kafka_ts, offsets).

    `kafka_ts` is the broker message timestamp (production time); the delta
    against the event's own `event_time` is our end-to-end lag signal.

    Note: `kafka.auto.offset.reset` is NOT a valid Structured Streaming
    option (the source manages offsets internally via its checkpoint), and
    `kafka.group.id` is deliberately left unset so each of the 6 streaming
    queries gets its own derived consumer group instead of sharing one.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap)
        .option("subscribe", cfg.topic_transactions)
        .option("startingOffsets", cfg.startup_mode)  # honored on first run;
        .option("failOnDataLoss", "false")            # checkpoints resume after
        .option("maxOffsetsPerTrigger", "10000")
        .load()
        .select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("payload"),
            F.col("timestamp").alias("kafka_ts"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
    )
