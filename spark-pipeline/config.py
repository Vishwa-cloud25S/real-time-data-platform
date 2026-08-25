"""Environment-driven configuration for the streaming pipeline."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


@dataclass(frozen=True)
class Config:
    # Kafka
    kafka_bootstrap: str = field(
        default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    )
    topic_transactions: str = field(
        default_factory=lambda: os.environ.get("TOPIC_TRANSACTIONS", "retail.transactions")
    )
    topic_dlq: str = field(
        default_factory=lambda: os.environ.get("TOPIC_DLQ", "retail.transactions.dlq")
    )
    topic_late: str = field(
        default_factory=lambda: os.environ.get("TOPIC_LATE", "retail.transactions.late")
    )

    # Postgres
    postgres_dsn: str = field(
        default_factory=lambda: os.environ.get(
            "POSTGRES_DSN", "postgresql://stream:stream@localhost:5432/retail"
        )
    )

    # Streaming semantics
    checkpoint_base: str = field(
        default_factory=lambda: os.environ.get("CHECKPOINT_BASE", "/tmp/spark-checkpoints")
    )
    window_size: str = field(
        default_factory=lambda: os.environ.get("WINDOW_SIZE", "60 seconds")
    )
    category_window: str = field(
        default_factory=lambda: os.environ.get("CATEGORY_WINDOW", "5 minutes")
    )
    watermark: str = field(
        default_factory=lambda: os.environ.get("WATERMARK", "30 seconds")
    )
    late_lag_threshold_s: int = field(
        default_factory=lambda: _int("LATE_LAG_THRESHOLD_S", 30)
    )
    batch_duration: str = field(
        default_factory=lambda: os.environ.get("BATCH_DURATION", "10 seconds")
    )
    startup_mode: str = field(
        default_factory=lambda: os.environ.get("STARTUP_MODE", "earliest")
    )
    raw_sink_enabled: bool = field(
        default_factory=lambda: os.environ.get("RAW_SINK_ENABLED", "true").lower() == "true"
    )

    # Metrics
    metrics_port: int = field(default_factory=lambda: _int("METRICS_PORT", 8090))
