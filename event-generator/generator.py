#!/usr/bin/env python3
"""Realistic retail transaction event generator.

Sends a steady stream of retail transaction events to the main Kafka topic
and deliberately injects controlled "impurity" so that every data-handling
path in the pipeline is exercised:

  normal     valid transaction                          (the majority)
  late       valid transaction with backdated event_time
             (simulates delayed POS uploads / backfills)
  malformed  broken JSON                                (parse failure -> DLQ)
  bad        valid JSON violating a data-quality rule   (-> DLQ)
  duplicate  exact resend of a recent event             (idempotency path)

Tunables (env vars): KAFKA_BOOTSTRAP, TOPIC, EVENTS_PER_SEC, LATE_FRACTION,
BAD_FRACTION, DUP_FRACTION, BURST_EVERY_S, BURST_SIZE.
"""
from __future__ import annotations

import json
import logging
import os
import random
import time
from collections import deque
from datetime import datetime, timedelta, timezone

log = logging.getLogger("generator")

STORES = ["store-01", "store-02", "store-03", "store-04", "store-05"]
# category -> (min_unit_price, max_unit_price)
CATEGORY_PRICES = {
    "electronics": (40.0, 1200.0),
    "grocery": (2.0, 45.0),
    "apparel": (15.0, 250.0),
    "home": (10.0, 380.0),
    "toys": (5.0, 90.0),
}
CHANNELS = ["web", "mobile", "pos"]
CUSTOMERS = [f"cust-{i:04d}" for i in range(500)]
BAD_KINDS = [
    "malformed",
    "missing_store",
    "negative_quantity",
    "negative_price",
    "unknown_store",
    "bad_type",
]


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def iso_z(dt: datetime) -> str:
    """ISO-8601 UTC with millisecond precision and a 'Z' suffix."""
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def random_event(rng: random.Random, now: datetime) -> dict:
    """One plausible retail transaction."""
    category = rng.choice(list(CATEGORY_PRICES))
    low, high = CATEGORY_PRICES[category]
    quantity = rng.randint(1, 8 if category == "grocery" else 4)
    unit_price = round(rng.uniform(low, high), 2)
    return {
        "order_id": f"ord-{rng.getrandbits(64):016x}",
        "event_time": iso_z(now),
        "store_id": rng.choice(STORES),
        "category": category,
        "channel": rng.choice(CHANNELS),
        "customer_id": rng.choice(CUSTOMERS),
        "quantity": quantity,
        "unit_price": unit_price,
        "revenue": round(unit_price * quantity, 2),
    }


def make_late(rng: random.Random, now: datetime) -> dict:
    """Valid event whose event_time is 45s..5min in the past."""
    ev = random_event(rng, now)
    ev["event_time"] = iso_z(now - timedelta(seconds=rng.uniform(45, 300)))
    return ev


def make_bad(rng: random.Random, now: datetime, kind: str) -> str:
    """Return a raw payload string (NOT a dict) for the given impurity kind."""
    base = random_event(rng, now)
    if kind == "malformed":
        return json.dumps(base)[:40]  # truncated JSON -> parse failure
    if kind == "missing_store":
        base.pop("store_id")
        return json.dumps(base)
    if kind == "negative_quantity":
        base["quantity"] = -base["quantity"]
        base["revenue"] = -base["revenue"]
        return json.dumps(base)
    if kind == "negative_price":
        base["unit_price"] = -abs(base["unit_price"])
        base["revenue"] = -abs(base["revenue"])
        return json.dumps(base)
    if kind == "unknown_store":
        base["store_id"] = "store-99"
        return json.dumps(base)
    if kind == "bad_type":
        base["quantity"] = "three"
        return json.dumps(base)
    raise ValueError(f"unknown bad kind: {kind}")


def make_duplicate(previous: dict) -> dict:
    """Exact resend of a previously sent event (same order_id)."""
    return dict(previous)


def choose_kind(rng: random.Random, late_f: float, bad_f: float, dup_f: float) -> str:
    r = rng.random()
    if r < late_f:
        return "late"
    if r < late_f + bad_f:
        return rng.choice(BAD_KINDS)
    if r < late_f + bad_f + dup_f:
        return "duplicate"
    return "normal"


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s generator :: %(message)s",
    )
    # Deferred import: keeps this module importable (and testable) without
    # librdkafka installed.
    from confluent_kafka import Producer

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.environ.get("TOPIC", "retail.transactions")
    rate = _env_float("EVENTS_PER_SEC", 15.0)
    late_f = _env_float("LATE_FRACTION", 0.04)
    bad_f = _env_float("BAD_FRACTION", 0.06)
    dup_f = _env_float("DUP_FRACTION", 0.02)
    burst_every = _env_float("BURST_EVERY_S", 90.0)
    burst_size = int(_env_float("BURST_SIZE", 80.0))

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "retries": 5,
            "linger.ms": "5",
        }
    )
    rng = random.Random()
    recent: deque[dict] = deque(maxlen=100)
    counts = {k: 0 for k in ["normal", "late", *BAD_KINDS, "duplicate"]}
    sent = 0
    last_burst = time.monotonic()
    log.info(
        "sending to %s@%s at %.1f events/s (late=%.0f%% bad=%.0f%% dup=%.0f%%)",
        topic, bootstrap, rate, late_f * 100, bad_f * 100, dup_f * 100,
    )

    def produce(key: str, value: str) -> None:
        producer.produce(topic, key=key, value=value.encode("utf-8"))
        producer.poll(0)

    while True:
        now = datetime.now(timezone.utc)
        kind = choose_kind(rng, late_f, bad_f, dup_f)
        ev: dict | None = None
        if kind == "normal":
            ev = random_event(rng, now)
            payload = json.dumps(ev)
            recent.append(ev)
        elif kind == "late":
            ev = make_late(rng, now)
            payload = json.dumps(ev)
        elif kind == "duplicate" and recent:
            ev = make_duplicate(recent[-1])
            payload = json.dumps(ev)
        elif kind == "duplicate":
            # Nothing to duplicate yet - fall back to a normal event.
            ev = random_event(rng, now)
            payload = json.dumps(ev)
            recent.append(ev)
            kind = "normal"
        else:
            payload = make_bad(rng, now, kind)
        key = ev["order_id"] if ev is not None else "bad-event"
        counts[kind] += 1
        produce(key, payload)
        sent += 1

        # Periodic traffic burst (simulates a promo / checkout spike).
        if time.monotonic() - last_burst >= burst_every:
            for _ in range(burst_size):
                b = random_event(rng, now)
                recent.append(b)
                produce(b["order_id"], json.dumps(b))
                sent += 1
                counts["normal"] += 1
            log.info("burst: +%d events (total=%d)", burst_size, sent)
            last_burst = time.monotonic()

        if sent % 200 == 0:
            log.info(
                "sent=%d mix=%s", sent, {k: v for k, v in counts.items() if v}
            )
        time.sleep(1.0 / rate)


if __name__ == "__main__":
    main()
