"""Tests for the event generator: realism + controlled impurity.

Asserts that every impurity kind the generator can emit is actually caught by
the data-quality layer (or the JSON parser), i.e. the demo's "bad" paths are
genuinely bad.
"""
import json
import random
from datetime import datetime, timezone

from conftest import load_generator_module
from pipeline.quality import evaluate_event

gen = load_generator_module()
NOW = datetime(2026, 8, 25, 12, 0, 0, tzinfo=timezone.utc)


def _rng(seed: int = 7) -> random.Random:
    return random.Random(seed)


def test_normal_event_is_valid_and_wellformed():
    ev = gen.random_event(_rng(), NOW)
    assert evaluate_event(ev) == []
    assert ev["store_id"] in gen.STORES
    assert ev["category"] in gen.CATEGORY_PRICES
    assert ev["quantity"] > 0
    assert ev["unit_price"] > 0
    assert ev["revenue"] == round(ev["unit_price"] * ev["quantity"], 2)
    assert ev["order_id"].startswith("ord-")
    # event_time is parseable ISO-8601 UTC
    parsed = datetime.fromisoformat(ev["event_time"].replace("Z", "+00:00"))
    assert parsed.tzinfo is not None


def test_late_event_is_backdated_beyond_threshold():
    ev = gen.make_late(_rng(), NOW)
    parsed = datetime.fromisoformat(ev["event_time"].replace("Z", "+00:00"))
    lag = (NOW - parsed).total_seconds()
    assert 40 < lag <= 305
    # still a *valid* event (only the timestamp is old)
    assert evaluate_event(ev) == []


def test_duplicate_reuses_order_id():
    first = gen.random_event(_rng(), NOW)
    dup = gen.make_duplicate(first)
    assert dup["order_id"] == first["order_id"]
    assert dup == first  # exact resend -> idempotency path in the pipeline


def test_bad_kinds_are_all_caught_by_quality_rules():
    cases = {
        "missing_store": "missing_store_id",
        "negative_quantity": "non_positive_quantity",
        "negative_price": "negative_unit_price",
        "unknown_store": "unknown_store_id",
    }
    for kind, expected_code in cases.items():
        payload = gen.make_bad(_rng(), NOW, kind)
        parsed = json.loads(payload)  # must still be valid JSON
        assert expected_code in evaluate_event(parsed), kind


def test_bad_type_quantity_is_caught():
    payload = gen.make_bad(_rng(), NOW, "bad_type")
    parsed = json.loads(payload)
    errs = evaluate_event(parsed)
    # pure-python check sees the string; after Spark's from_json it becomes
    # NULL and is reported as missing - both are DQ rule codes.
    assert {"invalid_quantity", "missing_quantity"} & set(errs)


def test_malformed_payload_is_unparseable():
    payload = gen.make_bad(_rng(), NOW, "malformed")
    try:
        json.loads(payload)
        raise AssertionError("malformed payload unexpectedly parsed")
    except json.JSONDecodeError:
        pass


def test_choose_kind_distribution_is_sane():
    rng = _rng(99)
    kinds = [gen.choose_kind(rng, 0.0, 0.0, 0.0) for _ in range(1000)]
    assert set(kinds) == {"normal"}
    kinds = [gen.choose_kind(rng, 1.0, 0.0, 0.0) for _ in range(100)]
    assert set(kinds) == {"late"}
    kinds = {gen.choose_kind(rng, 0.0, 1.0, 0.0) for _ in range(200)}
    assert kinds <= set(gen.BAD_KINDS)
