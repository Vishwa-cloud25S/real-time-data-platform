"""Unit tests for the data-quality rules (pure python, no Spark needed)."""
from pipeline.quality import KNOWN_CATEGORIES, KNOWN_STORES, evaluate_event


def base_event(**overrides) -> dict:
    e = {
        "order_id": "ord-1",
        "event_time": "2026-08-25T10:00:00Z",
        "store_id": "store-01",
        "category": "grocery",
        "channel": "web",
        "customer_id": "cust-0001",
        "quantity": 2,
        "unit_price": 12.5,
        "revenue": 25.0,
    }
    e.update(overrides)
    return e


def test_valid_event_has_no_violations():
    assert evaluate_event(base_event()) == []


def test_missing_store_id():
    assert "missing_store_id" in evaluate_event(base_event(store_id=None))
    assert "missing_store_id" in evaluate_event(base_event(store_id="  "))


def test_unknown_store_id():
    assert "unknown_store_id" in evaluate_event(base_event(store_id="store-99"))


def test_known_stores_covered():
    assert {"store-01", "store-05"} <= KNOWN_STORES
    assert {"electronics", "grocery"} <= KNOWN_CATEGORIES


def test_zero_and_negative_quantity():
    assert "non_positive_quantity" in evaluate_event(base_event(quantity=0))
    assert "non_positive_quantity" in evaluate_event(base_event(quantity=-3))


def test_invalid_quantity_type():
    assert "invalid_quantity" in evaluate_event(base_event(quantity="three"))
    assert "invalid_quantity" in evaluate_event(base_event(quantity=None)) or \
        "missing_quantity" in evaluate_event(base_event(quantity=None))


def test_missing_quantity():
    assert "missing_quantity" in evaluate_event(base_event(quantity=None))


def test_negative_unit_price():
    assert "negative_unit_price" in evaluate_event(base_event(unit_price=-9.99))


def test_negative_revenue():
    assert "negative_revenue" in evaluate_event(base_event(revenue=-1.0))


def test_missing_unit_price_and_revenue():
    errs = evaluate_event(base_event(unit_price=None, revenue=None))
    assert "missing_unit_price" in errs
    assert "missing_revenue" in errs


def test_unknown_category():
    assert "unknown_category" in evaluate_event(base_event(category="gizmos"))


def test_missing_event_time():
    assert "missing_event_time" in evaluate_event(base_event(event_time=None))
    assert "missing_event_time" in evaluate_event(base_event(event_time=""))


def test_multiple_violations_all_reported():
    errs = set(evaluate_event(base_event(store_id="store-99", quantity=-1, revenue=-5)))
    assert {"unknown_store_id", "non_positive_quantity", "negative_revenue"} <= errs


def test_datetime_event_time_accepted():
    from datetime import datetime, timezone

    e = base_event()
    e["event_time"] = datetime(2026, 8, 25, 10, 0, tzinfo=timezone.utc)
    assert evaluate_event(e) == []
