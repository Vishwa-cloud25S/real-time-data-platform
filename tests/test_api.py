"""API tests: FastAPI TestClient with the repository layer stubbed.

No database or Docker required - the repository functions are monkeypatched
with canned data, so we validate routing, serialization and the metrics
endpoint end to end.
"""
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

import app.repository as repo
from app.main import app

NOW = datetime(2026, 8, 25, 12, 0, 0, tzinfo=timezone.utc)

STORE_A = {
    "store_id": "store-01",
    "window_start": NOW,
    "window_end": NOW + timedelta(seconds=60),
    "revenue": 123.45,
    "orders": 3,
    "unique_orders": 3,
    "units": 4,
    "avg_order_value": 41.15,
}
STORE_B = {
    "store_id": "store-02",
    "window_start": NOW,
    "window_end": NOW + timedelta(seconds=60),
    "revenue": 67.80,
    "orders": 2,
    "unique_orders": 2,
    "units": 3,
    "avg_order_value": 33.90,
}
CATEGORY = {
    "window_start": NOW - timedelta(minutes=5),
    "window_end": NOW,
    "category": "grocery",
    "revenue": 10.0,
    "orders": 1,
}
QUALITY = {
    "window_minutes": 10,
    "total": 100,
    "passed": 94,
    "pass_rate": 0.94,
    "by_check": [
        {"error_type": "ok", "events": 94},
        {"error_type": "negative_quantity", "events": 4},
        {"error_type": "parse_failed", "events": 2},
    ],
}
DLQ_ROW = {
    "id": 1,
    "error_type": "negative_quantity",
    "error_message": "data quality violation(s): non_positive_quantity",
    "payload": '{"order_id": "ord-x", "quantity": -1}',
    "received_at": NOW,
}
LATE_ROW = {
    "id": 1,
    "order_id": "ord-late-1",
    "event_time": NOW - timedelta(minutes=3),
    "store_id": "store-03",
    "revenue": 22.10,
    "lag_seconds": 180.4,
    "received_at": NOW,
}


@pytest.fixture()
def client(monkeypatch):
    monkeypatch.setattr(repo, "db_ok", lambda: True)
    monkeypatch.setattr(repo, "latest_store_metrics", lambda: [STORE_A, STORE_B])
    monkeypatch.setattr(
        repo, "store_timeseries", lambda store_id, minutes: [STORE_A]
    )
    monkeypatch.setattr(repo, "latest_category_metrics", lambda: [CATEGORY])
    monkeypatch.setattr(repo, "quality_summary", lambda minutes=10: QUALITY)
    monkeypatch.setattr(repo, "dlq_recent", lambda limit=20: [DLQ_ROW])
    monkeypatch.setattr(repo, "late_recent", lambda limit=20: [LATE_ROW])
    monkeypatch.setattr(repo, "dlq_count_since", lambda interval="1 hour": 5)
    monkeypatch.setattr(repo, "late_count_since", lambda interval="1 hour": 9)
    monkeypatch.setattr(repo, "pipeline_freshness_seconds", lambda: 42.0)
    with TestClient(app) as c:
        yield c


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["db"] == "up"


def test_summary(client):
    r = client.get("/api/v1/summary")
    assert r.status_code == 200
    body = r.json()
    assert body["pipeline"]["data_freshness_seconds"] == 42.0
    assert body["pipeline"]["dlq_events_last_1h"] == 5
    assert body["pipeline"]["late_events_last_1h"] == 9
    assert body["quality"]["pass_rate"] == 0.94
    assert [s["store_id"] for s in body["stores"]] == ["store-01", "store-02"]


def test_stores_latest(client):
    r = client.get("/api/v1/stores/latest")
    assert r.status_code == 200
    stores = r.json()["stores"]
    assert len(stores) == 2
    assert stores[0]["revenue"] == 123.45
    assert stores[0]["unique_orders"] == 3


def test_store_timeseries(client):
    r = client.get("/api/v1/stores/store-01/timeseries?minutes=15")
    assert r.status_code == 200
    body = r.json()
    assert body["store_id"] == "store-01"
    assert body["minutes"] == 15
    assert body["windows"][0]["store_id"] == "store-01"


def test_store_timeseries_rejects_bad_range(client):
    assert client.get("/api/v1/stores/store-01/timeseries?minutes=0").status_code == 422


def test_store_timeseries_sql_covers_store_window_fields():
    """Guard: rows from the *real* query must satisfy the StoreWindow model,
    where store_id is required. The client fixture above stubs
    store_timeseries with a dict that already contains store_id, so a
    missing column in the SQL would only surface as a live HTTP 500."""
    import inspect

    src = inspect.getsource(repo.store_timeseries)
    select_clause = src.split("FROM")[0]
    for field in (
        "store_id",
        "window_start",
        "window_end",
        "revenue",
        "orders",
        "unique_orders",
        "units",
    ):
        assert field in select_clause, (
            f"store_timeseries SQL is missing required StoreWindow field: {field}"
        )


def test_categories_latest(client):
    r = client.get("/api/v1/categories/latest")
    assert r.status_code == 200
    assert r.json()["categories"][0]["category"] == "grocery"


def test_quality_latest(client):
    r = client.get("/api/v1/quality/latest")
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 100
    assert body["passed"] == 94
    assert body["by_check"][0]["error_type"] == "ok"


def test_dlq_endpoint(client):
    r = client.get("/api/v1/dlq?limit=5")
    assert r.status_code == 200
    events = r.json()["events"]
    assert events[0]["error_type"] == "negative_quantity"
    assert "non_positive_quantity" in events[0]["error_message"]


def test_late_endpoint(client):
    r = client.get("/api/v1/late?limit=5")
    assert r.status_code == 200
    events = r.json()["events"]
    assert events[0]["order_id"] == "ord-late-1"
    assert events[0]["lag_seconds"] == pytest.approx(180.4)


def test_metrics_endpoint(client):
    r = client.get("/metrics")
    assert r.status_code == 200
    assert "api_requests_total" in r.text
    assert "api_pipeline_freshness" in r.text


def test_openapi_docs_available(client):
    r = client.get("/openapi.json")
    assert r.status_code == 200
    assert "/api/v1/summary" in r.json()["paths"]
