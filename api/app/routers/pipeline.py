from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Query

import app.repository as repo
from app import schemas

router = APIRouter(tags=["pipeline"])


@router.get("/health", response_model=schemas.Health)
def health() -> dict:
    """Liveness + database connectivity."""
    try:
        ok = repo.db_ok()
    except Exception:  # noqa: BLE001
        ok = False
    return {
        "status": "ok" if ok else "degraded",
        "db": "up" if ok else "down",
        "time": datetime.now(timezone.utc),
    }


@router.get("/api/v1/summary", response_model=schemas.Summary)
def summary() -> dict:
    """One-call overview: latest per-store windows, DQ status, freshness."""
    return {
        "generated_at": datetime.now(timezone.utc),
        "pipeline": {
            "data_freshness_seconds": repo.pipeline_freshness_seconds(),
            "dlq_events_last_1h": repo.dlq_count_since("1 hour"),
            "late_events_last_1h": repo.late_count_since("1 hour"),
        },
        "quality": repo.quality_summary(10),
        "stores": repo.latest_store_metrics(),
    }


@router.get("/api/v1/stores/latest", response_model=schemas.StoreList)
def stores_latest() -> dict:
    return {"stores": repo.latest_store_metrics()}


@router.get(
    "/api/v1/stores/{store_id}/timeseries", response_model=schemas.Timeseries
)
def store_timeseries(store_id: str, minutes: int = Query(15, ge=1, le=1440)) -> dict:
    return {
        "store_id": store_id,
        "minutes": minutes,
        "windows": repo.store_timeseries(store_id, minutes),
    }


@router.get("/api/v1/categories/latest", response_model=schemas.CategoryList)
def categories_latest() -> dict:
    return {"categories": repo.latest_category_metrics()}


@router.get("/api/v1/quality/latest", response_model=schemas.QualitySummary)
def quality_latest(minutes: int = Query(10, ge=1, le=1440)) -> dict:
    return repo.quality_summary(minutes)


@router.get("/api/v1/dlq", response_model=schemas.DlqList)
def dlq(limit: int = Query(20, ge=1, le=200)) -> dict:
    return {"events": repo.dlq_recent(limit)}


@router.get("/api/v1/late", response_model=schemas.LateList)
def late(limit: int = Query(20, ge=1, le=200)) -> dict:
    return {"events": repo.late_recent(limit)}
