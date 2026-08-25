from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class StoreWindow(BaseModel):
    store_id: str
    window_start: datetime
    window_end: datetime
    revenue: float
    orders: int
    unique_orders: int
    units: int
    avg_order_value: float | None = None


class StoreList(BaseModel):
    stores: list[StoreWindow]


class Timeseries(BaseModel):
    store_id: str
    minutes: int
    windows: list[StoreWindow]


class CategoryWindow(BaseModel):
    window_start: datetime
    window_end: datetime
    category: str
    revenue: float
    orders: int


class CategoryList(BaseModel):
    categories: list[CategoryWindow]


class DqCheck(BaseModel):
    error_type: str
    events: int


class QualitySummary(BaseModel):
    window_minutes: int
    total: int
    passed: int
    pass_rate: float | None = None
    by_check: list[DqCheck]


class DlqRow(BaseModel):
    id: int
    error_type: str
    error_message: str | None = None
    payload: str | None = None
    received_at: datetime


class DlqList(BaseModel):
    events: list[DlqRow]


class LateRow(BaseModel):
    id: int
    order_id: str | None = None
    event_time: datetime | None = None
    store_id: str | None = None
    revenue: float | None = None
    lag_seconds: float | None = None
    received_at: datetime


class LateList(BaseModel):
    events: list[LateRow]


class PipelineStatus(BaseModel):
    data_freshness_seconds: float | None = None
    dlq_events_last_1h: int
    late_events_last_1h: int


class Summary(BaseModel):
    generated_at: datetime
    pipeline: PipelineStatus
    quality: QualitySummary
    stores: list[StoreWindow]


class Health(BaseModel):
    status: str
    db: str
    time: datetime
