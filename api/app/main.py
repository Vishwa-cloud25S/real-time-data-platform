from __future__ import annotations

import logging
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import metrics, repository
from app.routers import pipeline as pipeline_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s retail-api :: %(message)s",
)
log = logging.getLogger("retail-api")


def _freshness_loop() -> None:
    """Background gauge: how stale the persisted aggregates are."""
    while True:
        try:
            value = repository.pipeline_freshness_seconds()
            if value is not None and value >= 0:
                metrics.pipeline_freshness.set(value)
        except Exception:  # noqa: BLE001 - never kill the loop
            pass
        time.sleep(15)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    thread = threading.Thread(target=_freshness_loop, name="freshness", daemon=True)
    thread.start()
    log.info("API started")
    yield


app = FastAPI(
    title="Retail Real-Time Platform API",
    version="1.0.0",
    description=(
        "Query surface for the Kafka -> PySpark Structured Streaming -> "
        "Postgres platform. Interactive docs at /docs."
    ),
    lifespan=lifespan,
)
app.include_router(pipeline_router.router)


@app.middleware("http")
async def request_metrics(request: Request, call_next):
    started = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    path = route.path if route is not None else request.url.path
    elapsed = time.perf_counter() - started
    metrics.api_requests.labels(
        method=request.method, path=path, status=str(response.status_code)
    ).inc()
    metrics.api_request_duration.labels(method=request.method, path=path).observe(elapsed)
    return response


@app.get("/metrics", include_in_schema=False)
def metrics_endpoint() -> PlainTextResponse:
    """Prometheus exposition for the API itself (also scraped by Prometheus)."""
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
