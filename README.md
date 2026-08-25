# Real-Time Retail Data Platform

A complete, production-shaped streaming platform for **real-time retail
transactions**. Synthetic POS/web transactions flow through Kafka into a
PySpark Structured Streaming job that validates, de-duplicates, window-aggregates
and persistently upserts the results into PostgreSQL, behind a FastAPI query
service — with dead-letter handling, late-event isolation, data-quality
accounting, and full Prometheus/Grafana observability.

Everything runs with a single `docker compose up`.

---

## Architecture

```
                       ┌──────────────────────────  Monitoring  ──────────────────────────┐
                       │                                                                  │
                       │  Prometheus  ──────────────►  Grafana                            │
                       │     ▲   ▲   ▲                            (Retail Real-Time       │
                       │     │   │   └── api:8000/metrics          dashboard + tables)    │
                       │     │   └──────────── kafka:9644/public_metrics                  │
                       │     └───────────── spark:8090/metrics                            │
                       │                                                                  │
                       └──────────────────────────────────────────────────────────────────┘

 ┌──────────────┐      ┌─────────────────┐      ┌────────────────────────────────────────────┐
 │   Generator  │  ──► │    Redpanda     │      │        PySpark Structured Streaming        │
 │ (15 events/s │      │  (Kafka API)    │  ──► │                                            │
 │  + bursts,   │      │                 │      │  from_json ─► data-quality rules           │
 │  late/bad/   │      │ retail.         │      │        │                                   │
 │  duplicate   │      │  transactions   │      │        ├── parse/DQ failures ──────────┐   │
 │  events)     │      │ retail.         │      │        │                               ▼   │
 └──────────────┘      │  transactions. │      │        ├── late flag ──────────────┐   ┌──────────────┐
                       │  dlq   ◄────────┼──────┼────────┘  (lag > 30s)             │   │ DLQ topic    │
                       │  late    ◄──────┼──────┼───────────────────────────────────┘   │ + dlq_events │
                       └────────┬────────┘      │        └─► windowed aggregates        │   └──────────────┘
                                │               │             (watermark = 30s)          └──────────────┐
                                │               │            │ 60s × store        5m × category          │
                                ▼               │            ▼                    ▼                    │
                       ┌─────────────────┐      │  idempotent upserts (ON CONFLICT DO UPDATE)            │
                       │    Postgres     │ ◄────┼───────────────────────────────────────────────────────┤
                       │                 │      └───────────────────────────────────────────────────────┘
                       │ store_window_   │
                       │ metrics         │      ┌──────────────────────────────────────────────────┐
                       │ category_window_│      │                FastAPI (:8000)                   │
                       │ metrics         │ ◄─── │ /api/v1/summary  /stores  /categories  /quality  │
                       │ raw_events      │      │ /dlq  /late  /health  /metrics                   │
                       │ late_events     │      └──────────────────────────────────────────────────┘
                       │ dlq_events      │
                       │ dq_summary      │
                       └─────────────────┘
```

### Components

| Service      | Image / code                          | Role |
|--------------|---------------------------------------|------|
| `kafka`      | `redpandadata/redpanda:v26.2.2`       | Kafka-API broker (no ZooKeeper). Topics: `retail.transactions`, `.dlq`, `.late` |
| `kafka-init` | same                                  | One-shot topic provisioning |
| `generator`  | `event-generator/`                    | Synthetic retail transactions: 15 events/s, 90s bursts, ~4% late, ~6% rule-violating, ~2% duplicates |
| `spark`      | `spark-pipeline/` (PySpark 3.5)       | The streaming job: parse → DQ → windowed aggs → idempotent Postgres upserts; side streams for DLQ/late/accounting; Prometheus metrics on :8090 |
| `postgres`   | `postgres:16-alpine`                  | System of record: window metrics, raw event log, DLQ/late audit tables, DQ summary |
| `api`        | `api/` (FastAPI)                      | REST query surface + its own Prometheus metrics |
| `prometheus` | `prom/prometheus:v3.14.0`             | Scrapes spark, api, redpanda |
| `grafana`    | `grafana/grafana:13.2.0`              | Pre-provisioned **"Retail Real-Time Platform"** dashboard (admin/admin) |
| `backfill`   | `spark-pipeline/backfill.py`          | Manual batch job: recomputes closed windows from raw + late events (late-data correction) |

---

## Quickstart

```bash
git clone https://github.com/Vishwa-cloud25S/real-time-data-platform.git
cd real-time-data-platform
docker compose up -d --build
```

Wait ~2–3 minutes for the first complete 60s windows, then:

| What                          | Where |
|-------------------------------|-------|
| Dashboard (Grafana)           | http://localhost:3000  (`admin` / `admin`) |
| Prometheus                    | http://localhost:9090 |
| API docs (Swagger)            | http://localhost:8000/docs |
| Platform summary              | `curl -s localhost:8000/api/v1/summary | python3 -m json.tool` |
| Spark metrics (raw)           | `curl -s localhost:8090/metrics` |
| Tail the DLQ topic            | `make consume-dlq` |
| Tail the late-events topic    | `make consume-late` |
| Health-check everything       | `make verify` |
| Guided demo                   | `bash scripts/demo.sh` |
| Unit tests (no Docker needed) | `make test` |

First-run note: the pipeline starts at `earliest`; with `WINDOW_SIZE=60s` and
`WATERMARK=30s`, a window only closes once the watermark passes its end — so
expect the first persisted rows roughly **90 seconds** after startup, and the
"data freshness" stat to hover around 90–120s (window + watermark, by design).

---

## What this demonstrates (and where)

| Requirement | Implementation | How to verify |
|---|---|---|
| **Kafka** | Redpanda (Kafka API), 3 topics, key-partitioned events, `acks=all` producers | `make topics`; `make consume-dlq`; Grafana redpanda target |
| **PySpark Structured Streaming** | 6 concurrent streaming queries from one Kafka source (`spark-pipeline/main.py`) | `docker compose logs spark`; Prometheus `pipeline_batches_processed_total` |
| **Windowed aggregations** | 60s tumbling windows per store (revenue, orders, AOV, units) + 5m per category (`pipeline/windowing.py`) | `curl localhost:8000/api/v1/stores/latest`; Grafana tables |
| **Checkpointing** | Per-stream `checkpointLocation` on a Docker volume (`/data/checkpoints`); offsets resume after restarts | `docker compose restart spark` → logs show state restored; no data loss or duplicates |
| **Exactly-once / idempotent** | Idempotent `ON CONFLICT ... DO UPDATE` upserts + full window recomputation (never increments) + `UNIQUE(order_id)` raw log (`pipeline/sinks.py`) | Crash demo: `CRASH_DEMO=1 bash scripts/demo.sh`; then `curl localhost:8000/api/v1/stores/latest` — replayed batch changes nothing |
| **Late-arriving events** | Watermark (30s) keeps aggregates correct; events with lag > 30s are also isolated to `retail.transactions.late` + `late_events`; `make backfill` recomputes closed windows including them (`pipeline/sinks.py`, `backfill.py`) | `curl localhost:8000/api/v1/late`; Grafana "Late events/s" + late table |
| **Dead-letter handling** | Parse failures and DQ violations → `retail.transactions.dlq` (source of truth) with error annotation + best-effort PG mirror; `acks=all` + delivery callbacks (`pipeline/sinks.py`) | `curl localhost:8000/api/v1/dlq`; `make consume-dlq`; Grafana DLQ panels |
| **Data quality** | 13 rule codes (completeness, validity, referential, timeliness) in one pure-python module shared by the UDF and tests; per-batch accounting to Prometheus + `dq_summary` (`pipeline/quality.py`) | `curl localhost:8000/api/v1/quality/latest`; Grafana "DQ pass rate" |
| **Docker** | `docker-compose.yml`, 9 services, healthchecks, named volumes, build contexts | `docker compose up -d --build` |
| **PostgreSQL** | Schema with idempotency-enforcing PKs/UNIQUE (`postgres/init.sql`), psycopg3 pool in the API | `make verify` |
| **FastAPI** | Typed endpoints, Pydantic models, connection pooling, request metrics middleware, `/metrics` (`api/`) | `http://localhost:8000/docs` |
| **Prometheus/Grafana** | 3 scrape jobs; 15+ custom pipeline metrics; provisioned datasource + 14-panel dashboard (`monitoring/`) | `http://localhost:3000` |

---

## Deep dives

### Exactly-once semantics (and what "exactly-once" means here)

The honest guarantee chain:

1. **Kafka → Spark**: the Structured Streaming Kafka source tracks offsets per
   stream in its **checkpoint**. On restart, uncommitted micro-batches are
   replayed → at-least-once delivery to the sinks.
2. **Spark → Postgres**: every sink is either
   - an **upsert** on a deterministic key — `store_window_metrics (store_id,
     window_start)`, `category_window_metrics (window_start, category)` — with
     values **recomputed** (sums/counts) rather than accumulated, or
   - an **append with a UNIQUE key** (`raw_events.order_id` →
     `ON CONFLICT DO NOTHING`).

   Replaying any batch therefore converges to the identical table state:
   **at-least-once delivery + idempotent sinks = effectively exactly-once**.
3. **Spark → Kafka (DLQ/late topics)**: `acks=all` producers with delivery
   callbacks; the DLQ topic is the durable source of truth, the Postgres table
   is a best-effort mirror (a DB outage can never block dead-lettering).

Try it: `CRASH_DEMO=1 bash scripts/demo.sh` SIGKILLs the Spark container
mid-stream. On restart it resumes from its checkpoint, replays the last
uncommitted micro-batch, and the upserts silently no-op over the same values.

(If a sink *couldn't* be made idempotent, the alternative is a transactional
sink — e.g. Kafka transactions via `transactional.id` — which is how you'd do
it for a Kafka-to-Kafka exactly-once hop.)

### Windowed aggregation & watermarks

- `withWatermark("event_time", "30 seconds")` tolerates 30s of event-time
  disorder. A 60s window closes when the watermark passes its end, i.e. when
  the newest event seen is > 90s ahead of the window's start.
- Anything still in flight after close is **excluded from aggregates** (the
  correctness property) and, if it had lag > 30s, is already sitting in the
  late topic waiting for `make backfill` to fold it in.
- `approx_count_distinct(order_id)` (HyperLogLog — exact `count(DISTINCT ...)`
  is not supported by Structured Streaming) alongside `count(*)` surfaces
  in-stream duplicates as `pipeline_events_deduplicated_total`. Exact
  deduplication is enforced by `UNIQUE(order_id)` on `raw_events`.

### Late-arriving events: detect → isolate → correct

1. **Detect**: `date_diff('SECONDS', event_time, kafka_ts) > 30`.
2. **Isolate**: clean-but-late events are routed (with `lag_seconds`) to
   `retail.transactions.late` + `late_events` — never dropped, never mixed.
3. **Correct**: `make backfill` recomputes every closed window from
   `raw_events ∪ late_events` (deduped on `order_id`) and upserts. Idempotent,
   safe to run repeatedly.

### Data quality

`pipeline/quality.py::evaluate_event` is a **pure function** (unit-tested
without Spark) applied row-by-row through a UDF. Rule codes:

| Code | Meaning |
|---|---|
| `missing_store_id` / `unknown_store_id` | completeness / referential integrity |
| `missing_quantity` / `invalid_quantity` / `non_positive_quantity` | completeness / type / validity |
| `missing_unit_price` / `invalid_unit_price` / `negative_unit_price` | completeness / type / validity |
| `missing_revenue` / `invalid_revenue` / `negative_revenue` | completeness / type / validity |
| `missing_category` / `unknown_category` | completeness / referential integrity |
| `missing_event_time` | completeness (watermark requires event time) |
| `parse_failed` | not valid JSON / missing `order_id` (upstream of the UDF) |

Violations never block the stream: they're counted (Prometheus + `dq_summary`),
annotated and shipped to the DLQ.

### Monitoring

Pipeline metrics (scrape `spark:8090`):

```
pipeline_events_received_total / _valid_total / _dq_failed_total / _parse_failed_total
pipeline_events_late_total / _deduplicated_total / _produce_failed_total
pipeline_batches_processed_total{sink}
pipeline_postgres_rows_written_total{sink}
pipeline_postgres_batch_duration_seconds{sink}          (histogram)
pipeline_store_revenue_total{store_id}
pipeline_event_lag_seconds / _avg_event_lag_seconds     (gauges)
pipeline_last_event_time_timestamp / _last_window_start_timestamp
```

API metrics (scrape `api:8000/metrics`): `api_requests_total`,
`api_request_duration_seconds`, `api_db_queries_total`,
`api_db_query_duration_seconds`, `api_pipeline_freshness_seconds`.

One subtlety worth knowing: `foreachBatch` sinks run in Spark **executors**,
but Prometheus serves metrics from the **driver**. The sinks therefore POST a
small JSON report to the driver's ingestion endpoint
(`pipeline/metrics.py` → `GET /metrics` + `POST /ingest`) — best-effort, so a
monitoring outage can never stop the pipeline.

---

## API reference

| Method & path | Description |
|---|---|
| `GET /health` | Liveness + DB connectivity |
| `GET /api/v1/summary` | Latest per-store windows, DQ status, freshness, 1h DLQ/late counts |
| `GET /api/v1/stores/latest` | Newest window per store |
| `GET /api/v1/stores/{store_id}/timeseries?minutes=15` | Per-window history for a store |
| `GET /api/v1/categories/latest` | Newest 5-minute window per category |
| `GET /api/v1/quality/latest?minutes=10` | DQ pass rate + per-rule counts |
| `GET /api/v1/dlq?limit=20` | Recent dead-letter events |
| `GET /api/v1/late?limit=20` | Recent late-arriving events |
| `GET /metrics` | Prometheus exposition (API) |
| `GET /docs` | OpenAPI/Swagger UI |

---

## Configuration

All knobs are environment variables (defaults in `docker-compose.yml`;
`.env.example` documents them). The interesting ones:

| Var | Default | Effect |
|---|---|---|
| `WINDOW_SIZE` | `60 seconds` | Store-window length (Spark interval string) |
| `CATEGORY_WINDOW` | `5 minutes` | Category-window length |
| `WATERMARK` | `30 seconds` | Allowed event-time disorder |
| `LATE_LAG_THRESHOLD_S` | `30` | Processing-lag that flags a clean event as late |
| `BATCH_DURATION` | `10 seconds` | Micro-batch trigger |
| `STARTUP_MODE` | `earliest` | First-run offset (`latest` to skip history); checkpoints win afterwards |
| `RAW_SINK_ENABLED` | `true` | Append clean events to `raw_events` (needed for `make backfill`) |
| `EVENTS_PER_SEC` / `LATE_FRACTION` / `BAD_FRACTION` / `DUP_FRACTION` | 15 / 4% / 6% / 2% | Generator load + impurity mix |
| `BURST_EVERY_S` / `BURST_SIZE` | 90 / 80 | Spike simulation |

## Project layout

```
├── docker-compose.yml
├── Makefile
├── .env.example
├── postgres/init.sql                  # schema (PKs that enforce idempotency)
├── event-generator/                   # synthetic transaction source
│   └── generator.py
├── spark-pipeline/                    # the streaming job
│   ├── main.py                        # DAG assembly + 6 streaming queries
│   ├── config.py
│   ├── backfill.py                    # late-data correction (batch, idempotent)
│   └── pipeline/
│       ├── source.py                  # Kafka source
│       ├── quality.py                 # DQ rules (pure python) + schema + UDF
│       ├── windowing.py               # watermark + tumbling windows
│       ├── sinks.py                   # idempotent PG upserts, DLQ/late producers
│       └── metrics.py                 # Prometheus + executor→driver ingestion
├── api/                               # FastAPI query service
│   └── app/
│       ├── main.py  config.py  db.py  metrics.py  schemas.py
│       ├── repository.py
│       └── routers/pipeline.py
├── monitoring/
│   ├── prometheus/prometheus.yml
│   └── grafana/                       # provisioned datasources + dashboard JSON
├── scripts/
│   ├── verify.sh                      # service health checklist
│   └── demo.sh                        # guided walkthrough (+ CRASH_DEMO=1)
└── tests/                             # pytest (no Docker required)
```

## Testing

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install pytest httpx fastapi "psycopg[binary,pool]" prometheus-client
make test
```

- `tests/test_quality.py` — every DQ rule, in isolation.
- `tests/test_generator.py` — every impurity kind the generator emits is
  provably caught by the quality layer (or the JSON parser).
- `tests/test_api.py` — FastAPI TestClient against a stubbed repository:
  routing, serialization, validation (422s), `/metrics`, OpenAPI.

## Running pieces locally (no Docker)

Each component is an ordinary Python program:

```bash
pip install -r spark-pipeline/requirements.txt

# One-time setup (the pip wheel lacks the Kafka connector, same as in Docker):
# either drop the 4 jars from spark-pipeline/Dockerfile into
#   $(python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')
# or add to build_spark() in spark-pipeline/main.py:
#   .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9")

KAFKA_BOOTSTRAP=localhost:9092 POSTGRES_DSN=postgresql://stream:stream@localhost:5432/retail \
  python spark-pipeline/main.py

pip install -r api/requirements.txt
DATABASE_URL=postgresql://stream:stream@localhost:5432/retail \
  uvicorn app.main:app --app-dir api --port 8000
```

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `Failed to find data source: kafka` | The PyPI `pyspark` wheel does not bundle the Kafka connector. The Dockerfile fetches `spark-sql-kafka` + `kafka-clients` into `pyspark/jars/` at build time — if you run outside Docker, add it to your session: `.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9")` |
| No rows in `store_window_metrics` for the first few minutes | Normal — window (60s) + watermark (30s) must elapse; check `docker compose logs spark` |
| Spark container crash-looping | `docker compose logs spark`; first check Postgres health and that topics exist (`make topics`) |
| `dlq` growing fast with `parse_failed` | Generator `BAD_FRACTION`/malformed traffic is working as intended; inspect with `make consume-dlq` |
| "Data freshness" > 2 min | Check `pipeline_event_lag_seconds` (clock skew or a stalled generator) and Spark logs |
| Rebuilding after schema changes | `docker compose down -v` wipes checkpoints + data (a real cluster would need a migration plan) |

## Production considerations (out of scope for the demo, deliberately)

- Replace the local Spark executor with a cluster deployment (YARN/K8s) and
  put checkpoints on shared storage (S3/GCS/HDFS).
- Add **Delta Lake** between Spark and Postgres for replayable, time-travel
  storage; the upsert sinks already mirror that access pattern.
- Kafka transactions for true end-to-end EOS into Kafka sinks; DLQ replay tooling.
- Alerting rules (Prometheus) on DLQ rate, lag, freshness; SLO dashboards.
- Secrets management (the compose file uses demo credentials on purpose).

## License

MIT — see [LICENSE](LICENSE).
