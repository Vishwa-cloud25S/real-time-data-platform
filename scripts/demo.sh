#!/usr/bin/env bash
# Guided demo of the platform: waits for data, then walks through each
# capability (aggregates, data quality, DLQ, late events, idempotency).
#
# Usage:  bash scripts/demo.sh            normal demo
#         CRASH_DEMO=1 bash scripts/demo.sh   also kills Spark mid-stream to
#                                             demonstrate checkpoint recovery
set -uo pipefail

API="${API_BASE:-http://localhost:8000}"
SPARK_METRICS="${SPARK_METRICS_BASE:-http://localhost:8090}"
j() { python3 -m json.tool 2>/dev/null || cat; }

banner() { echo; echo "=================================================="; echo "== $1"; echo "=================================================="; }

banner "1/7 waiting for the API to be healthy (first window takes ~2-3 min)"
for i in $(seq 1 120); do
  if curl -sf "$API/health" 2>/dev/null | grep -q '"db": *"up"'; then
    echo "API is up."; break
  fi
  sleep 5
done
curl -s "$API/health" | j

banner "2/7 platform summary (latest per-store window, DQ, freshness)"
curl -s "$API/api/v1/summary" | j

sleep 45

banner "3/7 store-level 60s windowed aggregates (last 15 min, store-01)"
curl -s "$API/api/v1/stores/store-01/timeseries?minutes=15" | j

banner "4/7 data quality: pass rate + per-rule counts (last 10 min)"
curl -s "$API/api/v1/quality/latest" | j

banner "5/7 dead-letter queue: most recent rejected events"
curl -s "$API/api/v1/dlq?limit=5" | j
echo "(also inspectable on Kafka:  make consume-dlq)"

banner "6/7 late-arriving events: flagged, isolated, auditable"
curl -s "$API/api/v1/late?limit=5" | j
echo "(also inspectable on Kafka:  make consume-late)"
echo "(correct their numbers:      make backfill)"

banner "7/7 pipeline metrics (Prometheus, scraped from :8090)"
curl -s "$SPARK_METRICS/metrics" | grep -E '^pipeline_(events|event_lag|last_)' | head -20

if [ "${CRASH_DEMO:-0}" = "1" ]; then
  banner "EXTRA: crash recovery - killing Spark mid-stream (SIGKILL)"
  echo "state before crash:"
  curl -s "$API/api/v1/stores/latest" | j | head -20
  docker compose kill -s KILL spark
  sleep 3
  docker compose start spark
  echo "Spark is restarting; it will RESUME FROM ITS LAST CHECKPOINT."
  echo "Watch:  docker compose logs -f spark"
  echo "After ~2 min, run:  curl -s $API/api/v1/stores/latest | j"
  echo "The replayed micro-batch is upserted idempotently - same numbers, no duplicates."
fi

echo
echo "Demo complete. Dashboards: Grafana http://localhost:3000 (admin/admin)"
echo "                        API docs http://localhost:8000/docs"
echo "                        Prometheus http://localhost:9090"
