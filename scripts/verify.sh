#!/usr/bin/env bash
# Health-check every service in the platform. Exits non-zero on first failure.
set -uo pipefail

BASE_API="${API_BASE:-http://localhost:8000}"
BASE_SPARK="${SPARK_METRICS_BASE:-http://localhost:8090}"
BASE_PROM="${PROM_BASE:-http://localhost:9090}"
BASE_GRAFANA="${GRAFANA_BASE:-http://localhost:3000}"
NET="${NET:-realtime-retail_default}"

pass=0
fail=0

check() {
  local name="$1"; shift
  if "$@" >/dev/null 2>&1; then
    echo "  [PASS] $name"
    pass=$((pass + 1))
  else
    echo "  [FAIL] $name"
    fail=$((fail + 1))
  fi
}

echo "=== Retail real-time platform: service health ==="

check "API /health (db up)" \
  bash -c "curl -sf $BASE_API/health | grep -q '\"db\": *\"up\"'"
check "API /metrics (prometheus)" \
  bash -c "curl -sf $BASE_API/metrics | grep -q 'api_requests_total'"
check "Spark pipeline /metrics" \
  bash -c "curl -sf $BASE_SPARK/metrics | grep -q 'pipeline_events_received_total'"
check "Prometheus targets up (>=3)" \
  bash -c "curl -sf $BASE_PROM/api/v1/targets | python3 -c 'import json,sys; t=json.load(sys.stdin)[\"data\"][\"activeTargets\"]; assert len(t) >= 3, t'"
check "Grafana /api/health" \
  bash -c "curl -sf $BASE_GRAFANA/api/health | grep -q '\"database\": *\"ok\"'"
check "Grafana dashboard provisioned" \
  bash -c "curl -sf -u admin:admin $BASE_GRAFANA/api/search | grep -q 'Retail Real-Time Platform'"
check "Postgres reachable" \
  bash -c "docker run --rm --network $NET postgres:16-alpine pg_isready -h postgres -U stream -d retail"

# Runs rpk INSIDE the running kafka container (the redpanda image has a
# custom entrypoint, so a one-shot `docker run ... rpk` would not work).
kafka_topics_ok() {
  local out
  out=$(docker compose exec -T kafka rpk topic list --brokers kafka:9092 2>/dev/null) || return 1
  printf '%s\n' "$out" | grep -q 'retail.transactions' || return 1
  printf '%s\n' "$out" | grep -q 'retail.transactions.dlq' || return 1
  printf '%s\n' "$out" | grep -q 'retail.transactions.late'
}
check "Kafka topics exist" kafka_topics_ok

echo
echo "result: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
