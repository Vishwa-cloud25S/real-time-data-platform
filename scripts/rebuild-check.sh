#!/usr/bin/env bash
# rebuild-check.sh -- one-line rebuild + full diagnostics.
#
# Use this instead of pasting a multi-line block: some terminals mangle
# multi-line pastes (stray [200~ escape codes), which silently skips the
# build step.
#
# What it does (takes ~6-9 minutes total):
#   1. prints the current commit (must be the latest one I pushed)
#   2. docker compose up -d --build  (rebuilds images, restarts changed services)
#   3. waits 90s for the Spark JVM to start
#   4. prints container status (including exited one-shot services)
#   5. prints Kafka topics (expect 3)
#   6. prints the Spark log tail (the lines that matter)
set -uo pipefail
cd "$(dirname "$0")/.."

echo "=================================================="
echo "[1/6] current commit"
echo "=================================================="
git log --oneline -1

echo
echo "=================================================="
echo "[2/6] docker compose up -d --build   (4-7 min)"
echo "=================================================="
docker compose up -d --build

echo
echo "=================================================="
echo "[3/6] waiting 90s for Spark to start"
echo "=================================================="
sleep 90

echo
echo "=================================================="
echo "[4/6] container status"
echo "=================================================="
docker compose ps -a

echo
echo "=================================================="
echo "[5/6] Kafka topics (expect 3 lines under NAME)"
echo "=================================================="
docker compose exec -T kafka rpk topic list --brokers kafka:9092

echo
echo "=================================================="
echo "[6/6] Spark log tail (the lines that matter)"
echo "=================================================="
docker compose logs --tail=30 spark

echo
echo "=== rebuild-check complete ==="
