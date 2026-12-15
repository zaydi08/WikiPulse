#!/usr/bin/env bash
# End-to-end test: replay real incidents through Kafka -> processor -> store ->
# Postgres/Redis -> API, then check the API reports exactly the expected alerts.
# Needs Redpanda, Postgres and Redis (docker compose up -d --wait redpanda postgres redis).
# Every run uses its own topics and database, so live data is never touched.
set -euo pipefail
cd "$(dirname "$0")/.."
ID="e2e$(date +%s)"
export KAFKA_TOPIC_PREFIX="$ID."
export DATABASE_URL="postgres://wikipulse:${POSTGRES_PASSWORD:-wikipulse}@localhost:5432/$ID?sslmode=disable"
export REDIS_ADDR=localhost:6379/12
API=http://127.0.0.1:8098
LOGS=$(mktemp -d)
fail() { echo "E2E FAILED: $*"; tail -n 20 "$LOGS"/*.log; exit 1; }

go build -o bin/ ./cmd/...
docker compose exec -T postgres psql -U wikipulse -d postgres -qc "CREATE DATABASE $ID"

./bin/replay -file testdata/incidents.jsonl.gz >"$LOGS/replay.log" 2>&1 || fail replay
# Run the consumers twice with new groups: the second pass re-delivers every
# message, as after a crash, and must change nothing.
for pass in 1 2; do
  ./bin/processor -drain -warmup 87600h -group "$ID-p$pass" >"$LOGS/processor$pass.log" 2>&1 || fail processor
  ./bin/store -drain -group "$ID-s$pass" >"$LOGS/store$pass.log" 2>&1 || fail store
done

RATE_ARGS=(-addr 127.0.0.1:8098 -web "")
./bin/api "${RATE_ARGS[@]}" >"$LOGS/api.log" 2>&1 & PID=$!
trap 'kill $PID 2>/dev/null || true' EXIT
for _ in $(seq 30); do curl -sf "$API/readyz" >/dev/null && break; sleep 0.5; done

count() { curl -sf "$API/api/v1/detections?limit=200&kind=$1" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["detections"]))'; }
check() { [[ "$2" == "$3" ]] && echo "ok   $1 = $2" || fail "$1 = $2, want $3"; }
check "breaking-news alerts" "$(count spike)" 4
check "vandalism alerts" "$(count vandalism)" 5
check "edit wars" "$(count edit_war)" 0
check "edits stored (each once)" "$(docker compose exec -T postgres psql -U wikipulse -d "$ID" -qAtc 'SELECT count(*) FROM edits')" 219
check "missing title gives" "$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/article")" 400
echo "E2E PASSED"
