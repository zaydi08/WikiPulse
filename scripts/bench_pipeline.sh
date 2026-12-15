#!/usr/bin/env bash
# Measures how fast the processor and the store can drain a Kafka backlog.
# Uses its own topics (bench.*) and database (wikipulse_bench) on the running
# stack, so live data is never touched. Needs `make up` and a recording.
#
# usage: scripts/bench_pipeline.sh [recording] [copies] [runs]
set -euo pipefail
cd "$(dirname "$0")/.."
FILE="${1:-data/recording_60m.jsonl.gz}"
COPIES="${2:-5}"
RUNS="${3:-3}"
export KAFKA_TOPIC_PREFIX=bench.
PG=postgres://wikipulse:${POSTGRES_PASSWORD:-wikipulse}@localhost:5432
rpk() { docker compose exec -T redpanda rpk "$@"; }
sql() { docker compose exec -T postgres psql -U wikipulse -d postgres -qAtc "$1"; }

go build -o bin/ ./cmd/...
if [[ -z "${SKIP_FILL:-}" ]]; then
  rpk topic delete bench.wiki.recentchange bench.wiki.detections bench.wiki.trending >/dev/null 2>&1 || true
  sleep 2
  ./bin/replay -file "$FILE" -copies "$COPIES" 2>&1 | grep -E "complete|failed"
fi
for i in $(seq "$RUNS"); do
  ./bin/processor -drain -warmup 87600h -group "bench-proc-$RANDOM$i" 2>&1 | grep -oE 'drain complete.*|level=ERROR.*' | sed "s/^/processor run $i: /"
done
for i in $(seq "$RUNS"); do
  sql "DROP DATABASE IF EXISTS wikipulse_bench WITH (FORCE)"; sql "CREATE DATABASE wikipulse_bench"
  ./bin/store -drain -group "bench-store-$RANDOM$i" -redis localhost:6379/13 -pg "$PG/wikipulse_bench?sslmode=disable" ${STORE_ARGS:-} 2>&1 | grep -oE 'drain complete.*|level=ERROR.*' | sed "s/^/store run $i: /"
done
