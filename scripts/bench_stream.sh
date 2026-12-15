#!/usr/bin/env bash
# Live-stream fan-out test: replays the recorded hour faster than real time onto
# bench.* topics, into a temporary API on :8099, with many simultaneous viewers.
#
# usage: scripts/bench_stream.sh [clients] [replay speed] [recording]
set -euo pipefail
cd "$(dirname "$0")/.."
ulimit -n 20000
export KAFKA_TOPIC_PREFIX=bench.
go build -o bin/ ./cmd/...
LOG_LEVEL=warn ./bin/api -addr 127.0.0.1:8099 -metrics 127.0.0.1:9198 -web "" -wikis "" -redis localhost:6379/13 & API=$!
sleep 2
./bin/replay -speed "${2:-20}" -file "${3:-data/recording_60m.jsonl.gz}" >/dev/null 2>&1 & REPLAY=$!
trap 'kill $API $REPLAY 2>/dev/null || true' EXIT
./bin/ssebench -url http://127.0.0.1:8099/api/v1/stream -clients "${1:-1000}" -duration 20s
curl -s 127.0.0.1:9198/metrics | grep -E '^(wikipulse_sse_(sent|dropped)_total|process_resident_memory_bytes)'
