#!/usr/bin/env bash
# HTTP load test with k6 against a second, temporary API container with a very high
# rate limit (the limiter still runs, it just never says no). Needs `make up`.
#
# usage: scripts/bench_api.sh [virtual users] [duration]
set -euo pipefail
cd "$(dirname "$0")/.."
trap 'docker rm -f wikipulse-api-load >/dev/null 2>&1 || true' EXIT
docker rm -f wikipulse-api-load >/dev/null 2>&1 || true
docker compose run -d --no-deps --name wikipulse-api-load api -rate-burst 1000000000 -rate-per-sec 1000000000 >/dev/null
sleep 3
docker run --rm --network wikipulse_default -v "$PWD/scripts/k6:/k6:ro" \
  -e BASE=http://wikipulse-api-load:8080 -e VUS="${1:-50}" -e DURATION="${2:-30s}" \
  "grafana/k6:${K6_VERSION:-2.4.0}" run --quiet /k6/api.js
