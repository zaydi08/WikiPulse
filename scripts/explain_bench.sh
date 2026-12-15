#!/usr/bin/env bash
# Times the "article history" query the API will serve (edits per minute for one
# article, last 24 h). Prints the plan once, then the median of N EXPLAIN ANALYZE
# execution times, so before/after comparisons aren't one lucky run.
#
# usage: scripts/explain_bench.sh [title] [runs]
set -euo pipefail
TITLE="${1:-The Voice (American TV series) season 30}"
RUNS="${2:-25}"
PSQL=(docker compose exec -T postgres psql -U wikipulse -d wikipulse -qAt)
ESC=${TITLE//\'/\'\'}

QUERY="SELECT time_bucket('1 minute', event_time) AS minute,
       count(*) FILTER (WHERE NOT is_bot) AS human_edits,
       count(DISTINCT user_name)          AS editors,
       count(*) FILTER (WHERE is_revert)  AS reverts
FROM edits
WHERE wiki = 'enwiki' AND title = '$ESC'
  AND event_time > now() - interval '24 hours'
GROUP BY 1 ORDER BY 1"

echo "== rows in edits: $("${PSQL[@]}" -c 'SELECT count(*) FROM edits')"
echo "== plan:"
"${PSQL[@]}" -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) $QUERY"
times=()
for _ in $(seq "$RUNS"); do
  t=$("${PSQL[@]}" -c "EXPLAIN (ANALYZE, FORMAT JSON) $QUERY" | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["Execution Time"])')
  times+=("$t")
done
printf '%s\n' "${times[@]}" | sort -g | awk -v n="$RUNS" '{a[NR]=$1} END {printf "== execution time over %d runs: median %.3f ms, min %.3f ms, max %.3f ms\n", n, a[int((n+1)/2)], a[1], a[n]}'
