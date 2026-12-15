# Performance log

Every number here came from a command in this repo, run on Zayd's MacBook (Apple
Silicon, Docker Desktop). Each entry says how to reproduce it.

## Phase 3: article-history query, before and after an index

**Query** (what the API's article page will run): human edits, editors and reverts
per minute for one article over the last 24 hours.

```sql
SELECT time_bucket('1 minute', event_time) AS minute,
       count(*) FILTER (WHERE NOT is_bot), count(DISTINCT user_name),
       count(*) FILTER (WHERE is_revert)
FROM edits
WHERE wiki = 'enwiki' AND title = 'The Voice (American TV series) season 30'
  AND event_time > now() - interval '24 hours'
GROUP BY 1 ORDER BY 1;
```

**Data:** ~59k rows in `edits` (about 1.5 hours of article edits from all wikis: the
live stack plus the recorded hour). Reproduce with `scripts/explain_bench.sh`
(median of 25 `EXPLAIN ANALYZE` runs).

| | Before (migration 001) | After (migration 002) |
|---|---|---|
| Plan | Seq Scan on the day's chunk | Index Scan on `edits_article_time_idx` |
| Rows read to return 18 | 58,848 (58,830 "removed by filter") | 18 |
| Buffers touched | 1,774 (~14 MB) | 21 |
| Median execution time | **3.069 ms** | **0.166 ms** (18.5× faster) |
| Min / max | 2.815 / 3.388 ms | 0.154 / 0.195 ms |

**Fix:** `CREATE INDEX edits_article_time_idx ON edits (wiki, title, event_time DESC)`
(`internal/store/migrations/002_article_history_index.sql`). Equality columns come
first, then the range column, so the answer is one contiguous slice of the index.

**Why it matters more than 3 ms suggests:** the seq scan reads every row of the chunk,
so its cost grows with total traffic. At the measured ~11 article edits/s, a day's
chunk is ~1M rows, about 16× what we tested here. The index lookup's cost depends
only on how many edits that one article has.

**Cost of the index (write side):** bulk-loading the recorded hour (41,907 article
edits) into an empty database, 3 runs each:

| | rows/s (3 runs) |
|---|---|
| Without the index | 28,989 · 29,361 · 29,314 |
| With the index | 27,426 · 28,163 · 28,169 |

About 3–4% slower writes, versus a live need of ~11 rows/s: an easy trade.
