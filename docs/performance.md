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

## Phase 5: load tests and the store bottleneck

Machine for everything below: Apple M5 Pro (15 cores, 48 GB), Docker Desktop with 8 GB.
The load generator, the services and the databases **share this one laptop**, and the
live stack kept running, so treat these as local results, not cluster capacity.

### Finding the bottleneck

`scripts/bench_pipeline.sh data/recording_60m.jsonl.gz 5 3` publishes the recorded hour
5 times over as different articles (590,440 records) and times how fast each consumer
empties the topic.

| Stage | records/s |
|---|---|
| Replay into Kafka | 217,948 (1 run) |
| Processor (detection) | 225,765 · 225,695 · 228,908 |
| **Store (Postgres)** | **71,289 · 72,264 · 71,675** |

The store was about 3× slower than everything before it. A CPU profile plus
`pg_stat_activity` showed why: one goroutine did everything in turn, and much of the time
it was waiting on small Postgres transactions (231 batches of ~690 rows, 16 ms each).

### The fix, one step at a time

| Change | records/s (3 runs) |
|---|---|
| Baseline: 2,000 records per poll, 1 writer | 72,901 · 74,519 · 73,329 |
| 10,000 records per poll | 92,003 · 92,129 · 91,099 |
| + 2 parallel writers | 109,764 · 109,187 · 104,984 |
| + 4 parallel writers | 118,858 · 121,803 · 121,129 |
| + JSON decoding on 4 goroutines | 208,090 · 204,203 · 209,540 |

**Final check** on a freshly filled topic with the final code: old settings
72,004 · 73,012 · 73,460, new defaults 203,709 · 204,449 · 205,232. Median to median
that is **2.8× faster**. Every configuration stored the same 209,535 rows.

(This baseline already creates the temp table once per connection instead of once per
batch. That alone made little difference: 71,675 to 73,329 median.)

**Why it is still correct:** rows are split by event ID, so two writers in one store never
insert the same key (which could deadlock). Kafka offsets are committed only after *all*
writers have committed; if one fails, the batch is delivered again and existing rows are
skipped. Small live batches still use one writer. 20,000 records per poll measured
~248,000/s, but 10,000 keeps transactions smaller and is already far beyond live traffic.

### API (k6)

`scripts/bench_api.sh [users] 30s`: 40% trending, 30% stats, 15% alerts, 15% article pages,
each user sending requests back to back. The limiter runs but its limit is raised.

| Virtual users | requests/s | median | p95 | p99 | failures |
|---|---|---|---|---|---|
| 50 | 29,982 · 27,782 · 28,419 | 1.3–1.5 ms | 3.1–3.4 ms | 4.4–4.8 ms | 0 |
| 200 | 30,642 | 4.6 ms | 14.3 ms | 21.5 ms | 0 |

Four times the users gave almost no more throughput, only more waiting: ~30k requests/s is
the ceiling of this setup. Trending and stats come from Redis, and article pages use 10
titles, so this is a warm-cache result.

### Live stream (SSE)

`scripts/bench_stream.sh [viewers] [speed]` replays the recorded hour to many viewers.
"Spread" is the time between the first and the last viewer receiving the same edit.

| Viewers | edits/s | messages/s delivered | complete | spread p50 / p95 |
|---|---|---|---|---|
| 1,000 (20× real time) | 294 | 294,483 · 294,273 | 100% · 99.97% | 6 ms / 14–24 ms |
| 5,000 (real time) | 16 | 82,492 | 99.99% | 21 ms / 38 ms |
| 5,000 (20× real time) | 274 | 423,863 | **31%** | 8.3 s / 19.8 s |

The last row is past the limit of one API process plus the test client on one laptop. The
server dropped messages for viewers that fell behind, as designed, and kept running
(696 MB of memory).

### Live delay, from Prometheus

One 2-minute window at 33 events/s, about 4 minutes after a restart, with no backlog.
Percentiles are estimated from histogram buckets.

| | p50 | p95 |
|---|---|---|
| Edit happens → received (all events) | 0.26 s | 0.63 s |
| Edit happens → committed to Postgres (article edits) | 0.29 s | 0.71 s |
| Same, rechecked over 5 minutes (2,794 edits) after the Phase 6 rebuild | 0.30 s | 0.91 s |

### Two problems the load tests found

- **Replay could freeze.** Wikimedia stamped a few log events about 7 minutes in the future
  and the replayer waited for that time to come. The first stream test was really sending
  about 13 edits/s instead of hundreds. Fixed and tested in `cmd/replay/pacer.go`.
- **The same thing could have hurt detection.** A future-dated *article edit* would expire
  every article's window. None was in the recording, but the processor now pulls such
  timestamps back to the present.
