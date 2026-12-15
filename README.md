# WikiPulse

Real-time breaking-news detection from Wikipedia edits.

WikiPulse listens to every edit on every Wikimedia wiki as it happens and flags
articles whose edit rate suddenly spikes (breaking events), edit wars, and
vandalism bursts.

> **Status: Phase 5 of 6.** Live ingestion into Kafka (Redpanda), a stream
> processor that detects spikes, edit wars and vandalism bursts, PostgreSQL
> (TimescaleDB) storage, a Redis trending list, a REST + live-streaming API and
> a live website all run with one command, with Prometheus + Grafana monitoring
> and measured load tests. Evaluation, CI and Kubernetes come next.

## Quick start

Needs Docker Desktop. For running pieces outside Docker, Go 1.26+ (`brew install go`).

```bash
make up        # start everything, then open http://localhost:8080
make logs      # watch edits flow in and SPIKE / VANDALISM / EDIT_WAR alerts appear
make psql      # SQL shell: try  SELECT kind, title, started_at FROM detections ORDER BY last_at DESC;
make down      # stop everything (data volumes are kept)
```

Then open **http://localhost:8080**. That's the WikiPulse website:

- **The pulse:** every English Wikipedia edit of the last 60 seconds as a moving dot
  (height = bytes added or removed; orange = a revert). Hover a dot, click to open the article.
- **Trending now:** articles ranked by how many *different people* are editing them in the
  last 10 minutes. Rows slide when the ranking changes and glow when they are spiking.
- **Alerts:** breaking-news spikes, edit wars and vandalism bursts, each with one
  plain-English sentence on why it fired.
- **Article view:** click any title for edits per minute (alerts marked), 30 days of
  Wikipedia pageviews, the incidents, and the latest edits with links to their diffs.

The API is documented at http://localhost:8080/api/docs (OpenAPI 3.1). The Redpanda
console at http://localhost:8081 is a third-party admin tool for peeking at the raw Kafka topics.

Grafana at **http://localhost:3000** (no login) shows throughput, Kafka backlog, how long an
edit takes to reach the database, API latency and alerts, all live.

Other useful targets (`make help` lists all):

```bash
make test                       # unit tests, offline, race detector on
make test-integration           # + tests against the real Postgres and Redis (after make up)
make web-dev                    # website with hot reload on http://localhost:5173 (needs Node 20+)
make explain                    # time the article-history query (EXPLAIN ANALYZE, median of 25)
make run                        # print live English Wikipedia edits in your terminal
make record N=5000              # save 5000 raw events to data/recording.jsonl.gz
make process-file FILE=...      # run spike detection over a recording, as fast as possible
make replay FILE=... SPEED=10   # publish a recording into Kafka at 10x real time (0 = max)
```

## Architecture (so far)

```mermaid
flowchart LR
  WM["Wikimedia EventStreams<br/>recentchange (SSE)"] -->|"HTTP stream,<br/>Last-Event-ID resume"| ING[Ingester<br/>Go]
  ING -->|"key = wiki:title<br/>idempotent producer"| T1[("wiki.recentchange<br/>6 partitions")]
  ING -. acked position .-> CP[(checkpoint)]
  T1 --> PROC[Processor<br/>Go: windows + baseline + z-score]
  PROC --> T2[(wiki.detections)]
  PROC --> T3[(wiki.trending)]
  T1 --> STORE[Store<br/>Go: commit offsets<br/>after DB commit]
  T2 --> STORE
  T3 --> STORE
  STORE -->|"COPY + ON CONFLICT<br/>upserts"| PG[("PostgreSQL + TimescaleDB<br/>edits hypertable, detections")]
  STORE -->|"sorted sets,<br/>atomic RENAME"| RD[("Redis<br/>live trending")]
  REC[(recordings<br/>.jsonl.gz)] -->|replay| T1
  REC -->|offline mode| PROC
```

### Ingester
- **Resume without gaps.** Each event's `id` is its stream position. On reconnect we
  send it back as `Last-Event-ID` and the server continues right after it. Proof from
  our own run: a recording made while the laptop slept for ~42 of 63 minutes still
  has no gap longer than 0.5 s in event time.
- **Never checkpoint past an un-acked event.** Kafka acks can return out of order,
  so the checkpoint only advances over a contiguous prefix of acked events
  (`internal/kafka/acktracker.go`). A crash at worst re-sends a few events; it
  never skips one.
- **Expect disconnects.** Wikimedia closes connections every 15 min; the client
  reconnects with jittered exponential backoff and treats 30 s of silence as dead.

### Processor and spike detection
Per article (`internal/detect`):
1. **Current rate:** human edits in a sliding 10-minute window.
2. **Normal rate:** an exponentially decayed count (time constant 6 h) of edits
   that have left the window, so a burst can't inflate its own baseline.
3. **Score:** Poisson z-score `(k − λ) / √λ`, λ = edits the baseline expects per
   window (floored at 0.5 for articles with no history).
4. **Gates against false positives:** ≥ 5 edits, ≥ 3 distinct editors, no single
   editor with more than 50% of the edits, and bot edits ignored.
5. **Dedup:** one alert per spike (stable `alert_id`); new peaks update it; a new
   alert needs 30 quiet minutes.

**Edit wars and vandalism** (`internal/detect/conflict.go`) are built from reverts,
which we recognise from edit summaries (Undo, Rollback, RedWarn, Interceptor,
ClueBot NG…). *Edit war:* ≥ 3 reverts between two people within an hour, with both
of them reverting the other. *Vandalism burst:* ≥ 3 vandalism-cleanup reverts on one
article in 30 minutes.

Everything runs on event time, so replaying a recording 4,000× faster gives the same
alerts as running live. State is in memory; on start or rebalance the processor
re-reads the last 24 h of Kafka (seconds of work) to rebuild its windows, and deterministic alert
IDs make re-detected spikes harmless.

### Measured so far (Phase 2)
From `make process-file` over a 63-minute live recording (118,090 events, all wikis), on a MacBook:

| Metric | Value |
|---|---|
| Live stream rate | ~29–35 events/s across all wikis |
| Processor offline throughput (parse + detect, 1 core) | 143,245 events/s (≈4,576× real time) |
| Human article edits on enwiki in that hour | 3,803 (2,923 bot edits skipped) |
| Spike alerts opened | 2 |

Detection quality is not measured yet; Phase 6 does that properly with hand labels.

### Storage (Phase 3)
- `edits`: a TimescaleDB hypertable with one chunk per day; primary key
  `(event_id, event_time)` makes re-delivered events no-ops.
- `detections`: one row per incident, upserted by `alert_id`; it only moves forward in time.
- The store service commits Kafka offsets only after Postgres commits. Measured bulk
  insert: ~28k rows/s. Adding an index on `(wiki, title, event_time DESC)` cut the
  article-history query from **3.07 ms to 0.17 ms** (median of 25 runs); see
  [docs/performance.md](docs/performance.md).

### API and website (Phase 4)
- Go standard library HTTP server: `GET /api/v1/{trending,detections,article,stats}` and
  `GET /api/v1/stream`, a Server-Sent Events stream of edits, alerts and trending updates.
  SSE, not WebSockets: the data only flows server → browser, and SSE reconnects by itself.
- Each browser gets its own small buffer; a slow client loses messages instead of slowing
  everyone else down (tested).
- Rate limit: a token bucket in Redis (Lua script, so check-and-take is atomic across API
  replicas), 60-request burst then 10/s per IP. If Redis is down it lets requests through.
- Article pageviews come from the Wikimedia Pageviews API, cached in Redis for 6 hours.
- The website is React + TypeScript + Vite, built into static files the Go API serves,
  so there is one server and one port. The pulse is drawn on a `<canvas>` because
  hundreds of moving dots at 60 fps would be too many DOM nodes.

### Monitoring and load tests (Phase 5)
Measured on one laptop (Apple M5 Pro) that also ran the load generators. Methods, every run
and caveats are in [docs/performance.md](docs/performance.md).

| | Result |
|---|---|
| Database writer, before and after optimizing | ~73,000 → ~204,000 Kafka records/s (**2.8×**) |
| Spike, edit-war and vandalism detection | ~220,000 records/s (live traffic is ~30–40/s) |
| API, 50 concurrent users, warm cache | ~28,000–30,000 requests/s, p95 3.1–3.4 ms, 0 failures |
| Edit happens → stored in Postgres, live | p50 ~0.3 s, p95 ~0.7 s (one 2-minute window) |
| Live stream, 1,000 viewers | ~294,000 messages/s delivered, at least 99.97% complete |

See [docs/decisions.md](docs/decisions.md) for verified facts about Wikimedia's
stream and the reasoning behind each design choice.

## Layout

```
cmd/ingester/        SSE → Kafka (+ print / record)
cmd/processor/       Kafka → spike detection → alerts + trending (or -file offline mode)
cmd/replay/          recording → Kafka at any speed
cmd/store/           Kafka → Postgres + Redis (or -load a recording)
cmd/api/             REST + SSE API, serves the website
cmd/ssebench/        live-stream load tester
internal/metrics/    Prometheus metrics + pprof
deploy/              Prometheus and Grafana configuration
internal/api/        handlers, SSE hub, rate limiter, pageviews, OpenAPI spec
web/                 the website (React + TypeScript + Vite)
internal/store/      Postgres access + embedded SQL migrations
internal/live/       Redis trending sorted sets
scripts/             benchmarks (explain_bench.sh)
internal/sse/        SSE parser + resilient client (reconnect, Last-Event-ID, backoff)
internal/detect/     spike detector + edit-war/vandalism detector
internal/kafka/      topics, producer settings, ack tracker
internal/wiki/       recentchange event model, revert-summary parser
internal/recorder/   JSONL(.gz) record + read
internal/checkpoint/ atomic save/load of the stream position
testdata/            3,000-event live sample used by tests
```
