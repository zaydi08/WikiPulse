# Design decisions and verified facts

## What Wikimedia's docs say (checked 2026-12-14)

Sources: [EventStreams HTTP Service](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service),
[Wikimedia User-Agent policy](https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy),
[recentchange schema](https://schema.wikimedia.org/#!/primary/jsonschema/mediawiki/recentchange).

| Topic | Fact | What we do |
|---|---|---|
| Endpoint | `https://stream.wikimedia.org/v2/stream/recentchange` | default `WIKIPULSE_STREAM_URL` |
| Event `id` | JSON array of `{topic, partition, timestamp\|offset}` for each topic-partition (two datacenters: eqiad, codfw) | store it as an opaque string; send it back verbatim |
| Resume | `Last-Event-ID` header, or `?since=<timestamp>` | header on every reconnect + checkpoint file |
| History | kept "likely between 7 and 31 days" | a checkpoint older than that cannot fully resume |
| Timeouts | connections are closed after **15 minutes** | reconnect is a normal path, not an error |
| Filtering | no server-side filtering | filter by `wiki` client-side |
| Canary events | synthetic events several times an hour; docs say discard `meta.domain == "canary"` | dropped and counted |
| Scale | service is meant for small-scale external tools | one connection only, backoff on errors |
| User-Agent | required; generic UAs (curl, python-urllib) may get **403**. Format `<client>/<version> (<contact>) <library>/<version>`, include "bot" for automated clients | `WikiPulse-bot/0.1.0 (<contact>) Go-net-http/<go version>`; contact via `WIKIPULSE_CONTACT` |
| `Api-User-Agent` | only for browser JavaScript, which can't set User-Agent | not used (server-side client) |

Observed in our own recording (3,000 events, 2026-12-15 01:09 UTC):
`edit` 2,123, `categorize` 663, `new` 136, `log` 78; 1,268 were article
(namespace 0) edits or creations. Logged-out editors now appear as
**temporary accounts** named like `~2026-65144-19`, not IP addresses. Phase 3's
"anonymous edit" rule must recognise that pattern.

## Why these choices

- **Go for the ingester.** One static binary, cheap goroutines, and a standard
  library HTTP client good enough that we need no SSE dependency. Writing the
  SSE parser ourselves (about 100 lines) also lets us control line-size limits
  and resume behaviour, and it's a good interview talking point.
- **Our own SSE parser, per the WHATWG spec.** Handles `\n`, `\r\n` and `\r`
  line endings, multi-line `data:`, comments (`:ok` heartbeat), sticky `id`, and
  `retry:`. Line limit raised to 8 MiB because Go's default scanner limit
  (64 KiB) would crash on a large event.
- **Full-jitter exponential backoff** (0.5 s doubling to a 30 s cap). Jitter stops
  many clients from reconnecting in lockstep after an outage.
- **Idle timeout (30 s).** A half-dead TCP connection can sit silently for a
  long time; if no bytes arrive for 30 s we reconnect. Busy wikis produce
  dozens of events per second, so 30 s of silence means something is wrong.
- **Atomic checkpoint writes** (temp file + rename), so a crash can never leave
  a corrupt checkpoint.
- **Record raw bytes, not parsed structs.** Recordings keep the exact JSON, so
  when we decode more fields later, old recordings still work.

## Phase 2: Kafka + stream processing

- **Redpanda instead of Apache Kafka locally.** Same wire protocol, so the code is
  plain Kafka code, but it's one binary with no ZooKeeper or JVM: it starts in seconds
  and runs in 1 GB of RAM. Pinned to `v26.1.2`, Console `v3.7.3`.
- **franz-go client.** Pure Go, fast, and idempotent producing is on by default.
- **Key = `wiki:title`.** All edits to one article go to one partition, in order. A
  processor instance therefore owns whole articles, with no shared state, which is
  what lets us scale processors horizontally later (Kubernetes, Phase 6).
- **At-least-once, end to end.** The producer waits for `acks=all`; idempotence
  removes duplicates from the producer's own retries; the ingester checkpoint only
  covers events Kafka has acked; and the detector skips event IDs it has already seen
  (bounded memory of 200k IDs). Alert IDs are a hash of article + start time, so
  re-processing produces the same ID and Phase 3's database write is an upsert.
- **Don't put the event time in the Kafka record timestamp.** franz-go measures its
  delivery timeout from the record timestamp, so records stamped with an old event
  time expired before being sent. Replaying a recording exposed it; live, it would have
  bitten any catch-up after more than 2 minutes of downtime. Event time stays in the JSON.
- **Event time, not wall-clock time.** Windows and baselines move with the edits'
  own timestamps. That makes replays deterministic and lets tests run hours of data in
  a second.
- **Poisson z-score.** Edit counts behave roughly like a Poisson process, where the
  variance equals the mean, so `√λ` is the natural noise level. It's simple to
  explain and compute. The floor on λ (0.5) stops cold-start articles from producing
  infinite scores; the real gate for those is "≥5 edits from ≥3 people".

### Tuning note (from the 63-minute recording, 01:24–02:27 UTC on 2026-12-15)
The first version raised 4 alerts. Reading the edits behind them:
- *The Voice (American TV series) season 30*: the finale aired that night and several
  editors were updating it live. **A real event.**
- *Piling*: a vandal and two reverts. That's a vandalism burst, not news (Phase 3 rule).
- *Graduation* (twice): mostly one temporary account editing all evening, plus a few
  others; the second alert also contains a rollback.

So we added a principled gate: **no single editor may account for more than 50% of
the window's edits** (a crowd reacting to news looks different from one busy editor).
Result: 4 → 2 alerts, keeping The Voice. One hour of data is far too little to claim
precision; Phase 6 measures it on a hand-labelled sample.

### Mac sleep is real
The "60-minute" recording took 63 minutes of wall-clock time but the process was only
awake for 21 minutes of it: the laptop slept. Go's timers pause during sleep on macOS,
and on wake the TCP connection was dead, so the 30 s idle timeout fired and the client
resumed with `Last-Event-ID`. The server replayed the missed edits (we logged a burst
of ~190 events/s while catching up), and the recording ended up with no gap longer
than 0.5 s.

## Phase 3: storage, edit wars, vandalism

- **Reverts come from edit summaries.** The stream has no "this is a revert" flag.
  Every revert tool writes a recognisable summary that links the reverted editor's
  contributions ("Undid revision … by [[Special:Contributions/X|X]]", "Rollback
  edit(s) by …", RedWarn, Interceptor, ClueBot NG). The parser was written against
  the real summaries in our recorded hour. "Restored revision N by X" names the author
  being restored *to*, so for those we infer the reverted editor as whoever edited last.
- **Edit war = two-way reverts.** At least 3 reverts between one pair of human editors
  within an hour, with *both* of them reverting the other. One-sided reverting is
  normal review. Reverts labelled as vandalism, made by bots, or of logged-out editors
  don't count: fighting a vandal isn't a war.
- **Vandalism burst** = at least 3 cleanup reverts on one article in 30 minutes. A
  revert counts as cleanup if the reverter said so ("vandalism", "disruptive",
  "non-constructive"…), the reverter is a bot, or the reverted editor was logged out.
- **Honest base rate.** In the recorded hour there were 111 reverts on English
  Wikipedia and *no* incident met these thresholds. Even at 2 reverts only two weak
  candidates appeared. Shortly after going live, the stack caught a clear one: a
  temporary account editing *Word (disambiguation)* again and again, reverted by three
  different patrollers within 3 minutes.
- **TimescaleDB hypertable for edits.** Time-ordered, append-only data, mostly queried
  by recent time ranges. Daily chunks keep "last 24 h" queries on one chunk, and
  retention becomes "drop old chunks", not a giant DELETE.
- **Idempotent writes everywhere.** Edits use `ON CONFLICT DO NOTHING` on
  `(event_id, event_time)`. Detections are upserts that only move forward
  (`WHERE EXCLUDED.last_at > detections.last_at`), so a late or duplicate message can't
  roll a row back or inflate its update count.
- **Commit Kafka offsets after the DB commit.** Auto-commit is off and rebalances are
  blocked while a batch is in flight. A crash between the two steps means Kafka
  re-delivers, and the idempotent writes absorb it (tested: re-inserting a batch writes 0 rows).
- **COPY into a temp table, then INSERT … SELECT … ON CONFLICT.** COPY is Postgres's
  fastest bulk path but can't skip duplicates by itself; the two-step keeps both
  benefits. Measured ~29k rows/s for the recorded hour, single connection.
- **Redis for "right now".** The trending list is a sorted set per wiki (score = edits
  in the window), rebuilt under a temp key and swapped in with `RENAME`, so readers
  never see a half-written list and stale articles vanish. Keys expire after 10 minutes
  if the pipeline stops.
- **Index added from evidence, not guesswork.** See [performance.md](performance.md):
  the article-history query went from a full chunk scan (3.07 ms median) to an index
  scan (0.17 ms).

## Phase 4: API, live push, website

- **SSE over WebSockets.** Data only flows server → browser. SSE is plain HTTP,
  works through proxies, and the browser's `EventSource` reconnects on its own.
  WebSockets would add a protocol and reconnect logic for no benefit here.
- **Fan-out with per-client buffers.** The API reads Kafka once (no consumer group,
  starting at the newest message, since a live view does not need history) and
  copies each message to every browser's buffer. A full buffer drops that client's
  message instead of blocking: one slow phone must not stall every viewer.
- **Rate limiting in Redis, not in memory.** With several API replicas behind a load
  balancer, an in-memory limiter would give each client N× the limit. The token
  bucket is one Lua script so read-refill-take is atomic. It fails open: losing
  Redis should degrade protection, not take the site down.
- **Trending ranks people, not saves.** One editor saving 7 times is not news;
  3 people each editing once might be. Score = editors × 1000 + edits.
- **One server for the site.** Vite builds static files; the Go API serves them with
  an SPA fallback. One port, one container, no CORS.
- **Pageviews as a second signal.** Edits measure what writers do; pageviews measure
  what readers do. Fetched on demand per article and cached for 6 h, because the
  daily numbers only change once a day.

## Phase 5: monitoring and load testing

- **Metrics on their own port (:9100), inside the Docker network only.** It also serves
  Go's profiler, which should never be public. Grafana and Prometheus listen on 127.0.0.1.
- **Consumer lag from fetch responses.** Kafka returns each partition's end offset with
  every fetch, so measuring lag costs no extra requests.
- **No article titles as labels.** Every distinct label value is a new time series;
  millions of titles would overwhelm Prometheus.
- **Delay is measured from the edit itself** (Wikimedia's timestamp), because that's what a
  user feels. It includes Wikimedia's own delay.
- **Benchmarks use their own topics, database and Redis db** on the running stack
  (`KAFKA_TOPIC_PREFIX=bench.`), so they don't mix with live data.

## Phase 6: evaluation, CI, Kubernetes

- **Undone edits are not news.** Reverts, and the edits they undo, no longer count toward a
  spike. Found on one day, measured on another: precision went from 25% to 84%
  ([evaluation.md](evaluation.md)).
- **Develop on one day, score on another.** Tuning and scoring on the same day would measure
  how well the rule memorised that day.
- **Wikimedia's history arrives out of order.** `?since=` replays one stream per data centre,
  and the quiet one can run days ahead of the busy one. Backfills are sorted before scoring.
- **24 hours of warmup.** With 30 minutes, a restart in the middle of an incident gave it a new
  ID and a duplicate alert. The processor now re-reads a day of Kafka, which takes seconds.
- **One processor replica.** Each builds the whole trending list, so two would each publish half.
  The API scales out; the processor would need a merge step first.
- **Migrations take a database lock**, because Kubernetes starts several pods at once.
