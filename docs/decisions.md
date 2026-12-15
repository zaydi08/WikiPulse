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
