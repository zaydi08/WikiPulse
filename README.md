# WikiPulse

Real-time breaking-news detection from Wikipedia edits.

WikiPulse listens to every edit on every Wikimedia wiki as it happens and flags
articles whose edit rate suddenly spikes (breaking events), edit wars, and
vandalism bursts.

> **Status: Phase 1 of 6.** The Go ingester connects to the live stream, survives
> disconnects without losing events, prints edits, and records the stream to a
> file for tests. Kafka, detection, storage, API and dashboard come next.

## Quick start

Needs Go 1.25+ (`brew install go`).

```bash
make test      # unit tests (no network; uses the recorded sample)
make run       # live English Wikipedia edits scroll by; Ctrl+C to stop
make record N=5000   # save 5000 raw events to data/recording.jsonl.gz
```

Optional: `cp .env.example .env` to change settings (which wikis to print,
contact info in the User-Agent, log level).

## How the ingester works

```mermaid
flowchart LR
  WM["stream.wikimedia.org<br/>/v2/stream/recentchange<br/>(Server-Sent Events)"] -->|HTTP stream| C[SSE client<br/>reconnect + backoff]
  C --> P[parse + drop canaries]
  P --> OUT[print edits<br/>Phase 2: Kafka]
  C -. last event id .-> CP[(checkpoint file)]
  CP -. Last-Event-ID on reconnect .-> C
  C -->|raw events| R[(recording .jsonl.gz)]
```

- **Resume without gaps.** Every event carries an `id` (its position in
  Wikimedia's Kafka topics). We remember the last one and send it back as the
  `Last-Event-ID` header on reconnect, so the server continues exactly after it.
  It is also saved to `data/ingester.checkpoint` every 5 s, so restarting the
  process resumes too.
- **Expect disconnects.** Wikimedia closes every connection after 15 minutes, and
  networks drop. The client reconnects forever with capped exponential backoff
  plus jitter, and treats 30 s of silence as a dead connection.
- **Fail fast on our own mistakes.** A 4xx such as 403 (bad User-Agent) stops the
  ingester instead of hammering Wikimedia with retries; 429/5xx are retried.
- **Recorded data for tests.** `testdata/recentchange_sample.jsonl.gz` is 3,000
  real events. Tests replay it so they are deterministic and run offline.

See [docs/decisions.md](docs/decisions.md) for what was verified in Wikimedia's
docs and why the code is shaped this way.

## Layout

```
cmd/ingester/        entry point: flags/env config, printing, stats, recording
internal/sse/        SSE parser + resilient client (reconnect, Last-Event-ID, backoff)
internal/wiki/       recentchange event model
internal/recorder/   JSONL(.gz) record + replay
internal/checkpoint/ atomic save/load of the stream position
testdata/            recorded live stream sample
```
