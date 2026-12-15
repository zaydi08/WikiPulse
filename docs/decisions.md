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
