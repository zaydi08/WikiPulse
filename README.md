# WikiPulse

[![CI](https://github.com/zaydi08/WikiPulse/actions/workflows/ci.yml/badge.svg)](https://github.com/zaydi08/WikiPulse/actions/workflows/ci.yml)

**Breaking news, spotted from Wikipedia edits as they happen.**

When something big happens, people rush to update Wikipedia. WikiPulse reads every edit live,
learns how busy each article normally is, and raises an alert when a crowd suddenly shows up.
On 10 December 2026 it flagged Don McLean's death 81 minutes before it was first posted on
Hacker News.

![The WikiPulse dashboard: live edits as moving dots, trending articles and alerts](docs/img/dashboard.png)

## Results

Everything here was measured, on one laptop (Apple M5 Pro) that also ran the load generators.

| | |
|---|---|
| **Alerts that were real events** | **84%** (21 of 25) on a day the detector had never seen, up from 25% |
| **Head start on Hacker News** | 10, 15 and 81 minutes, on the three stories both covered |
| **Edit to database, live** | 0.3 s median, p95 under 1 s |
| **Detection speed** | ~220,000 edits/s; Wikipedia sends about 35/s |
| **Database writer** | 73,000 → 204,000 records/s after optimizing (**2.8×**) |
| **API** | ~28,000 requests/s at 50 users, p95 under 4 ms, no failures |
| **Live viewers** | 5,000 at once in real time, 99.99% of messages delivered |

The accuracy figure comes from one day and 25 alerts, labelled by the AI assistant that helped
build this, so treat it as a first estimate. How it was measured, and its limits:
[docs/evaluation.md](docs/evaluation.md). Every benchmark run: [docs/performance.md](docs/performance.md).

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/), open and running, plus `git`
and `make`. No account or API key is needed.

```bash
git clone https://github.com/zaydi08/WikiPulse.git
cd WikiPulse
make up
```

The first start downloads and builds everything, so it takes a few minutes. Without `make`, run
`docker compose up -d --build` instead.

Then open **http://localhost:8080**. Edits appear right away; alerts take longer, because the
detector first has to learn what normal looks like. `make down` stops everything and keeps the data.
After a long break it replays the last 3 hours, which takes about 5 minutes, then goes live. Edits
older than that are skipped (`WIKIPULSE_MAX_CATCHUP` in `.env` changes this).

The setup is meant for your own computer: the database uses a default password, so don't expose these
ports to the internet.

| Address | What it is |
|---|---|
| http://localhost:8080 | The website |
| http://localhost:8080/api/docs | API documentation |
| http://localhost:3000 | Grafana: speed, delays and backlog, live |
| http://localhost:8081 | Redpanda console, to look at the raw Kafka messages |

## What it detects

- ⚡ **Breaking news:** an article is edited far more than usual, by several different people.
- ⚔️ **Edit war:** two people keep undoing each other.
- 🛡️ **Vandalism:** an article is being vandalised and cleaned up again and again.

Click any article for its edit history, how many people read it, and the edits behind each alert.

![An article's page: edits over time with the alert marked, daily readers, and the latest edits](docs/img/article.png)

## How it works

```mermaid
flowchart LR
  WM["Wikimedia<br/>live edit stream"] --> ING["Ingester"]
  ING --> K[("Kafka<br/>(Redpanda)")]
  K --> PROC["Processor<br/>finds spikes, edit wars,<br/>vandalism"]
  PROC -->|alerts, trending| K
  K --> STORE["Store"]
  STORE --> PG[("PostgreSQL +<br/>TimescaleDB")]
  STORE --> RD[("Redis")]
  PG --> API["API"]
  RD --> API
  K -->|live| API
  API --> WEB["Website"]
  ING & PROC & STORE & API -.-> MON["Prometheus +<br/>Grafana"]
```

Go services, a React and TypeScript website, and one `docker compose` file.

**Finding a spike.** For each article the processor compares edits in the last 10 minutes with
that article's own normal rate, using a Poisson z-score: `(actual − expected) / √expected`. An
alert also needs at least 5 edits from 3 people, with nobody making more than half. Bots don't
count, and neither do reverts or the edits they undo. That last rule is what took accuracy from
25% to 84%.

**Surviving crashes.** Kafka positions are saved only after the database commit, so a crash
repeats some edits but never skips one. Every edit and alert has a fixed ID, so repeats change
nothing. After a restart the processor rebuilds its memory from the last 24 hours of Kafka.

**Staying fast with many viewers.** Every browser has its own small buffer. A slow one misses
messages instead of holding up everyone else.

The reasoning behind each choice is in [docs/decisions.md](docs/decisions.md).

## Tests and operations

```bash
make test               # unit tests, no Docker needed
make test-integration   # adds real Postgres and Redis (after make up)
make e2e                # real incidents through the whole pipeline, each edit delivered twice
make k8s-up             # the whole system on a local Kubernetes cluster (needs kind and kubectl)
make help               # everything else, including the load tests
```

GitHub Actions runs the unit, integration, end-to-end and website checks on every push. On
Kubernetes the API scales from 2 to 6 copies under load. The processor runs as a single copy for
now, because each one builds the full trending list.

![Grafana: throughput, delay, Kafka backlog and database write time](docs/img/grafana.png)

## Where things are

| Folder | What's inside |
|---|---|
| `cmd/` | The programs: `ingester`, `processor`, `store`, `api`, plus `replay` and a load tester |
| `internal/detect/` | The detection rules |
| `internal/` (rest) | Stream client, Kafka, storage, API, metrics |
| `web/` | The website |
| `deploy/` | Kubernetes, Prometheus and Grafana configuration |
| `scripts/` | Benchmarks, the end-to-end test and the accuracy evaluation |
| `testdata/` | Real recorded edits used by the tests, and the accuracy labels |
| `docs/` | [Evaluation](docs/evaluation.md), [performance](docs/performance.md), [decisions](docs/decisions.md), [interview notes](docs/interview.md) |

Settings are environment variables, listed in [.env.example](.env.example). The defaults work as they are.

Data comes from [Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams)
and the Wikimedia Pageviews API. WikiPulse is not affiliated with the Wikimedia Foundation.
