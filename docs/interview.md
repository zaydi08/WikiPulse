# Talking about WikiPulse

## Resume bullets

- Built a real-time breaking-news detector in **Go, Kafka, TimescaleDB, Redis and React** that
  processes every live Wikipedia edit, with a median **0.3 s** from edit to database.
- Raised alert precision **from 25% to 84%** on an unseen day (84,547 edits, 25 labelled alerts)
  by finding that most false alarms were vandalism clean-up; flagged 3 stories **10 to 81 minutes**
  before their first Hacker News post.
- Made the database writer **2.8× faster** (73K to 204K records/s on one laptop) with parallel
  decoding and sharded bulk writes, and served **28K+ API requests/s at under 4 ms p95**.
- Designed for failure: at-least-once delivery with idempotent writes, checked by an end-to-end
  test that delivers every event twice; shipped with **CI, Prometheus/Grafana and Kubernetes
  autoscaling** (2 to 6 API replicas under load).

Keep "on one laptop" in. It is what was measured, and an interviewer will ask.

## Two-minute demo

Before: `make up`, wait a minute, open http://localhost:8080 and http://localhost:3000.

1. **0:00, the pulse.** "Every dot is someone editing English Wikipedia right now. Height is
   how much they added or removed. Grey is bots, orange is someone undoing an edit."
2. **0:20, trending.** "This ranks articles by how many *different people* are editing, not
   by how many saves. One person fixing typos 20 times isn't news."
3. **0:40, an alert.** Click one. "Here's the normal rate, here's the jump, and the bolt marks
   when it fired. Below are the actual edits, so you can check whether it was right."
4. **1:10, the pipeline.** Switch to Grafana. "Edits go through Kafka to a Go processor, then
   Postgres and Redis. This panel is the delay from the edit to my database."
5. **1:30, break it.** `docker compose kill processor`, then `docker compose up -d processor`.
   "It rebuilds its memory from Kafka and carries on, without repeating old alerts."
6. **1:50, close.** "The part I learned most from was checking accuracy: three quarters
   of my early alerts were wrong, mostly people cleaning up vandalism. Fixing that took precision from 25%
   to 84% on a day the detector had never seen."

## Ten likely questions

**1. Walk me through the system.**
An ingester reads Wikimedia's live stream and writes each edit to Kafka, keyed by article. A
processor reads Kafka, keeps a 10-minute window per article and raises alerts. A store service
writes edits and alerts to Postgres and the trending list to Redis. A Go API serves the website
and pushes live updates. Each part can crash and restart on its own.

**2. Why Kafka, and not just write to the database?**
Detection and storage need the same edits at different speeds. With Kafka in between, a slow
database doesn't slow detection, either side can restart and catch up, and I can replay old
edits through new code. At ~35 events a second Postgres alone would cope; the replay and the
isolation are what I actually use.

**3. How does spike detection work?**
I compare edits in the last 10 minutes with that article's own normal rate, using a Poisson
z-score: (actual − expected) / √expected. It also needs 5 edits, 3 different people, and nobody
making more than half. Bots, reverts and reverted edits don't count.

**4. How do you know it works?**
I replayed a full day the detector had never seen and labelled every alert. The first version was
right 21 times out of 83. The mistakes were mostly one vandal plus several patrollers, which looks
like a crowd. I stopped counting undone edits, using a different day to develop the fix, and got 21
out of 25 with no story lost. The limits: one day, 25 alerts, labels made by the AI assistant I
built it with, and no measure of missed events.

**5. What happens if a service crashes halfway through a batch?**
Kafka positions are saved only after the Postgres commit, so a crash means some edits arrive
twice, never zero times. Edits have a unique ID and duplicates are ignored. Alerts have an ID
computed from the article and start time, so the same alert lands on the same row. The
end-to-end test delivers everything twice and checks the counts.

**6. Is that exactly-once?**
No. It's at-least-once delivery with idempotent writes, which gives the same result in the
database. The live browser stream is weaker: a slow viewer can miss messages.

**7. What was the hardest performance problem?**
The database writer: about 73,000 records a second. Profiling pointed at one connection doing
everything in sequence. I decoded in parallel and split each batch across four connections by
event ID, so the same edit always goes to the same one. That gave about 204,000 a second, 2.8×,
with the same row count.

**8. What breaks first if traffic grows 100×?**
Trending. One processor builds the whole list, so a second processor would publish half a list.
I'd have each processor publish its share and merge them in the API. Single-article hot spots
are the next limit, because one article lives on one partition.

**9. Why server-sent events and not WebSockets?**
Data only goes from server to browser. Server-sent events are plain HTTP and browsers reconnect
by themselves. Each viewer gets a small buffer, and a slow one loses messages instead of
slowing everyone down.

**10. What would you do differently?**
Measure accuracy first. I spent two phases on speed before checking whether the alerts were
right. I'd also want labels from several people, more than one test day, and a way to estimate
missed events, because precision says nothing about those.
