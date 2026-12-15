# How accurate are the breaking-news alerts?

## Method

- **Development day: 8 Dec 2026 (UTC).** Used to look at mistakes and change the detector.
- **Test day: 10 Dec 2026 (UTC).** Not looked at until the detector was final. Every number
  below comes from this day.
- Both are complete days of English Wikipedia article edits, replayed from Wikimedia's
  stream history, sorted by edit time and run through the same `processor` binary that
  runs live.
- The alerts of the old and new detector were merged into one list, sorted by time and
  labelled without marking which version raised them.

**The labelling rule**, written before the test day was opened:

> *Real event*: the burst is people recording something happening in the world around that
> time: a death, election, attack, disaster, match, broadcast, release or announcement.
> *Not an event*: vandalism and its cleanup, disputes over wording, housekeeping, class
> projects, or a coincidence. When the edits don't make it clear, it counts as *not an event*.

## Result

| Test day, 10 Dec 2026: 84,547 edits by people | Old detector | New detector |
|---|---|---|
| Breaking-news alerts | 83 | 25 |
| Real events | 21 | 21 |
| **Precision** | **25%** | **84%** |
| 95% confidence interval | 17% to 36% | 65% to 94% |
| Different stories caught | 10 | 10 |

Run `./scripts/eval_score.py` to recompute this from [the labels](../testdata/eval/labels.csv),
which give a reason for all 86 alerts.

**What changed.** On the development day most false alarms had one shape: one vandal, and three
patrollers undoing them. Four people and eight edits look like a crowd, but nothing happened in
the world. The detector now ignores reverts and the edits they undo. That took the development
day from 66 alerts to 21, and the test day from 83 to 25. Edit wars and vandalism have their own
alerts, which didn't change.

**The four remaining mistakes:** several people writing one biography, small fixes to a football
team page, a film's box-office update, and a pending constitutional amendment where the edits
didn't show one clear event.

## Was it early?

Three of the ten stories were also posted on Hacker News (searched through its public API).
The alert came first each time.

| Story | Alert (UTC) | First HN post | Lead |
|---|---|---|---|
| Javokhir Sindarov becomes world chess champion | 19:26 | [19:36](https://news.ycombinator.com/item?id=50843104) | 10 min |
| Gadi Eisenkot replaces Benjamin Netanyahu | 20:23 | [20:38](https://news.ycombinator.com/item?id=50844068) | 15 min |
| Don McLean dies | 21:19 | [22:40](https://news.ycombinator.com/item?id=50845755) | 81 min |

Three stories are examples, not an average. Hacker News is a tech site, and news agencies were
probably faster than both. Alert times are the time of the edit that set the alert off; live, the
processing delay adds about a second.

## Limits

- **One test day and 25 alerts**, so the confidence interval is wide.
- **The labels were made by the AI assistant that helped build this project**, from the edits and
  their summaries. No independent person has checked them. Old-detector alerts are easy to spot
  from the reverts in them, so hiding the version only helps so much.
- **Precision only.** It says nothing about events that were missed. Measuring that needs an
  independent list of the day's news.
- One story can raise several alerts, on different articles or hours later. Each counts.

## Reproduce it

```bash
go build -o bin/ ./cmd/ingester ./cmd/processor
./bin/ingester -url 'https://stream.wikimedia.org/v2/stream/recentchange?since=2026-12-10T00:00:00Z' \
  -until 2026-12-11T00:00:00Z -wikis enwiki -record-articles -quiet -checkpoint "" \
  -record data/raw.jsonl.gz
./scripts/sort_recording.py data/raw.jsonl.gz data/day.jsonl.gz
./bin/processor -file data/day.jsonl.gz -alerts-out data/alerts.jsonl
./scripts/eval_evidence.py data/day.jsonl.gz data/alerts.jsonl
```

Wikimedia keeps only a limited history, so old days stop being available. Sorting matters: the
history arrives as one stream per data centre, out of time order.
