#!/usr/bin/env python3
"""Precision and Hacker News lead time from the labelled test day: scripts/eval_score.py"""
import csv
import datetime as dt
import math
import pathlib

root = pathlib.Path(__file__).resolve().parent.parent / "testdata" / "eval"
labels = list(csv.DictReader(open(root / "labels.csv")))


def wilson(hits, n, z=1.96):
    """95% confidence interval for a proportion; behaves well for small n."""
    p, d = hits / n, 1 + z * z / n
    mid, half = p + z * z / (2 * n), z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (mid - half) / d, (mid + half) / d


for version in ("old_detector", "new_detector"):
    mine = [r for r in labels if r[version] == "1"]
    hits = [r for r in mine if r["real_event"] == "1"]
    lo, hi = wilson(len(hits), len(mine))
    print(f"{version}: {len(hits)}/{len(mine)} real = {len(hits)/len(mine):.0%} "
          f"(95% CI {lo:.0%} to {hi:.0%}), {len({r['why'] for r in hits})} different stories")

real = {v: {r["why"] for r in labels if r[v] == "1" and r["real_event"] == "1"} for v in ("old_detector", "new_detector")}
print("stories only the old detector caught:", sorted(real["old_detector"] - real["new_detector"]) or "none")
print("new detector, not an event:")
for r in labels:
    if r["new_detector"] == "1" and r["real_event"] == "0":
        print(f"  {r['opened_at'][11:16]} {r['title']}: {r['why']}")

ts = lambda s: dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")
print("lead over the first Hacker News post:")
for s in csv.DictReader(open(root / "hackernews.csv")):
    first = min((r["opened_at"], r["title"]) for r in labels if r["new_detector"] == "1" and r["why"] == s["story"])
    gap = (ts(s["hn_posted_at"]) - ts(first[0])).total_seconds() / 60
    print(f"  {s['story']}: alert {first[0][11:19]} ({first[1]}), HN {s['hn_posted_at'][11:19]}, {gap:+.1f} min")
