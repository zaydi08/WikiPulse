#!/usr/bin/env python3
"""Prints the evidence needed to judge each alert by hand: the edits behind it.

usage: scripts/eval_evidence.py RECORDING ALERTS.jsonl [--kind spike] [--sample N]
Sampling is seeded, so everyone judges the same alerts.
"""
import argparse, datetime as dt, gzip, json, random, zlib
from collections import defaultdict


def ts(s):
    return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")  # UTC; seconds are enough here


def records(path):
    with gzip.open(path, "rt") as f:
        try:
            for line in f:
                yield json.loads(line)["data"]
        except (EOFError, zlib.error, json.JSONDecodeError):
            return  # recording still being written


ap = argparse.ArgumentParser()
ap.add_argument("recording"), ap.add_argument("alerts")
ap.add_argument("--kind", default="spike")
ap.add_argument("--sample", type=int, default=0)
a = ap.parse_args()

alerts = [x for x in map(json.loads, open(a.alerts)) if x["status"] == "opened" and x["kind"] == a.kind]
total = len(alerts)
if a.sample and a.sample < total:
    alerts = sorted(random.Random(2026).sample(alerts, a.sample), key=lambda x: x["at"])
wanted = {x["title"] for x in alerts}
edits = defaultdict(list)
for d in records(a.recording):
    if d["title"] in wanted:
        edits[d["title"]].append(d)

print(f"# {len(alerts)} of {total} {a.kind} alerts\n")
for x in alerts:
    at = ts(x["at"])
    print(f"## {x['alert_id']} | {x['title']} | {x['at'][:16]} | {x.get('editors')} editors, z={x.get('z')}")
    for d in edits[x["title"]]:
        t = ts(d["meta"]["dt"])
        if at - dt.timedelta(minutes=12) <= t <= at + dt.timedelta(minutes=20):
            size = (d.get("length") or {}).get("new", 0) - (d.get("length") or {}).get("old", 0)
            print(f"  {t:%H:%M} {d['user'][:18]:18} {size:+6} {d['comment'][:130]}")
    print()
