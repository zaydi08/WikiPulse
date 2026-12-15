#!/usr/bin/env python3
"""Sort a recording by edit time: scripts/sort_recording.py IN.jsonl.gz [IN2...] OUT.jsonl.gz

Wikimedia replays history as one stream per data centre, so a backfill arrives out of
order. The live stream doesn't have this problem. Duplicate events are dropped.
"""
import gzip
import json
import sys

*inputs, output = sys.argv[1:]
rows = {}
for path in inputs:
    with gzip.open(path, "rt") as f:
        for line in f:
            meta = json.loads(line)["data"]["meta"]
            rows[meta["id"]] = (meta["dt"], line)
with gzip.open(output, "wt") as f:
    f.writelines(line for _, line in sorted(rows.values()))
times = sorted(t for t, _ in rows.values())
print(f"{len(times)} edits, {times[0]} to {times[-1]}")
