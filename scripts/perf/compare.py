#!/usr/bin/env python3
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
"""Compare scripts/perf/run.sh results between labels.

Usage:
    scripts/perf/compare.py <results-dir> <baseline-label> <candidate-label> [...]

For every (workload, delay, metric, concurrency) the medians across
repetitions are shown for each label, with the candidate's change relative to
the baseline. The spread column is (max-min)/median of the baseline across
repetitions; a change smaller than about twice the spread is within noise.
Also reports total pg_stat_statements calls per benchmark operation.
"""

import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

RUN_RE = re.compile(r"^(?P<wl>.+)-(?P<delay>[^-]+)-r(?P<rep>\d+)$")


def load(label_dir: Path):
    rows = defaultdict(list)  # (wl, delay, metric, conc) -> [result]
    pg = defaultdict(list)  # (wl, delay) -> [calls per op]
    for f in sorted(label_dir.glob("*.json")):
        if f.name.endswith(".pgss.json"):
            continue
        m = RUN_RE.match(f.stem)
        if not m:
            continue
        results = json.loads(f.read_text())
        ops = 0
        for r in results:
            rows[(m["wl"], m["delay"], r["metric"], r["concurrency"])].append(r)
            if r["metric"] in ("txn", "get_linearizable", "get_serializable", "full_list", "put", "create"):
                ops += r.get("total_ops") or r["ops"]
        pgf = f.with_name(f.stem + ".pgss.json")
        if pgf.exists() and ops:
            stmts = json.loads(pgf.read_text() or "[]")
            pg[(m["wl"], m["delay"])].append(sum(s["calls"] for s in stmts) / ops)
    return rows, pg


def med(vals):
    return statistics.median(vals) if vals else float("nan")


def spread(vals):
    if len(vals) < 2:
        return float("nan")
    m = statistics.median(vals)
    return (max(vals) - min(vals)) / m if m else float("nan")


def pct(new, old):
    if not old or old != old or new != new:
        return "   n/a"
    return f"{(new - old) / old * 100:+6.1f}%"


def main():
    if len(sys.argv) < 4:
        print(__doc__)
        sys.exit(2)
    root = Path(sys.argv[1])
    labels = sys.argv[2:]
    data = {label: load(root / label) for label in labels}
    base = labels[0]
    keys = sorted(set().union(*(d[0].keys() for d in data.values())))
    fields = [("throughput", "ops/s"), ("p50_ms", "p50"), ("p99_ms", "p99")]

    hdr = "| workload | delay | metric | c | field | " + " | ".join(labels)
    hdr += " | " + " | ".join(f"Δ {l}" for l in labels[1:]) + " | base spread |"
    print(hdr)
    print("|" + "---|" * (6 + 2 * len(labels)))
    for key in keys:
        for field, name in fields:
            vals = {l: [r[field] for r in data[l][0].get(key, [])] for l in labels}
            if not any(vals.values()) or all(med(v) == 0 for v in vals.values() if v):
                continue
            meds = {l: med(v) for l, v in vals.items()}
            cells = [f"{meds[l]:.2f}" for l in labels]
            deltas = [pct(meds[l], meds[base]) for l in labels[1:]]
            sp = spread(vals[base])
            print(f"| {key[0]} | {key[1]} | {key[2]} | {key[3]} | {name} | " + " | ".join(cells)
                  + " | " + " | ".join(deltas) + f" | {sp * 100:.1f}% |")

    print()
    print("| workload | delay | pg calls/op | " + " | ".join(labels) + " |")
    print("|---|---|---|" + "---|" * len(labels))
    pkeys = sorted(set().union(*(d[1].keys() for d in data.values())))
    for key in pkeys:
        cells = [f"{med(data[l][1].get(key, [])):.1f}" for l in labels]
        print(f"| {key[0]} | {key[1]} | | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
