#!/usr/bin/env python3
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
"""Summarize throughput next to resource use for run-remote.sh results.

Usage:
    scripts/perf/resource_summary.py <results-dir> <label> [...]

For every workload of each label that has <rep>.res.tsv samples (taken with
PERF_RESOURCE_SAMPLE=1), shows the median across repetitions of throughput,
p50/p99 latency, app-host CPU busy %, Dovetail CPU (cores) and peak memory,
bench-host CPU busy % (with PERF_BENCH_SSH), and the average number of
active and idle-in-transaction PostgreSQL backends with the most common
active wait events. The first SKIP samples of each rep cover the warmup and
are dropped.
"""

import csv
import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

RUN_RE = re.compile(r"^(?P<wl>.+)-net-r(?P<rep>\d+)$")
SKIP = 4


def samples(path: Path):
    if not path.exists():
        return []
    with path.open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    return rows[SKIP:-1] if len(rows) > SKIP + 2 else rows


def num(rows, key, agg=statistics.mean):
    vals = [float(r[key]) for r in rows if r.get(key) not in (None, "")]
    return agg(vals) if vals else float("nan")


def waits(rows):
    total = defaultdict(float)
    for r in rows:
        for part in filter(None, (r.get("pg_waits") or "").split(",")):
            name, _, n = part.rpartition("=")
            total[name] += float(n)
    return {k: v / len(rows) for k, v in total.items()} if rows else {}


def wl_key(wl):
    m = re.match(r"^(.*?)(\d+)$", wl)
    return (m[1], int(m[2])) if m else (wl, 0)


def summarize(label_dir: Path):
    per = defaultdict(list)
    for f in sorted(label_dir.glob("*.res.tsv")):
        m = RUN_RE.match(f.name[: -len(".res.tsv")])
        if not m:
            continue
        base = f.with_name(m.group(0))
        res = samples(f)
        bench = samples(base.with_name(base.name + ".bench-res.tsv"))
        out = {"tput": float("nan"), "p50": float("nan"), "p99": float("nan"), "err": 0}
        jf = base.with_name(base.name + ".json")
        if jf.exists():
            rows = [r for r in json.loads(jf.read_text()) if r["metric"] in ("txn", "get_linearizable")]
            if rows:
                r = rows[0]
                out.update(tput=r["throughput"], p50=r["p50_ms"], p99=r["p99_ms"], err=r.get("errors", 0))
        out.update(
            app_cpu=num(res, "host_busy_pct"),
            dv_cores=num(res, "dovetail_cores"),
            dv_cores_max=num(res, "dovetail_cores", max),
            dv_mib=num(res, "dovetail_mib", max),
            bench_cpu=num(bench, "host_busy_pct"),
            pg_active=num(res, "pg_active"),
            pg_idle_txn=num(res, "pg_idle_txn"),
            waits=waits(res),
        )
        per[m["wl"]].append(out)
    return per


def med(runs, key):
    vals = [r[key] for r in runs if r[key] == r[key]]
    return statistics.median(vals) if vals else float("nan")


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    root = Path(sys.argv[1])
    print("| label | workload | ops/s | p50 ms | p99 ms | errors | app CPU % | dovetail cores (max) | dovetail MiB |"
          " bench CPU % | pg active | pg idle-in-txn | top active waits |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for label in sys.argv[2:]:
        per = summarize(root / label)
        for wl in sorted(per, key=wl_key):
            runs = per[wl]
            w = defaultdict(list)
            for r in runs:
                for k, v in r["waits"].items():
                    w[k].append(v)
            top = sorted(((statistics.median(v + [0] * (len(runs) - len(v))), k) for k, v in w.items()), reverse=True)[:4]
            print(f"| {label} | {wl} | {med(runs, 'tput'):.0f} | {med(runs, 'p50'):.1f} | {med(runs, 'p99'):.1f} |"
                  f" {sum(r['err'] for r in runs)} | {med(runs, 'app_cpu'):.0f} |"
                  f" {med(runs, 'dv_cores'):.1f} ({med(runs, 'dv_cores_max'):.1f}) | {med(runs, 'dv_mib'):.0f} |"
                  f" {med(runs, 'bench_cpu'):.0f} | {med(runs, 'pg_active'):.1f} | {med(runs, 'pg_idle_txn'):.1f} |"
                  f" {', '.join(f'{k} {n:.1f}' for n, k in top)} |")


if __name__ == "__main__":
    main()
