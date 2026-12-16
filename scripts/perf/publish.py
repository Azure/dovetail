#!/usr/bin/env python3
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
"""Build the docs benchmarks dataset from run-remote.sh results.

Usage:
    scripts/perf/publish.py <out.json> <results-dir>/<label> [...]

Each label directory is one run-remote.sh run, normally one server size. For
every (workload, metric, concurrency) the dataset has the median across
repetitions of throughput and p50/p90/p99 latency, the spread of throughput
((max-min)/median), errors, and resource use:

  server_cpu_pct   app host CPU busy %, median of each rep's mean
  dovetail_cores   Dovetail container CPU in cores, median of each rep's mean
  resources        the same median of each rep's mean for every other app host
                   column of sample-resources.sh that was recorded: Dovetail
                   memory, PostgreSQL CPU and memory, host memory, and disk
                   IOPS, MB/s, flushes and utilization
  client_cpu_pct   the busiest bench host's CPU busy %, highest rep
  client_bound     client_cpu_pct above CLIENT_CPU_LIMIT: the clients may have
                   limited the result, so the page flags it

and whether every rep saw a synchronous standby before and after measuring.
Each label also carries its manifest (environment as read from the hosts) and
the etcdbench command lines of its first rep, with bench hosts named by index
instead of address.

Explicit-size CAS/Get runs also publish each repetition's PostgreSQL footprint
after seeding and after measurement. WAL deltas cover the whole interval
(including client preparation and warmup), not just the timed step.
"""

import csv
import datetime
import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

# sample-resources.sh columns published per measurement, besides CPU.
RESOURCE_COLS = ("dovetail_mib", "pg_cores", "pg_mib", "host_mem_mib", "disk_r_iops", "disk_w_iops",
                 "disk_r_mbps", "disk_w_mbps", "disk_flush_ps", "disk_util_pct")
RUN_RE = re.compile(r"^(?P<wl>.+)-net-r(?P<rep>\d+)$")
CLIENT_CPU_LIMIT = 60.0
SKIP = 4  # first resource samples of a rep cover the warmup


def med(vals):
    return statistics.median(vals) if vals else None


def spread(vals):
    if len(vals) < 2:
        return None
    m = statistics.median(vals)
    return (max(vals) - min(vals)) / m if m else None


def mean_col(path, col, window=None):
    """Mean of a resource-sample column over the measured part of a rep."""
    if not path.exists():
        return None
    with path.open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    if window is not None:
        start, end = window
        rows = [r for r in rows if start < int(r["ts"]) < end]
    else:
        rows = rows[SKIP:-1] if len(rows) > SKIP + 2 else rows
    vals = [float(r[col]) for r in rows if r.get(col) not in (None, "")]
    return statistics.mean(vals) if vals else None


def client_cpu(base, window=None):
    """Busiest bench host's mean CPU busy % for one rep."""
    vals = [mean_col(p, "host_busy_pct", window) for p in sorted(base.parent.glob(base.name + ".bench-res*.tsv"))]
    vals = [v for v in vals if v is not None]
    return max(vals) if vals else None


def sync_ok(base):
    """Whether a synchronous standby was attached before and after measuring."""
    path = base.with_name(base.name + ".repl.tsv")
    if not path.exists():
        return None
    phases = defaultdict(list)
    for line in path.read_text().splitlines():
        cols = line.split("\t")
        if len(cols) >= 5:
            phases[cols[0]].append(cols[4])
    return all(any(s in ("sync", "quorum") for s in phases.get(p, [])) for p in ("before", "after"))


def commands(base, hosts):
    """The rep's etcdbench command lines with bench hosts named by index."""
    path = base.with_name(base.name + ".cmd")
    if not path.exists():
        return []
    out = []
    for line in path.read_text().splitlines():
        host, _, cmd = line.partition(": ")
        if host not in hosts:
            hosts.append(host)
        name = f"bench{hosts.index(host)}"
        # Paths on the bench host are not interesting; addresses are private.
        cmd = re.sub(r"--endpoints \S+", "--endpoints <dovetail>:23379", cmd)
        cmd = re.sub(r"--watch-endpoints \S+", "--watch-endpoints <dovetail>:23380", cmd)
        cmd = re.sub(r"--micro-start-at \d+", "--micro-start-at <t>", cmd)
        cmd = cmd.replace("~/dovetail-perf/", "")
        out.append({"host": name, "command": " ".join(cmd.split())})
    return out


def mask_hosts(v):
    """Replace IPv4 addresses (e.g. the standby's primary_conninfo) in a manifest."""
    if isinstance(v, dict):
        return {k: mask_hosts(x) for k, x in v.items()}
    if isinstance(v, list):
        return [mask_hosts(x) for x in v]
    if isinstance(v, str):
        return re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "<address>", v)
    return v


def measurement_window(base):
    """Exclude the potentially long CAS revision preload from sharded dataset runs."""
    commands = base.with_suffix(".cmd").read_text().splitlines()
    steps = [line.split() for line in commands if "--micro-start-at " in line]
    if not steps:
        return None
    starts = {int(args[args.index("--micro-start-at") + 1]) for args in steps}
    if len(starts) != 1:
        raise ValueError(f"inconsistent shard starts: {base}")
    # run-remote.sh uses the microbenchmark's default three-second warmup.
    start = starts.pop() + 3
    result, = json.loads(base.with_suffix(".json").read_text())
    return start, start + round(result["seconds"], 2)


def storage_sample(base):
    seed = base.with_suffix(".cmd").read_text().splitlines()[0].split()
    keys = int(seed[seed.index("--micro-keys") + 1])
    size = int(seed[seed.index("--micro-value-size") + 1])
    payload = keys * size
    before, after = [json.loads(base.with_suffix(f".storage.{phase}.json").read_text())
                     for phase in ("before", "after")]
    for sample in (before, after):
        sample["database_to_payload_ratio"] = sample["database_bytes"] / payload
    return {
        "keys": keys,
        "value_bytes": size,
        "configured_payload_bytes": payload,
        "wal_interval_bytes": after["wal_position_bytes"] - before["wal_position_bytes"],
        "before": before,
        "after": after,
    }


def label_data(d: Path):
    manifest = json.loads((d / "manifest.json").read_text()) if (d / "manifest.json").exists() else {}
    manifest = mask_hosts(manifest)
    steps = defaultdict(list)  # (wl, metric, conc) -> [(result, base)]
    first_rep_cmds = {}
    hosts = []
    for f in sorted(d.glob("*-net-r*.json")):
        m = RUN_RE.match(f.stem)
        if not m:
            continue  # per-client files, pg_stat_statements
        base = f.with_suffix("")
        for r in json.loads(f.read_text()):
            steps[(m["wl"], r["metric"], r["concurrency"])].append((r, base))
        if m["rep"] == "1":
            first_rep_cmds[m["wl"]] = commands(base, hosts)

    workloads = defaultdict(list)
    for (wl, metric, conc), runs in sorted(steps.items()):
        tput = [r["throughput"] for r, _ in runs]
        bases = [b for _, b in runs]
        dataset = bool(re.fullmatch(r"(?:get|cas)-c\d+-k\d+[km]?-v\d+", wl))
        windows = {b: measurement_window(b) if dataset else None for b in bases}
        ccpu = [c for c in (client_cpu(b, windows[b]) for b in bases) if c is not None]
        sync = [s for s in (sync_ok(b) for b in bases) if s is not None]

        def app_mean(col):
            values = (mean_col(b.with_suffix(".res.tsv"), col, windows[b]) for b in bases)
            return med([v for v in values if v is not None])

        row = {
            "metric": metric,
            "concurrency": conc,
            "reps": len(runs),
            "throughput": med(tput),
            "throughput_spread": spread(tput),
            "p50_ms": med([r["p50_ms"] for r, _ in runs]),
            "p90_ms": med([r["p90_ms"] for r, _ in runs]),
            "p99_ms": med([r["p99_ms"] for r, _ in runs]),
            "errors": sum(r["errors"] for r, _ in runs),
            "server_cpu_pct": app_mean("host_busy_pct"),
            "dovetail_cores": app_mean("dovetail_cores"),
            "client_cpu_pct": max(ccpu) if ccpu else None,
            "client_bound": bool(ccpu) and max(ccpu) > CLIENT_CPU_LIMIT,
            "sync_standby": all(sync) if sync else None,
            "resources": {col: app_mean(col) for col in RESOURCE_COLS},
        }
        if dataset:
            row["storage_by_rep"] = {b.name.rsplit("-net-r", 1)[1]: storage_sample(b) for b in bases}
        workloads[wl].append(row)
    app = manifest.get("hosts", {}).get("app", {})
    return {
        "label": d.name,
        "vm_size": (app.get("azure") or {}).get("vmSize"),
        "cores": app.get("cores"),
        "manifest": manifest,
        "commands": first_rep_cmds,
        "workloads": workloads,
    }


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    labels = [label_data(Path(p)) for p in argv[2:]]
    empty = [l["label"] for l in labels if not l["workloads"] or not l["manifest"]]
    if empty:
        print(f"no results or manifest in: {', '.join(empty)}", file=sys.stderr)
        return 1
    labels.sort(key=lambda l: l["cores"] or 0)
    data = {
        "generated_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "client_cpu_limit_pct": CLIENT_CPU_LIMIT,
        "sizes": labels,
    }
    with open(argv[1], "w") as f:
        json.dump(data, f, indent=1)
        f.write("\n")
    flagged = [(l["label"], wl, r["concurrency"]) for l in labels for wl, rows in l["workloads"].items()
               for r in rows if r["client_bound"] or r["sync_standby"] is False]
    for label, wl, c in flagged:
        print(f"warning: {label} {wl} c={c}: client-bound or missing sync standby", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
