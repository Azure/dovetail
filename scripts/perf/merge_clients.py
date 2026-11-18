#!/usr/bin/env python3
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
"""Merge etcdbench --mode micro results from several client processes.

Usage:
    scripts/perf/merge_clients.py <out.json> <client.json> [<client.json> ...]

Each input is the --micro-json output of one etcdbench process of a sharded
run (--micro-shard i/n, --micro-start-at, --micro-histogram). Steps are matched
by (workload, metric, concurrency). The merged step sums ops, errors and
throughput, and computes percentiles from the summed latency histograms, so
they are exact to the histogram's bucket width (~1%) rather than an average
of per-process percentiles. The output has the same shape as a single
process's results, so compare.py and publish.py read it unchanged.
"""

import json
import math
import sys
from collections import OrderedDict


def percentile_ms(buckets, ratio, p):
    """Upper bound, in ms, of the bucket holding the p-th percentile sample.

    Uses the rank of etcdbench's percentile(): ceil(p/100 * n), at least 1.
    """
    total = sum(c for _, c in buckets)
    if total == 0:
        return 0.0
    rank = max(math.ceil(p / 100 * total), 1)
    seen = 0
    for index, count in buckets:
        seen += count
        if seen >= rank:
            return ratio**index / 1000
    return ratio ** buckets[-1][0] / 1000


def merge(results):
    """Merge per-process results of one step into one result."""
    hists = [r.get("histogram") for r in results]
    if any(h is None for h in hists):
        raise SystemExit(
            f"{results[0]['workload']}/{results[0]['metric']}: every input needs "
            "histograms; run etcdbench with --micro-histogram"
        )
    ratios = {h["ratio"] for h in hists}
    if len(ratios) != 1:
        raise SystemExit(f"histogram ratios differ between inputs: {sorted(ratios)}")
    ratio = ratios.pop()
    counts = {}
    for h in hists:
        for index, count in h["buckets"]:
            counts[index] = counts.get(index, 0) + count
    buckets = sorted(counts.items())

    first = results[0]
    out = OrderedDict(
        label=first.get("label", ""),
        workload=first["workload"],
        metric=first["metric"],
        concurrency=first["concurrency"],
        ops=sum(r["ops"] for r in results),
        total_ops=sum(r["total_ops"] for r in results),
        errors=sum(r["errors"] for r in results),
        seconds=max(r["seconds"] for r in results),
        # Each process measures over the same synchronized window, so their
        # rates add.
        throughput=sum(r["throughput"] for r in results),
        p50_ms=percentile_ms(buckets, ratio, 50),
        p90_ms=percentile_ms(buckets, ratio, 90),
        p99_ms=percentile_ms(buckets, ratio, 99),
        max_ms=max(r["max_ms"] for r in results),
    )
    extra = dict(first.get("extra") or {})
    extra["client_processes"] = len(results)
    # The spread of window lengths shows how well the starts were aligned.
    extra["window_skew_s"] = max(r["seconds"] for r in results) - min(r["seconds"] for r in results)
    out["extra"] = extra
    out["histogram"] = {"ratio": ratio, "buckets": [[i, c] for i, c in buckets]}
    return out


def main(argv):
    if len(argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2
    out_path, inputs = argv[1], argv[2:]
    steps = OrderedDict()  # (workload, metric, concurrency) -> [result]
    for path in inputs:
        with open(path) as f:
            for r in json.load(f):
                steps.setdefault((r["workload"], r["metric"], r["concurrency"]), []).append(r)
    merged = []
    for key, results in steps.items():
        if len(results) != len(inputs):
            raise SystemExit(f"step {key} is in {len(results)} of {len(inputs)} inputs")
        merged.append(merge(results))
    with open(out_path, "w") as f:
        json.dump(merged, f, indent=2)
        f.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
