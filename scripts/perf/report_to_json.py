#!/usr/bin/env python3
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
"""Convert an etcdbench reporter summary (non-micro modes) to result JSON.

Reads etcdbench output on stdin and writes a JSON list in the --micro-json
schema, one entry per operation block, so compare.py can compare these modes
like micro workloads.

Usage: report_to_json.py <workload> < etcdbench.log > result.json
"""

import json
import re
import sys

DURATION_UNITS = {"ns": 1e-6, "µs": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1e3, "m": 60e3, "h": 3600e3}
TOKEN_RE = re.compile(r"([0-9.]+)(ns|µs|us|ms|s|m|h)")


def duration_ms(text: str) -> float:
    """Parse a Go time.Duration string such as 1.5ms, 2m3.4s or 950µs."""
    total = 0.0
    for value, unit in TOKEN_RE.findall(text.strip()):
        total += float(value) * DURATION_UNITS[unit]
    return total


def parse(lines, workload):
    results = []
    seconds = 0.0
    current = None
    in_results = False
    for line in lines:
        line = line.rstrip("\n")
        if "BENCHMARK RESULTS" in line:
            in_results = True
            continue
        if not in_results:
            continue
        if line.startswith("Total duration:"):
            seconds = duration_ms(line.split(":", 1)[1]) / 1e3
            continue
        m = re.match(r"^--- (\S+) ---$", line)
        if m:
            current = {"workload": workload, "metric": m.group(1), "concurrency": 0, "ops": 0, "total_ops": 0,
                       "errors": 0, "seconds": seconds, "throughput": 0.0, "p50_ms": 0.0, "p90_ms": 0.0,
                       "p99_ms": 0.0, "max_ms": 0.0}
            results.append(current)
            continue
        if current is None:
            continue
        key, _, value = line.strip().partition(":")
        value = value.strip()
        if key == "count":
            m = re.match(r"(\d+) \(errors: (\d+)\)", value)
            if m:
                current["ops"] = current["total_ops"] = int(m.group(1))
                current["errors"] = int(m.group(2))
        elif key == "throughput":
            current["throughput"] = float(value.split()[0])
        elif key == "p50":
            current["p50_ms"] = duration_ms(value)
        elif key == "p95":
            current["p90_ms"] = duration_ms(value)  # the reporter has p95, not p90
        elif key == "p99":
            current["p99_ms"] = duration_ms(value)
        elif key == "max":
            current["max_ms"] = duration_ms(value)
    return results


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    json.dump(parse(sys.stdin, sys.argv[1]), sys.stdout, indent=1)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
