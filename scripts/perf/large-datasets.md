# Large working sets on the colocated Azure benchmark hosts

Use the dedicated primary, synchronous standby and benchmark clients from
[the Azure harness](azure-colocated-env.sh). Never target a shared deployment:
`run-remote.sh` drops and recreates `dovetail_perf` for every repetition.
Use a fresh output directory for each run. Check free NVMe space on **both**
servers before each increase. Allow for history, indexes, WAL, maintenance
and the extra disk space required by large values. Check client memory too:
each CAS client loads key revisions before the timed step. For explicit-size
CAS runs above one million keys, `--micro-cas-bounded-preload` reads the seeded
keys in intervals of at most 10,000. This keeps the server from counting all
remaining keys for every page. A missing page or late client aborts the run
before measurement. The timed compare-and-swap commands are unchanged.

After loading the environment for that deployment, start with a small check:

```bash
out="$PWD/.perf-results/scale-$(date -u +%Y%m%dT%H%M%SZ)"
PERF_REPS=1 PERF_STEP=10s PERF_WORKLOADS='get-c64-k100k-v1024 cas-c64-k100k-v1024' \
  scripts/perf/run-remote.sh smoke "$out"
scripts/perf/publish.py "$out/smoke.json" "$out/smoke"
```

Use `get-c1024-` for linearizable reads or `cas-c4096-` for conditional writes,
followed by a suffix below. Concurrency is the total across clients. Run one
size at a time and check the results before increasing it.

| Suffix | Configured keys | Bytes/value | Value payload (GiB) |
| --- | ---: | ---: | ---: |
| `k1m-v1024` | 1,000,000 | 1,024 | 0.95 |
| `k10m-v1024` | 10,000,000 | 1,024 | 9.54 |
| `k10m-v4096` | 10,000,000 | 4,096 | 38.15 |
| `k25m-v4096` | 25,000,000 | 4,096 | 95.37 |
| `k100m-v1024` | 100,000,000 | 1,024 | 95.37 |
| `k50m-v4096` | 50,000,000 | 4,096 | 190.73 |

Compare `k25m-v4096` with `k100m-v1024` at the same concurrency. Both store
102,400,000,000 bytes of values. The latter has four times as many keys and
transfers a quarter as many value bytes per operation. Compare database and
index sizes as well as throughput and latency. A difference in throughput
cannot be attributed to key count alone.

```bash
PERF_REPS=3 PERF_STEP=60s PERF_WORKLOADS='get-c1024-k10m-v1024 cas-c4096-k10m-v1024' \
  scripts/perf/run-remote.sh d16-10m "$out"
scripts/perf/publish.py "$out/d16-10m.json" "$out/d16-10m"
```

`storage_by_rep` preserves each repetition rather than taking a ratio of
medians. The denominator is the **configured** key count times the value size,
not an independent row count. The numerator is the whole PostgreSQL database,
including metadata, indexes, history, dead space and the readiness key. The
relation breakdown includes child partitions; table sizes include TOAST.
Snapshots use file sizes without scanning values. Compare visible and compacted
revisions for marker progress, not the number of rows removed.

The WAL delta is server-wide between snapshots, including preparation, warmup
and background work. For sharded explicit-size runs, the publisher selects resource samples by
timestamp inside the scheduled step, excluding the three-second warmup and
client start wait. This assumes synchronized host clocks.
Review error counts, replication checks and client utilization before comparing
results. No workload here measures Kubernetes node count or fleet density.
