#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Sample resource use once a second until <out>.stop exists; run-remote.sh
# starts it on the app host (and on a separate bench host) around each
# measured step.
#
# Usage: sample-resources.sh <out.tsv> [container [pg-host [pgdata]]]
#
# Columns: unix time, host CPU busy % (all cores), host cores, and with a
# container: its CPU in cores and memory in MiB; with a PostgreSQL host (or
# unix socket directory):
# dovetail_perf backends that are active, idle in transaction, and the
# active ones by wait event ("CPU" when not waiting). Then, when PostgreSQL
# runs on this host in its own systemd cgroup: its CPU in cores and private
# memory in MiB (anonymous memory of all its processes; shared_buffers in huge
# pages and the file cache are not included); host memory in use in MiB; and
# with pgdata, the I/O of the block device under it: read and write IOPS and
# MB/s, cache flushes per second and utilization % (the busiest member disk
# of a RAID array). PostgreSQL is queried
# as dovetail_perf with PERF_PG_PASSWORD from ~/.dovetail-perf.env, which sees
# its own backends' wait events.
set -uo pipefail

out=$1 container=${2:-} pghost=${3:-} pgdata=${4:-}
rm -f "$out" "$out.stop"
ncpu=$(nproc)

cg=""
if [[ -n "$container" ]]; then
	id=$(docker inspect -f '{{.Id}}' "$container" 2>/dev/null || true)
	for d in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id"; do
		[[ -n "$id" && -f "$d/cpu.stat" ]] && cg=$d && break
	done
fi
if [[ -n "$pghost" ]]; then
	# shellcheck disable=SC1090
	. ~/.dovetail-perf.env
	sslmode=require
	# A unix socket directory (colocated PostgreSQL) has no TLS.
	[[ "$pghost" == /* ]] && sslmode=disable
	export PGHOST=$pghost PGUSER=dovetail_perf PGPASSWORD=$PERF_PG_PASSWORD PGSSLMODE=$sslmode PGDATABASE=dovetail_perf
fi

# PostgreSQL's cgroup, when it runs as a systemd service on this host.
pgcg=""
pid=$(pgrep -o -u postgres -x postgres 2>/dev/null || true)
if [[ -n "$pid" ]]; then
	d=/sys/fs/cgroup$(awk -F: '$1 == "0" {print $3}' "/proc/$pid/cgroup")
	[[ "$d" == *postgresql* && -f "$d/cpu.stat" ]] && pgcg=$d
fi
pg_usec() { awk '/^usage_usec/{print $2}' "$pgcg/cpu.stat"; }

# The block device under pgdata, and its member disks if it is an array.
dev="" members=()
if [[ -n "$pgdata" ]]; then
	dev=$(basename "$(readlink -f "$(findmnt -n -o SOURCE -T "$pgdata")")")
	mapfile -t members < <(ls "/sys/block/$dev/slaves" 2>/dev/null)
	((${#members[@]} > 0)) || members=("$dev")
fi
# disk_counters: reads, writes, sectors read and written of the device, then
# per member disk io_ticks (ms) and flushes, as one line.
disk_counters() {
	awk -v dev="$dev" -v m=" ${members[*]} " '
		$3 == dev {top = $4 " " $8 " " $6 " " $10}
		index(m, " " $3 " ") {mem = mem " " $13 " " (NF >= 20 ? $19 : 0)}
		END {print top mem}' /proc/diskstats
}

cpu_ticks() { awk '/^cpu /{idle=$5+$6; t=0; for(i=2;i<=9;i++) t+=$i; print t, idle}' /proc/stat; }
cg_usec() { awk '/^usage_usec/{print $2}' "$cg/cpu.stat"; }

read -r t0 i0 < <(cpu_ticks)
u0=$([[ -n "$cg" ]] && cg_usec || echo 0)
p0=$([[ -n "$pgcg" ]] && pg_usec || echo 0)
d0=$([[ -n "$dev" ]] && disk_counters || true)
n0=$(date +%s%N)
printf 'ts\thost_busy_pct\tcores\tdovetail_cores\tdovetail_mib\tpg_active\tpg_idle_txn\tpg_waits\tpg_cores\tpg_mib\thost_mem_mib\tdisk_r_iops\tdisk_w_iops\tdisk_r_mbps\tdisk_w_mbps\tdisk_flush_ps\tdisk_util_pct\n' >"$out"
while [[ ! -e "$out.stop" ]]; do
	sleep 1
	read -r t1 i1 < <(cpu_ticks)
	n1=$(date +%s%N)
	busy=$(awk -v dt=$((t1 - t0)) -v di=$((i1 - i0)) 'BEGIN{printf "%.1f", (dt > 0 ? 100*(dt-di)/dt : 0)}')
	dc="" dm=""
	if [[ -n "$cg" ]]; then
		u1=$(cg_usec)
		dc=$(awk -v du=$((u1 - u0)) -v dn=$((n1 - n0)) 'BEGIN{printf "%.2f", du*1000/dn}')
		dm=$(awk '{printf "%.0f", $1/1048576}' "$cg/memory.current")
		u0=$u1
	fi
	pa="" pi="" pw=""
	if [[ -n "$pghost" ]]; then
		row=$(psql -At -F $'\t' -c "SELECT count(*) FILTER (WHERE state = 'active'),
  count(*) FILTER (WHERE state LIKE 'idle in transaction%'),
  coalesce((SELECT string_agg(w || '=' || n, ',' ORDER BY n DESC) FROM (
    SELECT coalesce(wait_event_type || ':' || wait_event, 'CPU') AS w, count(*) AS n
    FROM pg_stat_activity WHERE datname = 'dovetail_perf' AND state = 'active' AND pid <> pg_backend_pid()
    GROUP BY 1) x), '')
FROM pg_stat_activity WHERE datname = 'dovetail_perf' AND pid <> pg_backend_pid()" 2>/dev/null)
		IFS=$'\t' read -r pa pi pw <<<"$row"
	fi
	pc="" pm=""
	if [[ -n "$pgcg" ]]; then
		p1=$(pg_usec)
		pc=$(awk -v du=$((p1 - p0)) -v dn=$((n1 - n0)) 'BEGIN{printf "%.2f", du*1000/dn}')
		pm=$(awk '/^anon /{printf "%.0f", $2/1048576}' "$pgcg/memory.stat")
		p0=$p1
	fi
	hm=$(awk '/^MemTotal/{t=$2} /^MemAvailable/{a=$2} END{printf "%.0f", (t-a)/1024}' /proc/meminfo)
	disk=$'\t\t\t\t\t'
	if [[ -n "$dev" ]]; then
		d1=$(disk_counters)
		# Rates over the interval; util and flushes from the busiest member.
		disk=$(awk -v a="$d0" -v b="$d1" -v dn=$((n1 - n0)) 'BEGIN{
			n = split(a, x, " "); split(b, y, " "); s = dn / 1e9
			util = 0; fl = 0
			for (i = 5; i < n; i += 2) {
				u = (y[i] - x[i]) / (dn / 1e6) * 100; if (u > util) util = u
				f = (y[i+1] - x[i+1]) / s; if (f > fl) fl = f
			}
			printf "%.0f\t%.0f\t%.1f\t%.1f\t%.0f\t%.1f", (y[1]-x[1])/s, (y[2]-x[2])/s,
				(y[3]-x[3])*512/1e6/s, (y[4]-x[4])*512/1e6/s, fl, (util > 100 ? 100 : util)}')
		d0=$d1
	fi
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$((n1 / 1000000000))" "$busy" "$ncpu" "$dc" "$dm" "$pa" "$pi" "$pw" \
		"$pc" "$pm" "$hm" "$disk" >>"$out"
	t0=$t1 i0=$i1 n0=$n1
done
rm -f "$out.stop"
