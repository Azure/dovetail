#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Sample resource use once a second until <out>.stop exists; run-remote.sh
# starts it on the app host (and on a separate bench host) around each
# measured step.
#
# Usage: sample-resources.sh <out.tsv> [container [pg-host]]
#
# Columns: unix time, host CPU busy % (all cores), host cores, and with a
# container: its CPU in cores and memory in MiB; with a PostgreSQL host (or
# unix socket directory):
# dovetail_perf backends that are active, idle in transaction, and the
# active ones by wait event ("CPU" when not waiting). PostgreSQL is queried
# as dovetail_perf with PERF_PG_PASSWORD from ~/.dovetail-perf.env, which sees
# its own backends' wait events.
set -uo pipefail

out=$1 container=${2:-} pghost=${3:-}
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

cpu_ticks() { awk '/^cpu /{idle=$5+$6; t=0; for(i=2;i<=9;i++) t+=$i; print t, idle}' /proc/stat; }
cg_usec() { awk '/^usage_usec/{print $2}' "$cg/cpu.stat"; }

read -r t0 i0 < <(cpu_ticks)
u0=$([[ -n "$cg" ]] && cg_usec || echo 0)
n0=$(date +%s%N)
printf 'ts\thost_busy_pct\tcores\tdovetail_cores\tdovetail_mib\tpg_active\tpg_idle_txn\tpg_waits\n' >"$out"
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
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$((n1 / 1000000000))" "$busy" "$ncpu" "$dc" "$dm" "$pa" "$pi" "$pw" >>"$out"
	t0=$t1 i0=$i1 n0=$n1
done
rm -f "$out.stop"
