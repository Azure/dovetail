#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
# Run the micro-benchmark suite with Dovetail and etcdbench on one host and
# PostgreSQL on another, over a real network.
#
# Usage:
#   scripts/perf/run-remote.sh <label> [out-dir]
#
# Environment:
#   PERF_PG_SSH        ssh target of the PostgreSQL host       (required unless
#                      PERF_PG_MANAGED=1)
#   PERF_PG_MANAGED    1 for a managed PostgreSQL (e.g. Azure Flexible Server)
#                      without shell access: SQL runs with psql from the app
#                      host as PERF_PG_ADMIN_USER / PERF_PG_ADMIN_PASSWORD from
#                      the app host's ~/.dovetail-perf.env. The crash workload
#                      and PERF_WAIT_SAMPLE need a shell and are unsupported.
#   PERF_PG_ADDR       address Dovetail uses to reach Postgres (required
#                      unless PERF_PG_SOCKET is set)
#   PERF_PG_SOCKET     colocated PostgreSQL: the directory of its unix socket
#                      on the app host, e.g. /var/run/postgresql. Dovetail
#                      connects over the socket, which is mounted into its
#                      container; PERF_PG_ADDR is unused and PERF_PG_SSH
#                      defaults to PERF_APP_SSH.              (default: TCP)
#   PERF_APP_SSH       ssh target running Dovetail + etcdbench (required)
#   PERF_BENCH_SSH     space-separated ssh targets running etcdbench instead
#                      of the app host; they connect to PERF_APP_ADDR. With
#                      more than one, cas and get workloads are split across
#                      all of them (etcdbench --micro-shard): each runs 1/n of
#                      the workload's concurrency, measuring starts at the same
#                      time on every host, and the results are merged with
#                      merge_clients.py. Other workloads run on the first host.
#                                                              (default: app host)
#   PERF_APP_ADDR      app host address reachable from PERF_BENCH_SSH; added
#                      to the server certificate               (required with
#                      PERF_BENCH_SSH)
#   PERF_BENCH_CLIENTS etcdbench gRPC client connections per bench host; each
#                      carries up to 256 concurrent streams       (default 8)
#   PERF_SYNC_COMMIT   on to keep synchronous_commit on; the default turns it
#                      off in the benchmark database              (default off)
#   PERF_SYNC_STANDBY  1 to require a synchronous standby: every rep checks
#                      pg_stat_replication for a standby in sync state before
#                      measuring and records replication state and lag before
#                      and after into <rep>.repl.tsv. Needs PERF_SYNC_COMMIT=on.
#                                                              (default off)
#   PERF_PGDATA        PostgreSQL data directory on the PostgreSQL host, for
#                      the manifest's filesystem facts   (default: from the server)
#   PERF_RESOURCE_SAMPLE 1 to sample host CPU, Dovetail CPU and memory, and
#                      PostgreSQL backend states and wait events every second
#                      of each measured step into <rep>.res.tsv (default off)
#   PERF_REPS          repetitions per workload                (default 3)
#   PERF_WORKLOADS     space-separated workload names          (default: all)
#                      get-c1024-k10m-v4096 and cas-c4096-k10m-v4096 specify
#                      value bytes and enable before/after storage snapshots.
#   PERF_STEP          measured duration per step              (default 20s)
#   PERF_POST_SEED_SQL SQL run in the benchmark database after seeding and
#                      before measuring, e.g. VACUUM ANALYZE      (default: none)
#   PERF_TRACK_PLANNING 1 to record planning time in pg_stat_statements
#                      (exported as plan_ms)                     (default: off)
#   PERF_PPROF_SECONDS capture N-second Dovetail CPU, mutex and block profiles
#                      per rep, starting 5s into the measured step (default: off)
#   PERF_TRACE_SECONDS capture an N-second Dovetail execution trace per rep,
#                      starting 5s into the measured step         (default: off)
#   PERF_WAIT_SAMPLE   1 to sample backend wait events every 20ms during the
#                      measured step and record pg_stat_wal deltas (default: off)
#   PERF_CRASH_AFTER   crash workload: seconds of writes before PostgreSQL is
#                      stopped with -m immediate               (default 20)
#   PERF_CRASH_DOWN    crash workload: seconds PostgreSQL stays down (default 5)
#   PERF_PG_CLUSTER    crash workload: pg_ctlcluster version and name
#                                                              (default "18 main")
#   PERF_SERVER_ARGS   extra flags for every Dovetail instance     (default: none)
#   PERF_SERVER_ENV    space-separated NAME=VALUE environment for every Dovetail
#                      instance and dovetail-ctl, e.g. GOMAXPROCS=32 (default: none)
#   PERF_SRC           source tree the Dovetail image is built from; etcdbench
#                      always comes from this checkout       (default: this checkout)
#   The admin dashboard/pprof listener binds 0.0.0.0:6060 (follower: 6061) on the app host for
#   monitoring during runs (conflicts with a running dovetail.service, hence:)
#   PERF_STOP_SERVICE  systemd unit on the app host to stop for the session
#                      and restart afterwards; empty to skip    (default dovetail.service)
#
# Prerequisites (one-time):
#   - Postgres host: role dovetail_perf with a password, pg_stat_statements in
#     shared_preload_libraries, and a pg_hba hostssl rule for the app host.
#     The ssh user needs passwordless sudo to run psql as postgres.
#   - App host: docker, and ~/.dovetail-perf.env containing PERF_PG_PASSWORD=...
#   - Managed PostgreSQL: pg_stat_statements allowed and preloaded, the admin
#     user a member of role dovetail_perf, and psql on the app host.
#
# Each workload/rep drops and recreates the dovetail_perf database, so runs
# never share data, revision state, or pg_stat_statements counters.
#
# Every run writes <out>/<label>/manifest.json: the facts of each host (VM size,
# kernel, CPU, the PostgreSQL data directory's filesystem and devices,
# PostgreSQL's version and non-default settings), the Dovetail commit and
# flags, and the bench hosts, read from the hosts at the start of the run.
# Each rep also writes <rep>.cmd with the etcdbench command lines it ran.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LABEL=${1:?usage: run-remote.sh <label> [out-dir]}
OUT=${2:-$ROOT/.perf-results}
MANAGED=${PERF_PG_MANAGED:-}
SOCKET=${PERF_PG_SOCKET:-}
APP_SSH=${PERF_APP_SSH:?set PERF_APP_SSH to the ssh target that runs Dovetail}
if [[ "$MANAGED" == 1 ]]; then
	[[ -z "$SOCKET" ]] || { echo "PERF_PG_SOCKET needs a self-hosted PostgreSQL, not PERF_PG_MANAGED" >&2; exit 2; }
	PG_SSH=""
elif [[ -n "$SOCKET" ]]; then
	PG_SSH=${PERF_PG_SSH:-$APP_SSH}
else
	PG_SSH=${PERF_PG_SSH:?set PERF_PG_SSH to the PostgreSQL ssh target}
fi
if [[ -n "$SOCKET" ]]; then
	PG_ADDR=$SOCKET
else
	PG_ADDR=${PERF_PG_ADDR:?set PERF_PG_ADDR to the address Dovetail uses to reach PostgreSQL}
fi
if [[ "${PERF_SYNC_STANDBY:-}" == 1 && "${PERF_SYNC_COMMIT:-off}" != on ]]; then
	echo "PERF_SYNC_STANDBY=1 needs PERF_SYNC_COMMIT=on: with synchronous_commit off, commits do not wait for the standby" >&2
	exit 2
fi
REPS=${PERF_REPS:-3}
STEP=${PERF_STEP:-20s}
STOP_SERVICE=${PERF_STOP_SERVICE-dovetail.service}
WORKLOADS=${PERF_WORKLOADS:-"cas-serial cas-sweep get-lin paginate watchlat watchlat-follower watchcreate cas-longrun"}
# Validate explicit dataset sizes before building images or resetting a database.
dataset_args() {
	local pattern='^(get|cas)-c([1-9][0-9]{0,5})-k([1-9][0-9]{0,8})([km]?)-v([1-9][0-9]{0,6})$'
	if [[ ! $1 =~ $pattern ]]; then
		echo "invalid dataset workload: $1 (expected get-c1024-k10m-v4096 or cas equivalent)" >&2
		return 2
	fi
	local op=${BASH_REMATCH[1]} workers=${BASH_REMATCH[2]} keys=${BASH_REMATCH[3]} bytes=${BASH_REMATCH[5]}
	case ${BASH_REMATCH[4]} in
	k) keys=$((keys * 1000)) ;;
	m) keys=$((keys * 1000000)) ;;
	esac
	# The CAS client silently expands its keyspace to at least one key per worker.
	if [[ $op == cas ]] && ((keys < workers)); then
		echo "CAS needs at least one key per worker: $1" >&2
		return 2
	fi
	local preload=""
	if [[ $op == cas ]] && ((keys > 1000000)); then
		if ((keys > 100000000)); then
			echo "bounded CAS preload supports at most 100 million keys" >&2
			return 2
		fi
		preload=" --micro-cas-bounded-preload"
	fi
	echo "--micro-workload $op --micro-concurrency $workers --micro-keys $keys --micro-value-size $bytes$preload"
}
for wl in $WORKLOADS; do
	if [[ $wl == *-v* ]]; then
		dataset_args "$wl" >/dev/null
	fi
done
SRC=$(cd "${PERF_SRC:-$ROOT}" && pwd)
REMOTE_DIR='~/dovetail-perf'
PORT=23379
FOLLOWER_PORT=23380
read -r -a BENCH_HOSTS <<<"${PERF_BENCH_SSH:-}"
BENCH_SSH=${BENCH_HOSTS[0]:-}
NBENCH=$((${#BENCH_HOSTS[@]} > 1 ? ${#BENCH_HOSTS[@]} : 1))
if [[ -n "$BENCH_SSH" ]]; then
	BENCH_ADDR=${PERF_APP_ADDR:?set PERF_APP_ADDR with PERF_BENCH_SSH}
	CERTS="$OUT/certs-$BENCH_ADDR"
else
	BENCH_ADDR=127.0.0.1
	CERTS="$OUT/certs"
fi
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn

SSH=(ssh -o BatchMode=yes)
app() { "${SSH[@]}" "$APP_SSH" "$@"; }
benchhost() { "${SSH[@]}" "${BENCH_SSH:-$APP_SSH}" "$@"; }
# benchon <i> <cmd>: run on bench host i (the app host without PERF_BENCH_SSH).
benchon() { local i=$1; shift; "${SSH[@]}" "${BENCH_HOSTS[$i]:-$APP_SSH}" "$@"; }
pg() { "${SSH[@]}" "$PG_SSH" "$@"; }
pgsql() { pg "sudo -u postgres psql -v ON_ERROR_STOP=1 -At $*"; }
if [[ "$MANAGED" == 1 ]]; then
	pg() { echo "PERF_PG_MANAGED=1: no shell on the PostgreSQL host" >&2; return 1; }
	# The admin password stays on the app host, like PERF_PG_PASSWORD.
	pgsql() {
		app ". ~/.dovetail-perf.env; PGHOST=$PG_ADDR PGUSER=\"\$PERF_PG_ADMIN_USER\" PGPASSWORD=\"\$PERF_PG_ADMIN_PASSWORD\" \
PGSSLMODE=require PGDATABASE=postgres psql -v ON_ERROR_STOP=1 -At $*"
	}
fi

mkdir -p "$OUT/$LABEL" "$OUT/bin"

SHA=$(git -C "$SRC" rev-parse --short HEAD)
IMAGE="dovetail-perf:$SHA"
if [[ -n "$(git -C "$SRC" status --porcelain)" ]]; then
	IMAGE="$IMAGE-dirty"
fi
echo "==> building $IMAGE"
docker build -q -t "$IMAGE" "$SRC" >/dev/null
if ! app docker image inspect "$IMAGE" >/dev/null 2>&1 || [[ "$IMAGE" == *-dirty ]]; then
	echo "==> copying $IMAGE to $APP_SSH"
	docker save "$IMAGE" | gzip -1 | app 'gunzip | docker load -q' >/dev/null
fi

echo "==> building etcdbench and dovetail-ctl"
(cd "$ROOT" && CGO_ENABLED=0 go build -o "$OUT/bin/etcdbench" ./cmd/etcdbench &&
	CGO_ENABLED=0 go build -o "$OUT/bin/dovetail-ctl" ./cmd/dovetail-ctl)

if [[ ! -f "$CERTS/dovetail-client.crt" ]]; then
	echo "==> generating certificates in $CERTS"
	mkdir -p "$CERTS"
	CTL="$OUT/bin/dovetail-ctl"
	"$CTL" tls create-ca --output-dir "$CERTS" >/dev/null
	"$CTL" tls create-server-cert --output-dir "$CERTS" --ca-file "$CERTS/ca.crt" --ca-key-file "$CERTS/ca.key" \
		--hostnames localhost --ips "127.0.0.1,::1${BENCH_SSH:+,$BENCH_ADDR}" >/dev/null
	"$CTL" tls create-client-cert --output-dir "$CERTS" --ca-file "$CERTS/ca.crt" --ca-key-file "$CERTS/ca.key" >/dev/null
	chmod a+r "$CERTS"/*
fi

echo "==> staging files on $APP_SSH"
app "mkdir -p $REMOTE_DIR/bin $REMOTE_DIR/certs $REMOTE_DIR/out && chmod 700 $REMOTE_DIR"
scp -q -o BatchMode=yes "$OUT/bin/etcdbench" "$APP_SSH:dovetail-perf/bin/etcdbench"
scp -q -o BatchMode=yes "$CERTS"/* "$APP_SSH:dovetail-perf/certs/"
scp -q -o BatchMode=yes "$ROOT/scripts/perf/sample-resources.sh" "$APP_SSH:dovetail-perf/bin/sample-resources.sh"
scp -q -o BatchMode=yes "$ROOT/scripts/perf/host-facts.sh" "$APP_SSH:dovetail-perf/bin/host-facts.sh"
for h in "${BENCH_HOSTS[@]}"; do
	echo "==> staging etcdbench on $h"
	"${SSH[@]}" "$h" "mkdir -p $REMOTE_DIR/bin $REMOTE_DIR/certs $REMOTE_DIR/out && chmod 700 $REMOTE_DIR"
	scp -q -o BatchMode=yes "$OUT/bin/etcdbench" "$h:dovetail-perf/bin/etcdbench"
	scp -q -o BatchMode=yes "$CERTS"/dovetail-client.* "$CERTS"/ca.crt "$h:dovetail-perf/certs/"
	scp -q -o BatchMode=yes "$ROOT/scripts/perf/sample-resources.sh" "$ROOT/scripts/perf/host-facts.sh" "$h:dovetail-perf/bin/"
done
# The DSN file is built on the app host so the password never leaves it.
if [[ -n "$SOCKET" ]]; then
	# Over the unix socket there is no TLS; the password still authenticates
	# (pg_hba: local dovetail_perf dovetail_perf scram-sha-256).
	DSN_FMT="postgres://dovetail_perf:%s@/dovetail_perf?host=$SOCKET"
	SOCKET_MOUNT="-v $SOCKET:$SOCKET"
else
	DSN_FMT="postgres://dovetail_perf:%s@$PG_ADDR:5432/dovetail_perf?sslmode=require"
	SOCKET_MOUNT=""
fi
app "set -e; . ~/.dovetail-perf.env; umask 077
printf '$DSN_FMT\n' \"\$PERF_PG_PASSWORD\" > $REMOTE_DIR/dsn
chmod 644 $REMOTE_DIR/dsn"

restore_service() {
	app "docker rm -f dovetail-perf dovetail-perf-2 >/dev/null 2>&1 || true"
	if [[ -n "$STOP_SERVICE" ]]; then
		echo "==> restarting $STOP_SERVICE on $APP_SSH"
		app "sudo systemctl start $STOP_SERVICE" || true
	fi
}
if [[ -n "$STOP_SERVICE" ]]; then
	echo "==> stopping $STOP_SERVICE on $APP_SSH for this session"
	app "sudo systemctl stop $STOP_SERVICE"
fi
trap restore_service EXIT

BENCH="$REMOTE_DIR/bin/etcdbench --endpoints $BENCH_ADDR:$PORT \
--cert $REMOTE_DIR/certs/dovetail-client.crt --key $REMOTE_DIR/certs/dovetail-client.key --cacert $REMOTE_DIR/certs/ca.crt \
--clients ${PERF_BENCH_CLIENTS:-8} --mode micro --micro-label $LABEL --micro-step-duration $STEP"

# conc_of / keys_of <workload>: the concurrency and key count of a
# <op>-c<N>-k<K> workload name.
conc_of() { local c=${1#*-c}; echo "${c%%-k*}"; }
keys_of() {
	local k=${1##*-k}
	case "$k" in
	*m) echo $((${k%m} * 1000000)) ;;
	*k) echo $((${k%k} * 1000)) ;;
	*) echo "$k" ;;
	esac
}

workload_args() {
	case "$1" in
	*-v*) dataset_args "$1" ;;
	cas-serial) echo "--micro-workload cas --micro-concurrency 1" ;;
	cas-sweep) echo "--micro-workload cas --micro-concurrency 16,64,256" ;;
	# Single-concurrency steps over a larger key set, e.g. cas-c4096-k1m or
	# get-c1024-k100k: k and m are thousands and millions of keys.
	cas-c[0-9]*-k[0-9]*) echo "--micro-workload cas --micro-concurrency $(conc_of "$1") --micro-keys $(keys_of "$1")" ;;
	get-c[0-9]*-k[0-9]*) echo "--micro-workload get --micro-concurrency $(conc_of "$1") --micro-keys $(keys_of "$1")" ;;
	# Single-concurrency steps for saturation ladders: cas-c1024, get-c4096,
	# cw10-c1024 (CAS with 10 prefix watches per written key).
	cas-c[0-9]*) echo "--micro-workload cas --micro-concurrency ${1#cas-c}" ;;
	get-c[0-9]*) echo "--micro-workload get --micro-concurrency ${1#get-c}" ;;
	cw10-c[0-9]*) echo "--micro-workload cas --micro-concurrency ${1#cw10-c} --micro-cas-watches 10" ;;
	cas-longrun1) echo "--micro-workload cas --micro-concurrency 1 --micro-preload-revisions 110000" ;;
	cas-longrun) echo "--micro-workload cas --micro-concurrency 1,64 --micro-preload-revisions 110000" ;;
	# CAS with every written key matched by 3 or 10 registered prefix watches.
	cas-watch0) echo "--micro-workload cas --micro-concurrency 1,64" ;;
	cas-watch3) echo "--micro-workload cas --micro-concurrency 1,64 --micro-cas-watches 3" ;;
	cas-watch10) echo "--micro-workload cas --micro-concurrency 1,64 --micro-cas-watches 10" ;;
	get-lin) echo "--micro-workload get --micro-concurrency 1,16,64,256" ;;
	paginate) echo "--micro-workload paginate --micro-keys 50000 --micro-page-limit 500 --micro-iterations 10" ;;
	watchlat) echo "--micro-workload watchlat --micro-idle-prefixes 100 --micro-write-qps 50" ;;
	# Writes go to the leader; the watch runs on a second instance (follower).
	watchlat-follower) echo "--micro-workload watchlat --micro-idle-prefixes 100 --micro-write-qps 50 --watch-endpoints $BENCH_ADDR:$FOLLOWER_PORT" ;;
	watchgap) echo "--mode watchgap --watchgap-rounds 300" ;;
	watchgap-follower) echo "--mode watchgap --watchgap-rounds 300 --watch-endpoints $BENCH_ADDR:$FOLLOWER_PORT" ;;
	# During measurement a watcher on the active prefix stops reading every 8s;
	# measures whether it holds back the measured watcher on the same pattern.
	watchlat-stalled) echo "--micro-workload watchlat --micro-idle-prefixes 0 --micro-write-qps 200 --micro-value-size 32768 --micro-stalled-watchers 1 --micro-step-duration 40s" ;;
	watchcreate) echo "--micro-workload watchcreate --micro-iterations 2000 --micro-create-workers 16" ;;
	# Non-micro modes: their reporter summary is converted to result JSON.
	# load writes the default 150k-key, 2KB dataset as fast as 500 workers can.
	load) echo "--mode load --qps 0" ;;
	# slowwatch writes at 5000/s for 60s with one fast and one throttled watcher.
	slowwatch) echo "--mode slowwatch --duration 60s" ;;
	*) echo "unknown workload $1" >&2; return 1 ;;
	esac
}

reset_db() {
	if [[ "$MANAGED" == 1 ]]; then
		# Azure's own superuser sessions visit databases and FORCE cannot end
		# them; block new connections and retry until they leave.
		pgsql -q -c "'ALTER DATABASE dovetail_perf ALLOW_CONNECTIONS false'" >/dev/null 2>&1 || true
		local i
		for i in $(seq 1 30); do
			pgsql -q -c "'DROP DATABASE IF EXISTS dovetail_perf WITH (FORCE)'" >/dev/null 2>&1 && break
			[[ $i == 30 ]] && { echo "reset_db: could not drop dovetail_perf" >&2; return 1; }
			sleep 2
		done
	else
		pgsql -q -c "'DROP DATABASE IF EXISTS dovetail_perf WITH (FORCE)'" >/dev/null
	fi
	pgsql -q -c "'CREATE DATABASE dovetail_perf OWNER dovetail_perf'" >/dev/null
	if [[ "${PERF_SYNC_COMMIT:-off}" != on ]]; then
		pgsql -q -c "'ALTER DATABASE dovetail_perf SET synchronous_commit = off'" >/dev/null
	fi
	if [[ "$MANAGED" == 1 ]]; then
		# Azure's template public schema belongs to azure_pg_admin; give it to the
		# database owner, as a self-hosted PostgreSQL 15+ does.
		pgsql -q -d dovetail_perf -c "'ALTER SCHEMA public OWNER TO dovetail_perf'" >/dev/null
	fi
	pgsql -q -d dovetail_perf -c "'CREATE EXTENSION pg_stat_statements'" >/dev/null
	if [[ "${PERF_TRACK_PLANNING:-}" == 1 ]]; then
		pgsql -q -c "'ALTER DATABASE dovetail_perf SET pg_stat_statements.track_planning = on'" >/dev/null
	fi
}

needs_follower() { [[ "$1" == *-follower ]]; }

# start_resource_sampling <name>: sample the app host (host CPU, the Dovetail
# container, PostgreSQL backends as dovetail_perf) and, with a separate bench
# host, that host's CPU, until stop_resource_sampling.
start_resource_sampling() {
	app "nohup bash $REMOTE_DIR/bin/sample-resources.sh $REMOTE_DIR/out/$1.res.tsv dovetail-perf $PG_ADDR $SAMPLE_PGDATA \
>/dev/null 2>&1 </dev/null &"
	local i
	for i in "${!BENCH_HOSTS[@]}"; do
		benchon "$i" "nohup bash $REMOTE_DIR/bin/sample-resources.sh $REMOTE_DIR/out/$1.bench-res$(bench_suffix "$i").tsv >/dev/null 2>&1 </dev/null &"
	done
}

# bench_suffix <i>: file name suffix of bench host i's outputs. A single bench
# host keeps the historical names.
bench_suffix() { ((NBENCH > 1)) && echo ".$1" || true; }

# stop_resource_sampling <name> <base>
stop_resource_sampling() {
	local i sfx
	app "touch $REMOTE_DIR/out/$1.res.tsv.stop"
	for i in "${!BENCH_HOSTS[@]}"; do
		benchon "$i" "touch $REMOTE_DIR/out/$1.bench-res$(bench_suffix "$i").tsv.stop"
	done
	sleep 2
	scp -q -o BatchMode=yes "$APP_SSH:dovetail-perf/out/$1.res.tsv" "$2.res.tsv" || true
	for i in "${!BENCH_HOSTS[@]}"; do
		sfx=$(bench_suffix "$i")
		scp -q -o BatchMode=yes "${BENCH_HOSTS[$i]}:dovetail-perf/out/$1.bench-res$sfx.tsv" "$2.bench-res$sfx.tsv" || true
	done
}

# crash_cycle <name> <base>: write while PostgreSQL crashes (immediate stop
# discards WAL still in shared buffers), restart it, then require every
# acknowledged write to be present at its acknowledged revision.
crash_cycle() {
	local name=$1 base=$2 cluster=${PERF_PG_CLUSTER:-18 main}
	local log="$REMOTE_DIR/out/$name.crash.jsonl"
	benchhost "$BENCH --mode crash-write --crash-log $log --crash-duration 60s" >"$base.write.log" 2>&1 &
	local writer=$!
	sleep "${PERF_CRASH_AFTER:-20}"
	echo "    crashing PostgreSQL ($cluster) at $(date -u +%T)"
	pg "sudo pg_ctlcluster $cluster stop -m immediate"
	sleep "${PERF_CRASH_DOWN:-5}"
	pg "sudo pg_ctlcluster $cluster start"
	echo "    PostgreSQL restarted at $(date -u +%T)"
	wait "$writer" || echo "    writer exited non-zero" >&2
	if [[ "$(app "docker inspect -f '{{.State.Running}}' dovetail-perf" 2>/dev/null)" != true ]]; then
		echo "    dovetail exited; restarting container"
		app "docker start dovetail-perf >/dev/null"
	fi
	wait_ready "$PORT" dovetail-perf
	benchhost "$BENCH --mode crash-verify --crash-log $log" 2>&1 | grep -v '"level":"warn"' | tee "$base.verify.log"
	grep -h "crash-write:" "$base.write.log" | tee -a "$base.verify.log"
	scp -q -o BatchMode=yes "$APP_SSH:dovetail-perf/out/$name.crash.jsonl" "$base.crash.jsonl" || true
	app "docker logs dovetail-perf 2>&1 | tail -300" >"$base.server.log" 2>&1 || true
}

# Dovetail flags common to every instance; the manifest records them.
SERVER_FLAGS="--backend=postgres --max-range-response-bytes=268435456 --range-max-inflight=8 \
--latest-direct-range-max-inflight=16 --latest-direct-range-encoded-budget-bytes=536870912 ${PERF_SERVER_ARGS:-}"

# run_instance <container> <client-port> <grpc-port> <admin-port>
run_instance() {
	local env="" kv
	for kv in ${PERF_SERVER_ENV:-}; do env+=" -e $kv"; done
	app "set -e; docker run -d --name $1 --network host -e LOG_LEVEL=WARN$env \
  -e DOVETAIL_POSTGRES_DSN_FILE=/etc/dovetail/dsn $SOCKET_MOUNT \
  -v $REMOTE_DIR/dsn:/etc/dovetail/dsn:ro -v $REMOTE_DIR/certs:/etc/dovetail/certs:ro $IMAGE \
  --port=$2 --grpc-address=127.0.0.1:$3 --pprof-address=0.0.0.0 --pprof-port=$4 $SERVER_FLAGS \
  --client-cert-auth --trusted-ca-file=/etc/dovetail/certs/ca.crt --trusted-ca-key=/etc/dovetail/certs/ca.key \
  --cert-file=/etc/dovetail/certs/server.crt --key-file=/etc/dovetail/certs/server.key >/dev/null"
}

# wait_ready <client-port> <container>
wait_ready() {
	for _ in $(seq 1 120); do
		# Bounded: a dial to a server that exited can block indefinitely.
		if benchhost "timeout 15 ${BENCH/--endpoints $BENCH_ADDR:$PORT/--endpoints $BENCH_ADDR:$1} --micro-workload get --micro-keys 1 \
--micro-concurrency 1 --micro-step-duration 100ms --micro-warmup 0s --micro-prefix /perf-ready/" >/dev/null 2>&1; then
			return 0
		fi
		if [[ "$(app "docker inspect -f '{{.State.Running}}' $2" 2>/dev/null)" == false ]]; then
			break
		fi
		sleep 1
	done
	echo "$2 did not become ready" >&2
	app "docker logs --tail 50 $2" >&2
	return 1
}

# start_dovetail <workload>: the first instance becomes the revision leader
# before any follower starts.
start_dovetail() {
	local env="" kv
	for kv in ${PERF_SERVER_ENV:-}; do env+=" -e $kv"; done
	app "set -e; docker rm -f dovetail-perf dovetail-perf-2 >/dev/null 2>&1 || true
docker run --rm --network host --entrypoint /dovetail-ctl -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn$env \
  $SOCKET_MOUNT -v $REMOTE_DIR/dsn:/etc/dovetail/dsn:ro $IMAGE \
  db fencing-init --confirm-offline --dsn=\"\$(cat $REMOTE_DIR/dsn)\" >/dev/null"
	run_instance dovetail-perf "$PORT" 50052 6060
	wait_ready "$PORT" dovetail-perf
	if needs_follower "$1"; then
		run_instance dovetail-perf-2 "$FOLLOWER_PORT" 50053 6061
		wait_ready "$FOLLOWER_PORT" dovetail-perf-2
	fi
}

# sharded <args>: whether a workload is split across the bench hosts: cas
# and get workloads whose every concurrency level divides among them. Others,
# such as serial (concurrency 1) latency runs, use the first bench host.
sharded() {
	local c
	((NBENCH > 1)) && [[ "$1" =~ --micro-workload\ (cas|get) ]] || return 1
	[[ "$1" =~ --micro-concurrency\ ([0-9,]+) ]] || return 1
	for c in ${BASH_REMATCH[1]//,/ }; do
		((c % NBENCH == 0)) || return 1
	done
}

# per_host_args <args>: the args with each --micro-concurrency level divided
# among the bench hosts.
per_host_args() {
	local args=$1 levels out="" c
	[[ "$args" =~ --micro-concurrency\ ([0-9,]+) ]] || { echo "$args"; return; }
	levels=${BASH_REMATCH[1]}
	for c in ${levels//,/ }; do
		if ((c % NBENCH != 0)); then
			echo "concurrency $c does not divide among $NBENCH bench hosts" >&2
			return 1
		fi
		out+="${out:+,}$((c / NBENCH))"
	done
	echo "${args/--micro-concurrency $levels/--micro-concurrency $out}"
}

# conn_args <args>: --clients for a bench host running <args>: enough gRPC
# connections for its highest concurrency at the server's 256 streams per
# connection, and at least PERF_BENCH_CLIENTS.
conn_args() {
	local n=${PERF_BENCH_CLIENTS:-8} c
	if [[ "$1" =~ --micro-concurrency\ ([0-9,]+) ]]; then
		for c in ${BASH_REMATCH[1]//,/ }; do
			((c > n * 256)) && n=$(((c + 255) / 256))
		done
	fi
	echo "--clients $n"
}

# measure <name> <base> <args>: run the measured step(s) and leave the
# results in <base>.json. A sharded workload runs on every bench host,
# starting together, and the per-host results are merged.
measure() {
	local name=$1 base=$2 args=$3 i pids=() per start rc=0 cmd lead
	if ! sharded "$args"; then
		cmd="$BENCH $(conn_args "$args") $args --micro-skip-seed --micro-histogram --micro-json $REMOTE_DIR/out/$name.json"
		echo "${BENCH_SSH:-$APP_SSH}: $cmd" >>"$base.cmd"
		benchhost "$cmd" 2>&1 | grep -v '"level":"warn"' | tee "$base.log"
		scp -q -o BatchMode=yes "${BENCH_SSH:-$APP_SSH}:dovetail-perf/out/$name.json" "$base.json"
		return
	fi
	per=$(per_host_args "$args")
	# The start time comes from the first bench host's clock, which the
	# others share through NTP; this machine's clock may differ.
	# A cas run first lists its keys' revisions (etcdbench loadRevisions):
	# about 45s for 1M keys on 4 vCPU with two bench hosts listing at once.
	lead=10
	if [[ $args =~ --micro-keys\ ([0-9]+) ]]; then
		local keys=${BASH_REMATCH[1]}
		# Bounded pages avoid counting the remaining prefix. Allow one minute
		# plus 1s per 40k keys. A late client still fails before measurement.
		if [[ $args == *--micro-cas-bounded-preload* ]]; then
			lead=$((60 + keys / 40000))
		elif [[ $args != *'--micro-workload get '* || $args != *'--micro-value-size '* ]]; then
			lead=$((10 + keys / 8000))
		fi
	fi
	start=$(benchhost "echo \$(( \$(date +%s) + $lead ))")
	for i in "${!BENCH_HOSTS[@]}"; do
		cmd="$BENCH $(conn_args "$per") $per --micro-shard $i/$NBENCH --micro-start-at $start --micro-skip-seed --micro-histogram \
--micro-json $REMOTE_DIR/out/$name.$i.json"
		echo "${BENCH_HOSTS[$i]}: $cmd" >>"$base.cmd"
		benchon "$i" "$cmd" 2>&1 | grep -v '"level":"warn"' >"$base.client$i.log" &
		pids+=($!)
	done
	for i in "${!pids[@]}"; do
		wait "${pids[$i]}" || rc=1
	done
	cat "$base.client0.log" >"$base.log"
	((rc == 0)) || { echo "a bench host failed; see $base.client*.log" >&2; return 1; }
	for i in "${!BENCH_HOSTS[@]}"; do
		scp -q -o BatchMode=yes "${BENCH_HOSTS[$i]}:dovetail-perf/out/$name.$i.json" "$base.client$i.json"
	done
	python3 "$ROOT/scripts/perf/merge_clients.py" "$base.json" "$base".client[0-9]*.json
	python3 - "$base.json" <<'PY' | tee -a "$base.log"
import json, sys
for r in json.load(open(sys.argv[1])):
    print(f"merged {r['workload']:<8} {r['metric']:<16} c={r['concurrency']:<5} {r['throughput']:10.1f}/s "
          f"p50={r['p50_ms']:.2f}ms p99={r['p99_ms']:.2f}ms window_skew={r['extra']['window_skew_s']:.3f}s")
PY
}

# replication_state <file> <phase>: append the standbys' state and lag.
replication_state() {
	pgsql -F "\$'\\t'" -c "\"SELECT '$2', now(), application_name, state, sync_state, write_lag, flush_lag, replay_lag
  FROM pg_stat_replication ORDER BY application_name\"" >>"$1"
}

# require_sync_standby: fail unless a standby is attached in sync state.
require_sync_standby() {
	local n
	n=$(pgsql -c "\"SELECT count(*) FROM pg_stat_replication WHERE sync_state IN ('sync', 'quorum')\"")
	if [[ "$n" -lt 1 ]]; then
		echo "PERF_SYNC_STANDBY=1 but no standby is in sync state:" >&2
		pgsql -c "'SELECT application_name, state, sync_state FROM pg_stat_replication'" >&2 || true
		return 1
	fi
}

# write_manifest: record the environment of this run as it is on the hosts.
# SAMPLE_PGDATA: PGDATA when PostgreSQL is on the app host, for disk sampling;
# set by write_manifest.
SAMPLE_PGDATA=""
write_manifest() {
	local facts="$OUT/$LABEL/facts" pgdata="${PERF_PGDATA:-}" i
	mkdir -p "$facts"
	if [[ -z "$MANAGED" && -z "$pgdata" ]]; then
		pgdata=$(pgsql -c "'SHOW data_directory'")
	fi
	if [[ -n "$MANAGED" ]]; then
		app "bash $REMOTE_DIR/bin/host-facts.sh" >"$facts/app.json"
	elif [[ "$PG_SSH" == "$APP_SSH" ]]; then
		app "bash $REMOTE_DIR/bin/host-facts.sh $pgdata" >"$facts/app.json"
		SAMPLE_PGDATA=$pgdata
	else
		app "bash $REMOTE_DIR/bin/host-facts.sh" >"$facts/app.json"
		pg "bash -s $pgdata" <"$ROOT/scripts/perf/host-facts.sh" >"$facts/postgres.json"
	fi
	if [[ -n "${PERF_STANDBY_SSH:-}" ]]; then
		"${SSH[@]}" "$PERF_STANDBY_SSH" "bash -s $pgdata" <"$ROOT/scripts/perf/host-facts.sh" >"$facts/standby.json"
	fi
	for i in "${!BENCH_HOSTS[@]}"; do
		benchon "$i" "bash $REMOTE_DIR/bin/host-facts.sh" >"$facts/bench$i.json"
	done
	if [[ -z "$MANAGED" ]]; then
		pgsql -F "\$'\\t'" -c "\"SELECT application_name, sync_state FROM pg_stat_replication\"" >"$facts/replication.tsv" || true
	fi
	local harness
	harness=$(git -C "$ROOT" rev-parse HEAD)
	if [[ -n $(git -C "$ROOT" status --porcelain) ]]; then harness+=-dirty; fi
	MF_HARNESS=$harness \
	MF_LABEL=$LABEL MF_SHA=$SHA MF_IMAGE=$IMAGE MF_FLAGS=$SERVER_FLAGS MF_ENV=${PERF_SERVER_ENV:-} \
		MF_SOCKET=$SOCKET MF_MANAGED=$MANAGED MF_PG_ADDR=$PG_ADDR MF_SYNC_COMMIT=${PERF_SYNC_COMMIT:-off} \
		MF_SYNC_STANDBY=${PERF_SYNC_STANDBY:-} MF_NBENCH=$NBENCH MF_CLIENTS=${PERF_BENCH_CLIENTS:-8} \
		MF_STEP=$STEP MF_REPS=$REPS MF_WORKLOADS=$WORKLOADS \
		python3 - "$OUT/$LABEL" <<'PY'
import datetime, json, os, sys
d, e = sys.argv[1], os.environ
fdir = os.path.join(d, "facts")
hosts = {f[:-5]: json.load(open(os.path.join(fdir, f))) for f in sorted(os.listdir(fdir)) if f.endswith(".json")}
repl = os.path.join(fdir, "replication.tsv")
standbys = []
if os.path.exists(repl):
    standbys = [dict(zip(("application_name", "sync_state"), l.split("\t"))) for l in open(repl).read().splitlines() if l]
if e["MF_SOCKET"]:
    conn = "unix socket " + e["MF_SOCKET"]
elif e["MF_MANAGED"]:
    conn = "managed, tcp " + e["MF_PG_ADDR"]
else:
    conn = "tcp " + e["MF_PG_ADDR"]
manifest = {
    "label": e["MF_LABEL"],
    "harness_commit": e["MF_HARNESS"],
    "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
    "dovetail": {"commit": e["MF_SHA"], "image": e["MF_IMAGE"], "flags": " ".join(e["MF_FLAGS"].split()), "env": e["MF_ENV"]},
    "postgres_connection": conn,
    "synchronous_commit": e["MF_SYNC_COMMIT"],
    "sync_standby_required": e["MF_SYNC_STANDBY"] == "1",
    "standbys": standbys,
    "bench": {"hosts": int(e["MF_NBENCH"]), "grpc_clients_per_host": int(e["MF_CLIENTS"])},
    "step": e["MF_STEP"],
    "reps": int(e["MF_REPS"]),
    "workloads": e["MF_WORKLOADS"].split(),
    "hosts": hosts,
}
with open(os.path.join(d, "manifest.json"), "w") as f:
    json.dump(manifest, f, indent=2)
PY
	echo "==> manifest in $OUT/$LABEL/manifest.json"
}

write_manifest

for wl in $WORKLOADS; do
	for rep in $(seq 1 "$REPS"); do
		name="$wl-net-r$rep"
		base="$OUT/$LABEL/$name"
		echo "==> [$LABEL] $wl rep=$rep"
		app "docker rm -f dovetail-perf dovetail-perf-2 >/dev/null 2>&1 || true"
		reset_db
		start_dovetail "$wl"
		if [[ "$wl" == watchgap* ]]; then
			# Bound the run: a watch that is never created blocks a round forever.
			benchhost "timeout 30m $BENCH $(workload_args "$wl")" 2>&1 | grep -v '"level":"warn"' | tee "$base.log" | grep -E "watchgap" || true
			app "docker logs dovetail-perf 2>&1 | tail -300" >"$base.server.log" 2>&1 || true
			if needs_follower "$wl"; then
				app "docker logs dovetail-perf-2 2>&1 | tail -300" >"$base.follower.log" 2>&1 || true
			fi
			continue
		fi
		if [[ "$wl" == load || "$wl" == slowwatch ]]; then
			benchhost "timeout 30m $BENCH $(workload_args "$wl")" 2>&1 | grep -v '"level":"warn"' >"$base.log" || true
			python3 "$ROOT/scripts/perf/report_to_json.py" "$wl" <"$base.log" >"$base.json"
			pgsql -d dovetail_perf -c "\"SELECT coalesce(json_agg(t), '[]') FROM (
  SELECT calls, round(total_exec_time::numeric, 2) AS total_ms, round(total_plan_time::numeric, 2) AS plan_ms, rows,
         left(regexp_replace(query, '\\s+', ' ', 'g'), 300) AS query
  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'dovetail_perf')
  ORDER BY calls DESC LIMIT 60) t\"" >"$base.pgss.json" || true
			app "docker logs dovetail-perf 2>&1 | tail -200" >"$base.server.log" 2>&1 || true
			# The first warnings show why a run went wrong; the tail is often
			# only the clients' resulting deadline errors.
			app "docker logs dovetail-perf 2>&1 | grep -E ' (WRN|ERR) ' | grep -v 'context deadline exceeded' | head -300" >"$base.server-warn.log" 2>&1 || true
			app "docker logs dovetail-perf 2>&1 | grep -E 'revision (term retired|allocation stuck|completion unpublished|operation failed)|reason=' | grep -v 'gRPC unary error' | head -100" >"$base.retire.log" 2>&1 || true
			continue
		fi
		if [[ "$wl" == crash ]]; then
			crash_cycle "$name" "$base"
			continue
		fi
		rm -f "$base.cmd"
		args=$(workload_args "$wl")
		seed_args=$args
		if sharded "$args"; then
			# Seed the whole run's key set, sized for every shard's workers.
			seed_args="$(per_host_args "$args") --micro-shard 0/$NBENCH"
		fi
		echo "${BENCH_SSH:-$APP_SSH}: $BENCH $seed_args --micro-seed-only" >>"$base.cmd"
		if ! benchhost "$BENCH $seed_args --micro-seed-only" >"$base.seed.log" 2>&1; then
			# Preserve diagnostics before the EXIT trap removes the benchmark server.
			app "docker logs --tail 1000 dovetail-perf" >"$base.seed.server.log" 2>&1 || true
			echo "seeding failed; see $base.seed.log and $base.seed.server.log" >&2
			exit 1
		fi
		if [[ "${PERF_SYNC_STANDBY:-}" == 1 ]]; then
			require_sync_standby
			replication_state "$base.repl.tsv" before
		fi
		if [[ -n "${PERF_POST_SEED_SQL:-}" ]]; then
			pgsql -d dovetail_perf -c "'$PERF_POST_SEED_SQL'" >/dev/null
		fi
		if [[ $wl == *-v* ]]; then
			pgsql -X -d dovetail_perf -f - <"$ROOT/scripts/perf/storage.sql" >"$base.storage.before.json"
		fi
		if ! pgsql -d dovetail_perf -c "'SELECT pg_stat_statements_reset()'" >/dev/null && [[ "$MANAGED" != 1 ]]; then
			exit 1
		fi
		sampler=""
		if [[ "${PERF_WAIT_SAMPLE:-}" == 1 ]]; then
			pgsql -c "'SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal'" >"$base.wal.before"
			# Sample backends of the benchmark database for 15s, starting 5s
			# into the measured step.
			(sleep 5 && pg "sudo -u postgres psql -At -d dovetail_perf -c \"CREATE TEMP TABLE s (t text, e text, st text);
DO \\\$\\\$ BEGIN FOR i IN 1..750 LOOP
  INSERT INTO s SELECT coalesce(wait_event_type, 'CPU'), coalesce(wait_event, '-'), state
    FROM pg_stat_activity WHERE datname = 'dovetail_perf' AND pid <> pg_backend_pid() AND state <> 'idle';
  PERFORM pg_sleep(0.02);
END LOOP; END \\\$\\\$;
SELECT count(*), t, e, st FROM s GROUP BY 2, 3, 4 ORDER BY 1 DESC;\"" >"$base.waits") &
			sampler=$!
		fi
		tracer=""
		if [[ -n "${PERF_TRACE_SECONDS:-}" ]]; then
			(sleep 5 && app "curl -sf -o $REMOTE_DIR/out/$name.trace \
http://127.0.0.1:6060/debug/pprof/trace?seconds=$PERF_TRACE_SECONDS" &&
				scp -q -o BatchMode=yes "$APP_SSH:dovetail-perf/out/$name.trace" "$base.trace") &
			tracer=$!
		fi
		profiler=""
		if [[ -n "${PERF_PPROF_SECONDS:-}" ]]; then
			(sleep 5 && app "curl -sf -o $REMOTE_DIR/out/$name.cpu.pprof \
http://127.0.0.1:6060/debug/pprof/profile?seconds=$PERF_PPROF_SECONDS &
curl -sf -o $REMOTE_DIR/out/$name.mutex.pprof http://127.0.0.1:6060/debug/pprof/mutex?seconds=$PERF_PPROF_SECONDS &
curl -sf -o $REMOTE_DIR/out/$name.block.pprof http://127.0.0.1:6060/debug/pprof/block?seconds=$PERF_PPROF_SECONDS &
wait" &&
				for k in cpu mutex block; do
					scp -q -o BatchMode=yes "$APP_SSH:dovetail-perf/out/$name.$k.pprof" "$base.$k.pprof"
				done) &
			profiler=$!
		fi
		if [[ "${PERF_RESOURCE_SAMPLE:-}" == 1 ]]; then
			start_resource_sampling "$name"
		fi
		measure "$name" "$base" "$args"
		if [[ $wl == *-v* ]]; then
			pgsql -X -d dovetail_perf -f - <"$ROOT/scripts/perf/storage.sql" >"$base.storage.after.json"
		fi
		if [[ "${PERF_SYNC_STANDBY:-}" == 1 ]]; then
			replication_state "$base.repl.tsv" after
		fi
		if [[ "${PERF_RESOURCE_SAMPLE:-}" == 1 ]]; then
			stop_resource_sampling "$name" "$base"
		fi
		[[ -z "$profiler" ]] || wait "$profiler" || echo "profile capture failed" >&2
		[[ -z "$tracer" ]] || wait "$tracer" || echo "trace capture failed" >&2
		if [[ -n "$sampler" ]]; then
			wait "$sampler" || echo "wait sampling failed" >&2
			pgsql -c "'SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal'" >"$base.wal.after"
		fi
		pgsql -d dovetail_perf -c "\"SELECT coalesce(json_agg(t), '[]') FROM (
  SELECT calls, round(total_exec_time::numeric, 2) AS total_ms, round(total_plan_time::numeric, 2) AS plan_ms, rows,
         left(regexp_replace(query, '\\s+', ' ', 'g'), 300) AS query
  FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'dovetail_perf')
  ORDER BY calls DESC LIMIT 60) t\"" >"$base.pgss.json"
		app "docker logs dovetail-perf 2>&1 | tail -200" >"$base.server.log" 2>&1 || true
		app "docker logs dovetail-perf 2>&1 | grep -E ' (WRN|ERR) ' | grep -v 'context deadline exceeded' | head -300" >"$base.server-warn.log" 2>&1 || true
		# Term retirements and their triggers, which the first warnings can miss
		# once clients start failing.
		app "docker logs dovetail-perf 2>&1 | grep -E 'revision (term retired|allocation stuck|completion unpublished|operation failed)|reason=' | grep -v 'gRPC unary error' | head -100" >"$base.retire.log" 2>&1 || true
		if needs_follower "$wl"; then
			app "docker logs dovetail-perf-2 2>&1 | tail -200" >"$base.follower.log" 2>&1 || true
		fi
	done
done
echo "==> results in $OUT/$LABEL"
