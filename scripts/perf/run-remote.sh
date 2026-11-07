#!/usr/bin/env bash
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
#   PERF_PG_ADDR       address Dovetail uses to reach Postgres (required)
#   PERF_APP_SSH       ssh target running Dovetail + etcdbench (required)
#   PERF_BENCH_SSH     ssh target running etcdbench instead of the app host;
#                      it connects to PERF_APP_ADDR            (default: app host)
#   PERF_APP_ADDR      app host address reachable from PERF_BENCH_SSH; added
#                      to the server certificate               (required with
#                      PERF_BENCH_SSH)
#   PERF_BENCH_CLIENTS etcdbench gRPC client connections; each carries up to
#                      256 concurrent streams                     (default 8)
#   PERF_SYNC_COMMIT   on to keep synchronous_commit on; the default turns it
#                      off in the benchmark database              (default off)
#   PERF_RESOURCE_SAMPLE 1 to sample host CPU, Dovetail CPU and memory, and
#                      PostgreSQL backend states and wait events every second
#                      of each measured step into <rep>.res.tsv (default off)
#   PERF_REPS          repetitions per workload                (default 3)
#   PERF_WORKLOADS     space-separated workload names          (default: all)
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
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LABEL=${1:?usage: run-remote.sh <label> [out-dir]}
OUT=${2:-$ROOT/.perf-results}
MANAGED=${PERF_PG_MANAGED:-}
if [[ "$MANAGED" == 1 ]]; then
	PG_SSH=""
else
	PG_SSH=${PERF_PG_SSH:?set PERF_PG_SSH to the PostgreSQL ssh target}
fi
PG_ADDR=${PERF_PG_ADDR:?set PERF_PG_ADDR to the address Dovetail uses to reach PostgreSQL}
APP_SSH=${PERF_APP_SSH:?set PERF_APP_SSH to the ssh target that runs Dovetail}
REPS=${PERF_REPS:-3}
STEP=${PERF_STEP:-20s}
STOP_SERVICE=${PERF_STOP_SERVICE-dovetail.service}
WORKLOADS=${PERF_WORKLOADS:-"cas-serial cas-sweep get-lin paginate watchlat watchlat-follower watchcreate cas-longrun"}
SRC=$(cd "${PERF_SRC:-$ROOT}" && pwd)
REMOTE_DIR='~/dovetail-perf'
PORT=23379
FOLLOWER_PORT=23380
BENCH_SSH=${PERF_BENCH_SSH:-}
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
if [[ -n "$BENCH_SSH" ]]; then
	echo "==> staging etcdbench on $BENCH_SSH"
	benchhost "mkdir -p $REMOTE_DIR/bin $REMOTE_DIR/certs $REMOTE_DIR/out && chmod 700 $REMOTE_DIR"
	scp -q -o BatchMode=yes "$OUT/bin/etcdbench" "$BENCH_SSH:dovetail-perf/bin/etcdbench"
	scp -q -o BatchMode=yes "$CERTS"/dovetail-client.* "$CERTS"/ca.crt "$BENCH_SSH:dovetail-perf/certs/"
	scp -q -o BatchMode=yes "$ROOT/scripts/perf/sample-resources.sh" "$BENCH_SSH:dovetail-perf/bin/sample-resources.sh"
fi
# The DSN file is built on the app host so the password never leaves it.
app "set -e; . ~/.dovetail-perf.env; umask 077
printf 'postgres://dovetail_perf:%s@$PG_ADDR:5432/dovetail_perf?sslmode=require\n' \"\$PERF_PG_PASSWORD\" > $REMOTE_DIR/dsn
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

workload_args() {
	case "$1" in
	cas-serial) echo "--micro-workload cas --micro-concurrency 1" ;;
	cas-sweep) echo "--micro-workload cas --micro-concurrency 16,64,256" ;;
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
	app "nohup bash $REMOTE_DIR/bin/sample-resources.sh $REMOTE_DIR/out/$1.res.tsv dovetail-perf $PG_ADDR \
>/dev/null 2>&1 </dev/null &"
	if [[ -n "$BENCH_SSH" ]]; then
		benchhost "nohup bash $REMOTE_DIR/bin/sample-resources.sh $REMOTE_DIR/out/$1.bench-res.tsv >/dev/null 2>&1 </dev/null &"
	fi
}

# stop_resource_sampling <name> <base>
stop_resource_sampling() {
	app "touch $REMOTE_DIR/out/$1.res.tsv.stop"
	[[ -z "$BENCH_SSH" ]] || benchhost "touch $REMOTE_DIR/out/$1.bench-res.tsv.stop"
	sleep 2
	scp -q -o BatchMode=yes "$APP_SSH:dovetail-perf/out/$1.res.tsv" "$2.res.tsv" || true
	if [[ -n "$BENCH_SSH" ]]; then
		scp -q -o BatchMode=yes "$BENCH_SSH:dovetail-perf/out/$1.bench-res.tsv" "$2.bench-res.tsv" || true
	fi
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

# run_instance <container> <client-port> <grpc-port> <admin-port>
run_instance() {
	local env="" kv
	for kv in ${PERF_SERVER_ENV:-}; do env+=" -e $kv"; done
	app "set -e; docker run -d --name $1 --network host -e LOG_LEVEL=WARN$env \
  -e DOVETAIL_POSTGRES_DSN_FILE=/etc/dovetail/dsn \
  -v $REMOTE_DIR/dsn:/etc/dovetail/dsn:ro -v $REMOTE_DIR/certs:/etc/dovetail/certs:ro $IMAGE \
  --port=$2 --backend=postgres --grpc-address=127.0.0.1:$3 --pprof-address=0.0.0.0 --pprof-port=$4 \
  --max-range-response-bytes=268435456 --range-max-inflight=8 --latest-direct-range-max-inflight=16 \
  --latest-direct-range-encoded-budget-bytes=536870912 \
  --client-cert-auth --trusted-ca-file=/etc/dovetail/certs/ca.crt --trusted-ca-key=/etc/dovetail/certs/ca.key \
  --cert-file=/etc/dovetail/certs/server.crt --key-file=/etc/dovetail/certs/server.key ${PERF_SERVER_ARGS:-} >/dev/null"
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
  -v $REMOTE_DIR/dsn:/etc/dovetail/dsn:ro $IMAGE \
  db fencing-init --confirm-offline --dsn=\"\$(cat $REMOTE_DIR/dsn)\" >/dev/null"
	run_instance dovetail-perf "$PORT" 50052 6060
	wait_ready "$PORT" dovetail-perf
	if needs_follower "$1"; then
		run_instance dovetail-perf-2 "$FOLLOWER_PORT" 50053 6061
		wait_ready "$FOLLOWER_PORT" dovetail-perf-2
	fi
}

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
		benchhost "$BENCH $(workload_args "$wl") --micro-seed-only" >"$base.seed.log" 2>&1
		if [[ -n "${PERF_POST_SEED_SQL:-}" ]]; then
			pgsql -d dovetail_perf -c "'$PERF_POST_SEED_SQL'" >/dev/null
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
		benchhost "$BENCH $(workload_args "$wl") --micro-skip-seed --micro-json $REMOTE_DIR/out/$name.json" 2>&1 |
			grep -v '"level":"warn"' | tee "$base.log"
		if [[ "${PERF_RESOURCE_SAMPLE:-}" == 1 ]]; then
			stop_resource_sampling "$name" "$base"
		fi
		[[ -z "$profiler" ]] || wait "$profiler" || echo "profile capture failed" >&2
		[[ -z "$tracer" ]] || wait "$tracer" || echo "trace capture failed" >&2
		if [[ -n "$sampler" ]]; then
			wait "$sampler" || echo "wait sampling failed" >&2
			pgsql -c "'SELECT wal_records, wal_fpi, wal_bytes FROM pg_stat_wal'" >"$base.wal.after"
		fi
		scp -q -o BatchMode=yes "${BENCH_SSH:-$APP_SSH}:dovetail-perf/out/$name.json" "$base.json"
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
