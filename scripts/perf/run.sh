#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
# Run the micro-benchmark suite against a fresh Dovetail + PostgreSQL stack.
#
# Usage:
#   scripts/perf/run.sh <label> [out-dir]
#
# Environment:
#   PERF_DELAYS      space-separated netem delays to test   (default "0ms 1ms")
#   PERF_REPS        repetitions per workload/delay           (default 3)
#   PERF_WORKLOADS   space-separated workload names           (default: all)
#   PERF_STEP        measured seconds per step, e.g. 20s       (default 20s)
#   DOVETAIL_IMAGE   prebuilt image to test (default: build from the
#                    current checkout as dovetail-perf:<short-sha>)
#
# Every workload/delay/rep runs on a freshly created stack (down -v; up), so
# runs never share data, revision state, or pg_stat_statements counters. For
# each run the script writes:
#   <out>/<label>/<workload>-<delay>-r<rep>.json        etcdbench results
#   <out>/<label>/<workload>-<delay>-r<rep>.pgss.json   pg_stat_statements
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
LABEL=${1:?usage: run.sh <label> [out-dir]}
OUT=${2:-$ROOT/.perf-results}
DELAYS=${PERF_DELAYS:-"0ms"}
REPS=${PERF_REPS:-3}
STEP=${PERF_STEP:-20s}
WORKLOADS=${PERF_WORKLOADS:-"cas-serial cas-sweep get-lin paginate watchlat watchcreate cas-longrun"}
COMPOSE=(docker compose -f "$ROOT/scripts/perf/docker-compose.perf.yml")
# dovetail-ctl links both Dovetail and upstream etcd protos.
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
export DOVETAIL_PORT=${DOVETAIL_PORT:-23379}
export PERF_CERT_DIR=${PERF_CERT_DIR:-$OUT/certs}

mkdir -p "$OUT/$LABEL"

if [[ -z "${DOVETAIL_IMAGE:-}" ]]; then
	DOVETAIL_IMAGE="dovetail-perf:$(git -C "$ROOT" rev-parse --short HEAD)"
	if [[ -n "$(git -C "$ROOT" status --porcelain -- ':!.perf-results')" ]]; then
		DOVETAIL_IMAGE="$DOVETAIL_IMAGE-dirty"
	fi
	echo "==> building $DOVETAIL_IMAGE"
	docker build -q -t "$DOVETAIL_IMAGE" "$ROOT" >/dev/null
fi
export DOVETAIL_IMAGE

echo "==> building etcdbench and dovetail-ctl"
(cd "$ROOT" && CGO_ENABLED=0 go build -o "$OUT/bin/etcdbench" ./cmd/etcdbench && CGO_ENABLED=0 go build -o "$OUT/bin/dovetail-ctl" ./cmd/dovetail-ctl)

if [[ ! -f "$PERF_CERT_DIR/dovetail-client.crt" ]]; then
	echo "==> generating certificates in $PERF_CERT_DIR"
	mkdir -p "$PERF_CERT_DIR"
	CTL="$OUT/bin/dovetail-ctl"
	"$CTL" tls create-ca --output-dir "$PERF_CERT_DIR" >/dev/null
	"$CTL" tls create-server-cert --output-dir "$PERF_CERT_DIR" --ca-file "$PERF_CERT_DIR/ca.crt" \
		--ca-key-file "$PERF_CERT_DIR/ca.key" --hostnames localhost,dovetail-server --ips 127.0.0.1,::1 >/dev/null
	"$CTL" tls create-client-cert --output-dir "$PERF_CERT_DIR" --ca-file "$PERF_CERT_DIR/ca.crt" \
		--ca-key-file "$PERF_CERT_DIR/ca.key" >/dev/null
	chmod a+r "$PERF_CERT_DIR"/*
fi

BENCH=("$OUT/bin/etcdbench" --endpoints "127.0.0.1:$DOVETAIL_PORT"
	--cert "$PERF_CERT_DIR/dovetail-client.crt" --key "$PERF_CERT_DIR/dovetail-client.key" --cacert "$PERF_CERT_DIR/ca.crt"
	--clients 8 --mode micro --micro-label "$LABEL" --micro-step-duration "$STEP")

workload_args() {
	case "$1" in
	cas-serial) echo "--micro-workload cas --micro-concurrency 1" ;;
	cas-sweep) echo "--micro-workload cas --micro-concurrency 16,64,256" ;;
	cas-longrun) echo "--micro-workload cas --micro-concurrency 1,64 --micro-preload-revisions 110000" ;;
	get-lin) echo "--micro-workload get --micro-concurrency 1,16,64,256" ;;
	paginate) echo "--micro-workload paginate --micro-keys 50000 --micro-page-limit 500 --micro-iterations 10" ;;
	watchlat) echo "--micro-workload watchlat --micro-idle-prefixes 100 --micro-write-qps 50" ;;
	watchcreate) echo "--micro-workload watchcreate --micro-iterations 2000 --micro-create-workers 16" ;;
	*) echo "unknown workload $1" >&2; return 1 ;;
	esac
}

wait_ready() {
	for _ in $(seq 1 120); do
		if "${BENCH[0]}" "${BENCH[@]:1}" --micro-workload get --micro-keys 1 --micro-concurrency 1 \
			--micro-step-duration 100ms --micro-warmup 0s --micro-prefix /perf-ready/ >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	echo "dovetail did not become ready" >&2
	"${COMPOSE[@]}" logs --tail 50 dovetail >&2
	return 1
}

psql_json() {
	"${COMPOSE[@]}" exec -T postgres psql -U postgres -d dovetail -At -c "$1"
}

for delay in $DELAYS; do
	export PG_DELAY=$delay
	for wl in $WORKLOADS; do
		for rep in $(seq 1 "$REPS"); do
			base="$OUT/$LABEL/$wl-$delay-r$rep"
			echo "==> [$LABEL] $wl delay=$delay rep=$rep"
			"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
			"${COMPOSE[@]}" up -d --wait postgres netem >/dev/null 2>&1
			"${COMPOSE[@]}" up -d dovetail >/dev/null 2>&1
			wait_ready
			# shellcheck disable=SC2046
			"${BENCH[@]}" $(workload_args "$wl") --micro-seed-only >"$base.seed.log"
			psql_json "SELECT pg_stat_statements_reset();" >/dev/null
			# shellcheck disable=SC2046
			"${BENCH[@]}" $(workload_args "$wl") --micro-skip-seed --micro-json "$base.json" | tee "$base.log"
			psql_json "SELECT coalesce(json_agg(t), '[]') FROM (
				SELECT calls, round(total_exec_time::numeric, 2) AS total_ms, rows, left(regexp_replace(query, '\s+', ' ', 'g'), 300) AS query
				FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'dovetail')
				ORDER BY calls DESC LIMIT 60) t;" >"$base.pgss.json"
		done
	done
done
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
echo "==> results in $OUT/$LABEL"
