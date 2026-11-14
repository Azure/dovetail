#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Usage: POSTGRES_CONTAINER=dovetail-postgres bash scripts/test-release-binaries-no-proto-override.sh
# Requires Linux, native Go, a timeout(1) with GNU semantics (GNU coreutils or
# uutils), and a local Docker daemon using the
# same architecture and filesystem. The caller owns a RUNNING, DISPOSABLE
# PostgreSQL container: postgres/postgres, database dovetail, port 5432.
# Only PostgreSQL port 5432 may be published. No canonical Dovetail instance
# may use this database; namespace ports 13379 and 50051 must be unused.
# This initializes/uses that database but never starts/stops/removes PostgreSQL.
# No TLS endpoint or certificate variables are used: snapshots use plaintext
# inside PostgreSQL's network namespace, with no new published ports/networks.
# The listener is still reachable by peers that can reach PostgreSQL's container
# IP. Use only a disposable, trusted Docker network, never production.
#
# Builds are direct CGO_ENABLED=0 go builds, not Make/release builds. Main's
# help/version and etcdbench's help run without the protobuf override (etcdbench
# has no version flag). ONLY dovetail-ctl invocations receive the accepted warn
# workaround. Logs/snapshots/binaries and the scratch runtime image/container
# are temporary; raw logs are never printed because they may contain secrets.

set +x
set -euo pipefail
umask 077

fail() {
    printf 'FAIL: %s\n' "$1" >&2
    exit 1
}

for tool in go docker timeout mktemp mkdir rm grep cat uname id; do
    command -v "$tool" >/dev/null || fail "Required tool missing: $tool"
done
[[ $(timeout -k 2s 5s uname -s) == Linux ]] || fail 'This probe requires Linux.'
# The probe relies on --kill-after, exit status 124 on expiry, and the
# command's own status otherwise; GNU coreutils and uutils (Ubuntu's default
# since 25.10) both provide them, so check the behaviour, not the vendor.
timeout -k 2s 5s true || fail 'timeout -k must run a command that succeeds.'
status=0
timeout -k 1s 0.2s sleep 5 || status=$?
[[ $status == 124 ]] || fail "timeout must exit 124 when the limit expires (got $status)."
status=0
timeout -k 2s 5s sh -c 'exit 7' || status=$?
[[ $status == 7 ]] || fail "timeout must pass the command's exit status through (got $status)."
[[ $# == 0 ]] || fail 'Configure POSTGRES_CONTAINER through the environment; no arguments are supported.'

script_dir=${BASH_SOURCE[0]%/*}
cd -- "$script_dir/.."
root=$PWD
postgres_container=${POSTGRES_CONTAINER:-dovetail-postgres}
probe_uid=$(timeout -k 2s 5s id -u)
probe_gid=$(timeout -k 2s 5s id -g)
work=$(timeout -k 2s 5s mktemp -d "$root/.release-probe.XXXXXXXX")
container=release-probe-${work##*.}
image=dovetail-release-probe:${work##*.}
container_owned=false
image_owned=false

cleanup() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    if [[ $container_owned == true ]]; then
        timeout -k 2s 10s docker stop --time 5 "$container" >/dev/null 2>&1 || true
        if ! timeout -k 2s 10s docker rm --force "$container" >/dev/null 2>&1; then
            printf 'FAIL: Could not remove probe container %s; retaining its temporary files.\n' "$container" >&2
            exit 1
        fi
    fi
    if [[ $image_owned == true ]]; then
        if ! timeout -k 2s 10s docker image rm "$image" >/dev/null 2>&1; then
            printf 'FAIL: Could not remove probe image %s.\n' "$image" >&2
            status=1
        fi
    fi
    if ! timeout -k 2s 10s rm -rf -- "$work"; then
        printf 'FAIL: Could not remove probe temporary files.\n' >&2
        status=1
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# Capture failures without dumping arguments, connection strings, or logs.
# Preserve the actual command status, especially for go list (no pipeline).
run() {
    local limit=$1 label=$2 status
    shift 2
    if timeout -k 2s "$limit" "$@" >"$work/operation.log" 2>&1; then
        return 0
    else
        status=$?
        printf 'FAIL: %s (exit %d; raw output withheld).\n' "$label" "$status" >&2
        exit "$status"
    fi
}

run 5s 'Create temporary directories' mkdir "$work/probe" "$work/snapshots" "$work/tmp" "$work/image"
export GOTMPDIR="$work/tmp"
run 10s 'Inspect PostgreSQL container' docker inspect --type container \
    --format '{{.State.Running}} {{.HostConfig.NetworkMode}}{{range $port, $bindings := .NetworkSettings.Ports}}{{if $bindings}} {{$port}}{{end}}{{end}}' \
    "$postgres_container"
read -r running network published <"$work/operation.log"
[[ $running == true ]] || fail 'The caller PostgreSQL container must already be running.'
[[ $network != host && $network != container:* && $network != none ]] || \
    fail 'PostgreSQL must have its own Docker network namespace, not host/container/none networking.'
[[ -z $published || $published == 5432/tcp ]] || \
    fail 'PostgreSQL may publish only port 5432/tcp.'

printf 'Building three static binaries directly (up to 10 minutes each).\n'
for binary in dovetail dovetail-ctl etcdbench; do
    run 600s "Build $binary" env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT \
        CGO_ENABLED=0 go build -mod=readonly -o "$work/probe/$binary" "./cmd/$binary"
done

run 30s 'Main build metadata' go version -m "$work/probe/dovetail"
printf 'Main binary build metadata:\n'
timeout -k 2s 5s cat "$work/operation.log"
run 120s 'Main dependency listing' env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT \
    CGO_ENABLED=0 go list -mod=readonly -deps ./cmd/dovetail
# Inspect only after a successful go list, so a failed listing cannot pass.
if timeout -k 2s 5s grep -q '^go\.etcd\.io/etcd/' "$work/operation.log"; then
    fail 'Main binary depends on upstream go.etcd.io/etcd packages.'
else
    status=$?
    [[ $status == 1 ]] || fail 'Could not inspect the main dependency listing.'
fi
for flag in --help --version; do
    run 10s "Main $flag without override" env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT "$work/probe/dovetail" "$flag"
    run 10s "CLI $flag with accepted workaround" env GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn "$work/probe/dovetail-ctl" "$flag"
done
run 10s 'etcdbench help without override' env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT "$work/probe/etcdbench" --help

run 120s 'Initialize revision fencing for direct release probe' \
    env GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn "$work/probe/dovetail-ctl" db fencing-init \
    '--dsn=postgres://postgres:postgres@127.0.0.1:5432/dovetail?sslmode=disable' \
    --confirm-offline --timeout=2m

# scratch is a Dockerfile base, not a runnable image. Build metadata only;
# the directly compiled binaries are mounted read-only, never copied/rebuilt.
printf 'FROM scratch\nCOPY Dockerfile /probe-runtime.Dockerfile\nENTRYPOINT ["/probe/dovetail"]\n' >"$work/image/Dockerfile"
image_owned=true
run 60s 'Create scratch runtime image' docker build --network none --tag "$image" "$work/image"
container_owned=true
run 20s 'Start disposable main without override' env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT \
    docker run --detach --name "$container" --stop-signal SIGINT \
    --network "container:$postgres_container" --user "$probe_uid:$probe_gid" \
    --env TMPDIR=/snapshots \
    --mount "type=bind,src=$work/probe,dst=/probe,readonly" \
    --mount "type=bind,src=$work/snapshots,dst=/snapshots" \
    "$image" --port=13379 --pprof-port= --admin-ui=false --pg-health-enabled=false \
    --grpc-address=127.0.0.1:50051 --backend=postgres \
    '--postgres-dsn=postgres://postgres:postgres@127.0.0.1:5432/dovetail?sslmode=disable'
run 10s 'Inspect main container environment' docker inspect --type container \
    --format '{{range .Config.Env}}{{println .}}{{end}}' "$container"
if timeout -k 2s 5s grep -q '^GOLANG_PROTOBUF_REGISTRATION_CONFLICT=' "$work/operation.log"; then
    fail 'Main container unexpectedly contains the protobuf override.'
else
    status=$?
    [[ $status == 1 ]] || fail 'Could not inspect the main container environment.'
fi

cli=(docker exec -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn "$container" /probe/dovetail-ctl)
printf 'Waiting up to 60 seconds for an actual gRPC snapshot save.\n'
deadline=$((SECONDS + 60))
saved=false
while (( SECONDS < deadline )); do
    remaining=$((deadline - SECONDS))
    limit=10
    (( remaining >= limit )) || limit=$remaining
    if timeout -k 2s "${limit}s" "${cli[@]}" snapshot save /snapshots/probe.db \
        --endpoints=http://127.0.0.1:13379 --timeout=2s >"$work/snapshot-save.log" 2>&1; then
        saved=true
        break
    else
        status=$?
        [[ $status == 1 ]] || fail 'Snapshot readiness failed abnormally (not an ordinary CLI error).'
    fi
    if timeout -k 2s 5s grep -Eqi 'panic:|fatal error:|SIG(SEGV|ABRT|BUS|ILL|FPE)|runtime stack:' "$work/snapshot-save.log"; then
        fail 'Snapshot readiness encountered a panic or runtime failure.'
    else
        status=$?
        [[ $status == 1 ]] || fail 'Could not inspect snapshot readiness output.'
    fi
done
[[ $saved == true ]] || fail 'No successful gRPC snapshot save within 60 seconds.'
[[ -s $work/snapshots/probe.db ]] || fail 'Snapshot save produced no data.'
run 10s 'Snapshot status' "${cli[@]}" snapshot status /snapshots/probe.db
run 10s 'Snapshot verify' "${cli[@]}" snapshot verify /snapshots/probe.db
timeout -k 2s 5s grep -qx 'Verification: OK' "$work/operation.log" || \
    fail 'Snapshot verify did not report Verification: OK.'

printf 'Checking ordinary failure for unreachable snapshot endpoint.\n'
if timeout -k 2s 10s "${cli[@]}" snapshot save /snapshots/unreachable.db \
    --endpoints=http://127.0.0.1:1 --timeout=2s >"$work/unreachable.log" 2>&1; then
    fail 'Snapshot save unexpectedly succeeded against port 1.'
else
    status=$?
    # CLI errors exit 1. Reject Go panic (2), Docker/timeout errors (125-127),
    # GNU timeout (124), and signal exits (128+), rather than accepting any failure.
    [[ $status == 1 ]] || fail 'Unreachable snapshot failed abnormally (timeout, signal, panic, or Docker error).'
fi
if timeout -k 2s 5s grep -Eqi 'panic:|fatal error:|SIG(SEGV|ABRT|BUS|ILL|FPE)|runtime stack:' "$work/unreachable.log"; then
    fail 'Unreachable snapshot encountered a panic or runtime failure.'
else
    status=$?
    [[ $status == 1 ]] || fail 'Could not inspect unreachable snapshot output.'
fi
timeout -k 2s 5s grep -Eq 'failed to (start snapshot|read snapshot stream):' "$work/unreachable.log" || \
    fail 'Unreachable snapshot did not reach the snapshot RPC failure path.'
timeout -k 2s 5s grep -Eqi 'context deadline exceeded|DeadlineExceeded|connection refused' "$work/unreachable.log" || \
    fail 'Unreachable snapshot did not report a connection/deadline failure.'

printf 'PASS: main/etcdbench startup without override; CLI gRPC snapshot save/status/verify and bounded failure with CLI-only warn.\n'
