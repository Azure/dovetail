#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
# Disposable test stack: run only on an idle Docker host (fixed names/ports).
set -euo pipefail
unset GOLANG_PROTOBUF_REGISTRATION_CONFLICT
cd "$(dirname "${BASH_SOURCE[0]}")/.."
root=$PWD
cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
        timeout -k 5s 30 docker compose -f docker-compose.dovetail.yml logs --tail=100 || true
    fi
    timeout -k 10s 90 docker compose -f docker-compose.dovetail.yml down -v || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
timeout -k 10s 90 docker compose -f docker-compose.dovetail.yml down -v
# The CLI has an accepted, pre-existing duplicate-protobuf limitation.
# _e2e-certs applies its existing override only while generating certificates.
timeout -k 5s 300 make dovetail-ctl _e2e-certs
timeout -k 10s 300 docker compose -f docker-compose.dovetail.yml up -d postgres --wait --wait-timeout 120
bash scripts/test-release-binaries-no-proto-override.sh
# The binary probe owned its own server; now test both clients against the same
# canonical TLS server, without importing local Dovetail protobufs into clients.
timeout -k 10s 300 docker compose -f docker-compose.dovetail.yml up -d --build --wait --wait-timeout 120
ready=false
for i in $(seq 1 60); do
    if curl --fail --silent --max-time 2 --http1.1 \
        --cacert certs/ca.crt --cert certs/client.crt --key certs/client.key \
        https://localhost:3379/health >/dev/null; then
        ready=true
        break
    fi
    sleep 1
done
[[ $ready == true ]] || { printf 'Dovetail failed to become ready\n' >&2; exit 1; }
for version in v36 v37; do
    (
        cd "testdata/etcd-client-compat/$version"
        export GOWORK=off
        timeout -k 5s 300 go mod download
        timeout -k 5s 60 go mod verify
        timeout -k 5s 300 go run -mod=readonly . \
            --endpoints=https://localhost:3379 \
            --cacert="$root/certs/ca.crt" --cert="$root/certs/client.crt" --key="$root/certs/client.key" \
            --compact
    )
done
