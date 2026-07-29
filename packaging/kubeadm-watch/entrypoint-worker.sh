#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Worker node entrypoint for the kubeadm gRPC connection-age test. Waits for the
# control plane to publish a join command on the shared volume, then joins.

set -euo pipefail

export NODE_ROLE="worker"
# shellcheck source=lib.sh
source /usr/local/bin/lib.sh

SHARED_DIR="${SHARED_DIR:-/shared}"
JOIN_TIMEOUT="${JOIN_TIMEOUT:-300}"

prepare_host
setup_crictl
start_containerd

log "Waiting for control-plane join command ($SHARED_DIR/join.sh, up to ${JOIN_TIMEOUT}s)"
waited=0
while [ ! -f "$SHARED_DIR/ready" ] || [ ! -f "$SHARED_DIR/join.sh" ]; do
    if [ "$waited" -ge "$JOIN_TIMEOUT" ]; then
        die "join command not published within ${JOIN_TIMEOUT}s"
    fi
    sleep 3
    waited=$((waited + 3))
done

log "Join command found; joining cluster"
# Run join in the background and hand-start the kubelet (no systemd in-container),
# otherwise the join's kubelet-start/wait phase hangs forever.
bash "$SHARED_DIR/join.sh" > /var/log/kubeadm-join.log 2>&1 &
JOIN_PID=$!

start_kubelet

log "Waiting for kubeadm join to finish"
if ! wait "$JOIN_PID"; then
    log "kubeadm join failed; last log lines:"
    tail -n 40 /var/log/kubeadm-join.log 2>/dev/null || true
    exit 1
fi

log "Join complete; kubelet is running"

trap 'log "Shutting down"; kill "${CONTAINERD_PID:-0}" 2>/dev/null || true; exit 0' TERM INT
while kill -0 "${CONTAINERD_PID:-0}" 2>/dev/null; do
    sleep 5
done
log "containerd exited"
