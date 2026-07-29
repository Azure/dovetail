#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Shared helpers for the kubeadm-watch node entrypoints. Sourced, not executed.

log() { echo "[$(date -u +%H:%M:%S)] [$NODE_ROLE] $*"; }
die() { log "FATAL: $*"; exit 1; }

# Prepare the container to run kubelet/containerd: swap off, required kernel
# modules, sysctls, and the shared /run mounts. Best-effort where the host may
# already provide the setting.
prepare_host() {
    log "Preparing node runtime prerequisites"
    swapoff -a 2>/dev/null || true

    modprobe overlay 2>/dev/null || true
    modprobe br_netfilter 2>/dev/null || true

    # kubeadm preflight requires these to be enabled.
    sysctl -w net.bridge.bridge-nf-call-iptables=1 >/dev/null 2>&1 || true
    sysctl -w net.bridge.bridge-nf-call-ip6tables=1 >/dev/null 2>&1 || true
    sysctl -w net.ipv4.ip_forward=1 >/dev/null 2>&1 || true

    mkdir -p /run /var/lib/kubelet /var/lib/containerd /etc/cni/net.d
    # kubelet + kubeadm both need a cgroupfs driver here (no systemd in-container).
    mkdir -p /var/lib/kubelet

    setup_cgroupv2
}

# On a cgroup v2 host the container's root cgroup holds our shell/containerd AND
# has controllers enabled, which violates the "no internal processes" rule and
# makes kubelet fail with:
#   cannot enter cgroupv2 "/sys/fs/cgroup/kubepods" with domain controllers
# The kind-style fix: move every process in the root into a leaf ("init") cgroup
# so the root has no direct processes, then delegate controllers to children via
# cgroup.subtree_control. Best-effort and a no-op on cgroup v1.
setup_cgroupv2() {
    local base=/sys/fs/cgroup
    [ -f "$base/cgroup.controllers" ] || { log "cgroup v1 host (skipping v2 delegation)"; return 0; }

    log "Configuring cgroup v2 delegation (moving root procs to init leaf)"
    mkdir -p "$base/init.scope" 2>/dev/null || true
    if [ -f "$base/cgroup.procs" ]; then
        local pid
        while read -r pid; do
            [ -n "$pid" ] && echo "$pid" > "$base/init.scope/cgroup.procs" 2>/dev/null || true
        done < "$base/cgroup.procs"
    fi

    # Delegate every available controller down to child cgroups (kubepods, etc.).
    local c
    for c in $(cat "$base/cgroup.controllers" 2>/dev/null); do
        echo "+$c" > "$base/cgroup.subtree_control" 2>/dev/null || true
    done
}

# Start containerd in the background and wait for its socket to accept requests.
start_containerd() {
    log "Starting containerd"
    containerd >/var/log/containerd.log 2>&1 &
    CONTAINERD_PID=$!

    for i in $(seq 1 30); do
        if crictl --runtime-endpoint unix:///run/containerd/containerd.sock version >/dev/null 2>&1; then
            log "containerd is ready"
            return 0
        fi
        sleep 1
    done
    log "containerd failed to become ready; last log lines:"
    tail -n 20 /var/log/containerd.log 2>/dev/null || true
    die "containerd did not start"
}

# crictl ships inside the kubeadm package set; point it at containerd.
setup_crictl() {
    cat > /etc/crictl.yaml <<'EOF'
runtime-endpoint: unix:///run/containerd/containerd.sock
image-endpoint: unix:///run/containerd/containerd.sock
timeout: 20
EOF
}

# kubeadm normally starts the kubelet through systemd. These containers have no
# init system ("No supported init system detected"), so kubeadm writes the
# kubelet config/flags but never launches it, and `kubeadm init/join` hangs
# waiting for static pods. We start the kubelet ourselves once kubeadm has
# written /var/lib/kubelet/config.yaml. Call this while `kubeadm init`/`join`
# runs in the background.
start_kubelet() {
    log "Waiting for kubelet config (/var/lib/kubelet/config.yaml)"
    local i
    for i in $(seq 1 90); do
        [ -f /var/lib/kubelet/config.yaml ] && break
        sleep 2
    done
    [ -f /var/lib/kubelet/config.yaml ] || die "kubeadm did not write kubelet config"

    # KUBELET_KUBEADM_ARGS already carries --container-runtime-endpoint,
    # --node-ip and --pod-infra-container-image derived from our kubeadm config.
    [ -f /var/lib/kubelet/kubeadm-flags.env ] && . /var/lib/kubelet/kubeadm-flags.env

    # kubelet always needs --kubeconfig (it writes the bootstrapped client cert
    # there). On a joining worker the file does not exist yet, so we also pass
    # --bootstrap-kubeconfig, exactly like kubeadm's systemd drop-in does.
    local kubeconfig_args="--kubeconfig=/etc/kubernetes/kubelet.conf"
    [ -f /etc/kubernetes/bootstrap-kubelet.conf ] && \
        kubeconfig_args="$kubeconfig_args --bootstrap-kubeconfig=/etc/kubernetes/bootstrap-kubelet.conf"

    log "Starting kubelet"
    # shellcheck disable=SC2086
    kubelet --config=/var/lib/kubelet/config.yaml \
        $kubeconfig_args \
        ${KUBELET_KUBEADM_ARGS:-} \
        >/var/log/kubelet.log 2>&1 &
    KUBELET_PID=$!

    sleep 3
    if ! kill -0 "$KUBELET_PID" 2>/dev/null; then
        log "kubelet exited immediately; last log lines:"
        tail -n 30 /var/log/kubelet.log 2>/dev/null || true
        die "kubelet failed to start"
    fi
    log "kubelet running (pid $KUBELET_PID)"
}
