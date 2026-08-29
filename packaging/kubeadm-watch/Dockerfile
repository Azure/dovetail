# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Kubeadm "node in a container" image used only by the gRPC connection-age
# reproduction test (see scripts/test-kubeadm-watch-rotation.sh).
#
# It bundles containerd, kubeadm, kubelet, kubectl, the CNI reference plugins
# and crictl so that a single privileged container can act as either a kubeadm
# control-plane node or a kubeadm worker that joins the cluster. This is a
# diagnostic harness, NOT a production deployment image.
#
# Kubernetes version is pinned to match the other e2e stacks (v1.33.0).

FROM ubuntu:26.04

ARG K8S_VERSION=1.33.0
ARG K8S_APT_MINOR=v1.33
ARG CONTAINERD_VERSION=1.7.27
ARG RUNC_VERSION=1.2.6
ARG CNI_PLUGINS_VERSION=1.6.2
ARG TARGETARCH=amd64

ENV DEBIAN_FRONTEND=noninteractive

# Base tools + kubelet runtime dependencies. conntrack, ethtool, socat, iptables
# and iproute2 are required by kubelet/kube-proxy; ca-certificates/curl/gpg are
# needed to add the Kubernetes apt repo.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl gnupg iptables iproute2 ethtool socat conntrack \
        kmod mount util-linux procps tar jq \
    && rm -rf /var/lib/apt/lists/*

# Kubernetes packages (kubeadm/kubelet/kubectl) pinned to K8S_VERSION.
RUN mkdir -p /etc/apt/keyrings \
    && curl -fsSL "https://pkgs.k8s.io/core:/stable:/${K8S_APT_MINOR}/deb/Release.key" \
        | gpg --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/${K8S_APT_MINOR}/deb/ /" \
        > /etc/apt/sources.list.d/kubernetes.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        "kubelet=${K8S_VERSION}-1.1" \
        "kubeadm=${K8S_VERSION}-1.1" \
        "kubectl=${K8S_VERSION}-1.1" \
    && apt-mark hold kubelet kubeadm kubectl \
    && rm -rf /var/lib/apt/lists/*

# containerd + runc + CNI reference plugins.
RUN curl -fsSL "https://github.com/containerd/containerd/releases/download/v${CONTAINERD_VERSION}/containerd-${CONTAINERD_VERSION}-linux-${TARGETARCH}.tar.gz" \
        | tar -C /usr/local -xz \
    && curl -fsSL -o /usr/local/sbin/runc \
        "https://github.com/opencontainers/runc/releases/download/v${RUNC_VERSION}/runc.${TARGETARCH}" \
    && chmod +x /usr/local/sbin/runc \
    && mkdir -p /opt/cni/bin \
    && curl -fsSL "https://github.com/containernetworking/plugins/releases/download/v${CNI_PLUGINS_VERSION}/cni-plugins-linux-${TARGETARCH}-v${CNI_PLUGINS_VERSION}.tgz" \
        | tar -C /opt/cni/bin -xz

# Minimal containerd config. We use the "native" CRI snapshotter (plain
# bind-mounts) instead of overlayfs: containerd runs INSIDE a container whose
# rootfs is already overlay, and nested overlay mounts fail with
# "failed to mount rootfs component: invalid argument". native is slower but
# works reliably in this diagnostic harness. cgroup driver is cgroupfs (no
# systemd in-container).
RUN mkdir -p /etc/containerd \
    && printf '%s\n' \
        'version = 2' \
        '[plugins."io.containerd.grpc.v1.cri"]' \
        '  sandbox_image = "registry.k8s.io/pause:3.10"' \
        '[plugins."io.containerd.grpc.v1.cri".containerd]' \
        '  snapshotter = "native"' \
        '[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runc]' \
        '  runtime_type = "io.containerd.runc.v2"' \
        '[plugins."io.containerd.grpc.v1.cri".containerd.runtimes.runc.options]' \
        '  SystemdCgroup = false' \
        > /etc/containerd/config.toml

COPY packaging/kubeadm-watch/lib.sh /usr/local/bin/lib.sh
COPY packaging/kubeadm-watch/entrypoint-control-plane.sh /usr/local/bin/entrypoint-control-plane.sh
COPY packaging/kubeadm-watch/entrypoint-worker.sh /usr/local/bin/entrypoint-worker.sh
RUN chmod +x /usr/local/bin/entrypoint-control-plane.sh /usr/local/bin/entrypoint-worker.sh

ENV PATH="/usr/local/bin:/usr/local/sbin:${PATH}"
