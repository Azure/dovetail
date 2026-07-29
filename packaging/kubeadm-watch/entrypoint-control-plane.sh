#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Control-plane node entrypoint for the kubeadm gRPC connection-age test.
# Runs `kubeadm init` against Dovetail (external etcd), installs a CNI so nodes
# can reach Ready, publishes a join command for workers, and exports a
# kubeconfig for the host monitor.

set -euo pipefail

export NODE_ROLE="control-plane"
# shellcheck source=lib.sh
source /usr/local/bin/lib.sh

CP_ENDPOINT="${CP_ENDPOINT:-kube-cp}"
POD_SUBNET="${POD_SUBNET:-10.244.0.0/16}"
SERVICE_SUBNET="${SERVICE_SUBNET:-10.96.0.0/12}"
K8S_VERSION="${K8S_VERSION:-1.33.0}"
FLANNEL_VERSION="${FLANNEL_VERSION:-v0.26.7}"
SHARED_DIR="${SHARED_DIR:-/shared}"
OUT_DIR="${OUT_DIR:-/out}"
ETCD_ENDPOINT="${ETCD_ENDPOINT:-https://dovetail-server:3379}"
ETCD_CERT_DIR="${ETCD_CERT_DIR:-/etc/dovetail/certs}"

export KUBECONFIG=/etc/kubernetes/admin.conf

mkdir -p "$SHARED_DIR" "$OUT_DIR"
# Clear any stale join artifacts from a previous run sharing the same volume.
rm -f "$SHARED_DIR/join.sh" "$SHARED_DIR/ready"

prepare_host
setup_crictl
start_containerd

ADVERTISE_ADDR="$(hostname -i | awk '{print $1}')"
log "Advertise address: $ADVERTISE_ADDR (endpoint: $CP_ENDPOINT)"

cat > /tmp/kubeadm-init.yaml <<EOF
apiVersion: kubeadm.k8s.io/v1beta4
kind: InitConfiguration
localAPIEndpoint:
  advertiseAddress: ${ADVERTISE_ADDR}
  bindPort: 6443
nodeRegistration:
  criSocket: unix:///run/containerd/containerd.sock
  kubeletExtraArgs:
  - name: fail-swap-on
    value: "false"
---
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
kubernetesVersion: v${K8S_VERSION}
controlPlaneEndpoint: ${CP_ENDPOINT}:6443
networking:
  podSubnet: ${POD_SUBNET}
  serviceSubnet: ${SERVICE_SUBNET}
  dnsDomain: cluster.local
apiServer:
  certSANs:
  - localhost
  - 127.0.0.1
  - ${CP_ENDPOINT}
  - ${ADVERTISE_ADDR}
etcd:
  external:
    endpoints:
    - ${ETCD_ENDPOINT}
    caFile: ${ETCD_CERT_DIR}/ca.crt
    certFile: ${ETCD_CERT_DIR}/client.crt
    keyFile: ${ETCD_CERT_DIR}/client.key
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cgroupDriver: cgroupfs
failSwapOn: false
EOF

log "Running kubeadm init (external etcd = Dovetail)"
# Dovetail advertises the etcd 3.5.0 API version; kubeadm >=1.30 preflight wants
# >=3.5.11, so ExternalEtcdVersion is ignored here. Swap/SystemVerification are
# ignored because we run unprivileged-kernel containers without systemd.
# kubeadm runs in the background so we can hand-start the kubelet (no systemd);
# otherwise the wait-control-plane phase would hang forever.
kubeadm init --config=/tmp/kubeadm-init.yaml --skip-phases=addon/kube-proxy \
    --ignore-preflight-errors=Swap,SystemVerification,ExternalEtcdVersion,FileContent--proc-sys-net-bridge-bridge-nf-call-iptables \
    > /var/log/kubeadm-init.log 2>&1 &
KUBEADM_PID=$!

start_kubelet

log "Waiting for kubeadm init to finish"
if ! wait "$KUBEADM_PID"; then
    log "kubeadm init failed; last log lines:"
    tail -n 40 /var/log/kubeadm-init.log 2>/dev/null || true
    exit 1
fi
log "kubeadm init complete; installing kube-proxy + flannel CNI"
# kube-proxy was skipped above so we can pin it explicitly alongside flannel.
kubeadm init phase addon kube-proxy --config=/tmp/kubeadm-init.yaml || log "kube-proxy addon apply warning (continuing)"

if curl -fsSL "https://github.com/flannel-io/flannel/releases/download/${FLANNEL_VERSION}/kube-flannel.yml" -o /tmp/kube-flannel.yml; then
    kubectl apply -f /tmp/kube-flannel.yml || log "flannel apply warning (continuing)"
else
    log "WARNING: could not download flannel manifest; nodes may stay NotReady"
fi

# Allow workloads (and kubelet health) on the control-plane node too so a small
# cluster still schedules the churn workload if needed.
kubectl taint nodes --all node-role.kubernetes.io/control-plane- 2>/dev/null || true

log "Publishing join command for workers"
JOIN_CMD="$(kubeadm token create --print-join-command --ttl 0)"
# Workers reach the API through the compose service name, and must tolerate swap.
cat > "$SHARED_DIR/join.sh" <<EOF
#!/usr/bin/env bash
set -euo pipefail
${JOIN_CMD} --cri-socket unix:///run/containerd/containerd.sock \\
    --ignore-preflight-errors=Swap,SystemVerification,FileContent--proc-sys-net-bridge-bridge-nf-call-iptables
EOF
chmod +x "$SHARED_DIR/join.sh"

# Export kubeconfig for the host monitor, rewritten to reach the mapped port.
sed 's#server: https://[^ ]*#server: https://localhost:6443#' /etc/kubernetes/admin.conf > "$OUT_DIR/config"
chmod 644 "$OUT_DIR/config"
touch "$SHARED_DIR/ready"
log "Control plane ready; kubeconfig written to \$OUT_DIR/config"

# Keep the container (and thus the kubelet/control-plane pods) alive. containerd
# is our PID-1 child; forward termination so `docker compose down` is clean.
trap 'log "Shutting down"; kill "${CONTAINERD_PID:-0}" 2>/dev/null || true; exit 0' TERM INT
log "Entering monitor loop"
while kill -0 "${CONTAINERD_PID:-0}" 2>/dev/null; do
    sleep 5
done
log "containerd exited"
