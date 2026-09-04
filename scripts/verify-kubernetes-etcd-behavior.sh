#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Verify an ALREADY RUNNING docker-compose.k8s.yml external-etcd cluster.
# Usage (from the workspace root):
#   KUBECONFIG=./kubeconfig/config KUBERNETES_VERSION=v1.37.0 \
#     ./scripts/verify-kubernetes-etcd-behavior.sh
# Requires bash, kubectl, jq, Docker Compose v2, and GNU timeout.
# Restarts only kube-apiserver; leaves the cluster and all volumes for the caller.
# Kubernetes coordination Lease objects are NOT etcd TTL leases.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Resolve a caller-supplied relative kubeconfig before changing directories.
export KUBECONFIG="${KUBECONFIG:-./kubeconfig/config}"
if [[ "$KUBECONFIG" != /* ]]; then
    KUBECONFIG="$PWD/$KUBECONFIG"
fi
[[ "$KUBECONFIG" != *:* ]] || { printf '%s\n' 'ERROR: provide a single KUBECONFIG file' >&2; exit 1; }
cd "$REPO_ROOT"
KUBERNETES_VERSION="${KUBERNETES_VERSION:-v1.37.0}"

log() { printf '[verify-kubernetes] %s\n' "$*"; }
fail() { printf '[verify-kubernetes] ERROR: %s\n' "$*" >&2; exit 1; }

for tool in kubectl docker timeout mktemp jq; do
    command -v "$tool" >/dev/null 2>&1 || fail "missing required tool: $tool"
done
[[ -r "$KUBECONFIG" ]] || fail "cannot read KUBECONFIG: $KUBECONFIG"

# The outer timeout also bounds discovery, retries, and credential plugins.
KUBECTL=(kubectl --kubeconfig="$KUBECONFIG" --request-timeout=10s)
kube() { timeout --kill-after=5s 20s "${KUBECTL[@]}" "$@"; }

tmp_dir=""
namespace=""
watch_pid=""
cleanup_namespace=false

stop_watch() {
    if [[ -n "$watch_pid" ]]; then
        # timeout forwards TERM to its process group, including kubectl.
        kill -TERM "$watch_pid" 2>/dev/null || true
        wait "$watch_pid" 2>/dev/null || true
        watch_pid=""
    fi
}

cleanup() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    stop_watch
    if (( status != 0 )) && [[ -n "$tmp_dir" && -s "$tmp_dir/watch.err" ]]; then
        printf '%s\n' 'Watch diagnostics:' >&2
        cat "$tmp_dir/watch.err" >&2
    fi
    if [[ "$cleanup_namespace" == true ]]; then
        log "Cleaning namespace $namespace (bounded to 75s plus kill grace)"
        if ! timeout --kill-after=5s 75s "${KUBECTL[@]}" delete namespace "$namespace" \
            --ignore-not-found --wait=true --timeout=60s; then
            printf 'ERROR: namespace cleanup failed; caller must remove %s\n' "$namespace" >&2
            status=1
        fi
    fi
    if [[ -n "$tmp_dir" ]]; then
        rm -rf -- "$tmp_dir" || status=1
    fi
    if (( status == 0 )); then
        log 'PASS: behavior verified; cluster left running for caller teardown'
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# A workspace-local directory avoids shared /tmp and kubeconfig directory ownership.
tmp_dir="$(mktemp -d "$REPO_ROOT/.verify-kubernetes-etcd.XXXXXXXX")"
namespace="verify-etcd-$(basename "$tmp_dir" | tr '[:upper:]' '[:lower:]' | cut -d. -f3)"

wait_ready() {
    local deadline=$((SECONDS + 120)) response
    log 'Waiting for authenticated /readyz (120s polling budget)'
    while (( SECONDS < deadline )); do
        if response="$(kube get --raw=/readyz 2>"$tmp_dir/ready.err")" && [[ "$response" == ok ]]; then
            return
        fi
        sleep 2
    done
    cat "$tmp_dir/ready.err" >&2
    fail 'API server did not become ready'
}

wait_ready
identity="$(kube auth whoami -o jsonpath='{.status.userInfo.username}')"
[[ -n "$identity" && "$identity" != system:anonymous ]] || fail 'API requests are not authenticated'
log "Authenticated as $identity"

version_json="$(kube get --raw=/version)"
version_pattern='"gitVersion"[[:space:]]*:[[:space:]]*"([^"]+)"'
[[ "$version_json" =~ $version_pattern ]] || fail '/version has no gitVersion'
actual_version="${BASH_REMATCH[1]}"
[[ "$actual_version" == "$KUBERNETES_VERSION" ]] || \
    fail "server gitVersion=$actual_version, expected $KUBERNETES_VERSION"
log "Verified server gitVersion=$actual_version"

# Arm cleanup before create, since a timed-out request may still be committed.
cleanup_namespace=true
kube create namespace "$namespace"
log "Checking ConfigMap CRUD and watch in $namespace"
created="$(kube -n "$namespace" create configmap behavior --from-literal=value=before \
    -o jsonpath='{.metadata.uid}{"|"}{.metadata.resourceVersion}')"
IFS='|' read -r uid resource_version <<< "$created"
[[ -n "$uid" && -n "$resource_version" ]] || fail 'create returned no UID/resourceVersion'
snapshot="$(kube -n "$namespace" get configmap behavior -o jsonpath='{.metadata.uid}{"|"}{.data.value}')"
[[ "$snapshot" == "$uid|before" ]] || fail 'ConfigMap GET did not match create'
listed="$(kube -n "$namespace" get configmaps --field-selector=metadata.name=behavior \
    -o jsonpath='{range .items[*]}{.metadata.uid}{"|"}{.data.value}{"\n"}{end}')"
[[ "$listed" == "$uid|before" ]] || fail 'ConfigMap LIST did not match create'

# Start at the captured revision so an update cannot race watch establishment.
# No pipeline/subshell: $! tracks timeout, which owns and terminates kubectl.
timeout --kill-after=5s 65s "${KUBECTL[@]}" --request-timeout=60s \
    get --raw="/api/v1/namespaces/$namespace/configmaps?watch=true&fieldSelector=metadata.name%3Dbehavior&resourceVersion=$resource_version&timeoutSeconds=60" \
    >"$tmp_dir/watch.out" 2>"$tmp_dir/watch.err" &
watch_pid=$!
kube -n "$namespace" patch configmap behavior --type=merge -p '{"data":{"value":"after"}}'
deadline=$((SECONDS + 45))
while ! jq -e -s --arg uid "$uid" \
    'any(.[]; .type == "MODIFIED" and .object.metadata.uid == $uid and .object.data.value == "after")' \
    "$tmp_dir/watch.out" >/dev/null 2>&1; do
    kill -0 "$watch_pid" 2>/dev/null || fail 'watch exited before the expected MODIFIED event'
    (( SECONDS < deadline )) || fail 'watch did not report the update within 45s'
    sleep 1
done
stop_watch
snapshot="$(kube -n "$namespace" get configmap behavior -o jsonpath='{.metadata.uid}{"|"}{.data.value}')"
[[ "$snapshot" == "$uid|after" ]] || fail 'ConfigMap GET did not reflect update'
log 'Observed MODIFIED watch event with the original UID and updated data'

log 'Checking coordination.k8s.io Lease visibility and control-plane leader renewal (not etcd TTL leases)'
declare -A lease_identity=() lease_renew_time=() lease_revision=()
renewed=false
deadline=$((SECONDS + 90))
while (( SECONDS < deadline )); do
    if leases="$(kube -n kube-system get leases.coordination.k8s.io \
        -o jsonpath='{range .items[*]}{.metadata.name}{"|"}{.metadata.uid}{"|"}{.spec.holderIdentity}{"|"}{.spec.renewTime}{"|"}{.metadata.resourceVersion}{"\n"}{end}' \
        2>"$tmp_dir/leases.err")"; then
        while IFS='|' read -r name lease_uid holder renew_time revision; do
            case "$name" in kube-controller-manager|kube-scheduler) ;; *) continue ;; esac
            [[ -n "$lease_uid" && -n "$holder" && -n "$renew_time" && -n "$revision" ]] || continue
            # Require renewal of the same Lease by the same leader, not recreation/takeover.
            if [[ "${lease_identity[$name]:-}" == "$lease_uid|$holder" && \
                "$renew_time" > "${lease_renew_time[$name]}" && \
                "$revision" != "${lease_revision[$name]}" ]]; then
                log "Observed $name Lease renewal: ${lease_renew_time[$name]} -> $renew_time (holder=$holder)"
                renewed=true
                break
            fi
            lease_identity[$name]="$lease_uid|$holder"
            lease_renew_time[$name]="$renew_time"
            lease_revision[$name]="$revision"
        done <<< "$leases"
    fi
    [[ "$renewed" == true ]] && break
    sleep 2
done
if [[ "$renewed" != true ]]; then
    cat "$tmp_dir/leases.err" >&2
    fail 'neither controller-manager nor scheduler leader Lease visibly renewed within 90s'
fi

log 'Restarting only kube-apiserver; PostgreSQL and all volumes remain untouched'
timeout --kill-after=5s 90s docker compose -f docker-compose.k8s.yml restart kube-apiserver
wait_ready
snapshot="$(kube -n "$namespace" get configmap behavior -o jsonpath='{.metadata.uid}{"|"}{.data.value}')"
[[ "$snapshot" == "$uid|after" ]] || fail 'ConfigMap UID/data did not persist across API server restart'
log 'Original ConfigMap UID and updated data persisted across API server restart'

kube -n "$namespace" delete configmap behavior --wait=false
deadline=$((SECONDS + 45))
while true; do
    remaining="$(kube -n "$namespace" get configmap behavior --ignore-not-found -o name)"
    [[ -z "$remaining" ]] && break
    (( SECONDS < deadline )) || fail 'ConfigMap was not deleted within 45s'
    sleep 1
done
log 'Confirmed ConfigMap deletion'
