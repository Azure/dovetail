#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Reproduction harness for: "Kubernetes clusters go NotReady after ~1h",
# hypothesised to be caused by Dovetail's gRPC max-connection-age (default 1h)
# forcing the kube-apiserver etcd client to rotate its connection.
#
# What it does
#   1. Boots Dovetail + PostgreSQL with a SHORT gRPC max-connection-age overlay.
#   2. Boots a REAL kubeadm control plane + 3 worker kubelets backed by Dovetail.
#   3. Waits for all nodes to reach Ready.
#   4. Soaks the cluster across multiple connection-age windows, monitoring node
#      readiness AND Dovetail connection-rotation / watch metrics.
#   5. Emits a machine-readable summary and a REPRODUCED / NOT_REPRODUCED /
#      INCONCLUSIVE determination.
#
# It can run an A/B pair: the short-age scenario plus a control scenario with
# rotation disabled, using the SAME Dovetail image (built once from the pinned
# source revision) and identical cluster settings.
#
# This is a MANUAL / opt-in diagnostic (heavy, privileged). Prefer:
#   make e2e-kubeadm-watch-rotation

set -uo pipefail

# --------------------------------------------------------------------------- #
# Configuration (override via environment)
# --------------------------------------------------------------------------- #
MODE="${MODE:-short}"                       # short | control | both
STRICT="${STRICT:-0}"                       # 1 = require passing short + control runs
AGE="${AGE:-2m}"                            # short-scenario max-connection-age
GRACE="${GRACE:-30s}"                       # short-scenario grace period
CONTROL_AGE="${CONTROL_AGE:-0}"             # control scenario (0 = disabled)
CONTROL_GRACE="${CONTROL_GRACE:-5m}"

EXPECTED_NODES="${EXPECTED_NODES:-4}"       # 1 control-plane + 3 workers
SETTLE_TIMEOUT="${SETTLE_TIMEOUT:-600}"     # seconds to reach all-Ready
SOAK_DURATION="${SOAK_DURATION:-720}"       # seconds to monitor (>= 3 windows)
POLL_INTERVAL="${POLL_INTERVAL:-5}"         # seconds between polls
SUSTAINED_NOTREADY="${SUSTAINED_NOTREADY:-45}"  # sec NotReady => reproduced
MIN_ROTATIONS="${MIN_ROTATIONS:-3}"         # rotations required for a verdict
API_FAIL_THRESHOLD="${API_FAIL_THRESHOLD:-6}"   # consecutive failed polls => fail

DOVETAIL_BASE="docker-compose.dovetail.yml"
DOVETAIL_OVERLAY="docker-compose.dovetail-watch.yml"
KUBE_COMPOSE="docker-compose.kubeadm-watch.yml"
OUT_DIR="./.kubeadm-watch-out"
DIAG_DIR="$OUT_DIR/diagnostics"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

CURL_CA=""; CURL_CERT=""; CURL_KEY=""     # populated per scenario

# --------------------------------------------------------------------------- #
# Logging
# --------------------------------------------------------------------------- #
log()  { echo "[$(date -u +%H:%M:%S)] $*"; }
info() { log "INFO  $*"; }
warn() { log "WARN  $*"; }
err()  { log "ERROR $*" >&2; }

# --------------------------------------------------------------------------- #
# Prerequisites
# --------------------------------------------------------------------------- #
check_prereqs() {
    info "Checking host prerequisites"
    local missing=0
    for bin in docker jq curl base64 awk; do
        command -v "$bin" >/dev/null 2>&1 || { err "missing required tool: $bin"; missing=1; }
    done
    docker compose version >/dev/null 2>&1 || { err "'docker compose' plugin not available"; missing=1; }
    if [ "$(uname -s)" != "Linux" ]; then
        warn "host is not Linux; kubeadm-in-container requires a Linux kernel with privileged Docker"
    fi
    if [ ! -f ./certs/ca.crt ] || [ ! -f ./certs/client.crt ] || [ ! -f ./certs/server.crt ]; then
        err "mTLS material missing under ./certs (run 'make _e2e-certs' or the dovetail-ctl tls commands)"
        missing=1
    fi
    [ "$missing" -eq 0 ] || { err "prerequisite check failed"; return 1; }
    info "Prerequisites OK"
}

# --------------------------------------------------------------------------- #
# Source revision (reproducibility)
# --------------------------------------------------------------------------- #
record_revision() {
    GIT_SHA="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
    GIT_ORIGIN_MAIN="$(git rev-parse origin/main 2>/dev/null || echo unknown)"
    info "Dovetail source revision (HEAD): $GIT_SHA"
    info "origin/main:                     $GIT_ORIGIN_MAIN"
    if [ "$GIT_SHA" != "$GIT_ORIGIN_MAIN" ] && [ "$GIT_ORIGIN_MAIN" != "unknown" ]; then
        warn "HEAD is not equal to origin/main; results are pinned to HEAD ($GIT_SHA)"
    fi
}

# --------------------------------------------------------------------------- #
# Teardown
# --------------------------------------------------------------------------- #
teardown() {
    info "Tearing down stacks (down -v)"
    docker compose -f "$KUBE_COMPOSE" down -v >/dev/null 2>&1 || true
    docker compose -f "$DOVETAIL_BASE" -f "$DOVETAIL_OVERLAY" down -v >/dev/null 2>&1 || true
}

# --------------------------------------------------------------------------- #
# Dovetail lifecycle
# --------------------------------------------------------------------------- #
start_dovetail() {
    local age="$1" grace="$2"
    info "Starting Dovetail (max-connection-age=$age grace=$grace)"
    DOVETAIL_GRPC_MAX_CONNECTION_AGE="$age" \
    DOVETAIL_GRPC_MAX_CONNECTION_AGE_GRACE="$grace" \
        docker compose -f "$DOVETAIL_BASE" -f "$DOVETAIL_OVERLAY" up -d --build --wait \
        || { err "failed to start Dovetail"; return 1; }

    info "Waiting for Dovetail /health"
    local i
    for i in $(seq 1 30); do
        if curl -sf --max-time 5 --http1.1 \
            --cacert ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key \
            https://localhost:3379/health >/dev/null 2>&1; then
            info "Dovetail healthy"
            return 0
        fi
        sleep 2
    done
    err "Dovetail did not become healthy"
    docker compose -f "$DOVETAIL_BASE" logs --tail=80 dovetail 2>&1 || true
    return 1
}

# Fetch a numeric metric from the admin endpoint. Usage: metric <jq-path>
# Returns empty string on failure.
metric() {
    local path="$1" body
    body="$(curl -sf --max-time 5 http://localhost:6060/admin/api/metrics 2>/dev/null)" || return 1
    echo "$body" | jq -er "$path" 2>/dev/null
}

# --------------------------------------------------------------------------- #
# Kubernetes lifecycle
# --------------------------------------------------------------------------- #
start_kube() {
    info "Building + starting kubeadm cluster (control plane + 3 workers)"
    # Preserve prior scenario summaries/diagnostics during MODE=both. Only the
    # runtime kubeconfig material is scenario-local and must be refreshed.
    rm -f "$OUT_DIR/config" "$OUT_DIR/ca.pem" "$OUT_DIR/client.pem" "$OUT_DIR/client-key.pem"
    mkdir -p "$OUT_DIR" "$DIAG_DIR"
    docker compose -f "$KUBE_COMPOSE" up -d --build \
        || { err "failed to start kubeadm stack"; return 1; }

    info "Waiting for control-plane kubeconfig ($OUT_DIR/config)"
    local i
    for i in $(seq 1 $((SETTLE_TIMEOUT / 3))); do
        [ -f "$OUT_DIR/config" ] && { info "kubeconfig published"; break; }
        sleep 3
    done
    [ -f "$OUT_DIR/config" ] || { err "kubeconfig not produced within ${SETTLE_TIMEOUT}s"; return 1; }

    # Extract CA / client cert / key for direct curl access to the API server.
    CURL_CA="$OUT_DIR/ca.pem"; CURL_CERT="$OUT_DIR/client.pem"; CURL_KEY="$OUT_DIR/client-key.pem"
    grep 'certificate-authority-data' "$OUT_DIR/config" | awk '{print $2}' | base64 -d > "$CURL_CA"
    grep 'client-certificate-data'    "$OUT_DIR/config" | awk '{print $2}' | base64 -d > "$CURL_CERT"
    grep 'client-key-data'            "$OUT_DIR/config" | awk '{print $2}' | base64 -d > "$CURL_KEY"
}

# GET a path from the API server. Echoes body, returns curl exit code.
api_get() {
    curl -sf --max-time 8 \
        --cacert "$CURL_CA" --cert "$CURL_CERT" --key "$CURL_KEY" \
        "https://localhost:6443$1"
}

# Echo "<ready_count> <total_count>" for current nodes, or "ERR" on API failure.
node_readiness() {
    local body
    body="$(api_get /api/v1/nodes)" || { echo "ERR"; return 1; }
    echo "$body" | jq -r '
        [.items[]] as $n
        | ([ $n[]
            | select(any(.status.conditions[]; .type=="Ready" and .status=="True")) ] | length)
          as $ready
        | "\($ready) \(($n|length))"' 2>/dev/null || { echo "ERR"; return 1; }
}

# Echo space-separated "<name>:<Ready-status>" for every node.
node_states() {
    local body
    body="$(api_get /api/v1/nodes)" || return 1
    echo "$body" | jq -r '.items[]
        | .metadata.name as $name
        | ([.status.conditions[] | select(.type=="Ready") | .status] | first // "Unknown")
        | "\($name):\(.)"' 2>/dev/null
}

wait_all_ready() {
    info "Waiting for $EXPECTED_NODES nodes to register and become Ready (timeout ${SETTLE_TIMEOUT}s)"
    local deadline=$(( $(date +%s) + SETTLE_TIMEOUT )) rc total
    while [ "$(date +%s)" -lt "$deadline" ]; do
        rc="$(node_readiness)"
        if [ "$rc" != "ERR" ]; then
            read -r ready total <<<"$rc"
            info "  nodes ready: $ready/$total (want $EXPECTED_NODES)"
            if [ "$ready" -ge "$EXPECTED_NODES" ]; then
                info "All $EXPECTED_NODES nodes Ready"
                return 0
            fi
        else
            info "  API server not answering yet"
        fi
        sleep 5
    done
    err "cluster did not reach $EXPECTED_NODES Ready nodes within ${SETTLE_TIMEOUT}s"
    return 1
}

# --------------------------------------------------------------------------- #
# Soak monitor
# --------------------------------------------------------------------------- #
# Sets globals: RESULT, ROTATIONS, MAX_NOTREADY_STREAK, SUSTAINED_HITS,
# API_FAILS_MAX_STREAK, WATCH_MIN, WATCH_BASE, WATCH_FINAL,
# WATCH_RECOVERY_SECONDS, TRANSIENT_FLAPS, VERDICT_REASON
soak_monitor() {
    local scenario="$1"
    info "Soaking for ${SOAK_DURATION}s (poll ${POLL_INTERVAL}s, sustained-threshold ${SUSTAINED_NOTREADY}s)"

    local closes_base accepts_base watchers_base streams_base
    WATCH_METRIC_FAILURES=0
    closes_base="$(metric '.grpcconn.total_closes' || echo 0)"; closes_base="${closes_base:-0}"
    accepts_base="$(metric '.grpcconn.total_accepts' || echo 0)"; accepts_base="${accepts_base:-0}"
    if ! watchers_base="$(metric '.watch.active_watchers')"; then
        watchers_base=0
        WATCH_METRIC_FAILURES=$((WATCH_METRIC_FAILURES + 1))
    fi
    watchers_base="${watchers_base:-0}"
    streams_base="$(metric '.grpcconn.watch_streams' || echo 0)"; streams_base="${streams_base:-0}"
    WATCH_BASE="$watchers_base"
    info "Baseline metrics: closes=$closes_base accepts=$accepts_base active_watchers=$watchers_base watch_streams=$streams_base"

    ROTATIONS=0
    MAX_NOTREADY_STREAK=0
    SUSTAINED_HITS=0
    API_FAILS_MAX_STREAK=0
    WATCH_MIN="$watchers_base"
    WATCH_FINAL="$watchers_base"
    WATCH_ZERO_HITS=0
    WATCH_RECOVERY_SECONDS="null"
    UNEXPECTED_CONTAINER_EXIT=0
    if [ "$STRICT" = "1" ] && [ "$watchers_base" -le 0 ] 2>/dev/null; then
        WATCH_ZERO_HITS=$((WATCH_ZERO_HITS + 1))
    fi
    TRANSIENT_FLAPS=0

    local prev_closes="$closes_base"
    local -A notready_since=()      # node -> epoch when it first went NotReady
    local api_fail_streak=0
    local deadline=$(( $(date +%s) + SOAK_DURATION ))
    local last_rotation_at=0 recovery_consecutive=0
    local now closes accepts watchers watchers_valid states st node status

    while true; do
        now="$(date +%s)"
        if [ "$now" -ge "$deadline" ]; then
            if [ "$STRICT" != "1" ] || [ "$scenario" = "control" ] || [ "$ROTATIONS" -eq 0 ] \
                || [ "$WATCH_RECOVERY_SECONDS" != "null" ] \
                || [ $((now - last_rotation_at)) -ge 30 ]; then
                break
            fi
        fi

        # ---- connection rotation / watch metrics ----
        closes="$(metric '.grpcconn.total_closes' || echo "$prev_closes")"; closes="${closes:-$prev_closes}"
        accepts="$(metric '.grpcconn.total_accepts' || echo "$accepts_base")"; accepts="${accepts:-$accepts_base}"
        watchers_valid=1
        if ! watchers="$(metric '.watch.active_watchers')"; then
            watchers="$WATCH_MIN"
            watchers_valid=0
            WATCH_METRIC_FAILURES=$((WATCH_METRIC_FAILURES + 1))
        fi
        watchers="${watchers:-$WATCH_MIN}"
        WATCH_FINAL="$watchers"
        if [ "$closes" -gt "$prev_closes" ] 2>/dev/null; then
            ROTATIONS=$((ROTATIONS + 1))
            info "  rotation observed: total_closes $prev_closes -> $closes (accepts=$accepts, active_watchers=$watchers)"
            prev_closes="$closes"
            if [ "$scenario" != "control" ]; then
                last_rotation_at="$now"
                recovery_consecutive=0
                WATCH_RECOVERY_SECONDS="null"
            fi
        fi
        if [ "$watchers_valid" -eq 1 ]; then
            if [ "$watchers" -lt "$WATCH_MIN" ] 2>/dev/null; then WATCH_MIN="$watchers"; fi
            if [ "$STRICT" = "1" ] && [ "$watchers" -le 0 ] 2>/dev/null; then
                WATCH_ZERO_HITS=$((WATCH_ZERO_HITS + 1))
            fi
            if [ "$last_rotation_at" -gt 0 ] && [ "$WATCH_BASE" -gt 0 ] \
                && [ "$watchers" -ge "$WATCH_BASE" ] 2>/dev/null; then
                recovery_consecutive=$((recovery_consecutive + 1))
                if [ "$recovery_consecutive" -ge 3 ] && [ "$WATCH_RECOVERY_SECONDS" = "null" ]; then
                    WATCH_RECOVERY_SECONDS=$((now - last_rotation_at))
                    info "  active watchers recovered to baseline for 3 consecutive polls in ${WATCH_RECOVERY_SECONDS}s"
                fi
            elif [ "$last_rotation_at" -gt 0 ]; then
                recovery_consecutive=0
                WATCH_RECOVERY_SECONDS="null"
            fi
        elif [ "$last_rotation_at" -gt 0 ]; then
            recovery_consecutive=0
            WATCH_RECOVERY_SECONDS="null"
        fi

        # ---- node readiness ----
        if states="$(node_states)"; then
            api_fail_streak=0
            for st in $states; do
                node="${st%%:*}"; status="${st##*:}"
                if [ "$status" = "True" ]; then
                    if [ -n "${notready_since[$node]:-}" ]; then
                        info "  node $node recovered to Ready"
                        unset 'notready_since[$node]'
                    fi
                else
                    if [ -z "${notready_since[$node]:-}" ]; then
                        notready_since[$node]="$now"
                        TRANSIENT_FLAPS=$((TRANSIENT_FLAPS + 1))
                        warn "  node $node became NotReady (status=$status)"
                    fi
                    local streak=$(( now - notready_since[$node] ))
                    [ "$streak" -gt "$MAX_NOTREADY_STREAK" ] && MAX_NOTREADY_STREAK="$streak"
                    if [ "$streak" -ge "$SUSTAINED_NOTREADY" ]; then
                        SUSTAINED_HITS=$((SUSTAINED_HITS + 1))
                        warn "  node $node SUSTAINED NotReady for ${streak}s (>= ${SUSTAINED_NOTREADY}s)"
                    fi
                fi
            done
        else
            api_fail_streak=$((api_fail_streak + 1))
            [ "$api_fail_streak" -gt "$API_FAILS_MAX_STREAK" ] && API_FAILS_MAX_STREAK="$api_fail_streak"
            warn "  API poll failed (consecutive=$api_fail_streak)"
        fi

        # ---- fail-fast on container exit ----
        if docker compose -f "$KUBE_COMPOSE" ps --status exited --quiet 2>/dev/null | grep -q .; then
            warn "  a kube node container exited unexpectedly"
            UNEXPECTED_CONTAINER_EXIT=1
        fi
        if docker compose -f "$DOVETAIL_BASE" -f "$DOVETAIL_OVERLAY" ps --status exited --quiet 2>/dev/null | grep -q .; then
            warn "  a Dovetail stack container exited unexpectedly"
            UNEXPECTED_CONTAINER_EXIT=1
        fi

        sleep "$POLL_INTERVAL"
    done

    local final_closes
    if ! WATCH_FINAL="$(metric '.watch.active_watchers')"; then
        WATCH_FINAL="$WATCH_MIN"
        WATCH_METRIC_FAILURES=$((WATCH_METRIC_FAILURES + 1))
    fi
    WATCH_FINAL="${WATCH_FINAL:-$WATCH_MIN}"
    if [ "$WATCH_FINAL" -lt "$WATCH_MIN" ] 2>/dev/null; then WATCH_MIN="$WATCH_FINAL"; fi
    if [ "$STRICT" = "1" ] && [ "$WATCH_FINAL" -le 0 ] 2>/dev/null; then
        WATCH_ZERO_HITS=$((WATCH_ZERO_HITS + 1))
    fi
    final_closes="$(metric '.grpcconn.total_closes' || echo "$prev_closes")"; final_closes="${final_closes:-$prev_closes}"
    info "Soak complete: rotations=$ROTATIONS max_notready_streak=${MAX_NOTREADY_STREAK}s sustained_hits=$SUSTAINED_HITS transient_flaps=$TRANSIENT_FLAPS api_fail_streak_max=$API_FAILS_MAX_STREAK watch_min=$WATCH_MIN final_watchers=$WATCH_FINAL watcher_recovery_seconds=$WATCH_RECOVERY_SECONDS final_closes=$final_closes"

    # ---- verdict ----
    determine_verdict "$WATCH_FINAL" "$scenario"
}

determine_verdict() {
    local final_watchers="$1" scenario="$2"
    VERDICT_REASON=""

    if [ "$API_FAILS_MAX_STREAK" -ge "$API_FAIL_THRESHOLD" ]; then
        RESULT="REPRODUCED"
        VERDICT_REASON="API server unreachable for $((API_FAILS_MAX_STREAK * POLL_INTERVAL))s (>= threshold); control-plane etcd client likely disrupted by connection rotation"
        return
    fi
    if [ "$SUSTAINED_HITS" -gt 0 ]; then
        RESULT="REPRODUCED"
        VERDICT_REASON="node(s) held NotReady for >= ${SUSTAINED_NOTREADY}s (max streak ${MAX_NOTREADY_STREAK}s)"
        return
    fi
    if [ "$STRICT" = "1" ] && [ "$UNEXPECTED_CONTAINER_EXIT" -gt 0 ]; then
        RESULT="REPRODUCED"
        VERDICT_REASON="a monitored container exited unexpectedly"
        return
    fi
    if [ "$STRICT" = "1" ] && [ "$WATCH_METRIC_FAILURES" -gt 0 ]; then
        RESULT="INCONCLUSIVE"
        VERDICT_REASON="active watcher metrics failed $WATCH_METRIC_FAILURES time(s); strict watcher assertions could not be verified"
        return
    fi
    if [ "$STRICT" = "1" ] && [ "$WATCH_ZERO_HITS" -gt 0 ]; then
        RESULT="REPRODUCED"
        VERDICT_REASON="active watchers reached zero after initial cluster readiness"
        return
    fi
    if [ "$ROTATIONS" -lt "$MIN_ROTATIONS" ] \
        && { [ "$STRICT" != "1" ] || [ "$scenario" != "control" ]; }; then
        RESULT="INCONCLUSIVE"
        VERDICT_REASON="only $ROTATIONS connection rotations observed (< MIN_ROTATIONS=$MIN_ROTATIONS); increase SOAK_DURATION or lower AGE"
        return
    fi
    if [ "$STRICT" = "1" ] && [ "$scenario" != "control" ] && [ "$ROTATIONS" -gt 0 ] \
        && { [ "$WATCH_RECOVERY_SECONDS" = "null" ] || [ "$WATCH_RECOVERY_SECONDS" -gt 30 ]; }; then
        RESULT="REPRODUCED"
        VERDICT_REASON="active watchers did not recover to baseline for 3 consecutive polls within 30s after the final rotation"
        return
    fi
    if [ "${WATCH_BASE:-0}" -gt 0 ] && [ "$final_watchers" -le 0 ] 2>/dev/null; then
        RESULT="REPRODUCED"
        VERDICT_REASON="watch streams did not recover after rotation (active_watchers=$final_watchers, baseline=$WATCH_BASE)"
        return
    fi
    RESULT="NOT_REPRODUCED"
    VERDICT_REASON="cluster stayed Ready across $ROTATIONS connection rotations (transient flaps: $TRANSIENT_FLAPS, max streak ${MAX_NOTREADY_STREAK}s < ${SUSTAINED_NOTREADY}s)"
}

# --------------------------------------------------------------------------- #
# Diagnostics + summary
# --------------------------------------------------------------------------- #
collect_diagnostics() {
    local scenario="$1"
    local d="$DIAG_DIR/$scenario"
    mkdir -p "$d"
    info "Collecting diagnostics into $d"
    api_get /api/v1/nodes > "$d/nodes.json" 2>/dev/null || true
    api_get "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases" > "$d/node-leases.json" 2>/dev/null || true
    api_get /api/v1/events > "$d/events.json" 2>/dev/null || true
    curl -sf --max-time 5 http://localhost:6060/admin/api/metrics > "$d/dovetail-metrics.json" 2>/dev/null || true
    docker compose -f "$KUBE_COMPOSE" ps > "$d/kube-ps.txt" 2>&1 || true
    docker compose -f "$DOVETAIL_BASE" -f "$DOVETAIL_OVERLAY" logs --tail=200 dovetail > "$d/dovetail.log" 2>&1 || true
    local c
    for c in dovetail-kube-cp dovetail-kube-w1 dovetail-kube-w2 dovetail-kube-w3; do
        docker logs --tail=200 "$c" > "$d/$c.log" 2>&1 || true
    done
}

write_summary() {
    local scenario="$1" age="$2" grace="$3"
    local file="$OUT_DIR/summary-$scenario.json"
    jq -n \
        --arg scenario "$scenario" \
        --arg sha "${GIT_SHA:-unknown}" \
        --arg age "$age" --arg grace "$grace" \
        --arg result "$RESULT" --arg reason "$VERDICT_REASON" \
        --argjson expected_nodes "$EXPECTED_NODES" \
        --argjson soak "$SOAK_DURATION" \
        --argjson rotations "${ROTATIONS:-0}" \
        --argjson min_rotations "$MIN_ROTATIONS" \
        --argjson sustained_hits "${SUSTAINED_HITS:-0}" \
        --argjson max_notready_streak "${MAX_NOTREADY_STREAK:-0}" \
        --argjson sustained_threshold "$SUSTAINED_NOTREADY" \
        --argjson transient_flaps "${TRANSIENT_FLAPS:-0}" \
        --argjson api_fail_streak_max "${API_FAILS_MAX_STREAK:-0}" \
        --argjson watch_base "${WATCH_BASE:-0}" \
        --argjson watch_min "${WATCH_MIN:-0}" \
        --argjson watch_final "${WATCH_FINAL:-0}" \
        --argjson watch_recovery_seconds "${WATCH_RECOVERY_SECONDS:-null}" \
        '{scenario:$scenario, dovetail_sha:$sha,
          grpc_max_connection_age:$age, grpc_max_connection_age_grace:$grace,
          expected_nodes:$expected_nodes, soak_seconds:$soak,
          rotations_observed:$rotations, min_rotations:$min_rotations,
          sustained_notready_hits:$sustained_hits,
          max_notready_streak_seconds:$max_notready_streak,
          sustained_notready_threshold:$sustained_threshold,
          transient_flaps:$transient_flaps,
          api_fail_max_consecutive:$api_fail_streak_max,
          watch_active_baseline:$watch_base, watch_active_min:$watch_min,
          watch_active_final:$watch_final,
          watch_recovery_seconds:$watch_recovery_seconds,
          result:$result, reason:$reason}' > "$file"
    info "Summary written: $file"
    cat "$file"
}

# --------------------------------------------------------------------------- #
# Scenario runner
# --------------------------------------------------------------------------- #
# run_scenario <name> <age> <grace> ; returns 0 if a determination was reached
# (NOT_REPRODUCED or REPRODUCED), 1 on setup failure / INCONCLUSIVE.
run_scenario() {
    local name="$1" age="$2" grace="$3"
    RESULT="INCONCLUSIVE"; VERDICT_REASON="setup did not complete"
    ROTATIONS=0; SUSTAINED_HITS=0; MAX_NOTREADY_STREAK=0; TRANSIENT_FLAPS=0
    API_FAILS_MAX_STREAK=0; WATCH_MIN=0; WATCH_BASE=0; WATCH_FINAL=0
    WATCH_RECOVERY_SECONDS="null"; WATCH_ZERO_HITS=0; WATCH_METRIC_FAILURES=0
    UNEXPECTED_CONTAINER_EXIT=0

    echo ""
    info "======================================================================"
    info "SCENARIO: $name  (age=$age grace=$grace)"
    info "======================================================================"

    teardown
    if ! start_dovetail "$age" "$grace"; then
        write_summary "$name" "$age" "$grace"; return 1
    fi
    if ! start_kube; then
        collect_diagnostics "$name"; write_summary "$name" "$age" "$grace"; teardown; return 1
    fi
    if ! wait_all_ready; then
        collect_diagnostics "$name"; write_summary "$name" "$age" "$grace"; teardown; return 1
    fi

    soak_monitor "$name"
    collect_diagnostics "$name"
    write_summary "$name" "$age" "$grace"
    teardown

    info "SCENARIO $name RESULT: $RESULT — $VERDICT_REASON"
    if [ "$STRICT" = "1" ]; then
        [ "$RESULT" = "NOT_REPRODUCED" ]
        return
    fi
    case "$RESULT" in
        REPRODUCED|NOT_REPRODUCED) return 0 ;;
        *) return 1 ;;
    esac
}

# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
main() {
    case "$STRICT" in
        0|1) ;;
        *) err "invalid STRICT '$STRICT' (want: 0 | 1)"; exit 2 ;;
    esac
    if [ "$STRICT" = "1" ] && [ "$MODE" != "both" ]; then
        err "STRICT=1 requires MODE=both so short and control scenarios are verified"
        exit 2
    fi
    check_prereqs || exit 1
    record_revision
    # Start each invocation with a clean result set while allowing the short
    # scenario's artifacts to survive until the control scenario completes.
    rm -rf "$OUT_DIR"
    mkdir -p "$OUT_DIR"

    # Always leave the environment clean, even on Ctrl-C / failure.
    trap teardown EXIT

    local overall=0
    case "$MODE" in
        short)
            run_scenario "short" "$AGE" "$GRACE" || overall=1
            ;;
        control)
            run_scenario "control" "$CONTROL_AGE" "$CONTROL_GRACE" || overall=1
            ;;
        both)
            # Same Dovetail image + identical cluster settings; only age/grace differ.
            run_scenario "short" "$AGE" "$GRACE" || overall=1
            run_scenario "control" "$CONTROL_AGE" "$CONTROL_GRACE" || overall=1
            ;;
        *)
            err "unknown MODE '$MODE' (want: short | control | both)"; exit 2 ;;
    esac

    echo ""
    info "======================== FINAL SUMMARY ========================"
    for f in "$OUT_DIR"/summary-*.json; do
        [ -f "$f" ] || continue
        jq -r '"  \(.scenario): \(.result) — \(.reason)"' "$f" 2>/dev/null || cat "$f"
    done
    if [ "$STRICT" = "1" ]; then
        for scenario in short control; do
            if [ "$(jq -r '.result // empty' "$OUT_DIR/summary-$scenario.json" 2>/dev/null)" != "NOT_REPRODUCED" ]; then
                overall=1
            fi
        done
    fi
    info "==============================================================="
    exit "$overall"
}

main "$@"
