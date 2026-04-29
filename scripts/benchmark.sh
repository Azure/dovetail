#!/usr/bin/env bash
#
# Dovetail Benchmark — kubectl workload script
# Extracted from ADO pipeline: Dovetail Benchmark (pipelineId=453467)
#
# Prerequisites:
#   - kubectl configured with a valid kubeconfig pointing at your AKS cluster
#   - runkperf + kperf installed (for storage pre-fill step)
#   - The cluster must already have node pools: systempool, workerpool(s), cl2pool
#
# Usage:
#   export PREFILL_STORAGE_GIB=0   # set >0 to enable storage pre-fill
#   bash benchmark.sh
#
set -exo pipefail

PREFILL_STORAGE_GIB="${PREFILL_STORAGE_GIB:-0}"
RUN_ID="${RUN_ID:-manual-$(date +%s)}"

###############################################################################
# 1. Warm-up: 500 deployments across 10 namespaces
###############################################################################
WARMUP_NS_COUNT=10
WARMUP_DEPLOY_PER_NS=50

TOTAL_DEPLOYMENTS=$((WARMUP_NS_COUNT * WARMUP_DEPLOY_PER_NS))
echo "Creating warm-up workload: $TOTAL_DEPLOYMENTS deployments across $WARMUP_NS_COUNT namespaces ($WARMUP_DEPLOY_PER_NS per namespace)..."

for i in $(seq 1 $WARMUP_NS_COUNT); do
  ns="warmup-$i"
  kubectl create namespace "$ns"
  for j in $(seq 1 $WARMUP_DEPLOY_PER_NS); do
    kubectl create deployment "warmup-$j" \
      --image=registry.k8s.io/pause:3.9 \
      --replicas=1 \
      -n "$ns" &
  done
done
wait
echo "All warm-up deployments created."

echo "Waiting for warm-up deployments to be available..."
for i in $(seq 1 $WARMUP_NS_COUNT); do
  kubectl wait --for=condition=Available deployments --all \
    -n "warmup-$i" --timeout=5m &
done
wait
echo "All warm-up deployments available."

echo "Waiting 5 minutes for VPA to scale etcd..."
sleep 300
echo "Warm-up complete."

###############################################################################
# 2. (Optional) Install runkperf and pre-fill etcd storage
###############################################################################
if [ "$PREFILL_STORAGE_GIB" -ne 0 ]; then
  echo "=== Installing runkperf ==="
  temp_dir=$(mktemp -p /tmp -d kperfinstall.XXXX)
  docker pull ghcr.io/azure/kperf:0.3.5
  docker run --rm -v "$temp_dir:/install-dir" \
    ghcr.io/azure/kperf:0.3.5 bash -c "set -x; install /kperf /runkperf /install-dir"
  sudo install "$temp_dir/kperf" "$temp_dir/runkperf" /usr/local/bin
  rm -rf "$temp_dir"
  docker rmi ghcr.io/azure/kperf:0.3.5

  echo "=== Pre-filling etcd storage (${PREFILL_STORAGE_GIB} GiB) ==="
  TARGET=$((PREFILL_STORAGE_GIB * 2048))
  BATCH_SIZE=2000

  kubectl create namespace storage-pressure 2>/dev/null || true

  TOTAL_BATCHES=$(( (TARGET + BATCH_SIZE - 1) / BATCH_SIZE ))
  echo "Pre-filling $TARGET ConfigMaps in $TOTAL_BATCHES batches of $BATCH_SIZE..."

  completed=0
  failed_batches=0
  for batch in $(seq 1 $TOTAL_BATCHES); do
    REMAINING=$((TARGET - completed))
    COUNT=$BATCH_SIZE
    if [ "$REMAINING" -lt "$COUNT" ]; then
      COUNT=$REMAINING
    fi

    echo "Batch $batch/$TOTAL_BATCHES: creating $COUNT ConfigMaps..."
    run_batch() {
      runkperf data configmap \
        --namespace storage-pressure \
        add "storage-fill-b${batch}-$1" \
        --qps 80 \
        --burst 80 \
        --total "$COUNT" \
        --size 524288 \
        --group-size 80
    }
    if run_batch x || run_batch retry; then
      completed=$((completed + COUNT))
    else
      echo "WARNING: Batch $batch/$TOTAL_BATCHES failed after retry ($COUNT ConfigMaps skipped)"
      failed_batches=$((failed_batches + 1))
    fi

    STORAGE_GIB=$(awk "BEGIN{printf \"%.1f\", $completed * 524288 / 1073741824}")
    echo "Progress: $completed / $TARGET ConfigMaps created (~$STORAGE_GIB GiB)"
  done

  if [ "$failed_batches" -gt 0 ]; then
    echo "WARNING: Pre-fill completed with $failed_batches failed batch(es): $completed / $TARGET ConfigMaps created."
  else
    echo "Pre-fill complete: $completed ConfigMaps created."
  fi
fi

###############################################################################
# 3. Record benchmark start time
###############################################################################
BENCHMARK_START=$(date -u +"%Y-%m-%dT%H:%M:%S.000Z")
echo "Benchmark start time: $BENCHMARK_START"

###############################################################################
# 4. Deploy and run ClusterLoader2
###############################################################################
kubectl create namespace clusterloader2 || true

cat <<'CL2_MANIFEST' | kubectl apply -f -
apiVersion: v1
kind: ConfigMap
metadata:
  name: cl2-override
  namespace: clusterloader2
data:
  override.yaml: |
    NODES: 5000
    PODS_PER_NODE: 30
    BIG_GROUP_SIZE: 25
    MEDIUM_GROUP_SIZE: 5
    SMALL_GROUP_SIZE: 1
    SMALL_STATEFUL_SETS_PER_NAMESPACE: 1
    MEDIUM_STATEFUL_SETS_PER_NAMESPACE: 1
    CL2_RATE_LIMIT_POD_CREATION: false
    CL2_ENABLE_PVS: false
    CL2_ENABLE_CLUSTER_OOMS_TRACKER: false
    CL2_DEFAULT_QPS: 5000
    CL2_RUN_ON_ARM_NODES: false
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: cl2
  namespace: clusterloader2
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: cl2
rules:
- apiGroups: ["*"]
  resources: ["*"]
  verbs: ["*"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: cl2
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: cl2
subjects:
- kind: ServiceAccount
  name: cl2
  namespace: clusterloader2
---
apiVersion: batch/v1
kind: Job
metadata:
  name: cl2
  namespace: clusterloader2
spec:
  completions: 1
  parallelism: 1
  backoffLimit: 0
  template:
    spec:
      containers:
      - args:
        - '--provider=aks'
        - '--run-from-cluster=true'
        - '--v=2'
        - '--testoverrides=/override/override.yaml'
        - '--testconfig=testing/load/config.yaml'
        - '--k8s-clients-number=500'
        - '--report-dir=/report'
        image: ghcr.io/azure/clusterloader2:v20260220
        name: cl2
        resources:
          requests:
            cpu: '8'
            memory: '48Gi'
        volumeMounts:
        - mountPath: /override
          name: cl2-override
      nodeSelector:
        agentpool: cl2pool
      restartPolicy: Never
      serviceAccountName: cl2
      tolerations:
      - effect: NoSchedule
        key: cl2pool
        operator: Exists
      volumes:
      - configMap:
          name: cl2-override
        name: cl2-override
CL2_MANIFEST

###############################################################################
# 5. Wait for CL2 job to reach terminal state
###############################################################################
echo "Waiting for ClusterLoader2 job to complete..."
while true; do
  phases="$(kubectl get pods --namespace=clusterloader2 -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}')"
  total=0
  terminal=0

  if [ -n "$phases" ]; then
    while IFS= read -r phase; do
      [ -z "$phase" ] && continue
      total=$((total + 1))
      if [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; then
        terminal=$((terminal + 1))
      fi
    done <<< "$phases"
  fi

  if [ "$total" -gt 0 ] && [ "$terminal" -eq "$total" ]; then
    echo "All cl2 pods reached terminal state (Succeeded or Failed)"
    kubectl get pods --namespace=clusterloader2 -l job-name=cl2 -o wide
    break
  fi

  echo "  Waiting... ($terminal/$total pods terminal)"
  sleep 30
done

###############################################################################
# 6. Print CL2 pod logs
###############################################################################
for pod in $(kubectl get pods --namespace=clusterloader2 -l job-name=cl2 -o jsonpath='{.items[*].metadata.name}'); do
  echo "===== Logs for pod: $pod ====="
  kubectl logs --namespace=clusterloader2 "$pod" || true
done

###############################################################################
# 7. Collect results
###############################################################################
TIMESTAMP=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
STATUS="succeeded"

FAILED=$(kubectl get pods --namespace=clusterloader2 -l job-name=cl2 \
  -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | grep -c "^Failed$" || true)
if [ "$FAILED" -gt 0 ]; then
  STATUS="failed"
fi

# Copy report from cl2 pod
CL2_POD=$(kubectl get pods --namespace=clusterloader2 -l job-name=cl2 \
  -o jsonpath='{.items[0].metadata.name}')
kubectl cp "clusterloader2/$CL2_POD:/report" /tmp/cl2-report || true

cat > /tmp/run-result.json <<EOF
{
  "timestamp": "${TIMESTAMP}",
  "run_id": "${RUN_ID}",
  "benchmark_start": "${BENCHMARK_START}",
  "result": {
    "cl2_status": "${STATUS}",
    "region": "westus2"
  }
}
EOF

echo "============================================"
echo "Benchmark $STATUS"
echo "Result:"
cat /tmp/run-result.json
echo ""
echo "Report copied to /tmp/cl2-report"
echo "============================================"
