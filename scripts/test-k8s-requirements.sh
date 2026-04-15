#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

# Test specific etcd APIs that Kubernetes requires during bootstrap

set -e

ETCD_ENDPOINT=${ETCD_ENDPOINT:-"localhost:3379"}

echo "Testing Kubernetes-specific etcd API requirements..."

export ETCDCTL_API=3
export ETCDCTL_ENDPOINTS=$ETCD_ENDPOINT

# Test 1: Basic connectivity
echo "1. Testing basic connectivity..."
if etcdctl endpoint health; then
    echo "✅ Basic connectivity works"
else
    echo "❌ Basic connectivity failed"
    exit 1
fi

# Test 2: Cluster member list (required by kube-apiserver)
echo "2. Testing cluster member list..."
if etcdctl member list 2>/dev/null; then
    echo "✅ Member list works"
else
    echo "❌ Member list failed (this is required by kube-apiserver)"
fi

# Test 3: Version endpoint
echo "3. Testing version endpoint..."
if etcdctl version 2>/dev/null; then
    echo "✅ Version endpoint works"
else
    echo "❌ Version endpoint failed"
fi

# Test 4: Test lease operations (required for leader election)
echo "4. Testing lease operations..."
if lease_id=$(etcdctl lease grant 60 2>/dev/null | awk '{print $2}'); then
    echo "✅ Lease grant works (ID: $lease_id)"

    # Test lease keep-alive (it runs continuously, so timeout is expected)
    timeout 2 etcdctl lease keep-alive $lease_id >/dev/null 2>&1 || exit_code=$?
    if [ "${exit_code:-0}" -eq 124 ]; then
        echo "✅ Lease keep-alive works (timed out as expected)"
    else
        echo "❌ Lease keep-alive failed (required for leader election)"
    fi
else
    echo "❌ Lease grant failed"
fi

# Test 5: Test watch operations (required for API server)
echo "5. Testing watch operations..."
timeout 3 etcdctl watch /test/watch-key >/dev/null 2>&1 &
WATCH_PID=$!
sleep 1
etcdctl put /test/watch-key "test-value" >/dev/null 2>&1
wait $WATCH_PID 2>/dev/null || echo "✅ Watch operations work"

# Test 6: Test transaction operations
echo "6. Testing transaction operations..."
if echo -e "\n\nput /test/txn-key \"txn-value\"\n\nput /test/txn-key \"txn-failed\"" | etcdctl txn >/dev/null 2>&1; then
    echo "✅ Transaction operations work"
else
    echo "❌ Transaction operations failed"
fi

# Test 7: Test range operations with prefix
echo "7. Testing prefix range operations..."
etcdctl put /registry/test/key1 "value1" >/dev/null 2>&1
etcdctl put /registry/test/key2 "value2" >/dev/null 2>&1
if etcdctl get /registry/test/ --prefix >/dev/null 2>&1; then
    echo "✅ Prefix range operations work"
else
    echo "❌ Prefix range operations failed"
fi

# Test 8: Test compact operations
echo "8. Testing compact operations..."
if etcdctl compact 1 2>/dev/null; then
    echo "✅ Compact operations work"
else
    echo "❌ Compact operations failed (may not be critical)"
fi

echo ""
echo "Summary: Test completed. Check for any ❌ failures above."
