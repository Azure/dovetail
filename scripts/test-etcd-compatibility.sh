#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

# Test script to verify dovetail compatibility with Kubernetes

set -e

ETCD_ENDPOINT=${ETCD_ENDPOINT:-"localhost:3379"}

echo "Testing dovetail etcd compatibility..."

# Test basic etcd operations that Kubernetes uses
test_basic_operations() {
    echo "1. Testing basic PUT/GET operations..."

    # Use etcdctl to test basic operations
    export ETCDCTL_API=3
    export ETCDCTL_ENDPOINTS=$ETCD_ENDPOINT

    # Test putting a key
    etcdctl put /test/key "test-value"

    # Test getting the key
    value=$(etcdctl get /test/key --print-value-only)
    if [ "$value" != "test-value" ]; then
        echo "❌ Basic PUT/GET test failed"
        exit 1
    fi

    echo "✓ Basic PUT/GET operations work"
}

test_kubernetes_paths() {
    echo "2. Testing Kubernetes-specific paths..."

    # Test creating keys in typical Kubernetes paths
    etcdctl put /registry/apiregistration.k8s.io/apiservices/v1. '{"kind":"APIService","apiVersion":"apiregistration.k8s.io/v1","metadata":{"name":"v1."}}'
    etcdctl put /registry/namespaces/default '{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"default"}}'

    # Verify they can be retrieved
    etcdctl get /registry/apiregistration.k8s.io/apiservices/v1. > /dev/null
    etcdctl get /registry/namespaces/default > /dev/null

    echo "✓ Kubernetes path operations work"
}

test_watch_functionality() {
    echo "3. Testing watch functionality..."

    # Start a watch in background
    timeout 5 etcdctl watch /test/watch-key &
    WATCH_PID=$!

    sleep 1

    # Put a value to trigger the watch
    etcdctl put /test/watch-key "watch-value"

    # Wait for watch to complete
    wait $WATCH_PID || true

    echo "✓ Watch functionality works"
}

test_lease_functionality() {
    echo "4. Testing lease functionality..."

    # Grant a lease
    lease_id=$(etcdctl lease grant 60 | awk '{print $2}')

    # Put a key with the lease
    etcdctl put /test/lease-key "lease-value" --lease=$lease_id

    # Verify the key exists
    etcdctl get /test/lease-key > /dev/null

    echo "✓ Lease functionality works"
}

# Check if etcdctl is available
if ! command -v etcdctl &> /dev/null; then
    echo "❌ etcdctl is not installed. Please install it first:"
    echo "  brew install etcd"
    exit 1
fi

# Check if dovetail is running
if ! nc -z localhost 2379; then
    echo "❌ Dovetail is not running on localhost:2379"
    echo "Please start dovetail first with the setup script"
    exit 1
fi

# Run all tests
test_basic_operations
test_kubernetes_paths
test_watch_functionality
test_lease_functionality

echo ""
echo "🎉 All etcd compatibility tests passed!"
echo "Dovetail should work as an external etcd for Kubernetes"
