# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

# Dovetail Makefile
# Build, test, and cross-compile dovetail and dovetail-ctl binaries

BINARY_DIR := bin
DOVETAIL_SRC := ./cmd/dovetail
DOVETAIL_CTL_SRC := ./cmd/dovetail-ctl
ETCDBENCH_SRC := ./cmd/etcdbench
DOVETAIL_BIN := $(BINARY_DIR)/dovetail
DOVETAIL_CTL_BIN := $(BINARY_DIR)/dovetail-ctl
ETCDBENCH_BIN := $(BINARY_DIR)/etcdbench

# Build flags
CGO_ENABLED := 0
GO_BUILD := CGO_ENABLED=$(CGO_ENABLED) go build

# Platforms for cross-compilation
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: all build dovetail dovetail-ctl etcdbench clean test test-int test-etcd test-multi test-all cover fuzz fmt vet help cross-compile linux darwin packages e2e-kubeadm e2e-k3s

# Default target
all: build

# Build both binaries for current platform
build: dovetail dovetail-ctl etcdbench

# Build dovetail binary
dovetail:
	@mkdir -p $(BINARY_DIR)
	$(GO_BUILD) -o $(DOVETAIL_BIN) $(DOVETAIL_SRC)

# Build dovetail-ctl binary
dovetail-ctl:
	@mkdir -p $(BINARY_DIR)
	$(GO_BUILD) -o $(DOVETAIL_CTL_BIN) $(DOVETAIL_CTL_SRC)

# Build etcdbench binary
etcdbench:
	@mkdir -p $(BINARY_DIR)
	$(GO_BUILD) -o $(ETCDBENCH_BIN) $(ETCDBENCH_SRC)

# Cross-compile for all platforms
cross-compile:
	@mkdir -p $(BINARY_DIR)
	@for platform in $(PLATFORMS); do \
		GOOS=$${platform%/*}; \
		GOARCH=$${platform#*/}; \
		echo "Building dovetail for $$GOOS/$$GOARCH..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=$$GOOS GOARCH=$$GOARCH go build -o $(BINARY_DIR)/dovetail-$$GOOS-$$GOARCH $(DOVETAIL_SRC); \
		echo "Building dovetail-ctl for $$GOOS/$$GOARCH..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=$$GOOS GOARCH=$$GOARCH go build -o $(BINARY_DIR)/dovetail-ctl-$$GOOS-$$GOARCH $(DOVETAIL_CTL_SRC); \
	done

# Build for Linux (amd64 + arm64)
linux:
	@mkdir -p $(BINARY_DIR)
	@for arch in amd64 arm64; do \
		echo "Building dovetail for linux/$$arch..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=linux GOARCH=$$arch go build -o $(BINARY_DIR)/dovetail-linux-$$arch $(DOVETAIL_SRC); \
		echo "Building dovetail-ctl for linux/$$arch..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=linux GOARCH=$$arch go build -o $(BINARY_DIR)/dovetail-ctl-linux-$$arch $(DOVETAIL_CTL_SRC); \
	done

# Build for Darwin/macOS (amd64 + arm64)
darwin:
	@mkdir -p $(BINARY_DIR)
	@for arch in amd64 arm64; do \
		echo "Building dovetail for darwin/$$arch..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=darwin GOARCH=$$arch go build -o $(BINARY_DIR)/dovetail-darwin-$$arch $(DOVETAIL_SRC); \
		echo "Building dovetail-ctl for darwin/$$arch..."; \
		CGO_ENABLED=$(CGO_ENABLED) GOOS=darwin GOARCH=$$arch go build -o $(BINARY_DIR)/dovetail-ctl-darwin-$$arch $(DOVETAIL_CTL_SRC); \
	done

# Build deb/rpm packages using goreleaser snapshot (requires goreleaser)
packages:
	goreleaser release --snapshot --clean --skip=sign,publish,docker

# Run unit tests (short mode)
test:
	go test ./... -v -short -count=1

# Run integration tests (no etcd)
test-int:
	ETCD=0 go test ./test -v -count=1

# Run integration tests with real etcd
test-etcd:
	ETCD=1 go test ./test -v -count=1

# Run integration tests with 2 dovetail instances (multi-instance mode)
test-multi:
	DOVETAIL_INSTANCES=2 go test ./test -v -count=1

# Run all tests (unit + integration without etcd)
test-all: test test-int

# Generate coverage report
cover:
	go test ./... -short -coverprofile=coverage.out
	@echo "Coverage report written to coverage.out"
	@echo "Run 'go tool cover -html=coverage.out' to view in browser"

# Run fuzz tests (default 30s per target, override with FUZZTIME=60s)
# Go's -fuzz flag requires matching exactly one fuzz function per invocation.
# Update these lists when adding new fuzz tests.
FUZZTIME ?= 30s
SERVER_FUZZ_TARGETS := FuzzDeserializeEvent FuzzEventSerializationRoundTrip FuzzPackedRevisionEntryUnpack FuzzRevisionEntryRoundTrip FuzzDecodeRangePattern
SNAPSHOT_FUZZ_TARGETS := FuzzBytesToRev FuzzRevisionRoundTrip

fuzz:
	@for target in $(SERVER_FUZZ_TARGETS); do \
		echo "Fuzzing server/$$target..."; \
		go test ./server -fuzz="^$$target$$" -fuzztime=$(FUZZTIME) -run='^$$' || exit 1; \
	done
	@for target in $(SNAPSHOT_FUZZ_TARGETS); do \
		echo "Fuzzing pkg/snapshot/$$target..."; \
		go test ./pkg/snapshot -fuzz="^$$target$$" -fuzztime=$(FUZZTIME) -run='^$$' || exit 1; \
	done

# E2E: Kubernetes via kubeadm
# Builds Dovetail, starts it with PostgreSQL, boots a kubeadm control plane,
# verifies the cluster is operational, then tears everything down.
e2e-kubeadm:
	@echo "=== E2E: kubeadm ==="
	@echo "Cleaning up previous runs..."
	@docker rm -f dovetail-k8s-init dovetail-kube-apiserver dovetail-kube-controller-manager dovetail-kube-scheduler dovetail-server dovetail-postgres 2>/dev/null || true
	@docker compose -f docker-compose.k8s.yml down -v 2>/dev/null || true
	@docker compose -f docker-compose.dovetail.yml down -v 2>/dev/null || true
	@rm -f kubeconfig/config
	@mkdir -p kubeconfig
	@trap 'echo "=== Teardown ==="; \
		docker compose -f docker-compose.k8s.yml down -v; \
		docker compose -f docker-compose.dovetail.yml down -v' EXIT; \
	echo "Starting Dovetail + PostgreSQL..."; \
	docker compose -f docker-compose.dovetail.yml up -d --build --wait && \
	echo "Waiting for Dovetail to accept connections..."; \
	for i in $$(seq 1 15); do \
		if curl -sf http://localhost:3379/health >/dev/null 2>&1; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/15)"; fi; \
		sleep 2; \
	done && \
	echo "Starting Kubernetes (kubeadm)..."; \
	docker compose -f docker-compose.k8s.yml up -d && \
	echo "Waiting for kubeconfig..."; \
	for i in $$(seq 1 60); do \
		if [ -f ./kubeconfig/config ]; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/60)"; fi; \
		sleep 2; \
	done && \
	test -f ./kubeconfig/config || { echo "ERROR: kubeconfig not found after 120s"; docker logs dovetail-k8s-init --tail 20 2>&1; exit 1; } && \
	echo "Waiting for API server (https://localhost:6444/readyz)..."; \
	API_READY=0; \
	for i in $$(seq 1 60); do \
		HTTP_CODE=$$(curl -sk -o /dev/null -w '%{http_code}' https://localhost:6444/readyz 2>/dev/null); \
		if [ "$$HTTP_CODE" != "000" ]; then API_READY=1; break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  attempt $$i/60: connection refused"; fi; \
		sleep 2; \
	done && \
	if [ "$$API_READY" -ne 1 ]; then \
		echo "ERROR: API server not reachable after 120s"; \
		echo "--- kube-apiserver logs (last 30 lines) ---"; \
		docker logs dovetail-kube-apiserver --tail 30 2>&1; \
		echo "--- dovetail logs (last 15 lines) ---"; \
		docker logs dovetail-server --tail 15 2>&1; \
		exit 1; \
	fi && \
	echo "  API server responding (HTTP $$HTTP_CODE)" && \
	echo "=== Verifying cluster ===" && \
	TMPDIR=$$(mktemp -d) && \
	grep 'certificate-authority-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/ca.pem && \
	grep 'client-certificate-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/cert.pem && \
	grep 'client-key-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/key.pem && \
	echo "Waiting for API server to be fully ready (authenticated)..."; \
	for i in $$(seq 1 30); do \
		NS_RAW=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
			https://localhost:6444/api/v1/namespaces 2>/dev/null); \
		if echo "$$NS_RAW" | grep -q '"name"'; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  attempt $$i/30: namespaces not yet bootstrapped"; fi; \
		NS_RAW=""; \
		sleep 2; \
	done && \
	if [ -z "$$NS_RAW" ] || ! echo "$$NS_RAW" | grep -q '"name"'; then \
		echo "ERROR: No namespaces found after 60s"; \
		echo "--- kube-apiserver logs (last 30 lines) ---"; \
		docker logs dovetail-kube-apiserver --tail 30 2>&1; \
		rm -rf $$TMPDIR; \
		exit 1; \
	fi && \
	echo "Namespaces:" && \
	echo "$$NS_RAW" | grep '"name"' | sed 's/.*"name": *"\([^"]*\)".*/  \1/' && \
	echo "Leases (kube-system):" && \
	curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		https://localhost:6444/apis/coordination.k8s.io/v1/namespaces/kube-system/leases | \
		grep '"name"' | head -5 | sed 's/.*"name": *"\([^"]*\)".*/  \1/' || true && \
	rm -rf $$TMPDIR && \
	echo "=== E2E kubeadm PASSED ==="

# E2E: Kubernetes via k3s
# Builds Dovetail, starts it with PostgreSQL, boots a k3s cluster,
# verifies the cluster is operational, then tears everything down.
e2e-k3s:
	@echo "=== E2E: k3s ==="
	@echo "Cleaning up previous runs..."
	@docker rm -f dovetail-k3s-server dovetail-k3s-agent dovetail-kubeconfig-setup dovetail-server dovetail-postgres 2>/dev/null || true
	@docker compose -f docker-compose.k3s.yml down -v 2>/dev/null || true
	@docker compose -f docker-compose.dovetail.yml down -v 2>/dev/null || true
	@rm -f kubeconfig/config
	@mkdir -p kubeconfig
	@trap 'echo "=== Teardown ==="; \
		docker compose -f docker-compose.k3s.yml down -v; \
		docker compose -f docker-compose.dovetail.yml down -v' EXIT; \
	echo "Starting Dovetail + PostgreSQL..."; \
	docker compose -f docker-compose.dovetail.yml up -d --build --wait && \
	echo "Waiting for Dovetail to accept connections..."; \
	for i in $$(seq 1 15); do \
		if curl -sf http://localhost:3379/health >/dev/null 2>&1; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/15)"; fi; \
		sleep 2; \
	done && \
	echo "Starting k3s..."; \
	docker compose -f docker-compose.k3s.yml up -d && \
	echo "Waiting for kubeconfig..."; \
	for i in $$(seq 1 60); do \
		if [ -f ./kubeconfig/config ]; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/60)"; fi; \
		sleep 2; \
	done && \
	test -f ./kubeconfig/config || { echo "ERROR: kubeconfig not found after 120s"; docker logs dovetail-kubeconfig-setup --tail 20 2>&1; exit 1; } && \
	echo "Waiting for k3s API server (https://localhost:6443/readyz)..."; \
	API_READY=0; \
	for i in $$(seq 1 60); do \
		HTTP_CODE=$$(curl -sk -o /dev/null -w '%{http_code}' https://localhost:6443/readyz 2>/dev/null); \
		if [ "$$HTTP_CODE" != "000" ]; then API_READY=1; break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  attempt $$i/60: connection refused"; fi; \
		sleep 2; \
	done && \
	if [ "$$API_READY" -ne 1 ]; then \
		echo "ERROR: k3s API server not reachable after 120s"; \
		echo "--- k3s-server logs (last 30 lines) ---"; \
		docker logs dovetail-k3s-server --tail 30 2>&1; \
		echo "--- dovetail logs (last 15 lines) ---"; \
		docker logs dovetail-server --tail 15 2>&1; \
		exit 1; \
	fi && \
	echo "  k3s API server responding (HTTP $$HTTP_CODE)" && \
	echo "=== Verifying cluster ===" && \
	TMPDIR=$$(mktemp -d) && \
	grep 'certificate-authority-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/ca.pem && \
	grep 'client-certificate-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/cert.pem && \
	grep 'client-key-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/key.pem && \
	echo "Waiting for k3s API server to be fully ready (authenticated)..."; \
	for i in $$(seq 1 30); do \
		NS_RAW=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
			https://localhost:6443/api/v1/namespaces 2>/dev/null); \
		if echo "$$NS_RAW" | grep -q '"name"'; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  attempt $$i/30: namespaces not yet bootstrapped"; fi; \
		NS_RAW=""; \
		sleep 2; \
	done && \
	if [ -z "$$NS_RAW" ] || ! echo "$$NS_RAW" | grep -q '"name"'; then \
		echo "ERROR: No namespaces found after 60s"; \
		echo "--- k3s-server logs (last 30 lines) ---"; \
		docker logs dovetail-k3s-server --tail 30 2>&1; \
		rm -rf $$TMPDIR; \
		exit 1; \
	fi && \
	echo "Namespaces:" && \
	echo "$$NS_RAW" | grep '"name"' | sed 's/.*"name": *"\([^"]*\)".*/  \1/' && \
	echo "Waiting for nodes to register..."; \
	for i in $$(seq 1 30); do \
		NODES_RAW=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
			https://localhost:6443/api/v1/nodes 2>/dev/null); \
		if echo "$$NODES_RAW" | grep -q '"name"'; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  attempt $$i/30: no nodes yet"; fi; \
		NODES_RAW=""; \
		sleep 2; \
	done && \
	echo "Nodes:" && \
	if [ -n "$$NODES_RAW" ] && echo "$$NODES_RAW" | grep -q '"name"'; then \
		echo "$$NODES_RAW" | grep '"name"' | head -5 | sed 's/.*"name": *"\([^"]*\)".*/  \1/'; \
	else \
		echo "  (none registered yet)"; \
	fi && \
	rm -rf $$TMPDIR && \
	echo "=== E2E k3s PASSED ==="

# Remove build artifacts
clean:
	rm -rf $(BINARY_DIR)
	rm -rf dist
	rm -f coverage.out

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Show help
help:
	@echo "Dovetail Makefile Targets"
	@echo ""
	@echo "Build:"
	@echo "  build          Build both binaries for current platform"
	@echo "  dovetail       Build only dovetail binary"
	@echo "  dovetail-ctl   Build only dovetail-ctl binary"
	@echo ""
	@echo "Cross-Compile:"
	@echo "  cross-compile  Build all binaries for linux/amd64, linux/arm64, darwin/amd64, darwin/arm64"
	@echo "  linux          Build both binaries for linux (amd64 + arm64)"
	@echo "  darwin         Build both binaries for darwin/macOS (amd64 + arm64)"
	@echo ""
	@echo "Packaging:"
	@echo "  packages       Build deb/rpm packages via goreleaser snapshot (requires goreleaser)"
	@echo ""
	@echo "Test:"
	@echo "  test           Run unit tests (short mode)"
	@echo "  test-int       Run integration tests (no etcd)"
	@echo "  test-etcd      Run integration tests with real etcd"
	@echo "  test-multi     Run integration tests with 2 dovetail instances"
	@echo "  test-all       Run all tests (unit + integration)"
	@echo "  cover          Generate coverage report"
	@echo "  fuzz           Run fuzz tests (default 30s, override: FUZZTIME=60s make fuzz)"
	@echo ""
	@echo "E2E:"
	@echo "  e2e-kubeadm    Run K8s e2e test via kubeadm (docker-compose lifecycle)"
	@echo "  e2e-k3s        Run K8s e2e test via k3s (docker-compose lifecycle)"
	@echo ""
	@echo "Utility:"
	@echo "  clean          Remove bin/, dist/ directories and coverage.out"
	@echo "  fmt            Run go fmt"
	@echo "  vet            Run go vet"
	@echo "  help           Show this help message"
