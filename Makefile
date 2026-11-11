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

# dovetail-ctl and test binaries link both locally-generated proto types
# (proto/etcd/*) and upstream etcd client protos. Both register the same
# message names which is safe (identical wire format) but triggers a panic
# by default. Export warn globally so all targets inherit it.
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT := warn

# Platforms for cross-compilation
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: all build dovetail dovetail-ctl etcdbench clean test test-race test-int test-int-hash test-etcd test-multi test-js lint-js test-all cover fuzz fmt vet help cross-compile linux darwin packages e2e-kubeadm e2e-k3s e2e-kubeadm-yugabyte e2e-kubeadm-cockroach e2e-kubeadm-citus e2e-k3s-yugabyte e2e-k3s-cockroach e2e-k3s-citus e2e-kubeadm-watch-rotation docs-site proto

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

# Run unit tests with race detector (requires CGO_ENABLED=1)
test-race:
	CGO_ENABLED=1 go test ./... -short -race -count=1

# Run integration tests (no etcd)
.PHONY: test-etcd-client-compat
test-etcd-client-compat:
	@bash scripts/test-etcd-client-compat.sh

test-int:
	ETCD=0 go test ./test -v -count=1

# test-int runs on PostgreSQL 16, where a new database gets the
# range-partitioned kv_events layout; test-int-hash keeps the hash layout
# there. Add DOVETAIL_INSTANCES=2 for multi-instance mode.
test-int-hash:
	ETCD=0 DOVETAIL_KV_EVENTS_LAYOUT=hash go test ./test -v -count=1

# Run integration tests with real etcd
test-etcd:
	ETCD=1 go test ./test -v -count=1

# Run integration tests with 2 dovetail instances (multi-instance mode)
test-multi:
	DOVETAIL_INSTANCES=2 go test ./test -v -count=1

# Run admin-UI JavaScript characterization tests in an ephemeral Node container.
# The admin dashboard is an optional component; this needs only Docker (already
# required for e2e) — no host Node/npm. Skips cleanly if Docker is absent.
# Override the image with ADMIN_NODE_IMG=...
test-js:
	@./scripts/test-admin-js.sh

# Lint the admin-UI JavaScript (ESLint, no-var/prefer-const/no-loop-func) in an
# ephemeral Node container. Same Docker-only requirement as test-js.
lint-js:
	@./scripts/lint-admin-js.sh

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

# Backend selection for e2e targets.
#
# DOVETAIL_COMPOSE points to the compose file that brings up Dovetail + its
# database. The default is the canonical PostgreSQL stack. Alternative
# backend stacks (Yugabyte, CockroachDB, Citus) are wired via the
# e2e-kubeadm-<backend> / e2e-k3s-<backend> wrapper targets below.
DOVETAIL_COMPOSE ?= docker-compose.dovetail.yml

# Container names that may be left behind by any of the Dovetail compose
# stacks. Listed together so cleanup is the same regardless of which backend
# the previous run used.
DOVETAIL_E2E_CONTAINERS := \
	dovetail-server dovetail-postgres \
	dovetail-yb-server dovetail-yb dovetail-yb-init \
	dovetail-crdb-server dovetail-crdb dovetail-crdb-init \
	dovetail-citus-server dovetail-citus-coordinator dovetail-citus-worker-1 dovetail-citus-init

# Generate ./certs (CA + server + client) used by the e2e Dovetail compose
# stacks and the kube-apiserver / k3s-server etcd clients. Idempotent: if
# ./certs/ca.crt already exists the target is a no-op. Builds bin/dovetail-ctl
# first if missing.
.PHONY: _e2e-certs
_e2e-certs:
	@if [ ! -f ./certs/ca.crt ]; then \
		echo "=== Generating ./certs (CA + server + client) ==="; \
		if [ ! -x $(DOVETAIL_CTL_BIN) ]; then $(MAKE) dovetail-ctl; fi; \
		mkdir -p ./certs && \
		$(DOVETAIL_CTL_BIN) tls create-ca --output-dir=./certs >/dev/null && \
		$(DOVETAIL_CTL_BIN) tls create-server-cert --output-dir=./certs \
			--ca-file=./certs/ca.crt --ca-key-file=./certs/ca.key \
			--hostnames=localhost,dovetail,dovetail-server,dovetail-1,dovetail-2 \
			--ips=127.0.0.1,::1 >/dev/null && \
		$(DOVETAIL_CTL_BIN) tls create-client-cert --output-dir=./certs \
			--ca-file=./certs/ca.crt --ca-key-file=./certs/ca.key \
			--client-name=client >/dev/null && \
		echo "  wrote ./certs/{ca,server,client}.{crt,key}"; \
	fi

# Opt-in storage compatibility probe. Run only on an idle Docker host: these
# stacks use fixed container names and ports. Version inputs are Compose env vars.
.PHONY: e2e-kubernetes-compat
e2e-kubernetes-compat: _e2e-certs
	@env -u GOLANG_PROTOBUF_REGISTRATION_CONFLICT bash -eu -o pipefail -c '\
		trap '\''status=$$?; trap - EXIT; if [ $$status -ne 0 ]; then timeout 30 docker compose -f docker-compose.k8s.yml logs --tail=100 || true; timeout 30 docker compose -f $(DOVETAIL_COMPOSE) logs --tail=100 || true; fi; timeout --kill-after=10s 90 docker compose -f docker-compose.k8s.yml down -v || { echo "Kubernetes teardown failed" >&2; test $$status -ne 0 || status=1; }; timeout --kill-after=10s 90 docker compose -f $(DOVETAIL_COMPOSE) down -v || { echo "Dovetail teardown failed" >&2; test $$status -ne 0 || status=1; }; exit $$status'\'' EXIT; \
		docker compose -f docker-compose.k8s.yml config --quiet; \
		timeout --kill-after=10s 90 docker compose -f docker-compose.k8s.yml down -v; \
		timeout --kill-after=10s 90 docker compose -f $(DOVETAIL_COMPOSE) down -v; \
		mkdir -p kubeconfig; rm -f kubeconfig/config; \
		timeout --kill-after=10s 300 docker compose -f $(DOVETAIL_COMPOSE) up -d --build --wait --wait-timeout 180; \
		timeout --kill-after=10s 300 docker compose -f docker-compose.k8s.yml up -d; \
		for i in $$(seq 1 90); do test ! -s kubeconfig/config || break; sleep 2; done; \
		test -s kubeconfig/config; \
		KUBECONFIG=./kubeconfig/config timeout --kill-after=90s 600 bash scripts/verify-kubernetes-etcd-behavior.sh'

# E2E: Kubernetes via kubeadm
# Builds Dovetail, starts it with PostgreSQL, boots a kubeadm control plane,
# verifies the cluster is operational, then tears everything down.
e2e-kubeadm: _e2e-certs
	@echo "=== E2E: kubeadm (backend compose: $(DOVETAIL_COMPOSE)) ==="
	@echo "Cleaning up previous runs..."
	@docker rm -f dovetail-k8s-init dovetail-kube-apiserver dovetail-kube-controller-manager dovetail-kube-scheduler $(DOVETAIL_E2E_CONTAINERS) 2>/dev/null || true
	@docker compose -f docker-compose.k8s.yml down -v 2>/dev/null || true
	@docker compose -f $(DOVETAIL_COMPOSE) down -v 2>/dev/null || true
	@rm -f kubeconfig/config
	@mkdir -p kubeconfig
	@trap 'echo "=== Teardown ==="; \
		docker compose -f docker-compose.k8s.yml down -v; \
		docker compose -f $(DOVETAIL_COMPOSE) down -v' EXIT; \
	echo "Starting Dovetail backend stack ($(DOVETAIL_COMPOSE))..."; \
	docker compose -f $(DOVETAIL_COMPOSE) up -d --build --wait && \
	echo "Waiting for Dovetail to accept connections..."; \
	DOVETAIL_READY=0; \
	for i in $$(seq 1 15); do \
		if curl -sf --max-time 5 --http1.1 --cacert ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key https://localhost:3379/health >/dev/null 2>&1; then DOVETAIL_READY=1; break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/15)"; fi; \
		sleep 2; \
	done && \
	if [ "$$DOVETAIL_READY" -ne 1 ]; then \
		echo "ERROR: Dovetail did not become healthy"; \
		docker compose -f $(DOVETAIL_COMPOSE) logs --tail=100; \
		exit 1; \
	fi && \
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
		HTTP_CODE=$$(curl -sk --max-time 5 -o /dev/null -w '%{http_code}' https://localhost:6444/readyz 2>/dev/null); \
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
e2e-k3s: _e2e-certs
	@echo "=== E2E: k3s (backend compose: $(DOVETAIL_COMPOSE)) ==="
	@set -eu; \
	if [ -L "./kubeconfig" ] || { [ -e "./kubeconfig" ] && [ ! -d "./kubeconfig" ]; }; then \
		echo "ERROR: ./kubeconfig must be a normal directory, not a symlink"; exit 1; \
	fi; \
	for path in "./kubeconfig/config" "./kubeconfig/kubeconfig.yaml" "./kubeconfig/config-alt"; do \
		if [ -L "$$path" ] || { [ -e "$$path" ] && [ ! -f "$$path" ]; }; then \
			echo "ERROR: $$path must be a regular file, not a symlink"; exit 1; \
		fi; \
	done; \
	mkdir -p "./kubeconfig"
	@echo "Cleaning up previous runs..."
	@docker compose -f docker-compose.k3s.yml down -v
	@docker compose -f $(DOVETAIL_COMPOSE) down -v
	@rm -f "./kubeconfig/config" "./kubeconfig/kubeconfig.yaml"
	@trap 'echo "=== Teardown ==="; \
		docker compose -f docker-compose.k3s.yml down -v; \
		docker compose -f $(DOVETAIL_COMPOSE) down -v' EXIT; \
	echo "Starting Dovetail backend stack ($(DOVETAIL_COMPOSE))..."; \
	docker compose -f $(DOVETAIL_COMPOSE) up -d --build --wait && \
	echo "Waiting for Dovetail to accept connections..."; \
	DOVETAIL_READY=0; \
	for i in $$(seq 1 15); do \
		if curl -sf --max-time 5 --http1.1 --cacert ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key https://localhost:3379/health >/dev/null 2>&1; then DOVETAIL_READY=1; break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/15)"; fi; \
		sleep 2; \
	done && \
	if [ "$$DOVETAIL_READY" -ne 1 ]; then \
		echo "ERROR: Dovetail did not become healthy"; \
		docker compose -f $(DOVETAIL_COMPOSE) logs --tail=100; \
		exit 1; \
	fi && \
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
		HTTP_CODE=$$(curl -sk --max-time 5 -o /dev/null -w '%{http_code}' https://localhost:6443/readyz 2>/dev/null); \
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

# E2E wrappers for alternative Postgres-wire-compatible backends.
#
# These re-invoke the canonical e2e-kubeadm / e2e-k3s recipes with a different
# DOVETAIL_COMPOSE file. All are single-instance Dovetail and amd64-only.
# See the corresponding docker-compose.dovetail-<backend>.yml header comments
# for backend-specific caveats (notably: CockroachDB does not support
# LISTEN/NOTIFY — Dovetail logs warnings but functions correctly in
# single-instance mode).
e2e-kubeadm-yugabyte:
	@$(MAKE) e2e-kubeadm DOVETAIL_COMPOSE=docker-compose.dovetail-yugabyte.yml

e2e-kubeadm-cockroach:
	@$(MAKE) e2e-kubeadm DOVETAIL_COMPOSE=docker-compose.dovetail-cockroach.yml

e2e-kubeadm-citus:
	@$(MAKE) e2e-kubeadm DOVETAIL_COMPOSE=docker-compose.dovetail-citus.yml

e2e-k3s-yugabyte:
	@$(MAKE) e2e-k3s DOVETAIL_COMPOSE=docker-compose.dovetail-yugabyte.yml

e2e-k3s-cockroach:
	@$(MAKE) e2e-k3s DOVETAIL_COMPOSE=docker-compose.dovetail-cockroach.yml

e2e-k3s-citus:
	@$(MAKE) e2e-k3s DOVETAIL_COMPOSE=docker-compose.dovetail-citus.yml

# Diagnostic: gRPC connection-age NotReady reproduction (manual / opt-in).
# Boots a REAL kubeadm control plane + 3 worker kubelets backed by Dovetail with
# a SHORTENED gRPC max-connection-age, then soaks the cluster across multiple
# connection-rotation windows and reports REPRODUCED / NOT_REPRODUCED /
# INCONCLUSIVE. This is heavy and privileged; it is NOT part of the normal e2e
# suite. Tune via env vars (MODE, AGE, GRACE, SOAK_DURATION, etc.) — see
# scripts/test-kubeadm-watch-rotation.sh. Use MODE=both for an A/B control run.
e2e-kubeadm-watch-rotation: _e2e-certs
	@echo "=== Diagnostic: kubeadm gRPC connection-age NotReady reproduction ==="
	@MODE=$(or $(MODE),short) bash scripts/test-kubeadm-watch-rotation.sh

# E2E: Snapshot migration from etcd to Dovetail
# Boots k8s on real etcd, creates test resources, takes snapshot,
# restores into Dovetail+PostgreSQL, reboots k8s on Dovetail,
# verifies resources survived the migration and new writes work.
e2e-snapshot-migrate: build _e2e-certs
	@echo "=== E2E: Snapshot Migration (etcd → Dovetail) ==="
	@echo "Cleaning up previous runs..."
	@docker rm -f etcd-server etcd-k8s-init etcd-kube-apiserver etcd-kube-controller-manager etcd-kube-scheduler dovetail-server dovetail-postgres 2>/dev/null || true
	@docker compose -f docker-compose.k8s-etcd.yml down -v 2>/dev/null || true
	@docker compose -f docker-compose.k8s.yml down -v 2>/dev/null || true
	@docker compose -f docker-compose.etcd.yml down -v 2>/dev/null || true
	@docker compose -f docker-compose.dovetail.yml down -v 2>/dev/null || true
	@rm -f kubeconfig/config
	@mkdir -p kubeconfig
	@trap 'echo "=== Teardown ==="; \
		docker compose -f docker-compose.k8s.yml down -v 2>/dev/null; \
		docker compose -f docker-compose.k8s-etcd.yml down -v 2>/dev/null; \
		docker compose -f docker-compose.dovetail.yml down -v 2>/dev/null; \
		docker compose -f docker-compose.etcd.yml down -v 2>/dev/null; \
		rm -f /tmp/etcd-snapshot.db' EXIT; \
	echo "=== Phase 1: Start etcd ===" && \
	docker compose -f docker-compose.etcd.yml up -d --wait && \
	echo "=== Phase 2: Start Kubernetes on etcd ===" && \
	docker compose -f docker-compose.k8s-etcd.yml up -d && \
	echo "Waiting for kubeconfig..."; \
	for i in $$(seq 1 60); do \
		if [ -f ./kubeconfig/config ]; then break; fi; \
		if [ $$((i % 5)) -eq 0 ]; then echo "  still waiting... ($$i/60)"; fi; \
		sleep 2; \
	done && \
	test -f ./kubeconfig/config || { echo "ERROR: kubeconfig not found"; exit 1; } && \
	echo "Waiting for API server..."; \
	for i in $$(seq 1 60); do \
		HTTP_CODE=$$(curl -sk --max-time 5 -o /dev/null -w '%{http_code}' https://localhost:6444/readyz 2>/dev/null); \
		if [ "$$HTTP_CODE" != "000" ]; then break; fi; \
		sleep 2; \
	done && \
	TMPDIR=$$(mktemp -d) && \
	grep 'certificate-authority-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/ca.pem && \
	grep 'client-certificate-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/cert.pem && \
	grep 'client-key-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/key.pem && \
	echo "Waiting for namespaces..."; \
	for i in $$(seq 1 30); do \
		NS_RAW=$$(curl -s --max-time 5 --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
			https://localhost:6444/api/v1/namespaces 2>/dev/null); \
		if echo "$$NS_RAW" | grep -q '"name"'; then break; fi; \
		NS_RAW=""; \
		sleep 2; \
	done && \
	test -n "$$NS_RAW" || { echo "ERROR: No namespaces found"; rm -rf $$TMPDIR; exit 1; } && \
	echo "=== Phase 3: Create test resources ===" && \
	echo "Creating test namespace..."; \
	curl -sk --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		-X POST -H 'Content-Type: application/json' \
		-d '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"snapshot-test"}}' \
		https://localhost:6444/api/v1/namespaces > /dev/null && \
	echo "Creating test ConfigMap..."; \
	curl -sk --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		-X POST -H 'Content-Type: application/json' \
		-d '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"migration-test","namespace":"snapshot-test"},"data":{"key1":"value1","key2":"value2"}}' \
		https://localhost:6444/api/v1/namespaces/snapshot-test/configmaps > /dev/null && \
	echo "Creating test Secret..."; \
	curl -sk --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		-X POST -H 'Content-Type: application/json' \
		-d '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"migration-secret","namespace":"snapshot-test"},"data":{"password":"cGFzc3dvcmQ="}}' \
		https://localhost:6444/api/v1/namespaces/snapshot-test/secrets > /dev/null && \
	echo "=== Phase 4: Take etcd snapshot ===" && \
	docker exec etcd-server etcdctl snapshot save /etcd-data/snapshot.db --endpoints=http://localhost:2379 && \
	docker cp etcd-server:/etcd-data/snapshot.db /tmp/etcd-snapshot.db && \
	echo "Snapshot saved to /tmp/etcd-snapshot.db" && \
	echo "=== Phase 5: Tear down k8s + etcd ===" && \
	docker compose -f docker-compose.k8s-etcd.yml down -v && \
	docker compose -f docker-compose.etcd.yml down -v && \
	rm -f kubeconfig/config && \
	echo "=== Phase 6: Start Dovetail + PostgreSQL ===" && \
	docker compose -f docker-compose.dovetail.yml up -d --build --wait && \
	echo "Waiting for Dovetail..."; \
	for i in $$(seq 1 15); do \
		if curl -sf --max-time 5 --http1.1 --cacert ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key https://localhost:3379/health >/dev/null 2>&1; then break; fi; \
		sleep 2; \
	done && \
	echo "=== Phase 7: Restore snapshot into Dovetail ===" && \
	./bin/dovetail-ctl snapshot restore /tmp/etcd-snapshot.db \
		--dsn "postgres://postgres:postgres@127.0.0.1:5432/dovetail?sslmode=disable" \
		--force && \
	echo "Restarting Dovetail to pick up restored data..." && \
	docker compose -f docker-compose.dovetail.yml restart dovetail && \
	sleep 5 && \
	for i in $$(seq 1 15); do \
		if curl -sf --max-time 5 --http1.1 --cacert ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key https://localhost:3379/health >/dev/null 2>&1; then break; fi; \
		sleep 2; \
	done && \
	echo "=== Phase 8: Start Kubernetes on Dovetail ===" && \
	docker compose -f docker-compose.k8s.yml up -d && \
	echo "Waiting for kubeconfig..."; \
	for i in $$(seq 1 60); do \
		if [ -f ./kubeconfig/config ]; then break; fi; \
		sleep 2; \
	done && \
	test -f ./kubeconfig/config || { echo "ERROR: kubeconfig not found"; rm -rf $$TMPDIR; exit 1; } && \
	echo "Waiting for API server..."; \
	for i in $$(seq 1 60); do \
		HTTP_CODE=$$(curl -sk --max-time 5 -o /dev/null -w '%{http_code}' https://localhost:6444/readyz 2>/dev/null); \
		if [ "$$HTTP_CODE" != "000" ]; then break; fi; \
		sleep 2; \
	done && \
	grep 'certificate-authority-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/ca.pem && \
	grep 'client-certificate-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/cert.pem && \
	grep 'client-key-data' kubeconfig/config | awk '{print $$2}' | base64 -d > $$TMPDIR/key.pem && \
	echo "Waiting for namespaces..."; \
	for i in $$(seq 1 30); do \
		NS_RAW=$$(curl -s --max-time 5 --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
			https://localhost:6444/api/v1/namespaces 2>/dev/null); \
		if echo "$$NS_RAW" | grep -q '"name"'; then break; fi; \
		NS_RAW=""; \
		sleep 2; \
	done && \
	test -n "$$NS_RAW" || { echo "ERROR: No namespaces after migration"; rm -rf $$TMPDIR; exit 1; } && \
	echo "=== Phase 9: Verify migrated resources ===" && \
	echo "Checking snapshot-test namespace..."; \
	NS_CHECK=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		https://localhost:6444/api/v1/namespaces/snapshot-test 2>/dev/null); \
	echo "$$NS_CHECK" | grep -q '"snapshot-test"' || { echo "FAIL: snapshot-test namespace not found"; rm -rf $$TMPDIR; exit 1; } && \
	echo "  ✓ snapshot-test namespace exists" && \
	echo "Checking migration-test ConfigMap..."; \
	CM_CHECK=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		https://localhost:6444/api/v1/namespaces/snapshot-test/configmaps/migration-test 2>/dev/null); \
	echo "$$CM_CHECK" | grep -q '"value1"' || { echo "FAIL: migration-test ConfigMap not found or data missing"; echo "$$CM_CHECK"; rm -rf $$TMPDIR; exit 1; } && \
	echo "  ✓ migration-test ConfigMap with correct data" && \
	echo "Checking migration-secret Secret..."; \
	SEC_CHECK=$$(curl -s --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		https://localhost:6444/api/v1/namespaces/snapshot-test/secrets/migration-secret 2>/dev/null); \
	echo "$$SEC_CHECK" | grep -q '"migration-secret"' || { echo "FAIL: migration-secret not found"; rm -rf $$TMPDIR; exit 1; } && \
	echo "  ✓ migration-secret Secret exists" && \
	echo "=== Phase 10: Verify new writes work ===" && \
	echo "Creating post-migration ConfigMap..."; \
	POST_RESP=$$(curl -sk --cacert $$TMPDIR/ca.pem --cert $$TMPDIR/cert.pem --key $$TMPDIR/key.pem \
		-X POST -H 'Content-Type: application/json' \
		-d '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"post-migration","namespace":"snapshot-test"},"data":{"created":"after-restore"}}' \
		https://localhost:6444/api/v1/namespaces/snapshot-test/configmaps 2>/dev/null); \
	echo "$$POST_RESP" | grep -q '"post-migration"' || { echo "FAIL: Could not create post-migration ConfigMap"; echo "$$POST_RESP"; rm -rf $$TMPDIR; exit 1; } && \
	echo "  ✓ Post-migration write succeeded" && \
	rm -rf $$TMPDIR && \
	echo "=== E2E Snapshot Migration PASSED ==="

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

# Run docs site locally
docs-site:
	cd docs-site && npm start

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
	@echo "  test-int-hash  Run integration tests on the hash kv_events layout"
	@echo "  test-etcd      Run integration tests with real etcd"
	@echo "  test-multi     Run integration tests with 2 dovetail instances"
	@echo "  test-all       Run all tests (unit + integration)"
	@echo "  cover          Generate coverage report"
	@echo "  fuzz           Run fuzz tests (default 30s, override: FUZZTIME=60s make fuzz)"
	@echo ""
	@echo "E2E:"
	@echo "  e2e-kubeadm           Run K8s e2e test via kubeadm (docker-compose lifecycle)"
	@echo "  e2e-k3s               Run K8s e2e test via k3s (docker-compose lifecycle)"
	@echo "  e2e-kubeadm-watch-rotation  Reproduce gRPC connection-age NotReady (manual; MODE=short|control|both)"
	@echo "  e2e-snapshot-migrate  Migrate K8s from etcd to Dovetail via snapshot"
	@echo ""
	@echo "Utility:"
	@echo "  clean          Remove bin/, dist/ directories and coverage.out"
	@echo "  fmt            Run go fmt"
	@echo "  vet            Run go vet"
	@echo "  help           Show this help message"
	@echo "  docs-site      Run docs site locally (dev server with hot reload)"

# Generate protobuf Go code (requires protoc, protoc-gen-go, protoc-gen-go-grpc, protoc-gen-go-vtproto)
proto:
	protoc \
		--proto_path=proto/etcd \
		--go_out=proto/etcd --go_opt=paths=source_relative \
		--go-grpc_out=proto/etcd --go-grpc_opt=paths=source_relative \
		--go-vtproto_out=proto/etcd --go-vtproto_opt=paths=source_relative \
		--go-vtproto_opt=features=marshal+unmarshal+size+clone+pool \
		--go-vtproto_opt=pool=github.com/Azure/dovetail/proto/etcd/mvccpb.Event \
		--go-vtproto_opt=pool=github.com/Azure/dovetail/proto/etcd/mvccpb.KeyValue \
		proto/etcd/mvccpb/kv.proto \
		proto/etcd/authpb/auth.proto \
		proto/etcd/leasepb/lease.proto \
		proto/etcd/raftpb/confstate.proto \
		proto/etcd/etcdserverpb/rpc.proto
	protoc \
		--proto_path=proto \
		--proto_path=proto/etcd \
		--go_out=proto --go_opt=paths=source_relative \
		--go-grpc_out=proto --go-grpc_opt=paths=source_relative \
		--go-vtproto_out=proto --go-vtproto_opt=paths=source_relative \
		--go-vtproto_opt=features=marshal+unmarshal+size+clone+pool \
		--go-vtproto_opt=pool=github.com/Azure/dovetail/proto/etcd/mvccpb.Event \
		--go-vtproto_opt=pool=github.com/Azure/dovetail/proto/etcd/mvccpb.KeyValue \
		proto/revision.proto proto/restore.proto
