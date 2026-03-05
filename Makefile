# Dovetail Makefile
# Build, test, and cross-compile dovetail and dovetail-ctl binaries

BINARY_DIR := bin
DOVETAIL_SRC := ./cmd/dovetail
DOVETAIL_CTL_SRC := ./cmd/dovetail-ctl
DOVETAIL_BIN := $(BINARY_DIR)/dovetail
DOVETAIL_CTL_BIN := $(BINARY_DIR)/dovetail-ctl

# Build flags
CGO_ENABLED := 0
GO_BUILD := CGO_ENABLED=$(CGO_ENABLED) go build

# Platforms for cross-compilation
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64

.PHONY: all build dovetail dovetail-ctl clean test test-int test-etcd test-multi test-all cover fuzz fmt vet help cross-compile linux darwin packages

# Default target
all: build

# Build both binaries for current platform
build: dovetail dovetail-ctl

# Build dovetail binary
dovetail:
	@mkdir -p $(BINARY_DIR)
	$(GO_BUILD) -o $(DOVETAIL_BIN) $(DOVETAIL_SRC)

# Build dovetail-ctl binary
dovetail-ctl:
	@mkdir -p $(BINARY_DIR)
	$(GO_BUILD) -o $(DOVETAIL_CTL_BIN) $(DOVETAIL_CTL_SRC)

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
	@echo "Utility:"
	@echo "  clean          Remove bin/, dist/ directories and coverage.out"
	@echo "  fmt            Run go fmt"
	@echo "  vet            Run go vet"
	@echo "  help           Show this help message"
