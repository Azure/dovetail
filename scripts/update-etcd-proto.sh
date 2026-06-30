#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# scripts/update-etcd-proto.sh
#
# Syncs proto definitions from an upstream etcd release, strips gogo/gateway
# annotations, regenerates Go code with vtprotobuf, and verifies compilation.
#
# Usage:
#   ./scripts/update-etcd-proto.sh [ETCD_VERSION]
#
# Examples:
#   ./scripts/update-etcd-proto.sh 3.6.13
#   ./scripts/update-etcd-proto.sh 3.7.0
#
# Prerequisites (install once):
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
#   go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@latest
#   apt install protobuf-compiler  # or brew install protobuf

set -euo pipefail

ETCD_VERSION="${1:?Usage: $0 <etcd-version> (e.g. 3.6.13)}"
RAFT_VERSION=""

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PROTO_DIR="$REPO_ROOT/proto/etcd"
MODULE="github.com/Azure/dovetail"

echo "=== Updating etcd proto definitions to v${ETCD_VERSION} ==="

# --- Step 1: Download upstream modules into the Go cache ---

echo "Fetching go.etcd.io/etcd/api/v3@v${ETCD_VERSION}..."
cd "$REPO_ROOT"
go mod download "go.etcd.io/etcd/api/v3@v${ETCD_VERSION}"

echo "Fetching go.etcd.io/etcd/server/v3@v${ETCD_VERSION} (for leasepb)..."
go mod download "go.etcd.io/etcd/server/v3@v${ETCD_VERSION}"

# Auto-detect raft version from etcd server's go.mod
SERVER_MOD_DIR=$(go mod download -json "go.etcd.io/etcd/server/v3@v${ETCD_VERSION}" | python3 -c "import json,sys; print(json.load(sys.stdin)['Dir'])")
RAFT_VERSION=$(grep 'go.etcd.io/raft/v3' "$SERVER_MOD_DIR/go.mod" | awk '{print $2}')

if [ -z "$RAFT_VERSION" ]; then
  echo "ERROR: Could not detect raft version from server go.mod"
  exit 1
fi

echo "Detected raft version: ${RAFT_VERSION}"
go mod download "go.etcd.io/raft/v3@${RAFT_VERSION}"

# Locate module cache paths
GOPATH="$(go env GOPATH)"
API_MOD="$GOPATH/pkg/mod/go.etcd.io/etcd/api/v3@v${ETCD_VERSION}"
SERVER_MOD="$GOPATH/pkg/mod/go.etcd.io/etcd/server/v3@v${ETCD_VERSION}"
RAFT_MOD="$GOPATH/pkg/mod/go.etcd.io/raft/v3@${RAFT_VERSION}"

for d in "$API_MOD" "$SERVER_MOD" "$RAFT_MOD"; do
  if [ ! -d "$d" ]; then
    echo "ERROR: Module not found at $d"
    exit 1
  fi
done

# --- Step 2: Strip and copy proto files ---

echo "Stripping upstream protos..."

strip_proto() {
  local src="$1"
  local dst="$2"
  local go_pkg="$3"

  mkdir -p "$(dirname "$dst")"

  # First pass: sed-based stripping of single-line patterns
  sed \
    -e '/^import "gogoproto\/gogo.proto";/d' \
    -e '/^import "etcd\/api\/versionpb\/version.proto";/d' \
    -e '/^\/\/ for grpc-gateway$/d' \
    -e '/^import "google\/api\/annotations.proto";/d' \
    -e '/^import "protoc-gen-openapiv2\/options\/annotations.proto";/d' \
    -e 's|import "etcd/api/mvccpb/kv.proto";|import "mvccpb/kv.proto";|' \
    -e 's|import "etcd/api/authpb/auth.proto";|import "authpb/auth.proto";|' \
    -e '/^option (gogoproto\./d' \
    -e '/option (grpc\.gateway\.protoc_gen_openapiv2\.options\.openapiv2_swagger)/,/^};/d' \
    -e '/option (versionpb\.etcd_version_msg)/d' \
    -e '/option (versionpb\.etcd_version_enum)/d' \
    -e 's/ *\[(versionpb\.etcd_version_field) *= *"[^"]*"\]//g' \
    -e 's/ *\[(versionpb\.etcd_version_enum_value) *= *"[^"]*"\]//g' \
    -e 's/ *\[(grpc\.gateway\.protoc_gen_openapiv2\.options\.openapiv2_field) *= *{[^}]*}\]//g' \
    "$src" > "$dst.tmp"

  # Second pass: Python for multi-line http option blocks + cleanup
  python3 -c "
import re, sys
text = open(sys.argv[1]).read()
def remove_http(text):
    lines = text.split('\n')
    result, i = [], 0
    while i < len(lines):
        if 'option (google.api.http)' in lines[i]:
            bc = lines[i].count('{') - lines[i].count('}')
            i += 1
            while i < len(lines) and bc > 0:
                bc += lines[i].count('{') - lines[i].count('}')
                i += 1
            if i < len(lines) and '};' in lines[i]:
                i += 1
            continue
        result.append(lines[i])
        i += 1
    return '\n'.join(result)
text = remove_http(text)
text = re.sub(r'\n{3,}', '\n\n', text)
open(sys.argv[1], 'w').write(text)
" "$dst.tmp"

  # Set go_package
  if grep -q '^option go_package' "$dst.tmp"; then
    sed -i "s|^option go_package = .*|option go_package = \"${go_pkg}\";|" "$dst.tmp"
  else
    sed -i "/^package /a\\\\noption go_package = \"${go_pkg}\";" "$dst.tmp"
  fi

  mv "$dst.tmp" "$dst"
  echo "  $(basename "$dst") stripped"
}

# Strip the upstream protos
strip_proto "$API_MOD/etcdserverpb/rpc.proto" "$PROTO_DIR/etcdserverpb/rpc.proto" "$MODULE/proto/etcd/etcdserverpb"
strip_proto "$API_MOD/mvccpb/kv.proto" "$PROTO_DIR/mvccpb/kv.proto" "$MODULE/proto/etcd/mvccpb"
strip_proto "$API_MOD/authpb/auth.proto" "$PROTO_DIR/authpb/auth.proto" "$MODULE/proto/etcd/authpb"

# leasepb and raftpb are manually maintained (minimal subsets).
# Check if upstream added new fields.
echo "  Checking leasepb for upstream changes..."
UPSTREAM_LEASE=$(sed -n '/^message Lease/,/^}/p' "$SERVER_MOD/lease/leasepb/lease.proto" | grep -cE '^\s+(int64|string|bool|bytes|repeated|uint64)' || echo 0)
LOCAL_LEASE=$(grep -cE '^\s+(int64|string|bool|bytes|repeated|uint64)' "$PROTO_DIR/leasepb/lease.proto" || echo 0)
if [ "$UPSTREAM_LEASE" -gt "$LOCAL_LEASE" ]; then
  echo "  ⚠ WARNING: Upstream Lease message has $UPSTREAM_LEASE fields vs local $LOCAL_LEASE."
  echo "    Inspect: diff <(sed -n '/^message Lease/,/^}/p' $SERVER_MOD/lease/leasepb/lease.proto) $PROTO_DIR/leasepb/lease.proto"
else
  echo "  leasepb: OK (${LOCAL_LEASE} fields, upstream ${UPSTREAM_LEASE})"
fi

echo "  Checking raftpb.ConfState for upstream changes..."
UPSTREAM_CONF=$(sed -n '/^message ConfState/,/^}/p' "$RAFT_MOD/raftpb/raft.proto" | grep -cE '^\s+(repeated|bool|uint64|int64)' || echo 0)
LOCAL_CONF=$(grep -cE '^\s+(repeated|bool|uint64|int64)' "$PROTO_DIR/raftpb/confstate.proto" || echo 0)
if [ "$UPSTREAM_CONF" -gt "$LOCAL_CONF" ]; then
  echo "  ⚠ WARNING: Upstream ConfState has $UPSTREAM_CONF fields vs local $LOCAL_CONF."
  echo "    Inspect: diff <(sed -n '/^message ConfState/,/^}/p' $RAFT_MOD/raftpb/raft.proto) $PROTO_DIR/raftpb/confstate.proto"
else
  echo "  raftpb.ConfState: OK (${LOCAL_CONF} fields, upstream ${UPSTREAM_CONF})"
fi

# --- Step 3: Regenerate Go code ---

echo "Regenerating Go code with vtprotobuf..."

export PATH="$(go env GOPATH)/bin:$PATH"

for tool in protoc protoc-gen-go protoc-gen-go-grpc protoc-gen-go-vtproto; do
  if ! command -v "$tool" &>/dev/null; then
    echo "ERROR: $tool not found in PATH. Install with:"
    echo "  go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"
    echo "  go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest"
    echo "  go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@latest"
    exit 1
  fi
done

# Remove old generated files
find "$PROTO_DIR" -name '*.pb.go' -delete

# Generate etcd protos
protoc \
  --proto_path="$PROTO_DIR" \
  --go_out="$PROTO_DIR" --go_opt=paths=source_relative \
  --go-grpc_out="$PROTO_DIR" --go-grpc_opt=paths=source_relative \
  --go-vtproto_out="$PROTO_DIR" --go-vtproto_opt=paths=source_relative \
  --go-vtproto_opt=features=marshal+unmarshal+size+clone+pool \
  --go-vtproto_opt=pool=${MODULE}/proto/etcd/mvccpb.Event \
  --go-vtproto_opt=pool=${MODULE}/proto/etcd/mvccpb.KeyValue \
  "$PROTO_DIR/mvccpb/kv.proto" \
  "$PROTO_DIR/authpb/auth.proto" \
  "$PROTO_DIR/leasepb/lease.proto" \
  "$PROTO_DIR/raftpb/confstate.proto" \
  "$PROTO_DIR/etcdserverpb/rpc.proto"

# Generate dovetail-internal protos (revision, restore)
protoc \
  --proto_path="$REPO_ROOT/proto" \
  --proto_path="$PROTO_DIR" \
  --go_out="$REPO_ROOT/proto" --go_opt=paths=source_relative \
  --go-grpc_out="$REPO_ROOT/proto" --go-grpc_opt=paths=source_relative \
  --go-vtproto_out="$REPO_ROOT/proto" --go-vtproto_opt=paths=source_relative \
  --go-vtproto_opt=features=marshal+unmarshal+size+clone+pool \
  "$REPO_ROOT/proto/revision.proto" "$REPO_ROOT/proto/restore.proto"

echo "  Generated $(find "$PROTO_DIR" -name '*.pb.go' | wc -l) files in proto/etcd/"

# --- Step 4: Update go.mod for test/tool deps ---

echo "Updating go.mod..."
go get "go.etcd.io/etcd/api/v3@v${ETCD_VERSION}" 2>/dev/null || true
go get "go.etcd.io/etcd/client/v3@v${ETCD_VERSION}" 2>/dev/null || true
go get "go.etcd.io/etcd/server/v3@v${ETCD_VERSION}" 2>/dev/null || true
go mod tidy

# --- Step 5: Verify ---

echo "Verifying..."
go build ./...
go vet ./...

# Confirm dovetail binary is etcd-free
ETCD_DEPS=$(go list -deps ./cmd/dovetail/ | grep 'go.etcd.io/etcd' || true)
if [ -n "$ETCD_DEPS" ]; then
  echo ""
  echo "⚠ WARNING: dovetail binary still links etcd modules:"
  echo "$ETCD_DEPS"
  echo "This may indicate a new import was introduced. Investigate."
fi

echo ""
echo "=== SUCCESS: Proto updated to etcd v${ETCD_VERSION} (raft ${RAFT_VERSION}) ==="
echo ""
echo "Verification checklist:"
echo "  make test                         # unit tests"
echo "  sg docker 'make test-int'         # integration tests"
echo "  sg docker 'make test-multi'       # multi-instance tests"
echo "  sg docker 'make e2e-k3s'          # k3s e2e"
echo ""
echo "If upstream added new RPCs/fields:"
echo "  - New RPCs: implement in server/ or rely on UnimplementedXxxServer embedding"
echo "  - New fields: wire-compatible (additive), no action required unless used"
echo "  - Update server/maintenance.go version string if desired"
