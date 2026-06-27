#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Run the admin-UI JavaScript characterization tests in an ephemeral Node
# container. The admin dashboard is an optional Dovetail component; these tests
# require no host Node/npm and no installed dependencies — only Docker, which
# the repo already requires for its integration/e2e flow.
#
# Used by `make test-js` and the CI `test-js` job so local and CI runs are
# identical. If Docker is unavailable the script skips (exit 0) rather than
# failing the build, keeping the optional component non-blocking.
#
# Override the image via ADMIN_NODE_IMG (pinned by digest for reproducibility).

set -euo pipefail

# Pinned node:22-alpine (Node 22 ships the built-in `node:test` runner, so no
# npm install is needed). Repin by updating this digest.
IMAGE="${ADMIN_NODE_IMG:-node:22-alpine@sha256:16e22a550f3863206a3f701448c45f7912c6896a62de43add43bb9c86130c3e2}"

# server/admin relative to this script (scripts/ -> repo root -> server/admin).
ADMIN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../server/admin" && pwd)"

if ! command -v docker >/dev/null 2>&1; then
  echo "test-js: docker not found — skipping admin-UI JS tests" >&2
  exit 0
fi

echo "test-js: running admin-UI JS tests in ${IMAGE%@*} (digest-pinned)"

# Read-only mount: the container writes nothing back to the host. First the
# parse smoke gate, then the node:test suite (auto-discovers test/*.test.js).
exec docker run --rm \
  -v "${ADMIN_DIR}:/work:ro" \
  -w /work \
  "${IMAGE}" \
  sh -c 'node --check static/app.js && node --test'
