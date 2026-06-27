#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Lint the admin-UI JavaScript in an ephemeral Node container. The admin
# dashboard is an optional Dovetail component; linting requires no host Node/npm
# and no committed node_modules — ESLint is installed into a throwaway container
# layer at run time. Only Docker is needed, which the repo already requires.
#
# Used by `make lint-js` and the CI lint-js job. Skips (exit 0) if Docker is
# absent so the optional component never blocks a build.
#
# Override the image via ADMIN_NODE_IMG; override the eslint version via
# ESLINT_VERSION.

set -euo pipefail

IMAGE="${ADMIN_NODE_IMG:-node:22-alpine@sha256:16e22a550f3863206a3f701448c45f7912c6896a62de43add43bb9c86130c3e2}"
ESLINT_VERSION="${ESLINT_VERSION:-9}"

ADMIN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../server/admin" && pwd)"

if ! command -v docker >/dev/null 2>&1; then
  echo "lint-js: docker not found — skipping admin-UI JS lint" >&2
  exit 0
fi

echo "lint-js: linting admin-UI JS with eslint@${ESLINT_VERSION} in ${IMAGE%@*}"

# The source is mounted read-only at /src and copied into a writable /work so
# npm can install eslint there without touching the host tree. node_modules
# never leaves the container.
exec docker run --rm \
  -v "${ADMIN_DIR}:/src:ro" \
  -w /work \
  -e "ESLINT_VERSION=${ESLINT_VERSION}" \
  "${IMAGE}" \
  /src/scripts/lint-in-container.sh
