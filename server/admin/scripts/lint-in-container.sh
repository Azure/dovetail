#!/bin/sh
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Runs INSIDE the lint container (see scripts/lint-admin-js.sh). Not meant to be
# run on the host. Copies the read-only mounted source into the writable
# workdir, installs ESLint, and lints app.js + tests. Pass --fix to autofix.

set -eu

ESLINT_VERSION="${ESLINT_VERSION:-9}"

cp -r /src/. /work/
# node_modules and any host-side install must not interfere.
rm -rf /work/node_modules

npm install --no-save --no-audit --no-fund "eslint@${ESLINT_VERSION}" >/tmp/npm.log 2>&1 || {
  echo "lint: npm install failed"; cat /tmp/npm.log; exit 1;
}

echo "lint: eslint $(npx --no-install eslint --version)"

exec npx --no-install eslint static/app.js test/ eslint.config.js "$@"
