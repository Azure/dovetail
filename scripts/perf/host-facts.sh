#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Print one host's environment as JSON for a benchmark manifest; run-remote.sh
# runs it on every host of a run. The facts are read from the host, not
# copied from the provisioning scripts, so a manifest shows what actually ran.
#
# Usage: host-facts.sh [pgdata-dir]
#   pgdata-dir  also report the filesystem, mount options and block devices
#               under this PostgreSQL data directory, and PostgreSQL's
#               non-default settings (needs sudo to run psql as postgres)
set -uo pipefail

pgdata=${1:-}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Azure Instance Metadata Service: VM size, region, zone, image. Empty off Azure.
curl -fsS -m 2 -H Metadata:true \
	'http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01' >"$tmp/imds" 2>/dev/null || echo '{}' >"$tmp/imds"
uname -r >"$tmp/kernel"
(. /etc/os-release && echo "$PRETTY_NAME") >"$tmp/os"
nproc >"$tmp/cores"
lscpu | awk -F: '/^Model name/{gsub(/^ +/, "", $2); print $2; exit}' >"$tmp/cpu"
awk '/^MemTotal/{printf "%.1f\n", $2/1048576}' /proc/meminfo >"$tmp/mem_gib"
docker version --format '{{.Server.Version}}' >"$tmp/docker" 2>/dev/null || true
# Clock offset matters for --micro-start-at across bench hosts.
chronyc tracking 2>/dev/null | awk -F': ' '/^System time/{print $2}' >"$tmp/clock" || true
if [[ -n "$pgdata" ]]; then
	findmnt -n -o SOURCE,FSTYPE,OPTIONS -T "$pgdata" >"$tmp/mount" 2>/dev/null || true
	src=$(findmnt -n -o SOURCE -T "$pgdata" 2>/dev/null)
	lsblk -s -n -o NAME,TYPE,SIZE,MODEL "$src" >"$tmp/lsblk" 2>/dev/null || true
	[[ -r /proc/mdstat ]] && cat /proc/mdstat >"$tmp/mdstat"
	# The output files belong to this user; only psql runs as postgres.
	# shellcheck disable=SC2024
	sudo -u postgres psql -At -c 'SELECT version()' >"$tmp/pg_version" 2>/dev/null || true
	# shellcheck disable=SC2024
	sudo -u postgres psql -At -F $'\t' -c "SELECT name, current_setting(name)
  FROM pg_settings WHERE source IN ('configuration file', 'command line', 'environment variable') ORDER BY name" >"$tmp/pg_settings" 2>/dev/null || true
fi

python3 - "$tmp" <<'EOF'
import json, os, sys
d = sys.argv[1]
def read(name):
    p = os.path.join(d, name)
    return open(p).read().strip() if os.path.exists(p) else ""
imds = json.loads(read("imds") or "{}")
facts = {
    "azure": {k: imds.get(k) for k in ("vmSize", "location", "zone", "offer", "sku", "version", "publisher")} if imds else None,
    "kernel": read("kernel"),
    "os": read("os"),
    "cores": int(read("cores") or 0),
    "cpu": read("cpu"),
    "memory_gib": float(read("mem_gib") or 0),
    "docker": read("docker") or None,
    "clock_offset": read("clock") or None,
}
if os.path.exists(os.path.join(d, "mount")):
    facts["pgdata"] = {
        "mount": read("mount"),
        "devices": read("lsblk"),
        "mdstat": read("mdstat") or None,
    }
    facts["postgres"] = {
        "version": read("pg_version"),
        "settings": {
            name: value
            for name, value in (line.split("\t", 1) for line in read("pg_settings").splitlines() if line)
        },
    }
print(json.dumps(facts, indent=2))
EOF
