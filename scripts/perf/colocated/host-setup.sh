#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Prepare one host of the colocated benchmark environment. Run as root on the
# host; scripts/perf/azure-colocated-env.sh copies it there and runs it after
# every boot, because the local NVMe disk is erased when a VM is deallocated
# or resized.
#
# Usage:
#   host-setup.sh mount
#       Assemble the local NVMe disks into one XFS filesystem on /mnt
#       (RAID0 when there are several). Idempotent.
#   host-setup.sh primary <subnet-cidr>
#       mount, then create PostgreSQL 18 cluster "main" in /mnt/pg/18/main
#       with postgresql.conf from this directory, if it does not exist.
#       Allows replication from <subnet-cidr>. Reads PERF_PG_PASSWORD and
#       REPL_PASSWORD from the environment.
#   host-setup.sh standby <primary-ip>
#       mount, then (re)create cluster "main" as a streaming standby of
#       <primary-ip> named "standby", which the primary's
#       synchronous_standby_names waits for. Reads REPL_PASSWORD.
#
# Expects PostgreSQL 18 from apt.postgresql.org (installed by cloud-init) and
# postgresql.conf next to this script.
set -euo pipefail

DIR=$(cd "$(dirname "$0")" && pwd)
PGDATA=/mnt/pg/18/main
CONF=/etc/postgresql/18/main
log() { echo "==> $(hostname): $*"; }

# local_nvme_disks: the VM's local (ephemeral) NVMe disks. azure-vm-utils
# links them under /dev/disk/azure/local; older images only show the model.
local_nvme_disks() {
	if compgen -G '/dev/disk/azure/local/by-index/*' >/dev/null; then
		readlink -f /dev/disk/azure/local/by-index/* | sort -u
		return
	fi
	lsblk -d -n -p -o NAME,MODEL | awk '/Microsoft NVMe Direct Disk/ {print $1}'
}

mount_nvme() {
	if findmnt -n -o FSTYPE /mnt | grep -qx xfs && [[ -e /mnt/.dovetail-nvme ]]; then
		return
	fi
	mapfile -t disks < <(local_nvme_disks)
	((${#disks[@]} > 0)) || { echo "no local NVMe disks; use a VM size with local NVMe (e.g. Ddsv6)" >&2; exit 1; }
	log "local NVMe: ${disks[*]}"
	# cloud-init may have mounted a resource disk on /mnt.
	if mountpoint -q /mnt; then
		umount /mnt
		sed -i '\|[[:space:]]/mnt[[:space:]]|d' /etc/fstab
	fi
	local dev=${disks[0]}
	if ((${#disks[@]} > 1)); then
		mdadm --stop /dev/md/dovetail 2>/dev/null || true
		mdadm --create /dev/md/dovetail --run --level=0 --raid-devices=${#disks[@]} --chunk=512 "${disks[@]}"
		dev=/dev/md/dovetail
	fi
	mkfs.xfs -f -q "$dev"
	mount -o noatime,nodiratime "$dev" /mnt
	touch /mnt/.dovetail-nvme
	log "/mnt: $(findmnt -n -o SOURCE,FSTYPE,OPTIONS /mnt)"
}

# render_conf: postgresql.conf from this directory, with memory settings
# sized to the host.
render_conf() {
	local mem_mb shared cache
	mem_mb=$(awk '/^MemTotal/{print int($2/1024)}' /proc/meminfo)
	shared=$((mem_mb / 4))
	cache=$((mem_mb * 3 / 4))
	sed -e "s/@SHARED_BUFFERS_MB@/$shared/" -e "s/@EFFECTIVE_CACHE_MB@/$cache/" \
		"$DIR/postgresql.conf" >"$CONF/conf.d/dovetail-bench.conf"
}

# start_cluster: reserve the huge pages PostgreSQL needs for its shared
# memory (huge_pages = on), as PostgreSQL computes it, then start.
start_cluster() {
	local pages
	pages=$(sudo -u postgres /usr/lib/postgresql/18/bin/postgres -D "$PGDATA" \
		-c config_file="$CONF/postgresql.conf" -C shared_memory_size_in_huge_pages)
	sysctl -q -w vm.nr_hugepages="$pages"
	log "vm.nr_hugepages=$(sysctl -n vm.nr_hugepages) (needs $pages)"
	pg_ctlcluster 18 main start
}

stop_cluster() {
	pg_ctlcluster 18 main stop 2>/dev/null || true
}

ensure_cluster_config() {
	if [[ ! -d "$CONF" ]]; then
		pg_createcluster 18 main -d "$PGDATA" >/dev/null
		rm -rf "$PGDATA" # recreated below by initdb or pg_basebackup
	fi
	sed -i "s|^data_directory = .*|data_directory = '$PGDATA'|" "$CONF/postgresql.conf"
	mkdir -p "$CONF/conf.d"
	grep -q "^include_dir = 'conf.d'" "$CONF/postgresql.conf" || echo "include_dir = 'conf.d'" >>"$CONF/postgresql.conf"
	render_conf
}

primary() {
	local subnet=$1
	: "${PERF_PG_PASSWORD:?}" "${REPL_PASSWORD:?}"
	mount_nvme
	stop_cluster
	ensure_cluster_config
	if [[ ! -f "$PGDATA/PG_VERSION" ]]; then
		log "initdb $PGDATA"
		install -d -o postgres -g postgres -m 700 "$PGDATA"
		sudo -u postgres /usr/lib/postgresql/18/bin/initdb -D "$PGDATA" --auth-local=peer --auth-host=scram-sha-256 >/dev/null
		# Debian keeps the configuration in /etc/postgresql.
		rm -f "$PGDATA"/postgresql.conf "$PGDATA"/pg_hba.conf "$PGDATA"/pg_ident.conf
	fi
	cat >"$CONF/pg_hba.conf" <<EOF
# Colocated benchmark: Dovetail connects over the unix socket with a password.
local   all             dovetail_perf                           scram-sha-256
local   all             postgres                                peer
local   all             all                                     peer
host    replication     replicator      $subnet                 scram-sha-256
EOF
	start_cluster
	# synchronous_standby_names already names the standby, which does not
	# exist yet (or is being rebuilt): commit these locally so they do not
	# wait for it. The passwords come from the environment (\getenv) so they
	# stay out of the process list.
	sudo -u postgres --preserve-env=PERF_PG_PASSWORD,REPL_PASSWORD psql -v ON_ERROR_STOP=1 -q <<'SQL'
SET synchronous_commit = local;
\getenv pw PERF_PG_PASSWORD
\getenv rpw REPL_PASSWORD
SELECT format('CREATE ROLE dovetail_perf LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dovetail_perf') \gexec
ALTER ROLE dovetail_perf PASSWORD :'pw';
SELECT format('CREATE ROLE replicator REPLICATION LOGIN PASSWORD %L', :'rpw')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'replicator') \gexec
ALTER ROLE replicator PASSWORD :'rpw';
SQL
	log "primary ready: $(sudo -u postgres psql -Atc 'SELECT version()')"
}

standby() {
	local primary_ip=$1
	: "${REPL_PASSWORD:?}"
	mount_nvme
	stop_cluster
	ensure_cluster_config
	log "pg_basebackup from $primary_ip"
	rm -rf "$PGDATA"
	install -d -o postgres -g postgres -m 700 "$(dirname "$PGDATA")"
	# A password file keeps the password out of the process list. It stays:
	# -R writes its path into primary_conninfo, and the WAL receiver reads it
	# on every connection.
	local pgpass=/var/lib/postgresql/.pgpass
	(umask 077 && printf '%s:5432:replication:replicator:%s\n' "$primary_ip" "$REPL_PASSWORD" >"$pgpass")
	chown postgres:postgres "$pgpass"
	sudo -u postgres pg_basebackup -h "$primary_ip" -U replicator -D "$PGDATA" \
		-X stream -R -d "application_name=standby passfile=$pgpass"
	# Debian keeps the configuration in /etc/postgresql.
	rm -f "$PGDATA"/postgresql.conf "$PGDATA"/pg_hba.conf "$PGDATA"/pg_ident.conf
	start_cluster
	log "standby ready: in_recovery=$(sudo -u postgres psql -Atc 'SELECT pg_is_in_recovery()')"
}

case "${1:-}" in
mount) mount_nvme ;;
primary) primary "${2:?subnet}" ;;
standby) standby "${2:?primary ip}" ;;
*) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 2 ;;
esac
