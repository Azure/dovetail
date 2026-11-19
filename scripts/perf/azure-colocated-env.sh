#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Provision the colocated benchmark environment for scripts/perf/run-remote.sh:
#
#   primary   Dovetail and PostgreSQL 18 on one VM; Dovetail connects over the
#             unix socket. PGDATA is on the VM's local NVMe at /mnt.
#   standby   a VM of the same size running the synchronous standby
#             (synchronous_standby_names = 'FIRST 1 (standby)'), also on /mnt.
#   clients   AZ_CLIENTS VMs running etcdbench, so the client side is not the
#             bottleneck.
#
# The primary and the clients share AZ_ZONE and a proximity placement group;
# the standby is in AZ_STANDBY_ZONE, so every synchronous commit crosses
# zones as in a production deployment. All VMs have accelerated
# networking. Idempotent: existing resources are kept.
#
# The local NVMe disk is erased when a VM is deallocated or resized, so
# "start" and "scale" rebuild the PostgreSQL clusters (the benchmark recreates
# its database every rep anyway).
#
# Usage:
#   scripts/perf/azure-colocated-env.sh up      create or complete the environment
#   scripts/perf/azure-colocated-env.sh env     print the run-remote.sh environment
#   scripts/perf/azure-colocated-env.sh stop    deallocate every VM
#   scripts/perf/azure-colocated-env.sh start   start them and rebuild PostgreSQL
#   scripts/perf/azure-colocated-env.sh scale   resize the server VMs to AZ_SERVER_SIZE
#                                               and the clients to AZ_CLIENT_SIZE
#   scripts/perf/azure-colocated-env.sh down    delete the resource group
#
# Environment (defaults in brackets):
#   AZ_SUBSCRIPTION  subscription ID                          (required)
#   AZ_RG            resource group                           [dovetail-colo]
#   AZ_LOCATION      region                                   [westus3]
#   AZ_ZONE          availability zone of the primary and clients [1]
#   AZ_STANDBY_ZONE  availability zone of the standby; a different zone
#                    from AZ_ZONE                       [the next zone, 1-3]
#   AZ_PREFIX        resource name prefix                     [dvcolo]
#   AZ_SERVER_SIZE   primary and standby VM size; needs local NVMe
#                                                             [Standard_D16ds_v6]
#   AZ_CLIENT_SIZE   etcdbench VM size                        [Standard_D16s_v6]
#   AZ_CLIENTS       number of etcdbench VMs                  [2]
#   AZ_IMAGE         VM image          [Canonical:ubuntu-24_04-lts:server:latest]
#   AZ_SSH_KEY       SSH public key                           [~/.ssh/id_ed25519.pub]
#
# Secrets: the dovetail_perf and replication passwords are generated into
# ~/.dovetail-azure-colo.env (mode 600) on this machine and passed to the VMs
# over ssh stdin, never on a command line.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SUB=${AZ_SUBSCRIPTION:?set AZ_SUBSCRIPTION}
RG=${AZ_RG:-dovetail-colo}
LOC=${AZ_LOCATION:-westus3}
ZONE=${AZ_ZONE:-1}
STANDBY_ZONE=${AZ_STANDBY_ZONE:-$((ZONE % 3 + 1))}
PREFIX=${AZ_PREFIX:-dvcolo}
SERVER_SIZE=${AZ_SERVER_SIZE:-Standard_D16ds_v6}
CLIENT_SIZE=${AZ_CLIENT_SIZE:-Standard_D16s_v6}
CLIENTS=${AZ_CLIENTS:-2}
IMAGE=${AZ_IMAGE:-Canonical:ubuntu-24_04-lts:server:latest}
SSH_KEY=${AZ_SSH_KEY:-$HOME/.ssh/id_ed25519.pub}

VNET=$PREFIX-vnet
SUBNET=vm
SUBNET_CIDR=10.41.1.0/24
NSG=$PREFIX-nsg
PPG=$PREFIX-ppg
PRIMARY=$PREFIX-primary
STANDBY=$PREFIX-standby
SECRETS=$HOME/.dovetail-azure-colo.env

az() { command az "$@" --subscription "$SUB"; }
log() { echo "==> $*"; }
client_name() { echo "$PREFIX-client$1"; }
clients() { local i; for ((i = 0; i < CLIENTS; i++)); do client_name "$i"; done; }
servers() { echo "$PRIMARY" "$STANDBY"; }

secrets() {
	if [[ ! -f "$SECRETS" ]]; then
		(umask 077 && printf 'PERF_PG_PASSWORD=%s\nREPL_PASSWORD=%s\n' \
			"$(openssl rand -hex 24)" "$(openssl rand -hex 24)" >"$SECRETS")
	fi
	# shellcheck disable=SC1090
	. "$SECRETS"
}

vm_ip() { az vm show -d -g "$RG" -n "$1" --query publicIps -o tsv; }
vm_private_ip() { az vm show -d -g "$RG" -n "$1" --query privateIps -o tsv; }
vm_exists() { az vm show -g "$RG" -n "$1" -o none 2>/dev/null; }
ssh_to() { ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes "azureuser@$(vm_ip "$1")" "${@:2}"; }

wait_ssh() {
	local ip
	ip=$(vm_ip "$1")
	log "waiting for $1 ($ip)"
	for _ in $(seq 1 60); do
		ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes -o ConnectTimeout=5 "azureuser@$ip" true 2>/dev/null && break
		sleep 5
	done
	ssh_to "$1" 'cloud-init status --wait >/dev/null'
}

# cloud-init for the server VMs: Docker for Dovetail, PostgreSQL 18 from
# apt.postgresql.org, and tools for the NVMe array.
server_cloud_init() {
	cat <<'EOF'
#cloud-config
package_update: true
packages: [docker.io, python3, mdadm, xfsprogs, postgresql-common, curl]
runcmd:
  - usermod -aG docker azureuser
  - systemctl enable --now docker
  - /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y
  - DEBIAN_FRONTEND=noninteractive apt-get install -y postgresql-18
  - pg_ctlcluster 18 main stop || true
  - systemctl disable postgresql
EOF
}

client_cloud_init() {
	cat <<'EOF'
#cloud-config
package_update: true
packages: [python3, curl]
EOF
}

create_vm() { # <name> <size> <cloud-init function> [zone]
	local ci zone=${4:-$ZONE} ppg=()
	ci=$(mktemp)
	"$3" >"$ci"
	# A proximity placement group is within one zone.
	[[ "$zone" == "$ZONE" ]] && ppg=(--ppg "$PPG")
	log "vm $1 ($2, zone $zone)"
	az vm create -g "$RG" -n "$1" -l "$LOC" --zone "$zone" --size "$2" "${ppg[@]}" \
		--image "$IMAGE" --admin-username azureuser --ssh-key-values "$SSH_KEY" \
		--vnet-name "$VNET" --subnet "$SUBNET" --nsg "$NSG" --public-ip-sku Standard \
		--os-disk-size-gb 64 --storage-sku Premium_LRS --accelerated-networking true \
		--custom-data "$ci" -o none
	rm -f "$ci"
	# A new VM has a new host key; drop any key cached for a recycled public IP.
	ssh-keygen -R "$(vm_ip "$1")" >/dev/null 2>&1 || true
}

# prepare_postgres: (re)build the primary and the synchronous standby on the
# servers' local NVMe.
prepare_postgres() {
	secrets
	local s primary_ip
	for s in $(servers); do
		wait_ssh "$s"
		ssh_to "$s" 'mkdir -p ~/colocated'
		scp -q -o BatchMode=yes "$ROOT"/scripts/perf/colocated/{host-setup.sh,postgresql.conf} "azureuser@$(vm_ip "$s"):colocated/"
	done
	primary_ip=$(vm_private_ip "$PRIMARY")
	printf 'PERF_PG_PASSWORD=%s\nREPL_PASSWORD=%s\n' "$PERF_PG_PASSWORD" "$REPL_PASSWORD" |
		ssh_to "$PRIMARY" "set -a; . /dev/stdin; set +a; sudo -E bash ~/colocated/host-setup.sh primary $SUBNET_CIDR"
	printf 'REPL_PASSWORD=%s\n' "$REPL_PASSWORD" |
		ssh_to "$STANDBY" "set -a; . /dev/stdin; set +a; sudo -E bash ~/colocated/host-setup.sh standby $primary_ip"
	log "writing ~/.dovetail-perf.env on $PRIMARY"
	printf 'PERF_PG_PASSWORD=%s\n' "$PERF_PG_PASSWORD" | ssh_to "$PRIMARY" 'umask 077; cat > ~/.dovetail-perf.env'
	local i
	for i in $(seq 1 30); do
		if ssh_to "$PRIMARY" "sudo -u postgres psql -Atc \"SELECT 1 FROM pg_stat_replication WHERE application_name = 'standby' AND sync_state = 'sync'\"" | grep -qx 1; then
			log "standby is synchronous"
			return
		fi
		sleep 2
	done
	echo "standby did not reach sync state; see /var/log/postgresql on $STANDBY" >&2
	exit 1
}

up() {
	secrets
	[[ -f "$SSH_KEY" ]] || { echo "missing SSH public key $SSH_KEY" >&2; exit 1; }
	local my_ip c
	my_ip=$(curl -fsS https://api.ipify.org)

	log "resource group $RG in $LOC"
	az group create -n "$RG" -l "$LOC" -o none
	if ! az network vnet show -g "$RG" -n "$VNET" -o none 2>/dev/null; then
		log "vnet $VNET"
		az network vnet create -g "$RG" -n "$VNET" --address-prefixes 10.41.0.0/16 \
			--subnet-name "$SUBNET" --subnet-prefixes "$SUBNET_CIDR" -o none
	fi
	if ! az network nsg show -g "$RG" -n "$NSG" -o none 2>/dev/null; then
		log "nsg $NSG (ssh from $my_ip only)"
		az network nsg create -g "$RG" -n "$NSG" -o none
	fi
	az network nsg rule create -g "$RG" --nsg-name "$NSG" -n AllowSSHDeployer --priority 100 \
		--access Allow --protocol Tcp --direction Inbound --source-address-prefixes "$my_ip/32" \
		--destination-port-ranges 22 -o none
	if ! az ppg show -g "$RG" -n "$PPG" -o none 2>/dev/null; then
		log "proximity placement group $PPG"
		az ppg create -g "$RG" -n "$PPG" -l "$LOC" -t Standard -o none
	fi

	vm_exists "$PRIMARY" || create_vm "$PRIMARY" "$SERVER_SIZE" server_cloud_init
	vm_exists "$STANDBY" || create_vm "$STANDBY" "$SERVER_SIZE" server_cloud_init "$STANDBY_ZONE"
	for c in $(clients); do vm_exists "$c" || create_vm "$c" "$CLIENT_SIZE" client_cloud_init; done
	for c in $(clients); do wait_ssh "$c"; done
	prepare_postgres
	log "ready"
	env_vars
}

env_vars() {
	local bench="" c
	for c in $(clients); do bench+="${bench:+ }azureuser@$(vm_ip "$c")"; done
	echo "export PERF_APP_SSH=azureuser@$(vm_ip "$PRIMARY") PERF_APP_ADDR=$(vm_private_ip "$PRIMARY") \\"
	echo "  PERF_PG_SOCKET=/var/run/postgresql PERF_STANDBY_SSH=azureuser@$(vm_ip "$STANDBY") \\"
	echo "  PERF_BENCH_SSH=\"$bench\" \\"
	echo "  PERF_SYNC_COMMIT=on PERF_SYNC_STANDBY=1 PERF_RESOURCE_SAMPLE=1 PERF_STOP_SERVICE="
}

for_all() { # <az vm subcommand...>: run on every VM in parallel
	local c pids=()
	for c in $(servers) $(clients); do
		vm_exists "$c" || continue
		az vm "$@" -g "$RG" -n "$c" -o none &
		pids+=($!)
	done
	for c in "${pids[@]}"; do wait "$c"; done
}

scale() {
	local c pids=()
	log "servers -> $SERVER_SIZE, clients ($CLIENTS) -> $CLIENT_SIZE"
	for c in $(servers); do az vm resize -g "$RG" -n "$c" --size "$SERVER_SIZE" -o none & pids+=($!); done
	for c in $(clients); do
		if vm_exists "$c"; then
			az vm resize -g "$RG" -n "$c" --size "$CLIENT_SIZE" -o none &
			pids+=($!)
		fi
	done
	for c in "${pids[@]}"; do wait "$c"; done
	# More clients than before: create them.
	for c in $(clients); do vm_exists "$c" || create_vm "$c" "$CLIENT_SIZE" client_cloud_init; done
	for c in $(clients); do wait_ssh "$c"; done
	prepare_postgres
	env_vars
}

case "${1:-}" in
up) up ;;
env) env_vars ;;
stop) for_all deallocate ;;
start)
	for_all start
	prepare_postgres
	env_vars
	;;
scale) scale ;;
down) az group delete -n "$RG" --yes ;;
*) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 1 ;;
esac
