#!/usr/bin/env bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
#
# Provision an Azure environment for scripts/perf/run-remote.sh with a managed
# PostgreSQL: one VM running Dovetail (and etcdbench, unless a client VM is
# requested), and an Azure Database for PostgreSQL Flexible Server reachable
# only from the VM's VNet. Idempotent: existing resources are kept.
#
# Usage:
#   scripts/perf/azure-env.sh up       create or complete the environment
#   scripts/perf/azure-env.sh env      print the run-remote.sh environment
#   scripts/perf/azure-env.sh stop     deallocate the VM and stop PostgreSQL
#   scripts/perf/azure-env.sh start    start them again
#   scripts/perf/azure-env.sh scale    resize the VM and server to the sizes below
#   scripts/perf/azure-env.sh down     delete the resource group
#
# Environment (defaults in brackets):
#   AZ_SUBSCRIPTION  subscription ID                         (required)
#   AZ_RG            resource group                          [dovetail-perf]
#   AZ_LOCATION      region                                  [westus3]
#   AZ_ZONE          availability zone for the VM and server [1]
#   AZ_PREFIX        resource name prefix                    [dvperf]
#   AZ_VM_SIZE       VM size                                 [Standard_D32s_v6]
#   AZ_CLIENT_SIZE   size of a separate etcdbench VM; empty for none     []
#   AZ_PG_SKU        PostgreSQL SKU                          [Standard_D64ds_v5]
#   AZ_PG_TIER       PostgreSQL tier                         [GeneralPurpose]
#   AZ_PG_VERSION    PostgreSQL major version                [18]
#   AZ_PG_STORAGE    storage size in GiB (Premium SSD v2)    [1024]
#   AZ_PG_IOPS       provisioned IOPS                        [40000]
#   AZ_PG_MBPS       provisioned throughput in MB/s          [1000]
#   AZ_SSH_KEY       SSH public key                          [~/.ssh/id_ed25519.pub]
#
# Secrets: the PostgreSQL admin and dovetail_perf passwords are generated into
# ~/.dovetail-azure-perf.env (mode 600) on this machine and written to the VM's
# ~/.dovetail-perf.env over ssh stdin. The only command line that carries one
# is the local az call that creates the server with its admin password.
set -euo pipefail

SUB=${AZ_SUBSCRIPTION:?set AZ_SUBSCRIPTION}
RG=${AZ_RG:-dovetail-perf}
LOC=${AZ_LOCATION:-westus3}
ZONE=${AZ_ZONE:-1}
PREFIX=${AZ_PREFIX:-dvperf}
VM_SIZE=${AZ_VM_SIZE:-Standard_D32s_v6}
CLIENT_SIZE=${AZ_CLIENT_SIZE:-}
PG_SKU=${AZ_PG_SKU:-Standard_D64ds_v5}
PG_TIER=${AZ_PG_TIER:-GeneralPurpose}
PG_VERSION=${AZ_PG_VERSION:-18}
PG_STORAGE=${AZ_PG_STORAGE:-1024}
PG_IOPS=${AZ_PG_IOPS:-40000}
PG_MBPS=${AZ_PG_MBPS:-1000}
SSH_KEY=${AZ_SSH_KEY:-$HOME/.ssh/id_ed25519.pub}

VNET=$PREFIX-vnet
VM_SUBNET=vm
PG_SUBNET=pg
NSG=$PREFIX-nsg
VM=$PREFIX-vm
CLIENT=$PREFIX-client
PG=$PREFIX-pg-$(printf '%s' "$SUB$RG" | sha256sum | cut -c1-6) # server names are global
PG_ADMIN=dvadmin
SECRETS=$HOME/.dovetail-azure-perf.env

az() { command az "$@" --subscription "$SUB"; }
log() { echo "==> $*"; }

secrets() {
	if [[ ! -f "$SECRETS" ]]; then
		(umask 077 && printf 'PG_ADMIN_PASSWORD=%s\nPERF_PG_PASSWORD=%s\n' \
			"$(openssl rand -hex 24)" "$(openssl rand -hex 24)" >"$SECRETS")
	fi
	# shellcheck disable=SC1090
	. "$SECRETS"
}

vm_ip() { az vm show -d -g "$RG" -n "${1:-$VM}" --query publicIps -o tsv; }
vm_private_ip() { az vm show -d -g "$RG" -n "$VM" --query privateIps -o tsv; }
has_client() { az vm show -g "$RG" -n "$CLIENT" -o none 2>/dev/null; }
pg_host() { az postgres flexible-server show -g "$RG" -n "$PG" --query fullyQualifiedDomainName -o tsv; }

up() {
	secrets
	[[ -f "$SSH_KEY" ]] || { echo "missing SSH public key $SSH_KEY" >&2; exit 1; }
	my_ip=$(curl -fsS https://api.ipify.org)

	log "resource group $RG in $LOC"
	az group create -n "$RG" -l "$LOC" -o none

	if ! az network vnet show -g "$RG" -n "$VNET" -o none 2>/dev/null; then
		log "vnet $VNET"
		az network vnet create -g "$RG" -n "$VNET" --address-prefixes 10.40.0.0/16 \
			--subnet-name "$VM_SUBNET" --subnet-prefixes 10.40.1.0/24 -o none
		az network vnet subnet create -g "$RG" --vnet-name "$VNET" -n "$PG_SUBNET" \
			--address-prefixes 10.40.2.0/24 --delegations Microsoft.DBforPostgreSQL/flexibleServers -o none
	fi

	if ! az network nsg show -g "$RG" -n "$NSG" -o none 2>/dev/null; then
		log "nsg $NSG (ssh from $my_ip only)"
		az network nsg create -g "$RG" -n "$NSG" -o none
	fi
	az network nsg rule create -g "$RG" --nsg-name "$NSG" -n AllowSSHDeployer --priority 100 \
		--access Allow --protocol Tcp --direction Inbound --source-address-prefixes "$my_ip/32" \
		--destination-port-ranges 22 -o none

	dns_zone=dovetail-perf.postgres.database.azure.com
	if ! az network private-dns zone show -g "$RG" -n "$dns_zone" -o none 2>/dev/null; then
		log "private dns zone $dns_zone"
		az network private-dns zone create -g "$RG" -n "$dns_zone" -o none
		az network private-dns link vnet create -g "$RG" -z "$dns_zone" -n "$VNET-link" \
			-v "$VNET" --registration-enabled false -o none
	fi
	dns_zone_id=$(az network private-dns zone show -g "$RG" -n "$dns_zone" --query id -o tsv)

	if ! az postgres flexible-server show -g "$RG" -n "$PG" -o none 2>/dev/null; then
		log "postgres $PG: $PG_TIER $PG_SKU, PostgreSQL $PG_VERSION, ${PG_STORAGE}GiB SSD v2 ${PG_IOPS} IOPS ${PG_MBPS}MB/s"
		az postgres flexible-server create -g "$RG" -n "$PG" -l "$LOC" --zone "$ZONE" \
			--version "$PG_VERSION" --tier "$PG_TIER" --sku-name "$PG_SKU" \
			--storage-type PremiumV2_LRS --storage-size "$PG_STORAGE" --iops "$PG_IOPS" --throughput "$PG_MBPS" \
			--zonal-resiliency Disabled --admin-user "$PG_ADMIN" --admin-password "$PG_ADMIN_PASSWORD" \
			--vnet "$VNET" --subnet "$PG_SUBNET" --private-dns-zone "$dns_zone_id" \
			--yes -o none
	fi
	log "postgres parameters"
	az postgres flexible-server parameter set -g "$RG" -s "$PG" -n azure.extensions --value PG_STAT_STATEMENTS -o none
	# Azure defaults to none (it has its own Query Store); the harness needs top.
	az postgres flexible-server parameter set -g "$RG" -s "$PG" -n pg_stat_statements.track --value top -o none
	preload=$(az postgres flexible-server parameter show -g "$RG" -s "$PG" -n shared_preload_libraries --query value -o tsv)
	if [[ ",$preload," != *",pg_stat_statements,"* ]]; then
		az postgres flexible-server parameter set -g "$RG" -s "$PG" -n shared_preload_libraries \
			--value "${preload:+$preload,}pg_stat_statements" -o none
		log "restarting postgres to load pg_stat_statements"
		az postgres flexible-server restart -g "$RG" -n "$PG" -o none
	fi

	if ! az vm show -g "$RG" -n "$VM" -o none 2>/dev/null; then
		log "vm $VM ($VM_SIZE, zone $ZONE)"
		cloud_init=$(mktemp)
		cat >"$cloud_init" <<'EOF'
#cloud-config
package_update: true
packages: [docker.io, postgresql-client, python3]
runcmd:
  - usermod -aG docker azureuser
  - systemctl enable --now docker
EOF
		az vm create -g "$RG" -n "$VM" -l "$LOC" --zone "$ZONE" --size "$VM_SIZE" \
			--image Canonical:ubuntu-24_04-lts:server:latest --admin-username azureuser \
			--ssh-key-values "$SSH_KEY" --vnet-name "$VNET" --subnet "$VM_SUBNET" --nsg "$NSG" \
			--public-ip-sku Standard --os-disk-size-gb 128 --storage-sku Premium_LRS \
			--accelerated-networking true --custom-data "$cloud_init" -o none
		rm -f "$cloud_init"
	fi

	if [[ -n "$CLIENT_SIZE" ]] && ! has_client; then
		log "client vm $CLIENT ($CLIENT_SIZE, zone $ZONE)"
		az vm create -g "$RG" -n "$CLIENT" -l "$LOC" --zone "$ZONE" --size "$CLIENT_SIZE" \
			--image Canonical:ubuntu-24_04-lts:server:latest --admin-username azureuser \
			--ssh-key-values "$SSH_KEY" --vnet-name "$VNET" --subnet "$VM_SUBNET" --nsg "$NSG" \
			--public-ip-sku Standard --os-disk-size-gb 64 --storage-sku Premium_LRS \
			--accelerated-networking true -o none
	fi
	if has_client; then
		cip=$(vm_ip "$CLIENT")
		log "waiting for $CLIENT ($cip)"
		for _ in $(seq 1 60); do
			ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes "azureuser@$cip" true 2>/dev/null && break
			sleep 5
		done
	fi

	ip=$(vm_ip)
	host=$(pg_host)
	ssh_vm=(ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes "azureuser@$ip")
	log "waiting for $VM ($ip) to finish cloud-init"
	for _ in $(seq 1 60); do "${ssh_vm[@]}" true 2>/dev/null && break; sleep 5; done
	"${ssh_vm[@]}" 'cloud-init status --wait >/dev/null; command -v docker psql python3 >/dev/null'

	log "writing ~/.dovetail-perf.env on the VM"
	printf 'PERF_PG_PASSWORD=%s\nPERF_PG_ADMIN_USER=%s\nPERF_PG_ADMIN_PASSWORD=%s\n' \
		"$PERF_PG_PASSWORD" "$PG_ADMIN" "$PG_ADMIN_PASSWORD" |
		"${ssh_vm[@]}" 'umask 077; cat > ~/.dovetail-perf.env'

	log "creating role dovetail_perf"
	"${ssh_vm[@]}" "set -e; . ~/.dovetail-perf.env
export PGHOST=$host PGUSER=\"\$PERF_PG_ADMIN_USER\" PGPASSWORD=\"\$PERF_PG_ADMIN_PASSWORD\" PGSSLMODE=require PGDATABASE=postgres
psql -v ON_ERROR_STOP=1 -q -v pw=\"\$PERF_PG_PASSWORD\" <<'SQL'
SELECT format('CREATE ROLE dovetail_perf LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dovetail_perf') \\gexec
ALTER ROLE dovetail_perf PASSWORD :'pw';
GRANT dovetail_perf TO CURRENT_USER;
SQL"
	log "ready"
	env_vars
}

env_vars() {
	local extra=
	if has_client; then
		extra=" PERF_BENCH_SSH=azureuser@$(vm_ip "$CLIENT") PERF_APP_ADDR=$(vm_private_ip)"
	fi
	echo "export PERF_PG_MANAGED=1 PERF_STOP_SERVICE= PERF_PG_ADDR=$(pg_host) PERF_APP_SSH=azureuser@$(vm_ip)$extra"
}

scale() {
	log "vm $VM -> $VM_SIZE"
	az vm resize -g "$RG" -n "$VM" --size "$VM_SIZE" -o none
	log "postgres $PG -> $PG_SKU, ${PG_IOPS} IOPS ${PG_MBPS}MB/s"
	az postgres flexible-server update -g "$RG" -n "$PG" --tier "$PG_TIER" --sku-name "$PG_SKU" -o none
	az postgres flexible-server update -g "$RG" -n "$PG" --iops "$PG_IOPS" --throughput "$PG_MBPS" -o none
	env_vars
}

case "${1:-}" in
up) up ;;
env) env_vars ;;
stop)
	if has_client; then az vm deallocate -g "$RG" -n "$CLIENT" -o none; fi
	az vm deallocate -g "$RG" -n "$VM" -o none
	az postgres flexible-server stop -g "$RG" -n "$PG" -o none
	;;
start)
	az postgres flexible-server start -g "$RG" -n "$PG" -o none
	az vm start -g "$RG" -n "$VM" -o none
	if has_client; then az vm start -g "$RG" -n "$CLIENT" -o none; fi
	env_vars
	;;
scale) scale ;;
down) az group delete -n "$RG" --yes ;;
*) sed -n '2,/^set -euo/p' "$0" | sed '$d'; exit 1 ;;
esac
