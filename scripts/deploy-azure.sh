#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

# Azure deployment script for Dovetail
# Creates PostgreSQL Flexible Server and Ubuntu VM with systemd service configured

set -euo pipefail

# Default values
LOCATION="westus3"
VM_SIZE="Standard_D2s_v5"
POSTGRES_SKU="Standard_D2ds_v4"
POSTGRES_TIER=""
POSTGRES_STORAGE=128
SSH_KEY_PATH=""
SSH_KEY_PATH_USER_PROVIDED=false
NAMESPACE=""
SKIP_CONFIRMATION=false

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1" >&2
    exit 1
}

# Auto-detect SSH public key
detect_ssh_key() {
    local key_types=("id_ed25519" "id_rsa" "id_ecdsa")
    for key_type in "${key_types[@]}"; do
        local key_path="$HOME/.ssh/${key_type}.pub"
        if [[ -f "$key_path" ]]; then
            echo "$key_path"
            return 0
        fi
    done
    return 1
}

list_available_ssh_keys() {
    local keys
    keys=$(find "$HOME/.ssh" -maxdepth 1 -name "*.pub" 2>/dev/null | sort)
    if [[ -n "$keys" ]]; then
        echo "Available SSH public keys:"
        echo "$keys" | while read -r key; do
            echo "  $key"
        done
    else
        echo "No SSH public keys found in ~/.ssh/"
    fi
}

usage() {
    cat << EOF
Usage: $(basename "$0") [OPTIONS]

Deploys Dovetail infrastructure on Azure (PostgreSQL + VM)

Required:
  --subscription     Azure subscription ID
  --resource-group   Resource group name
  --cluster-name     Prefix for all resources (lowercase alphanumeric + hyphens)

Optional:
  --location         Azure region (default: westus3)
  --vm-size          VM size (default: Standard_D2s_v3)
  --postgres-sku     PostgreSQL SKU (default: Standard_D2ds_v4)
  --postgres-tier    PostgreSQL performance tier (e.g. P40, P50)
  --postgres-storage PostgreSQL storage size in GiB (default: 128)
  --ssh-key-path     Path to SSH public key (auto-detected from ~/.ssh/)
  --namespace        Dovetail namespace (default: same as cluster-name)
  --yes, -y          Skip confirmation prompt
  --help             Show this help message

Example:
  $(basename "$0") --subscription abc123 --resource-group dovetail-rg --cluster-name mycluster
EOF
    exit 0
}

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --subscription)
            SUBSCRIPTION="$2"
            shift 2
            ;;
        --resource-group)
            RESOURCE_GROUP="$2"
            shift 2
            ;;
        --cluster-name)
            CLUSTER_NAME="$2"
            shift 2
            ;;
        --location)
            LOCATION="$2"
            shift 2
            ;;
        --vm-size)
            VM_SIZE="$2"
            shift 2
            ;;
        --postgres-sku)
            POSTGRES_SKU="$2"
            shift 2
            ;;
        --postgres-tier)
            POSTGRES_TIER="$2"
            shift 2
            ;;
        --postgres-storage)
            POSTGRES_STORAGE="$2"
            shift 2
            ;;
        --ssh-key-path)
            SSH_KEY_PATH="$2"
            SSH_KEY_PATH_USER_PROVIDED=true
            shift 2
            ;;
        --namespace)
            NAMESPACE="$2"
            shift 2
            ;;
        --yes|-y)
            SKIP_CONFIRMATION=true
            shift
            ;;
        --help)
            usage
            ;;
        *)
            error "Unknown option: $1"
            ;;
    esac
done

# Validate required parameters
[[ -z "${SUBSCRIPTION:-}" ]] && error "Missing required parameter: --subscription"
[[ -z "${RESOURCE_GROUP:-}" ]] && error "Missing required parameter: --resource-group"
[[ -z "${CLUSTER_NAME:-}" ]] && error "Missing required parameter: --cluster-name"

# Validate cluster name format
if [[ ! "$CLUSTER_NAME" =~ ^[a-z0-9][a-z0-9-]*[a-z0-9]$|^[a-z0-9]$ ]]; then
    error "Cluster name must be lowercase alphanumeric with optional hyphens (not at start/end)"
fi

# Default namespace to cluster name
NAMESPACE="${NAMESPACE:-$CLUSTER_NAME}"

# Auto-detect or validate SSH key
if [[ -z "$SSH_KEY_PATH" ]]; then
    if SSH_KEY_PATH=$(detect_ssh_key); then
        log "Auto-detected SSH key: $SSH_KEY_PATH"
    else
        echo -e "${RED}[ERROR]${NC} No SSH public key found and --ssh-key-path not specified" >&2
        list_available_ssh_keys >&2
        exit 1
    fi
elif [[ ! -f "$SSH_KEY_PATH" ]]; then
    echo -e "${RED}[ERROR]${NC} SSH public key not found: $SSH_KEY_PATH" >&2
    list_available_ssh_keys >&2
    exit 1
fi

# Resource names
PG_SERVER="${CLUSTER_NAME}-pg"
PG_DATABASE="dovetail"
VM_NAME="${CLUSTER_NAME}-vm"
VNET_NAME="${CLUSTER_NAME}-vnet"
VM_SUBNET="${CLUSTER_NAME}-subnet"
PG_SUBNET="${CLUSTER_NAME}-pg-subnet"
PUBLIC_IP="${CLUSTER_NAME}-vm-pip"
NSG_NAME="${CLUSTER_NAME}-nsg"
DNS_ZONE="${CLUSTER_NAME}.private.postgres.database.azure.com"
CREDENTIALS_FILE="${CLUSTER_NAME}-credentials.txt"

# Display configuration and prompt for confirmation
show_configuration() {
    echo ""
    echo -e "${GREEN}=== Deployment Configuration ===${NC}"
    echo ""
    echo -e "${YELLOW}Required Parameters:${NC}"
    echo "  Subscription:      $SUBSCRIPTION"
    echo "  Resource Group:    $RESOURCE_GROUP"
    echo "  Cluster Name:      $CLUSTER_NAME"
    echo ""
    echo -e "${YELLOW}Optional Parameters:${NC}"
    echo "  Location:          $LOCATION"
    echo "  VM Size:           $VM_SIZE"
    echo "  PostgreSQL SKU:    $POSTGRES_SKU"
    echo "  SSH Key Path:      $SSH_KEY_PATH"
    echo "  Namespace:         $NAMESPACE"
    echo ""
    echo -e "${YELLOW}Resources to be Created:${NC}"
    echo "  PostgreSQL Server: $PG_SERVER"
    echo "  PostgreSQL DB:     $PG_DATABASE"
    echo "  VM Name:           $VM_NAME"
    echo "  VNet Name:         $VNET_NAME"
    echo "  VM Subnet:         $VM_SUBNET"
    echo "  PG Subnet:         $PG_SUBNET"
    echo "  Public IP:         $PUBLIC_IP"
    echo "  NSG Name:          $NSG_NAME"
    echo "  DNS Zone:          $DNS_ZONE"
    echo ""
}

confirm_deployment() {
    if [[ "$SKIP_CONFIRMATION" == "true" ]]; then
        return 0
    fi

    show_configuration

    echo -n "Proceed with deployment? [y/N] "
    read -r response
    case "$response" in
        [yY]|[yY][eE][sS])
            return 0
            ;;
        *)
            echo "Deployment cancelled."
            exit 0
            ;;
    esac
}

confirm_deployment

# Set subscription
log "Setting subscription to $SUBSCRIPTION"
az account set --subscription "$SUBSCRIPTION"

# Register required resource providers
register_providers() {
    local providers=("Microsoft.DBforPostgreSQL" "Microsoft.Network" "Microsoft.Compute")
    for provider in "${providers[@]}"; do
        local state
        state=$(az provider show --namespace "$provider" --query "registrationState" -o tsv 2>/dev/null || echo "NotRegistered")
        if [[ "$state" == "Registered" ]]; then
            log "Provider $provider already registered"
        elif [[ "$state" == "Registering" ]]; then
            log "Provider $provider already registering, continuing..."
        else
            log "Registering provider $provider..."
            az provider register --namespace "$provider" --wait
        fi
    done
}

log "Ensuring required resource providers are registered..."
register_providers

# Resource existence checks
resource_group_exists() {
    az group show --name "$1" --query "name" -o tsv 2>/dev/null
}

vnet_exists() {
    az network vnet show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

subnet_exists() {
    az network vnet subnet show --resource-group "$1" --vnet-name "$2" --name "$3" --query "name" -o tsv 2>/dev/null
}

dns_zone_exists() {
    az network private-dns zone show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

pg_server_exists() {
    az postgres flexible-server show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

pg_database_exists() {
    az postgres flexible-server db show --resource-group "$1" --server-name "$2" --database-name "$3" --query "name" -o tsv 2>/dev/null
}

public_ip_exists() {
    az network public-ip show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

vm_exists() {
    az vm show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

dns_link_exists() {
    az network private-dns link vnet show --resource-group "$1" --zone-name "$2" --name "$3" --query "name" -o tsv 2>/dev/null
}

nsg_exists() {
    az network nsg show --resource-group "$1" --name "$2" --query "name" -o tsv 2>/dev/null
}

# Get or generate PostgreSQL password
get_or_create_password() {
    if [[ -f "$CREDENTIALS_FILE" ]]; then
        log "Reading existing credentials from $CREDENTIALS_FILE"
        PG_PASSWORD=$(grep "^PG_PASSWORD=" "$CREDENTIALS_FILE" | cut -d'=' -f2-)
    else
        log "Generating new PostgreSQL password"
        PG_PASSWORD=$(openssl rand -base64 32 | tr -d '/+=' | head -c 32)
    fi
}

save_credentials() {
    local pg_host="$1"
    local vm_ip="$2"

    cat > "$CREDENTIALS_FILE" << EOF
# Dovetail Azure Deployment Credentials
# Generated: $(date -u +"%Y-%m-%dT%H:%M:%SZ")
# Cluster: $CLUSTER_NAME

PG_PASSWORD=$PG_PASSWORD
PG_HOST=$pg_host
PG_DATABASE=$PG_DATABASE
PG_USER=dovetail
PG_DSN=postgres://dovetail:${PG_PASSWORD}@${pg_host}:5432/${PG_DATABASE}?sslmode=require
VM_IP=$vm_ip
EOF
    chmod 600 "$CREDENTIALS_FILE"
    log "Credentials saved to $CREDENTIALS_FILE"
}

# Generate cloud-init configuration
generate_cloud_init() {
    local pg_dsn="$1"
    local ssh_pub_key="$2"
    cat << EOF
#cloud-config
ssh_authorized_keys:
  - ${ssh_pub_key}
package_update: true
package_upgrade: true

users:
  - default
  - name: dovetail
    system: true
    shell: /usr/sbin/nologin

write_files:
  - path: /etc/systemd/system/dovetail.service
    content: |
      [Unit]
      Description=Dovetail etcd-compatible server
      After=network.target

      [Service]
      Type=simple
      User=dovetail
      Group=dovetail
      ExecStart=/usr/local/bin/dovetail \\
          --namespace=${NAMESPACE} \\
          --postgres-dsn=${pg_dsn} \\
          --cache-dir=/var/lib/dovetail/cache
      Restart=always
      RestartSec=5
      LimitNOFILE=65536

      [Install]
      WantedBy=multi-user.target

runcmd:
  - mkdir -p /var/lib/dovetail/cache
  - chown -R dovetail:dovetail /var/lib/dovetail
  - chmod 750 /var/lib/dovetail
  - systemctl daemon-reload
EOF
}

# Main deployment
log "Starting Dovetail Azure deployment"
log "Cluster name: $CLUSTER_NAME"
log "Location: $LOCATION"

# Get or create password first
get_or_create_password

# 1. Resource Group
if resource_group_exists "$RESOURCE_GROUP"; then
    log "Resource group $RESOURCE_GROUP already exists, skipping..."
else
    log "Creating resource group $RESOURCE_GROUP"
    az group create --name "$RESOURCE_GROUP" --location "$LOCATION" --output none
fi

# 2. Virtual Network
if vnet_exists "$RESOURCE_GROUP" "$VNET_NAME"; then
    log "Virtual network $VNET_NAME already exists, skipping..."
else
    log "Creating virtual network $VNET_NAME"
    az network vnet create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$VNET_NAME" \
        --address-prefix "10.0.0.0/16" \
        --location "$LOCATION" \
        --output none
fi

# 3. VM Subnet
if subnet_exists "$RESOURCE_GROUP" "$VNET_NAME" "$VM_SUBNET"; then
    log "VM subnet $VM_SUBNET already exists, skipping..."
else
    log "Creating VM subnet $VM_SUBNET"
    az network vnet subnet create \
        --resource-group "$RESOURCE_GROUP" \
        --vnet-name "$VNET_NAME" \
        --name "$VM_SUBNET" \
        --address-prefix "10.0.1.0/24" \
        --output none
fi

# 4. PostgreSQL Subnet with delegation
if subnet_exists "$RESOURCE_GROUP" "$VNET_NAME" "$PG_SUBNET"; then
    log "PostgreSQL subnet $PG_SUBNET already exists, skipping..."
else
    log "Creating PostgreSQL subnet $PG_SUBNET with delegation"
    az network vnet subnet create \
        --resource-group "$RESOURCE_GROUP" \
        --vnet-name "$VNET_NAME" \
        --name "$PG_SUBNET" \
        --address-prefix "10.0.2.0/24" \
        --delegations "Microsoft.DBforPostgreSQL/flexibleServers" \
        --output none
fi

# 5. Private DNS Zone
if dns_zone_exists "$RESOURCE_GROUP" "$DNS_ZONE"; then
    log "Private DNS zone $DNS_ZONE already exists, skipping..."
else
    log "Creating private DNS zone $DNS_ZONE"
    az network private-dns zone create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$DNS_ZONE" \
        --output none
fi

# 5b. Link DNS zone to VNet
DNS_LINK_NAME="${CLUSTER_NAME}-dns-link"
if dns_link_exists "$RESOURCE_GROUP" "$DNS_ZONE" "$DNS_LINK_NAME"; then
    log "DNS zone VNet link already exists, skipping..."
else
    log "Linking private DNS zone to VNet"
    az network private-dns link vnet create \
        --resource-group "$RESOURCE_GROUP" \
        --zone-name "$DNS_ZONE" \
        --name "$DNS_LINK_NAME" \
        --virtual-network "$VNET_NAME" \
        --registration-enabled false \
        --output none
fi

# 6. PostgreSQL Flexible Server
PG_HOST="${PG_SERVER}.${DNS_ZONE}"
if pg_server_exists "$RESOURCE_GROUP" "$PG_SERVER"; then
    log "PostgreSQL server $PG_SERVER already exists, skipping..."
    # Get actual hostname
    PG_HOST=$(az postgres flexible-server show \
        --resource-group "$RESOURCE_GROUP" \
        --name "$PG_SERVER" \
        --query "fullyQualifiedDomainName" -o tsv)
else
    log "Creating PostgreSQL Flexible Server $PG_SERVER (this may take several minutes)..."
    az postgres flexible-server create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$PG_SERVER" \
        --location "$LOCATION" \
        --admin-user "dovetail" \
        --admin-password "$PG_PASSWORD" \
        --sku-name "$POSTGRES_SKU" \
        --tier "GeneralPurpose" \
        --storage-size "$POSTGRES_STORAGE" \
        ${POSTGRES_TIER:+--performance-tier "$POSTGRES_TIER"} \
        --version "16" \
        --vnet "$VNET_NAME" \
        --subnet "$PG_SUBNET" \
        --private-dns-zone "$DNS_ZONE" \
        --output none

    PG_HOST=$(az postgres flexible-server show \
        --resource-group "$RESOURCE_GROUP" \
        --name "$PG_SERVER" \
        --query "fullyQualifiedDomainName" -o tsv)
fi

# 7. PostgreSQL Database
if pg_database_exists "$RESOURCE_GROUP" "$PG_SERVER" "$PG_DATABASE"; then
    log "PostgreSQL database $PG_DATABASE already exists, skipping..."
else
    log "Creating PostgreSQL database $PG_DATABASE"
    az postgres flexible-server db create \
        --resource-group "$RESOURCE_GROUP" \
        --server-name "$PG_SERVER" \
        --database-name "$PG_DATABASE" \
        --output none
fi

# 8. Public IP
if public_ip_exists "$RESOURCE_GROUP" "$PUBLIC_IP"; then
    log "Public IP $PUBLIC_IP already exists, skipping..."
else
    log "Creating public IP $PUBLIC_IP"
    az network public-ip create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$PUBLIC_IP" \
        --sku "Standard" \
        --allocation-method "Static" \
        --location "$LOCATION" \
        --output none
fi

# 8b. Network Security Group
if nsg_exists "$RESOURCE_GROUP" "$NSG_NAME"; then
    log "Network Security Group $NSG_NAME already exists, skipping..."
else
    log "Creating Network Security Group $NSG_NAME"
    az network nsg create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$NSG_NAME" \
        --location "$LOCATION" \
        --output none

    log "Adding CorpNetPublic access rule"
    az network nsg rule create \
        --resource-group "$RESOURCE_GROUP" \
        --nsg-name "$NSG_NAME" \
        --name "AllowCorpNetPublic" \
        --priority 100 \
        --direction Inbound \
        --access Allow \
        --protocol "*" \
        --source-address-prefixes "CorpNetPublic" \
        --source-port-ranges "*" \
        --destination-address-prefixes "*" \
        --destination-port-ranges "*" \
        --output none
fi

# 8c. Add deployer's IP to NSG for SSH and Dovetail access
DEPLOYER_IP=$(curl -s --max-time 10 ifconfig.me 2>/dev/null || true)
if [[ -n "$DEPLOYER_IP" ]]; then
    log "Detected deployer IP: $DEPLOYER_IP"

    # Allow SSH from deployer IP
    log "Adding NSG rule: AllowSSH from $DEPLOYER_IP"
    az network nsg rule create \
        --resource-group "$RESOURCE_GROUP" \
        --nsg-name "$NSG_NAME" \
        --name "AllowSSH" \
        --priority 110 \
        --direction Inbound \
        --access Allow \
        --protocol Tcp \
        --source-address-prefixes "${DEPLOYER_IP}/32" \
        --destination-port-ranges 22 \
        --output none 2>/dev/null || log "AllowSSH rule already exists, skipping..."

    # Allow Dovetail (etcd) port from deployer IP
    log "Adding NSG rule: AllowDovetail from $DEPLOYER_IP"
    az network nsg rule create \
        --resource-group "$RESOURCE_GROUP" \
        --nsg-name "$NSG_NAME" \
        --name "AllowDovetail" \
        --priority 120 \
        --direction Inbound \
        --access Allow \
        --protocol Tcp \
        --source-address-prefixes "${DEPLOYER_IP}/32" \
        --destination-port-ranges 3379 \
        --output none 2>/dev/null || log "AllowDovetail rule already exists, skipping..."
else
    warn "Could not detect deployer IP. SSH and Dovetail NSG rules not added."
    warn "You may need to manually add rules for your IP to the NSG."
fi

# Get the public IP address
VM_PUBLIC_IP=$(az network public-ip show \
    --resource-group "$RESOURCE_GROUP" \
    --name "$PUBLIC_IP" \
    --query "ipAddress" -o tsv)

# Build PostgreSQL DSN
PG_DSN="postgres://dovetail:${PG_PASSWORD}@${PG_HOST}:5432/${PG_DATABASE}?sslmode=require"

# 9. VM with cloud-init
if vm_exists "$RESOURCE_GROUP" "$VM_NAME"; then
    log "VM $VM_NAME already exists, skipping..."
else
    log "Creating VM $VM_NAME with cloud-init configuration..."

    # Create temporary cloud-init file
    CLOUD_INIT_FILE=$(mktemp)
    SSH_PUB_KEY_CONTENT=$(cat "$SSH_KEY_PATH")
    generate_cloud_init "$PG_DSN" "$SSH_PUB_KEY_CONTENT" > "$CLOUD_INIT_FILE"

    az vm create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$VM_NAME" \
        --location "$LOCATION" \
        --image "Canonical:0001-com-ubuntu-server-jammy:22_04-lts-gen2:latest" \
        --size "$VM_SIZE" \
        --admin-username "azureuser" \
        --ssh-key-values "$SSH_KEY_PATH" \
        --vnet-name "$VNET_NAME" \
        --subnet "$VM_SUBNET" \
        --public-ip-address "$PUBLIC_IP" \
        --nsg "$NSG_NAME" \
        --custom-data "$CLOUD_INIT_FILE" \
        --output none

    rm -f "$CLOUD_INIT_FILE"
fi

# Get final VM IP (may have changed if VM was recreated)
VM_PUBLIC_IP=$(az network public-ip show \
    --resource-group "$RESOURCE_GROUP" \
    --name "$PUBLIC_IP" \
    --query "ipAddress" -o tsv)

# Save credentials
save_credentials "$PG_HOST" "$VM_PUBLIC_IP"

# 10. Build and deploy dovetail binary
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DOVETAIL_BINARY="$PROJECT_DIR/bin/dovetail"

log "Building dovetail binary..."
(cd "$PROJECT_DIR" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/dovetail ./cmd/dovetail)

if [[ ! -f "$DOVETAIL_BINARY" ]]; then
    error "Build failed: $DOVETAIL_BINARY not found"
fi

log "Waiting for VM SSH to become available..."
for i in $(seq 1 30); do
    if ssh -o StrictHostKeyChecking=no -o ConnectTimeout=5 "azureuser@${VM_PUBLIC_IP}" "true" 2>/dev/null; then
        break
    fi
    if [[ $i -eq 30 ]]; then
        error "Timed out waiting for SSH on $VM_PUBLIC_IP"
    fi
    sleep 5
done

log "Copying dovetail binary to VM..."
scp -o StrictHostKeyChecking=no "$DOVETAIL_BINARY" "azureuser@${VM_PUBLIC_IP}:/tmp/dovetail"

log "Installing dovetail binary and starting service..."
ssh -o StrictHostKeyChecking=no "azureuser@${VM_PUBLIC_IP}" "
    sudo mkdir -p /var/lib/dovetail/cache &&
    sudo chown -R dovetail:dovetail /var/lib/dovetail &&
    sudo mv /tmp/dovetail /usr/local/bin/dovetail &&
    sudo chmod +x /usr/local/bin/dovetail &&
    sudo systemctl daemon-reload &&
    sudo systemctl enable dovetail &&
    sudo systemctl restart dovetail
"

# 11. Verify dovetail is running
log "Waiting for dovetail to start..."
for i in $(seq 1 30); do
    HEALTH=$(curl -s --max-time 5 "http://${VM_PUBLIC_IP}:3379/health" 2>/dev/null || true)
    if [[ "$HEALTH" == *'"health":"true"'* ]]; then
        log "Dovetail health check passed!"
        break
    fi
    if [[ $i -eq 30 ]]; then
        warn "Health check timed out. Check service logs: ssh azureuser@${VM_PUBLIC_IP} 'sudo journalctl -u dovetail -n 50'"
        break
    fi
    sleep 2
done

VERSION=$(curl -s --max-time 5 "http://${VM_PUBLIC_IP}:3379/version" 2>/dev/null || true)

# Output summary
echo ""
echo -e "${GREEN}Deployment complete!${NC}"
echo "========================================="
echo "PostgreSQL: $PG_HOST"
echo "VM Public IP: $VM_PUBLIC_IP"
echo "SSH: ssh azureuser@$VM_PUBLIC_IP"
echo "Dovetail: http://${VM_PUBLIC_IP}:3379"
[[ -n "$VERSION" ]] && echo "Version: $VERSION"
echo "Health: $HEALTH"
echo "========================================="
echo "Credentials saved to: $CREDENTIALS_FILE"
