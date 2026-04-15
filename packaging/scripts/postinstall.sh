#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
set -e

# Create required directories
mkdir -p /etc/dovetail
mkdir -p /var/lib/dovetail/cache

# Set ownership and permissions
chown -R dovetail:dovetail /var/lib/dovetail
chown -R dovetail:dovetail /etc/dovetail
chmod 750 /var/lib/dovetail
chmod 750 /etc/dovetail

# Ensure the environment file has correct permissions (readable by service only)
if [ -f /etc/default/dovetail ]; then
    chown root:dovetail /etc/default/dovetail
    chmod 0640 /etc/default/dovetail
fi

# Reload systemd and enable service
systemctl daemon-reload
systemctl enable dovetail.service

echo ""
echo "=========================================="
echo "Dovetail has been installed successfully!"
echo "=========================================="
echo ""
echo "Before starting the service, configure it by editing:"
echo "  /etc/default/dovetail"
echo ""
echo "At minimum, set DOVETAIL_NAMESPACE and one of:"
echo "  DOVETAIL_POSTGRES_DSN or DOVETAIL_POSTGRES_DSN_FILE"
echo ""
echo "Then start the service with:"
echo "  sudo systemctl start dovetail"
echo ""
echo "Check status with:"
echo "  sudo systemctl status dovetail"
echo ""

exit 0
