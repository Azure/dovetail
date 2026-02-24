#!/bin/bash
set -e

# Create required directories
mkdir -p /etc/dovetail
mkdir -p /var/lib/dovetail/cache

# Set ownership
chown -R dovetail:dovetail /var/lib/dovetail
chown -R dovetail:dovetail /etc/dovetail
chmod 750 /var/lib/dovetail
chmod 750 /etc/dovetail

# Reload systemd and enable service
systemctl daemon-reload
systemctl enable dovetail.service

echo ""
echo "=========================================="
echo "Dovetail has been installed successfully!"
echo "=========================================="
echo ""
echo "Before starting the service, configure it by editing:"
echo "  /etc/systemd/system/dovetail.service"
echo ""
echo "At minimum, update the --postgres-dsn flag with your PostgreSQL connection string."
echo ""
echo "Then start the service with:"
echo "  sudo systemctl start dovetail"
echo ""
echo "Check status with:"
echo "  sudo systemctl status dovetail"
echo ""

exit 0
