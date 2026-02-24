#!/bin/bash
set -e

# Reload systemd to pick up removed unit file
systemctl daemon-reload

echo ""
echo "=========================================="
echo "Dovetail has been removed."
echo "=========================================="
echo ""
echo "The following directories have been preserved:"
echo "  /var/lib/dovetail  (data directory)"
echo "  /etc/dovetail      (configuration directory)"
echo ""
echo "To remove them manually:"
echo "  sudo rm -rf /var/lib/dovetail /etc/dovetail"
echo ""
echo "The dovetail user and group have also been preserved."
echo "To remove them:"
echo "  sudo userdel dovetail"
echo "  sudo groupdel dovetail"
echo ""

exit 0
