#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
set -e

# Stop and disable dovetail service if running
if systemctl is-active --quiet dovetail.service 2>/dev/null; then
    systemctl stop dovetail.service
fi

if systemctl is-enabled --quiet dovetail.service 2>/dev/null; then
    systemctl disable dovetail.service
fi

exit 0
