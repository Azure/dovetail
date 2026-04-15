#!/bin/bash
# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.
set -e

# Create dovetail system user and group if they don't exist

# Detect package manager and use appropriate commands
if command -v dpkg &> /dev/null; then
    # Debian/Ubuntu
    if ! getent group dovetail > /dev/null 2>&1; then
        addgroup --system dovetail
    fi
    if ! getent passwd dovetail > /dev/null 2>&1; then
        adduser --system --ingroup dovetail --no-create-home --shell /usr/sbin/nologin dovetail
    fi
elif command -v rpm &> /dev/null; then
    # RHEL/CentOS/Fedora
    if ! getent group dovetail > /dev/null 2>&1; then
        groupadd --system dovetail
    fi
    if ! getent passwd dovetail > /dev/null 2>&1; then
        useradd --system --gid dovetail --no-create-home --shell /sbin/nologin dovetail
    fi
fi

exit 0
