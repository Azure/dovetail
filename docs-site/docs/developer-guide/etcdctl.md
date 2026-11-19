---
sidebar_position: 2
title: "Using etcdctl"
---

# Using etcdctl

`etcdctl` is the standard command-line client for interacting with etcd. Since Dovetail is etcd-compatible, you can use `etcdctl` to manage data and perform operations.

## Installation

### macOS
Install via Homebrew:
```bash
brew install etcd
```

### Linux
Download the binary from the [etcd releases page](https://github.com/etcd-io/etcd/releases):
```bash
ETCD_VER=v3.5.0
GOOGLE_URL=https://storage.googleapis.com/etcd
DOWNLOAD_URL=${GOOGLE_URL}

curl -L ${DOWNLOAD_URL}/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz -o /tmp/etcd-${ETCD_VER}-linux-amd64.tar.gz
tar xzvf /tmp/etcd-${ETCD_VER}-linux-amd64.tar.gz -C /usr/local/bin --strip-components=1
```

## Configuration

Set the `ETCDCTL_ENDPOINTS` environment variable to point to your Dovetail instance (port 3379 by default):

```bash
export ETCDCTL_ENDPOINTS=localhost:3379
```

If using TLS, include the necessary flags:
```bash
etcdctl --cacert=ca.crt --cert=client.crt --key=client.key ...
```

## Key-Value Operations

### put
Create or update a key-value pair.
```bash
etcdctl put /mykey myvalue
```
*   `--lease`: Attach a lease ID.
*   `--prev-kv`: Return the previous key-value pair before the update.

### get
Retrieve the value of a key.
```bash
etcdctl get /mykey
```
*   `--prefix`: Get all keys with a specific prefix.
*   `--rev`: Get the value at a specific revision.
*   `--keys-only`: Only return the keys, not the values.
*   `--print-value-only`: Only return the values.
*   `--limit`: Limit the number of results.

### del
Delete a key or range of keys.
```bash
etcdctl del /mykey
```
*   `--prefix`: Delete all keys with a specific prefix.
*   `--prev-kv`: Return the deleted key-value pairs.

### txn
Perform an atomic transaction. This opens an interactive session for conditional logic.
```bash
etcdctl txn -i
```

## Watch Operations

### watch
Monitor changes to a key or prefix.
```bash
etcdctl watch /mykey
```
*   `--prefix`: Watch all keys matching a prefix.
*   `--rev`: Start watching from a specific revision.

## Lease Operations

Leases allow you to attach a Time-To-Live (TTL) to keys.

### lease grant
Create a new lease with a TTL in seconds.
```bash
etcdctl lease grant 60
```

### lease revoke
Delete a lease and any keys attached to it.
```bash
etcdctl lease revoke <lease-id>
```

### lease keep-alive
Periodically refresh the TTL of a lease.
```bash
etcdctl lease keep-alive <lease-id>
```

### lease timetolive
Check the remaining TTL of a lease.
```bash
etcdctl lease timetolive <lease-id>
```

### lease list
List all active leases.
```bash
etcdctl lease list
```

## Maintenance Operations

### endpoint status
Check the status of the Dovetail endpoint.
```bash
etcdctl endpoint status --write-out=table
```

### endpoint health
Check the health of the Dovetail endpoint.
```bash
etcdctl endpoint health
```

### compact
Manually compact the revision history.
```bash
etcdctl compact <revision>
```
The command returns once the new compaction point is saved. Old events are deleted later in the background, and `--physical` has no effect. See [Compaction](/concepts/compaction).

## Common Patterns

### Get all keys
```bash
etcdctl get --prefix /
```

### Watch a directory-like structure
```bash
etcdctl watch --prefix /app/config/
```

### TLS Connection
Connect securely using certificates:
```bash
etcdctl --endpoints=https://localhost:3379 \
  --cacert=ca.crt \
  --cert=client.crt \
  --key=client.key \
  get /mykey
```
