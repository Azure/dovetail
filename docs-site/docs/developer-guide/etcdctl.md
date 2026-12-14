---
sidebar_position: 2
title: "Using etcdctl"
---

# Using etcdctl

Use `etcdctl` with Dovetail's [supported etcd v3 operations](/developer-guide/etcd-api). Configure endpoints explicitly; `--cluster` discovery uses the single localhost address returned by `MemberList`.

## Installation

### macOS
Install via Homebrew:
```bash
brew install etcd
```

### Linux
For Linux amd64, extract just `etcdctl` from an [etcd release](https://github.com/etcd-io/etcd/releases):
```bash
ETCD_VER=v3.6.14
archive="etcd-${ETCD_VER}-linux-amd64"
curl -fLO "https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/${archive}.tar.gz"
mkdir -p "$HOME/.local/bin"
tar -xzf "${archive}.tar.gz" -C "$HOME/.local/bin" --strip-components=1 "$archive/etcdctl"
export PATH="$HOME/.local/bin:$PATH"
```

## Configuration

For a local plaintext instance (port 3379 by default):

```bash
export ETCDCTL_ENDPOINTS=localhost:3379
```

For the repository's mTLS setup, use these settings instead. For server-only TLS, omit the client certificate and key.
```bash
export ETCDCTL_ENDPOINTS=https://localhost:3379
export ETCDCTL_CACERT=certs/ca.crt
export ETCDCTL_CERT=certs/client.crt
export ETCDCTL_KEY=certs/client.key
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
*   `--prefix`: Delete matching keys up to `--max-delete-range` (default `100000`). A capped delete succeeds. Repeat until the deleted count is zero to clear a larger prefix.
*   `--prev-kv`: Return the deleted key-value pairs.

### txn
Open an interactive transaction. See [Atomic Update](/concepts/transactions#example-atomic-update) for the noninteractive input format.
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
*   `--rev`: Include events at the specified positive revision. Omit it for new events only. See [resuming watches](/concepts/watches#resuming-watches).

## Lease Operations

Leases allow you to attach a Time-To-Live (TTL) to keys.

### lease grant
Capture the hexadecimal ID from the default text output and attach a key. Run the following examples in the same shell before the lease expires.
```bash
lease=$(etcdctl lease grant 60 | awk '{print $2}')
etcdctl put /session/example alive --lease="$lease"
```

### lease keep-alive
Refresh once. Omit `--once` to renew periodically in the foreground.
```bash
etcdctl lease keep-alive --once "$lease"
```

### lease timetolive
Check the remaining TTL of a lease.
```bash
etcdctl lease timetolive --keys "$lease"
```

### lease list
List all active leases.
```bash
etcdctl lease list
```

### lease revoke
Delete the lease and keys still attached to it.
```bash
etcdctl lease revoke "$lease"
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
Choose a revision above the existing compaction point and no higher than the current revision. For example, if revision 1000 is in that interval:
```bash
etcdctl compact 1000
```
The server saves the marker and waits for live peers to acknowledge it. A timeout can leave the marker committed. Cleanup runs in the background; `--physical` has no effect. See [Compaction](/concepts/compaction).

## Common Patterns

### Get all keys
```bash
etcdctl get --prefix ''
```

### Watch a directory-like structure
```bash
etcdctl watch --prefix /app/config/
```
