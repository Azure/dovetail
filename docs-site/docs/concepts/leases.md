---
title: Leases
sidebar_position: 4
---

# Leases

Leases attach a time to live (TTL) to a group of keys. Revoking the lease deletes the keys still attached to it. Expiration uses a background worker, so keys can remain visible briefly after the TTL runs out.

<img src="/img/lease-lifecycle.svg" alt="Lease Lifecycle" style={{maxWidth: '100%', margin: '24px 0'}} />

## Lease Operations

| Operation | Description |
|-----------|-------------|
| **LeaseGrant** | Create a lease with a specified TTL in seconds. Returns a lease ID. The server always picks the ID; an ID set in the request is ignored. |
| **LeaseRevoke** | Immediately revoke a lease and delete all attached keys. |
| **LeaseKeepAlive** | Bidirectional stream that refreshes a lease's TTL before it expires. |
| **LeaseTimeToLive** | Query remaining TTL and optionally attached keys. A missing or expired lease returns TTL `-1`. |
| **LeaseLeases** | List unexpired lease IDs. |

Grants above `--max-lease-ttl` (default `9000000000` seconds) return `OutOfRange`. A normal put without a lease detaches the key from its previous lease. To preserve that attachment on update, set `ignore_lease` and omit the lease ID.

All keys deleted for one lease produce `DELETE` events in key order at one shared [revision](/concepts/revisions). Even when several leases expire in a batch, each lease with keys gets its own revision. A lease with no keys consumes no deletion revision. `LeaseRevoke` returns the deletion revision, or the current revision if it deleted no keys.

## Example

```bash
export ETCDCTL_ENDPOINTS=localhost:3379
lease=$(etcdctl lease grant 60 | awk '{print $2}')

# Attach keys to the lease
etcdctl put /session/client-1 alive --lease="$lease"
etcdctl put /session/client-1/meta data --lease="$lease"

# Renew once, then inspect the attached keys
etcdctl lease keep-alive --once "$lease"
etcdctl lease timetolive --keys "$lease"

# Delete both keys by revoking the lease
etcdctl lease revoke "$lease"
```

## Use Cases

- **Session management** — Track active client sessions via heartbeats. If a client stops sending keep-alives, its session keys are automatically cleaned up.
- **Service discovery** — Register services with a lease. Unhealthy services that stop renewing are automatically removed from the registry.
- **Ephemeral configuration** — Store temporary state that should not persist beyond a session.

See the [etcd Lease API documentation](https://etcd.io/docs/v3.5/learning/api/#lease-api) for full protocol details.
