# Concepts

This document explains the key concepts used in Dovetail.

## Key-Value Model

Dovetail stores data as key-value pairs:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Key-Value Store                                 │
│                                                                         │
│   Key (bytes)                              Value (bytes)                │
│   ─────────────────────────────────────────────────────────────         │
│   /registry/pods/default/nginx      →     { pod spec JSON }            │
│   /registry/pods/default/redis      →     { pod spec JSON }            │
│   /registry/services/default/api    →     { service spec JSON }        │
│   /config/app/settings              →     { configuration }            │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Keys

- Keys are arbitrary byte sequences
- Hierarchical naming is conventional (using `/` as separator)
- Keys are lexicographically ordered
- Maximum key size: 64KB

### Values

- Values are arbitrary byte sequences
- No interpretation by Dovetail (opaque blobs)
- Maximum value size: 1MB (configurable)

### Operations

| Operation | Description |
|-----------|-------------|
| **Put** | Create or update a key-value pair |
| **Get** | Retrieve a single key |
| **Range** | Retrieve a range of keys (prefix or interval) |
| **Delete** | Remove a key or range of keys |
| **Txn** | Atomic compare-and-swap transaction |

## Revisions

Every modification in Dovetail is assigned a **revision number**—a globally unique, monotonically increasing integer.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Revision Timeline                                │
│                                                                         │
│  Time ──────────────────────────────────────────────────────────────►   │
│                                                                         │
│  Rev 1: Put /foo = "a"                                                  │
│  Rev 2: Put /bar = "b"                                                  │
│  Rev 3: Put /foo = "c"                                                  │
│  Rev 4: Delete /bar                                                     │
│  Rev 5: Put /baz = "d"                                                  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Revision Types

Each key tracks multiple revision values:

| Revision Type | Description |
|---------------|-------------|
| **Revision** | The global revision at which this event occurred |
| **CreateRevision** | The revision when this key was first created |
| **ModRevision** | The revision when this key was last modified |
| **Version** | Count of modifications to this key (starts at 1) |

### Example

```
Put /foo = "a"  (rev 1)
  → CreateRevision=1, ModRevision=1, Version=1

Put /foo = "b"  (rev 5)
  → CreateRevision=1, ModRevision=5, Version=2

Delete /foo     (rev 8)
  → CreateRevision=1, ModRevision=8, Version=3

Put /foo = "c"  (rev 10)  # Re-creating the key
  → CreateRevision=10, ModRevision=10, Version=1
```

### Historical Reads

You can read data at a specific revision:

```bash
# Current state
etcdctl get /foo

# State at revision 5
etcdctl get /foo --rev=5
```

## Watches

Watches provide real-time notifications when keys change.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Watch Flow                                     │
│                                                                         │
│   Client                                                Dovetail        │
│     │                                                      │            │
│     │──── Watch /foo/* ──────────────────────────────────►│            │
│     │                                                      │            │
│     │◄─── Created (watch ID) ─────────────────────────────│            │
│     │                                                      │            │
│     │                        [time passes, changes occur]  │            │
│     │                                                      │            │
│     │◄─── Event: Put /foo/bar = "x" (rev 10) ────────────│            │
│     │◄─── Event: Put /foo/baz = "y" (rev 11) ────────────│            │
│     │◄─── Event: Delete /foo/bar (rev 12) ───────────────│            │
│     │                                                      │            │
└─────────────────────────────────────────────────────────────────────────┘
```

### Watch Patterns

| Pattern | Description | Example |
|---------|-------------|---------|
| **Exact** | Single key | `/foo/bar` |
| **Prefix** | Keys with prefix | `/foo/` (matches `/foo/bar`, `/foo/baz`) |
| **Range** | Key interval | `[/foo/a, /foo/z)` |

### Watch Options

| Option | Description |
|--------|-------------|
| `start_revision` | Replay events from this revision |
| `progress_notify` | Send periodic progress updates |
| `prev_kv` | Include previous value in events |
| `filters` | Filter by event type (PUT, DELETE) |

### Event Types

| Type | Description |
|------|-------------|
| **PUT** | Key created or updated |
| **DELETE** | Key deleted |

### Historical Replay

Watches can replay events from a past revision:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     Watch with start_revision                            │
│                                                                         │
│  Revision:    1    2    3    4    5    6    7    8    9   10            │
│  Events:      P    P    D    P    P    P    D    P    P    P            │
│                              ▲                                          │
│                              │                                          │
│               start_revision=4                                          │
│                              │                                          │
│  Received:                   ├─── P ─── P ─── P ─── D ─── P ─── ...    │
│                              │                                          │
│                    Historical│ Real-time                                │
│                              │                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

## Leases

Leases provide TTL-based key expiration.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Lease Lifecycle                                 │
│                                                                         │
│   1. Grant Lease                                                        │
│      └── LeaseGrant(TTL=60s) → lease_id=123                            │
│                                                                         │
│   2. Attach Keys                                                        │
│      └── Put(/foo, "bar", lease=123)                                   │
│      └── Put(/baz, "qux", lease=123)                                   │
│                                                                         │
│   3. Keep Alive (before TTL expires)                                    │
│      └── LeaseKeepAlive(123) → TTL refreshed                           │
│                                                                         │
│   4. Lease Expires or Revoked                                           │
│      └── Keys /foo and /baz are deleted                                │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Lease Operations

| Operation | Description |
|-----------|-------------|
| **LeaseGrant** | Create a new lease with TTL |
| **LeaseRevoke** | Delete a lease and all attached keys |
| **LeaseKeepAlive** | Refresh the lease TTL |
| **LeaseTimeToLive** | Query remaining TTL and attached keys |

### Use Cases

- **Session management**: Client sessions with heartbeat
- **Distributed locks**: Auto-release on client failure
- **Service discovery**: Auto-deregister unhealthy services
- **Ephemeral data**: Temporary configuration or state

### Example

```bash
# Grant a 60-second lease
lease=$(etcdctl lease grant 60 | awk '{print $2}')

# Put with lease
etcdctl put /session/client-1 "alive" --lease=$lease

# Keep alive (in a loop)
etcdctl lease keep-alive $lease

# Key is deleted when lease expires or client stops keeping alive
```

## Namespaces

Namespaces provide data isolation for multi-tenancy.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       Multi-Tenant Architecture                          │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                      PostgreSQL Database                          │  │
│  │                                                                   │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐               │  │
│  │  │ Namespace:  │  │ Namespace:  │  │ Namespace:  │               │  │
│  │  │  "prod"     │  │  "staging"  │  │  "dev"      │               │  │
│  │  │             │  │             │  │             │               │  │
│  │  │  /foo = a   │  │  /foo = x   │  │  /foo = 1   │               │  │
│  │  │  /bar = b   │  │  /bar = y   │  │  /bar = 2   │               │  │
│  │  └─────────────┘  └─────────────┘  └─────────────┘               │  │
│  │                                                                   │  │
│  │  Same keys, completely isolated data                              │  │
│  └───────────────────────────────────────────────────────────────────┘  │
│                                                                         │
│  Dovetail Instance                                                      │
│  └── --namespace=prod (one namespace per instance)                      │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Namespace Properties

- Each Dovetail instance serves one namespace
- Namespaces share PostgreSQL tables but have isolated data
- Namespace is specified at server startup
- Namespace names: alphanumeric plus hyphens

### Creating Namespaces

Namespaces are created implicitly when a Dovetail instance starts. Use `dovetail-ctl` for management:

```bash
# List namespaces
dovetail-ctl --postgres-dsn="..." namespace list

# Create namespace
dovetail-ctl --postgres-dsn="..." namespace create my-namespace

# Delete namespace (removes all data!)
dovetail-ctl --postgres-dsn="..." namespace delete my-namespace
```

## Transactions

Transactions enable atomic compare-and-swap operations.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       Transaction Structure                              │
│                                                                         │
│   Txn {                                                                 │
│     Compare: [                                                          │
│       { key=/foo, version=5, result=EQUAL }     // if version == 5     │
│     ],                                                                  │
│     Success: [                                                          │
│       Put(/foo, "new-value"),                   // then: update        │
│       Put(/bar, "related-value")                //       and this      │
│     ],                                                                  │
│     Failure: [                                                          │
│       Get(/foo)                                 // else: read current  │
│     ]                                                                   │
│   }                                                                     │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Compare Targets

| Target | Compares |
|--------|----------|
| **VERSION** | Number of modifications to key |
| **CREATE** | CreateRevision of key |
| **MOD** | ModRevision of key |
| **VALUE** | Actual value of key |
| **LEASE** | Lease ID attached to key |

### Compare Results

| Result | Meaning |
|--------|---------|
| **EQUAL** | Target equals compare value |
| **NOT_EQUAL** | Target differs from compare value |
| **GREATER** | Target is greater than compare value |
| **LESS** | Target is less than compare value |

### Example: Atomic Counter

```bash
# Read current value
current=$(etcdctl get /counter --print-value-only)

# Increment atomically (compare-and-swap)
etcdctl txn <<EOF
compare:
  value("/counter") = "$current"

success:
  put /counter "$((current + 1))"

failure:
  get /counter
EOF
```

## Compaction

Compaction removes historical data to reclaim storage.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Compaction                                       │
│                                                                         │
│  Before Compaction:                                                     │
│  ┌────┬────┬────┬────┬────┬────┬────┬────┬────┬────┐                   │
│  │ r1 │ r2 │ r3 │ r4 │ r5 │ r6 │ r7 │ r8 │ r9 │r10 │                   │
│  └────┴────┴────┴────┴────┴────┴────┴────┴────┴────┘                   │
│                                                                         │
│  Compact(revision=5)                                                    │
│  ─────────────────────                                                  │
│                                                                         │
│  After Compaction:                                                      │
│  ┌─────────────────────────────┬────┬────┬────┬────┬────┐              │
│  │         COMPACTED           │ r6 │ r7 │ r8 │ r9 │r10 │              │
│  │     (data removed)          │    │    │    │    │    │              │
│  └─────────────────────────────┴────┴────┴────┴────┴────┘              │
│                                                                         │
│  • Reads at revision ≤ 5 return ErrCompacted                            │
│  • Latest values preserved (for current state queries)                  │
│  • Watch cannot start before revision 5                                 │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Compaction Behavior

- Historical events at or before compaction revision are deleted
- Latest value for each key is preserved
- Reads at compacted revisions return error
- Watches cannot start before compacted revision

### Automatic vs Manual

| Mode | Description |
|------|-------------|
| **Manual** | Call `Compact(revision)` explicitly |
| **Periodic** | Configure automatic compaction interval |

## Next Steps

- [Getting Started](getting-started.md) - Installation and quick start
- [Architecture Overview](architecture/overview.md) - How Dovetail works
- [Data Flow](architecture/data-flow.md) - Request processing details
