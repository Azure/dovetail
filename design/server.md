# Server internals

## Request routing

The [public server](../server/server.go) registers KV, Watch, Lease, Cluster
and Maintenance handlers. These are not all complete etcd services; see the
[API reference](../docs-site/docs/developer-guide/etcd-api.md) for limits.

The [unary forwarding interceptor](../server/leader_forward.go) applies these
rules on a follower:

| Request | Destination |
| --- | --- |
| `Put`, `DeleteRange`, `Txn`, `LeaseGrant`, `LeaseRevoke` | Ready leader, including a `Txn` whose selected branch only reads |
| Unary `Range` at revision zero matching a canonical Kubernetes prefix, with `count_only` or a positive limit | Ready leader, where the prefix count optimization is available |
| Other unary requests | Local handler |

A forwarded request that reaches another follower fails with `Unavailable`
rather than looping. `RangeStream`, `Watch` and `LeaseKeepAlive` are streaming
calls, not forwarded by this unary interceptor.

## Writes and transactions

The [command queue](../server/command.go) distributes work across executors.
A queue batch is not necessarily one PostgreSQL transaction. The
[fenced batch path](../server/revision_commands.go) divides it into segments
based on command footprints and completion limits. For example, a range delete
is isolated. A transaction using only eligible point operations can share a
segment if other commands do not touch its keys. A command error that aborts a
shared segment can lead to retrying the commands individually.

A `Put` creates a new key version. `DeleteRange` selects matching keys within
the configured limit and records tombstones. A [Txn](../server/txn_handlers.go)
evaluates comparisons and executes the selected branch; nested operations reuse
the enclosing transaction and revision. The backend writes events, latest-key
metadata and affected lease mappings together. After commit and completion,
the executor can release key ownership and its in-flight slot while waiting for
[revision visibility](consistency.md) before replying.

[Lease handlers](../server/lease.go) use a separate batcher for grants and
renewals. [Revocation and expiry](../server/revision_leases.go) coordinate
ownership of attached keys and issue deletions under the revision protocol.
Lease expiration is worker-driven, not a synchronous callback at the TTL boundary.

## Reads and connection pools

The [PostgreSQL backend](../backend/postgres/backend.go) budgets connections
for reads, writes, watches, leases and revision control. The read pool can be
sharded. Pool capacity and query admission limit concurrency; unrelated clients'
range requests are not combined into one SQL batch.

A [unary range](../server/kv_handlers.go) uses a request-scoped read boundary.
The query depends on the key interval, revision, count, projection, filters and
ordering. Latest metadata comes from `kv_latest`; values come from `kv_events`.
For example, if a [point lookup](../server/range_query.go) finds a committed
version ahead of the visible boundary, it asks for the event at the boundary
instead. A missing event or tombstone there means the key is absent.
The backend also has [direct range paths](../backend/postgres/range_direct.go)
that can encode results without constructing a full response object per row.

[RangeStream](../server/range_stream.go) reads pages at one logical revision
in ascending key order. It releases database resources between pages rather
than holding a snapshot across a network send. Cancellation, deadlines or
compaction can interrupt a stream after the client has received rows.

## Watch delivery and compaction

[Watch creation](../server/watch.go) establishes a start boundary and registers
the watch. A default start allocates a fence and delivers changes after the
start boundary. A positive start revision is inclusive. Historical replay reads
matching events from PostgreSQL. A shared [tailer](../server/watch_tailer.go)
scans visible events in `(revision, event_id)` order for live delivery. A slow
watch can require separate catch-up reads. Multiple events can share a revision;
a cursor must not skip the rest of a revision at a page boundary.

[Compaction](../server/store.go) persists the new boundary and broadcasts it.
When peer acknowledgement is enabled, the caller waits for live peers to apply
the boundary and can receive an error after persistence. Physical cleanup is
[separate](../server/compact.go). Automatic advances account for local watch
bounds; an explicit `Compact` request is not capped by those watches.
