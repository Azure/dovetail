# Revision Fencing

Feature discovery is read-only, including on live clusters. Optional
`pg_stat_statements`, `pgstattuple`, `system_stats`, and `pg_repack` extensions
must be provisioned by the operator during offline maintenance when needed.
Absent extensions degrade optional metrics; discovery never installs them.

Shutdown first closes external admission and Store operation admission. Already
admitted guarded metadata, command groups, and lease mutations retain their
original contexts and tokens through COMMIT and completion/retirement. They get
one 30-second admission-drain grace before forced cancellation. This grace is
not a total shutdown bound or a recovery-time guarantee: native operation and
cleanup deadlines still apply, and shutdown joins remaining work before closing
pools. External cancellation is never removed or treated as proof of an abort.

During drain, the intra-cluster completion, state, and recovery RPCs remain
available and hold Store operation permits until their backend handlers return;
new allocation RPCs are rejected. Shutdown first waits for zero active operations,
then seals completion admission and rechecks the current drain channel. A
completion admitted between these steps is included in the second wait, using
the remaining time on the same 30-second deadline, not a fresh grace. After
both waits (or grace expiry), the
transports stop, including idle Watch/KeepAlive receives, and worker/request joins
finish. Registry cleanup may enter only a stopped Store with no active operations,
while the controller and pools remain live. Controller and pool shutdown follow.
If authority is already lost, cleanup returns an explicit deferred-to-TTL error
rather than reporting successful removal. Simultaneous cluster shutdown still
requires operator quiescence; this local gate does not drain remote allocations.

Fenced `Store.BeginLease` is internal-only and requires an existing live permit
for that same Store. Its outer operation must retain the permit through COMMIT,
rollback, and outcome cleanup; a standalone BEGIN cannot safely own that lifetime.

Runtime tests use separate `Transactions`, `Recovery`, and `Offline`
subtests, each with its own database and 60-second context from before setup.
The aggregate test may exceed 60 seconds; production operation budgets are
unchanged. The offline test closes all servers before opening maintenance pools.

Dovetail requires initialized revision-fencing metadata before serving traffic.
There is no unfenced startup mode, including for an empty database. Every process
uses durable epoch/owner tokens; follower startup never allocates revisions or
reconstructs the visible prefix from `MAX(kv_events.revision)`.

## Offline Initialization

1. Stop **all** Dovetail instances, including old binaries, and all other database
   writers. Disable automatic restarts and deployment reconciliation during the
   maintenance window. Prevent old processes from reconnecting.
2. Verify the stopped processes and database sessions using your deployment and
   database administration tools. This must cover every host and writer identity.
   Local pool statistics alone cannot establish global quiescence.
3. Run `dovetail-ctl db fencing-init --dsn="$DOVETAIL_POSTGRES_DSN" --confirm-offline`.
4. Start only fencing-capable Dovetail binaries. Do not restart older binaries
   against this database.

Dovetail resolves the schema its tables live in, through the role's
`search_path`, when it starts and again until it observes fencing active; it
does not re-resolve on every transaction. Restart Dovetail after changing the
role's `search_path` or creating, moving or dropping tables in its schemas.

`--confirm-offline` is an **operator attestation**, not an automated proof that
writers are stopped. Initialization checks an already initialized database
without resetting its epoch or allocator. `--dry-run` performs no connection or
metadata change, but it still requires `--confirm-offline`. Initialization uses a separate 21-statement bootstrap budget;
runtime control operations use 16 statements.

An empty database starts at a **durable minimum revision of 1**, matching etcd;
its first write receives revision 2. Bootstrap persists the maximum of 1 and all
existing event, latest-row, watermark, compaction, and legacy-sequence high-water
marks in the same transaction. This is persisted revision state, not a response
header adjustment, and positive high-water marks are never lowered.

For already initialized zero-cap metadata, `fencing-init` only checks state;
it does not rebootstrap or reset it. Normal epoch activation establishes the
write barrier, verifies the closed claim, then persists a floor of
`max(1, predecessor reserved-through)`. A positive predecessor reservation is
retired in full even when its visible watermark is zero. The controller refuses
to announce readiness for an activated zero floor or visible prefix. Bootstrap
and activation statement budgets and timeouts are unchanged. Roll out this
behavior through coordinated maintenance; do not mix older and updated binaries.

This revision still has the independently tracked duplicate etcd protobuf
registration issue in `dovetail-ctl`. Until that issue is fixed, invoke the CLI
with `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` in its environment, as the
repository Makefile does. This is a workaround, not a protobuf compatibility fix.

## Runtime Limits

The dedicated control pool has exactly two connections and zero minimum warm
connections. Those two connections are **inside**, not in addition to,
`--postgres-max-connections`. A total budget of 497 leaves 495 for write, read,
watch, and lease pools. Explicit pool overrides are checked together with the
control pool against that total; the watch pool is counted once.
The 497-connection profile is 131 write, 147 shared read, 49 watch, 168 lease,
and 2 control connections.

Defaults are a 5-second heartbeat, a 15-second leadership lease, a 5-second
control-operation timeout, 30-second transaction statement/idle timeouts, and a
20-millisecond durable discovery interval. The existing heartbeat, lease, and
watermark interval flags and environment variables configure these intervals.
Invalid timing combinations fail startup rather than weakening fencing.
Fenced transactions set `synchronous_commit` themselves, regardless of pool
defaults. Watermark publication, reservation, activation, maintenance, leases
and other guarded metadata commit with `synchronous_commit=on`. Prepared
revision writes commit with `synchronous_commit=off`: clients observe and are
acknowledged for them only through a later watermark publication, which commits
synchronously after them, and PostgreSQL flushes WAL in order, so that
publication makes the write durable first. A PostgreSQL crash can therefore lose
only writes that were never published or acknowledged (their clients saw an
error), never an acknowledged write. The verified 30-second statement timeout of
fenced transactions also bounds physical compaction; legacy compaction
timeout/work-memory settings do not weaken it.

The existing intra-cluster address and TLS configuration are retained. The
fenced revision service is bound before a candidate publishes readiness. KV
writes are forwarded to the ready leader; lease renewals use the discovered
token and a guarded transaction. Old term workers retain their old token.

A write attempt captures one immutable handle before allocation or preparation.
Definitive abort retries use new revisions and new observations under that same
handle. Unknown outcomes retire the term, never mark the allocation complete,
and never automatically replay the mutation. Success requires an acknowledged
completion and observation of the durable contiguous prefix. An `Unavailable`
response after COMMIT does not prove that the mutation was absent.

Reservation, watermark publication, and guarded metadata operations retry whole
transactions only for a definitive aborted outcome with SQLSTATE `40001` or
`40P01`. They allow at most ten attempts with 10ms backoff inside one five-second
operation deadline (or the caller's shorter deadline), retaining the original
token and verifying its active/open/ready state before retry. Unknown COMMIT
outcomes are never retried, even if a nested cause contains a retryable SQLSTATE.
Completion errors preserve the application outcome separately from publication
failure and cannot trigger application replay. Stuck-allocation diagnostics
include oldest age, visible revision, publication target and publication activity;
the detection threshold is unchanged.

Stuck-allocation detection scans accepted completion intervals and only ages
genuinely incomplete revisions using their original allocation timestamps.
Accepted completions awaiting publication are not holes; higher uncompleted
revisions still trigger the ordinary stuck threshold. Each publication has a
separate fixed deadline of at most five seconds, shortened by the caller's
deadline. Cancellation or expiry retires the captured term independently of the
database call returning. Visibility advances only on a current-term ACK strictly
before that deadline. A completion waiting for the completion gate is not yet
accepted and receives no protection from this rule.

Activated keepalive RPCs submit one metadata retry group per received keepalive;
exhaustion does not start a new group or capture a new token. Fenced COMMIT
preflight-failure cleanup uses the caller's remaining context and discards a
session if rollback cannot finish within it, without creating a fresh five-second
cleanup allowance. Completion gRPC status reports a sanitized phase and
application-outcome enum. Remote publication SQLSTATE details are still not
preserved across the existing RPC status boundary; local diagnostics retain the
original cause. No new wire error-detail protocol is introduced.

Before fenced event DML, the commit plan checks that each key's stored
`mod_revision` is below its minimum event revision in the batch. An unchanged
preread alone cannot authorize an older allocation. Transaction Range operations
use the enclosing tracked preparation reader, including complete key predicates
for phantom validation, and overlay buffered writes for latest reads. Historical
reads do not overlay buffered writes. Lease expiry requires every target to be
expired at transaction time, and every conditional delete must affect one row;
otherwise the complete batch rolls back before COMMIT.

Programmatic `ReleaseLeadership` permanently relinquishes candidacy for that
process while keeping its observer and follower forwarding available. `Close`
remains the separate resource-shutdown operation.

The fenced command queue isolates every Txn and every non-point DeleteRange in
its own segment. Independent Put and point-delete commands retain arrival order
in batches of at most 4096. Segments share one immutable term handle and execute
sequentially through COMMIT, completion acknowledgment, and durable visibility
before the next allocation. Atomic Txn commands are never split.

Within accepted nested transactions, fenced range deletes merge SQL candidates
with buffered puts and deletes, sort by key bytes, and then apply the configured
delete cap. Pending leased keys use a tracked SQL transaction-time liveness
check; renewals invalidate preparation even when the lease stays live. Delete
responses describe the transaction-current value, while watch predecessors
describe pre-transaction history. Shared watch predecessor records remain owned
by the poll batch until all event consumers and frames have been built.

## Restore And Reset

Online restore is rejected before accepting the upload. Stop all instances and
writers and use:

```sh
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot restore snapshot.db \
  --dsn="$DOVETAIL_POSTGRES_DSN" --force --confirm-offline

GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db reset \
  --dsn="$DOVETAIL_POSTGRES_DSN" --force --confirm-cluster-id=CLUSTER_ID --confirm-offline
```

The maintenance operation durably closes admission and establishes a new epoch
before replacing data. Import and revision metadata updates commit together.
An import failure rolls back data replacement and leaves admission closed.
Restore and reset preserve a monotonic revision floor at least as high as the
previous reservation and imported revision/compaction bounds. Reset does not
rewind revisions to zero. Restart clients and watches after maintenance; do not
expect existing watch history to survive a restore or reset.
The import transaction verifies `synchronous_commit=on` before its epoch guard
and data replacement, even on pools with a relaxed session default. Event-ID
sequence advancement uses PostgreSQL's nontransactional sequence semantics:
an aborted import may leave gaps, but does not rewind the sequence.

The four engine-specific development compose stacks include a one-shot
`fencing-init` service before Dovetail. Use these only with their isolated local
databases and all writers stopped. Their dependency ordering is not proof that
an externally started old process is absent. Engine-specific integration and
Kubernetes tests remain required before deployment.
