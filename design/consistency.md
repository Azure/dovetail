# Revision consistency and fencing

A PostgreSQL commit and a client-visible revision are different milestones. A
writer can commit revision 42 while 41 is still in flight. Returning 42 as a
read boundary at that point could let a subsequent commit change what a reader
sees at the same revision. Dovetail instead publishes a **visible prefix**:
no writer can add another event to that prefix. Some numbers in it may have
no events.

```text
                         PostgreSQL
        claim → epoch barrier → reservation → ready leader
                                     │
                         allocate revisions
                                     │
                  guarded transaction attempts
                        │                    │
             committed or aborted       outcome unknown
                        │                    │
               record completions       retire authority
                        │                    │
             publish closed prefix      new epoch barrier
                        │
                observers → reads and watches
```

## Acquiring authority

The [revision runtime](../server/revision_runtime.go) requires initialized
fencing metadata, even for a single server. See [offline initialization](../docs-site/docs/operations/revision-fencing.md).
The [controller](../server/revision_controller.go) observes durable state and
manages claims, heartbeats and recovery. A claim identifies a candidate, not
permission to serve as a ready leader. An unowned or expired claim can be
acquired by another instance. Reacquisition by the same owner also increments
the claim ID. Acquiring a claim closes admission in the same transaction.
Followers [route selected RPCs](server.md#request-routing) to the ready leader.

During [activation](../backend/postgres/revision_fencing.go), the coordinator
establishes a write barrier on the epoch row, verifies the claim and closed
admission, and reads the predecessor's `reserved_through`. The new floor is
at least 1 and covers that **entire reservation**, not just the last published
revision or the largest event found in the database. The activation transaction
installs the new epoch and owner, reserves a block, sets the visible boundary
to the floor and opens admission. Publishing readiness is a separate step.

For example, if the previous owner reserved through 100 but only published
through 80, the next owner starts allocating at 101. The barrier prevents an
old guarded writer from committing later into that retired range. Committed
events in it are covered by the new floor; unused numbers are not recycled.
On a fresh database the initial floor is 1 and the first reservation starts at 2.

## Writing within an epoch

The [fenced sequencer](../server/fenced_revision_sequencer.go) hands out
revisions within durable reservations. Extending the reservation updates
`revision_allocator`; it does not make those revisions visible. A write uses
an epoch/owner token. The PostgreSQL transaction guard checks authority and
coordinates with activation. This assumes that all writers participate in the
protocol; direct SQL changes are not covered.

[Prepared transactions](../backend/postgres/revision_preparation.go) record
the results of reads, including missing rows. Before sending mutations, the
backend checks the epoch guard, revalidates those observations and checks the
commit prerequisites. When writers share the epoch guard, the commit plan
retains per-key advisory locks. The guard fences takeover; it does not by
itself serialize those writers with one another.

The [command executor](../server/revision_commands.go) retries only eligible
errors after a definitive abort, within its retry budget. For example, a
changed observation can require a fresh attempt with new reads and revisions.
Unknown commit outcomes trigger recovery rather than automatic replay or an
assertion that nothing was written.

## Publishing and observing revisions

`MarkComplete` merges completed intervals. Definitively aborted allocations
can close gaps without creating events. If 42 completes before 41, the
visible boundary can stay at 40 until 41 also completes. A single publication
can then cover both. Publication checks the epoch, owner and reservation bound
and updates `revision_watermark` in PostgreSQL. Prepared writes can use
`synchronous_commit=off`; watermark publication uses `synchronous_commit=on`.
The command path waits for visibility before returning successful results.
A [finalization failure](../server/revision_completion.go) returns `Unavailable`
with the application outcome. For example, `application_outcome=committed`
can accompany a visibility failure. A timeout or error after commit does not
prove the mutation was rolled back.

[Read revision acquisition](../server/read_revision.go) performs an observer
barrier for a linearizable read on either leader or follower. Serializable
reads can reuse validated observer state and may lag. Both require active
fencing state. The visible revision bounds what reads and watches can serve;
compaction separately limits how far back they can go.

## Recovery and shutdown

A stalled allocation or a failed publication can cause the sequencer to retire
the term and request controller recovery. Elapsed time alone is not proof of
an abort. Recovery uses a new claim and epoch barrier, not a timer that declares
missing transactions successful. Leadership changes can interrupt requests.

During [shutdown](../server/revision_drain.go), the server stops admitting new
work before sealing completion admission. This lets existing operations finish
while the controller and pools are still available. Cancellation after the
30-second drain grace does not determine the outcome of a commit. Draining one process
does not stop writers on other instances.
