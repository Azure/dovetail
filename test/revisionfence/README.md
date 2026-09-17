# Revision Fence Primitive Contract

## Prepared Reader Tests

The separate production-core tests in `backend/postgres` exercise
`RevisionPreparationReader` under the requirement that **all logical writers
participate in the same revision-fencing protocol**. Their renewal, lease-creation,
and range-phantom actors use the same token and commit under the epoch guard.
On native READ COMMITTED engines, guarded observation replay detects changes.
On snapshot-mapped engines, acquiring the guard can instead produce SQLSTATE
`40001`. Either result qualifies only with an authoritative `RevisionOutcomeAborted`
receipt, matching transaction outcome, nil result, and absence of the attempted
sentinel mutation. Unknown outcomes, arbitrary errors, and other SQLSTATEs do not
qualify. An unrelated same-token writer may leave preparation successful or cause
a definitive `40001`; it must not cause an observation-changed assertion when the
observed lease is unchanged.

`TestRevisionLeaseAliveUnfencedInterferenceDiagnostic` intentionally uses raw SQL
after preparation and reports its outcome without making a portable safety claim.
Fencing cannot protect against a logical writer that bypasses the protocol,
including an unfenced write after guarded validation on native READ COMMITTED.
These tests neither change isolation settings nor qualify out-of-protocol writers.

Trigger fault injection is gated by read-only `Features().Flavor`, not the version
banner. Vanilla PostgreSQL runs all six guard/body/deferred-COMMIT cases. Citus and
Yugabyte run the four ordinary guard/body cases; only their two deferred constraint-
trigger COMMIT cases are skipped. CockroachDB and unknown flavors skip this trigger
fixture, not the remaining core safety tests. This documents fixture support,
not completion of the caller-owned live-engine matrix.

This external integration-test subpackage imports only the standard library,
pgx, and testify. It does not import the server, backend, or parent `test`
package and does not exercise a production API or migration. The three existing
`LegacyUnsafe` test files elsewhere in the repository remain separate: their
passing results reproduce unsafe behavior, not a fencing guarantee.

## Running

The caller provisions the database and supplies both environment variables:

- `DOVETAIL_REVISION_FENCE_DSN`: a pgx DSN for an isolated test database/user.
- `DOVETAIL_REVISION_FENCE_ENGINE`: exactly `postgres`, `citus`, `cockroach`, or `yugabyte`.

Run one engine at a time with externally supplied credentials (do not put secrets
in recorded commands):

```bash
CGO_ENABLED=0 go test ./test/revisionfence -run '^TestRevisionFenceContract$' -v -count=1 -timeout=10m
```

No database is contacted in `-short` mode or when both variables are absent.
Partial configuration, an invalid engine/DSN, connection/DDL failure, and engine
identity mismatch fail, not skip. Default error diagnostics expose only metadata, error class or
SQLSTATE, not raw parser/server/connection messages or DSNs. Observed engine
version, isolation labels, and selected non-secret settings are logged.

Compile/short-mode validation and focused static analysis:

```bash
CGO_ENABLED=0 go test ./test/revisionfence -short -v -count=1 -timeout=10m
CGO_ENABLED=0 go vet ./test/revisionfence
```

`TestRevisionFenceErrorClassification` runs without a database, including in
short mode, and checks redaction and the narrow optional capability classifier.

The account must be able to create a schema owned by `CURRENT_USER`, create
ordinary persistent tables in it, set the required session/local timeout
parameters, and drop that schema. Each probe/scenario owns a random UUID schema
and four dedicated connections: old writer, takeover/new writer, observer, and
heartbeat. All table references are schema-qualified and quoted. Cleanup rolls
back outstanding transactions, closes all four case sessions, then drops only
the owned schema using a fresh connection and bounded cleanup contexts. There are no
test-created workers, pools, background services, container operations, or
shared application resources. Cases intentionally run serially to bound load.

## Matrix

The test is `TestRevisionFenceContract/<guard>/<policy>/<scenario>`.

| Dimension | Values |
| --- | --- |
| Engine | postgres, citus, cockroach, yugabyte (separate caller runs) |
| Guard | shared, real_update |
| Policy | default (bare BEGIN), read_committed (explicit request) |
| Scenarios | Capability, LateToken, LateTokenTransactionAlreadyBegun, RetainedGuardMutationStaged, RetainedGuardMutationDelayed, HeartbeatIndependent, AbandonedWriterIdleTimeout, StatementTimeoutWithGuard |

`shared` consumes `SELECT ... FOR SHARE` and checks the captured epoch and owner.
`real_update` conditionally increments a real `conflict_counter` column and
checks `RETURNING epoch, owner`. It is not a no-op update. Takeover conditionally
increments the epoch and counter, changes the owner, verifies the returned row,
and commits before it is considered successful. The primary-key predicate makes
`RETURNING` at most one row; a missing row fails takeover.

Both guards are required on PostgreSQL and Citus. `real_update` is required on
CockroachDB and YugabyteDB. Their shared guard is attempted in a separate
`Capability` subtest: only SQLSTATE `0A000` with narrowly recognized shared-lock
unsupported/disabled server text is recorded as `UNSUPPORTED` and skipped.
Unknown errors fail. An accepted shared guard runs every safety/recovery case;
unsafe behavior cannot be reclassified as unsupported. A capability probe is
not a qualification. Required real-update cases run regardless of optional
shared capability results.

Engine detection checks CockroachDB/YugabyteDB before PostgreSQL substrings and
reads `pg_catalog.pg_extension` for Citus without creating an extension. Citus
tables are ordinary coordinator-local tables, never distributed/reference tables.
In the original contract, `SHOW transaction_isolation` runs inside every actual transaction. Reported
READ COMMITTED may be remapped on CockroachDB/YugabyteDB; its label alone does
not verify semantics. Available shared/durable-locking and Yugabyte isolation/
wait-queue settings are recorded without changing them. Only SQLSTATE `42704`
is treated as an absent optional setting. In the original contract,
`transaction_timeout` is an optional read-only capability observation, not an
enforced total-transaction bound. The separate lifetime matrix below makes it
mandatory and verifies its exact value.

## Assertions

- Late old tokens, including a transaction begun before takeover, must be
  rejected without mutation DML or definitively serialization-aborted. If a
  stale guard accepts the token, the test attempts the old mutation and commit
  without a repairing fresh read; a successful stale commit is `UNSAFE`.
- A retained valid guard is tested with a mutation staged before takeover and
  with a distinct-key mutation delayed until after takeover's outcome. While
  the guard is held, takeover must either fail with `55P03`/`40001`, allowing
  the old transaction to commit before a fresh takeover, or commit first and
  force the old mutation/commit to abort definitively. No old-writer retry is
  permitted. `57014` is not accepted as lock-timeout evidence.
- A separate heartbeat row can be conditionally incremented and committed
  while the old fence guard remains held. No foreign keys, triggers, sequences,
  or hidden fence-table writes couple these ordinary tables.
- An abandoned writer holds a guard and staged mutation with verified
  `idle_in_transaction_session_timeout=500ms`. Fresh takeover transactions retry
  only `55P03`, within a three-second recovery window measured from the staging
  request, and takeover must not precede the configured idle interval. No client close, cancel,
  rollback, or read on the old session occurs before takeover commits. The old
  commit must yield server SQLSTATE `25P03`; EOF/network closure alone is
  `INDETERMINATE`, even if the mutation is absent. Cleanup occurs afterwards.
- A verified `statement_timeout=100ms` cancels `pg_sleep(1)` with `57014` while
  holding a guard and staged mutation. Takeover must succeed before old-client
  rollback, and the old commit must be definitively aborted. The observed lock
  release is logged; statement timeout is not called a global lifetime bound.
- Every successful scenario verifies committed rows using fresh autocommit
  reads on the observer, then commits and observes a new-term mutation on a
  second, distinct key. This is not merely a same-key write/write-conflict test.

Every original-contract transaction verifies `lock_timeout=150ms` and `statement_timeout=2s`
before contention. Operations have five-second client contexts, each case has
a sixty-second context including startup, and cleanup has independent bounded
contexts. Missing mandatory timeout/recovery support fails; client deadlines,
network errors, and ambiguous commits are `INDETERMINATE` failures, never safety
proof. Server SQLSTATEs are checked, not arbitrary error strings. The external
ten-minute test timeout is a final run-level bound, not a database guarantee.

## Qualification Limits

Successful scenario logs use `QUALIFIED_SINGLE_NODE` (or `COORDINATOR_LOCAL`
for Citus) and include engine/version, guard, isolation policy, and scenario.
They qualify only these isolated primitive schedules on the observed deployment.
They do not assert absolute per-engine correctness, production revision-service
integration, or distributed/partition/failover safety. A shared CockroachDB
case may legitimately expose unsafe behavior and fail; that is not a passing
compatibility result. Strict recovery profiles may also fail on engines lacking
the required settings, SQLSTATE evidence, or abort semantics.

The parent runner owns live engine provisioning and the four-engine run. Full
engine validation has not been performed merely by compiling this package.
Production integration and a plan for total transaction lifetime, failover,
partitions, and distributed Citus placement remain later stages. No production
code, migrations, dependency changes, or operational changes belong here.

## Diagnostic Evidence

Only the old-writer connection's copied configuration wraps `OnPgError`. Its
recorder retains at most two metadata records: the first FATAL and the latest
event, deduplicated and in sequence order. Fields are sequence, client receipt
UTC, validated five-character SQLSTATE, allowlisted severity, fixed role `old`,
and the most recently entered known harness phase. No PgError pointer, message,
detail, hint, query, or connection address is retained. The callback does not
log or perform database/close/cancel operations. The previous handler receives
the original arguments exactly once outside the recorder lock; its return value
is preserved. With no previous handler, only case-insensitive FATAL returns false.

Old commits snapshot this metadata after Commit returns and before the operation
context is canceled. Receipt timestamps are not server occurrence timestamps;
an absent callback leaves the cause unknown. Neither callback evidence nor
commit flags change the original safety/recovery assertions or qualify an ambiguous
error. The separate lifetime matrix below uses only its original activity-error
receipt, never a late Commit receipt, for strict total-timeout cause evidence.

`DOVETAIL_REVISION_FENCE_DIAGNOSTICS=1` additionally enables a message diagnostic
only for engine `yugabyte`, guard `real_update`, policy `default`, scenario
`RetainedGuardMutationDelayed`, and only when the takeover UPDATE query returns
a PgError. It is OFF by default and does not apply to commit errors or other
cases. Only Message is normalized: controls/whitespace are flattened, URI or
password indicators suppress the entire message, and output is truncated to at
most 512 bytes on a UTF-8 boundary. Detail, Hint, InternalQuery, DSN, and raw
query arguments are never added. The original error is returned unchanged;
`XX000` is not interpreted as a particular cause or made into a passing result.

This opt-in is for the isolated, fixed synthetic fixture only. Normalization is
not a general secrets-redaction guarantee; do not enable it against production
or sensitive fixtures. Review diagnostic output before sharing it. The parent
runner owns the targeted live run; no engine qualification follows from unit
tests of this recorder or sanitizer.

Database-free diagnostic tests are `TestRevisionFenceOldErrorCallback` and
`TestRevisionFenceTakeoverDiagnostic`. A focused race run (Go requires CGO for
the race runtime; this does not change binary build settings) is:

```bash
CGO_ENABLED=1 go test -race ./test/revisionfence -short -run '^TestRevisionFence(OldErrorCallback|TakeoverDiagnostic|CommitEvidence|ErrorClassification)$' -count=1
```

## Separate Recovery Evidence

`TestRevisionFenceRecoveryEvidence` is a sibling, not a replacement for the
strict contract. It filters subtests by the configured engine; irrelevant
targets skip explicitly, without qualifying that engine or the full matrix.
The existing strict `AbandonedWriterIdleTimeout` still requires `25P03`, retained
guard tests still fail on `XX000`, shared `UNSAFE` assertions remain unchanged,
and the three `LegacyUnsafe` files and statement-timeout case are untouched.

Exact live test names for the parent runner:

- `TestRevisionFenceRecoveryEvidence/cockroach/real_update/default/TerminalAbort`
- `TestRevisionFenceRecoveryEvidence/cockroach/real_update/read_committed/TerminalAbort`
- `TestRevisionFenceRecoveryEvidence/yugabyte/real_update/default/FailedTakeoverRollback`

With an externally supplied `DOVETAIL_REVISION_FENCE_DSN`, select one engine:

```bash
DOVETAIL_REVISION_FENCE_ENGINE=cockroach CGO_ENABLED=0 go test ./test/revisionfence -run '^TestRevisionFenceRecoveryEvidence$/^cockroach$/^real_update$/^(default|read_committed)$/^TerminalAbort$' -v -count=1 -timeout=3m
DOVETAIL_REVISION_FENCE_ENGINE=yugabyte CGO_ENABLED=0 go test ./test/revisionfence -run '^TestRevisionFenceRecoveryEvidence$/^yugabyte$/^real_update$/^default$/^FailedTakeoverRollback$' -v -count=1 -timeout=2m
```

Each dedicated connection now receives a unique, fixture-UUID-derived
`application_name` before connecting (under 64 bytes, fixed role suffix).
No other existing setting, setting scope, timeout value, or callback behavior
changes. Callback records still retain only first-FATAL/latest metadata.

### CockroachDB Terminal Abort

Before setting the old session's 500ms idle timeout, the test captures old and
observer `SHOW session_id` values and verifies exactly one matching ID/application
pair for each in an independent cluster listing. It consumes the complete
`SELECT * FROM [SHOW ALL CLUSTER SESSIONS]` result without a SQL row filter.
`ALL` disables SHOW's default internal-application exclusion, whose
`application_name NOT LIKE ...` predicate also suppresses NULL node-error rows.
This does not bypass server visibility privileges. The collector dynamically maps required
`session_id`/`application_name` fields using `rows.FieldDescriptions`, discards
optional fields (including query text), and closes/checks rows before acceptance.
An optional `error` column is checked when exposed. Node-error rows with NULL or
invalid session IDs, or NULL application names, fail even when the version has
no `error` column. Unrelated valid sessions, including internal applications and
non-NULL empty application names, are checked but not retained as owned evidence. Query,
scan, iteration, missing-column, identity, and visibility failures are not ignored.
The account must be able to observe both of its own dedicated sessions.

A real old guard increments counter 0 to 1 uncommitted, then stages the old
mutation. There is no subsequent old-connection I/O until independent proof.
One fixed three-second recovery context starts before staging; every B Begin,
isolation/timeout setting/readback, UPDATE, COMMIT, and retry ROLLBACK inherits
`min(5s, remaining recovery deadline, remaining case deadline)`. Only `55P03`
from UPDATE retries in a fresh transaction, after an actual successful rollback.
COMMIT failures do not retry. Successful B COMMIT stops the takeover measurement.

Before old Commit/Close/Ping/Rollback/read, fresh complete listings must show old
absent and the exact observer still present. If visibility lags B COMMIT, reads
poll every 10ms within the original remaining recovery window. Poll delay or
elapsed wall time is never evidence of session termination. Separate bounded
five-second observation contexts check epoch 2, owner `new`, counter 1, and no
old or new mutations. Counter 1 specifically excludes an old guard commit.
Only then is old Commit invoked exactly once and required to fail. A new complete
listing and committed-state read must confirm the same absence/state afterwards.
The live `terminalAbortProof.verified` predicate requires all these observations,
identities, counters, the bounded committed takeover, and failed old Commit;
an EOF or connection-lock error cannot satisfy it alone. Proof remains pending
until the post-Commit observations pass. A fresh new writer then commits counter
2 and a distinct-key mutation with checked epoch, owner, and payload.

The label is `VERIFIED_TERMINAL_ABORT_SINGLE_NODE`, never
`StrictIdleCauseQualified`. `idle_cause=observed_25P03` is recorded only when the
original Commit error or retained callback metadata contains that SQLSTATE;
otherwise it is explicitly `unknown`. This proves only terminal abort in the
observed schedule/deployment, not its cause, a universal server timeout bound,
distributed safety, or the original strict recovery contract.

### YugabyteDB Failed Attempt

A holds the real guard uncommitted with its mutation delayed. B uses the existing
150ms lock and 2s statement settings. The new takeover helper returns the original
UPDATE error with `COMMIT-INVOKED=false`; this case requires `XX000` at that phase.
Other outcomes are `INDETERMINATE` failures, not skips or whitelisted exceptions.
The original B ROLLBACK must actually return nil (not `ErrTxClosed`) and leave
`PgConn().TxStatus()` at `I`. Before any further A I/O, the observer must read
committed epoch 1, owner `old`, counter 0, and no mutations. A blocked read fails
with bounded diagnostics; the test never moves A's commit earlier to unblock it.

A then writes without a new guard and must commit successfully; the observer
checks counter 1 and exactly one valid old mutation. Fresh B takeover must commit
epoch 2, owner `new`, counter 2 while preserving that old row. A new-term writer
must commit counter 3 and a distinct valid new key/payload. All phases check the
committed fence, counts, and mutation contents. The label is
`VERIFIED_FAILED_ATTEMPT_ROLLBACK`, with `server_timeout_guarantee=false`.
It says nothing about `XX000`'s cause or a server-enforced recovery bound. Raw
messages are not added; the existing narrow opt-in diagnostic remains unchanged
and does not apply to this sibling case.

### Database-Free Checks

The additional units are `TestRevisionFenceRecoveryContext`,
`TestRevisionFenceRecoveryTakeoverPhases`,
`TestRevisionFenceRecoveryTerminalProof`, and
`TestRevisionFenceRecoverySessionVisibility`. They cover deadline inheritance
without reset, UPDATE/COMMIT call counts and error identity, positive full proof
and one-at-a-time counterexamples, complete streaming visibility/error handling,
and redaction. No mock framework, live connection, or provisioning is needed.
The session-visibility unit also asserts the exact query constant used by the
live collector, including `ALL`; this protects query text, not live server behavior.

```bash
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go test ./test/revisionfence -short -count=1 -timeout=10m
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go vet ./test/revisionfence
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=1 go test -race ./test/revisionfence -short -run '^TestRevisionFenceRecovery(Context|TakeoverPhases|TerminalProof|SessionVisibility)$' -count=1 -timeout=2m
```

All live cases retain a 60-second case context and bounded operations/cleanup.
Live runs, provisioning, and interpretation of engine results belong to the
parent runner; unit-test success alone provides no database qualification.

## Transaction Lifetime

`TestRevisionFenceTransactionLifetime` adds six serial cases per configured
engine, using the existing DSN and engine variables. It does not iterate over
unconfigured engines, provision anything, or modify production/migration code.
The three `LegacyUnsafe` files, original contract, and separate recovery tests
are unchanged. Their unresolved strict recovery results remain unresolved.

Exact names share the prefix `TestRevisionFenceTransactionLifetime/real_update/`:

- `default/timeout500ms`
- `default/timeout1000ms`
- `default/timeout0disabled`
- `read_committed/timeout500ms`
- `read_committed/timeout1000ms`
- `read_committed/timeout0disabled`

The parent runs this command once per provisioned engine with the existing
credentials and engine selector already supplied:

```bash
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go test ./test/revisionfence -run '^TestRevisionFenceTransactionLifetime$' -v -count=1 -timeout=10m
```

### Settings and Schedule

The required setting is the actual `transaction_timeout`, NOT
`total_transaction_timeout`. Each old session executes SET and SHOW for its
500ms, 1000ms, or disabled zero value, idle-in-transaction timeout zero, and
statement timeout 2s before BEGIN. B verifies transaction timeout zero, idle
timeout zero, lock timeout 150ms, and statement timeout 2s before the phase.
The existing exact duration parser/readback assertions are used; unsupported,
unknown, or inaccurately applied required settings FAIL, including on YugabyteDB.
The observer remains in autocommit and never touches the old transaction.

CockroachDB captures old and observer `SHOW session_id` and verifies complete
initial ID/application visibility with the existing `SHOW ALL CLUSTER SESSIONS`
collector before starting the clock. The old timeout is enabled at session scope,
but no old transaction has begun yet. Optional listing columns/internal queries
are discarded; callback events unrelated to activity do not establish its cause.

One fixed three-second deadline starts immediately before A BEGIN. A uses the
requested default or explicit READ COMMITTED policy, reads actual isolation and
the initial fence, takes the real conditional UPDATE guard, verifies uncommitted
counter 1, and stages `old-distinct-key`. BEGIN, isolation, guard, counter, and
staging failures FAIL; they are not intended timeout observations. All phase
operations inherit the remaining original deadline, not a per-query 500ms client
timeout. There are no additional goroutines or concurrent old operations.

A then executes sequential `SELECT 1` operations separated by context-aware
50ms timers. Enabled cases require at least three successes and a successful
first-to-last span strictly greater than 100ms. The first activity error must
arrive in the inclusive interval `[T, T+1s]` measured from the pre-BEGIN clock;
neither bound is relaxed. No B transaction or conflicting observer state read
occurs before that first error. The disabled case instead requires an entirely
successful span of at least 1500ms measured from the first successful activity
read, then an explicit A ROLLBACK returning actual nil before any B activity.

### Cause and Proof

The activity helper captures the phase at the original call, original error,
original operation context's Err, receipt time, passive connection closed/transaction status, and first-FATAL/
latest `OnPgError` metadata before deferred operation-handle cancellation. This
does not use `scanContext`, which cancels before returning. Releasing that
completed operation's context after capture is not an explicit session cancel.
No old SQL, Commit, Rollback, Ping, Close, or session cancel is used between the
first error and independent proof. Failed proof may clean up only after the
test has failed; cleanup cannot convert it to a passing schedule.

The generic `totalCause()` predicate remains unchanged: strict cause requires
original SQLSTATE `25P04`, either on the original activity error or in its
pre-cancel activity callback snapshot. Non-CockroachDB engines still use that
predicate. Context cancellation, EOF alone, `40001`, and any later old Commit
error/callback cannot replace it.

Only this lifetime test's CockroachDB branch uses an engine-specific mapping:
the ORIGINAL returned error must be a `*pgconn.PgError` with code `57014` and
Message exactly `query execution canceled due to transaction timeout`. It must
have been captured in phase `activity`, with nil original operation-context Err
and no cancellation, deadline, EOF, unexpected EOF, or network-timeout evidence.
Case changes, prefixes, suffixes, partial matches, statement-timeout messages,
other engines/phases, and callback-only or late-Commit evidence do not qualify.
Only the static cause ID `ENGINE_MAPPED_TRANSACTION_TIMEOUT` is logged; unknown
message text is never logged. This mapping is NOT strict `25P04` qualification
and does not change `TestRevisionFenceContract`, idle/recovery tests, or `UNSAFE`
assertions. CockroachDB can abort the transaction without terminating its session.

Receipt times are client receipt times, not server occurrence times. Only safe
metadata is logged, never raw errors, DSNs, messages, or SQL from session listings.

Within the SAME original three seconds, the independent observer must first
read epoch 1, owner `old`, counter 0, and zero old/new mutations. B then performs
an actual takeover UPDATE and successful COMMIT to epoch 2, owner `new`, counter
1. Only UPDATE `55P03` retries, after an explicit rollback returning nil with
idle transaction status; COMMIT errors and all other errors are indeterminate
failures. B Commit receipt time is recorded separately from proof completion.
A fresh post-B observation must confirm counter 1 and no old/new mutations,
still before any old I/O and still inside the original deadline. Blocking the
observer past that deadline fails; the test never finishes A early to unblock it.

Immediately after the post-B state read, its epoch 2, owner `new`, counter 1,
and zero old/new mutation counts are asserted before any further old I/O.
CockroachDB then takes ONE complete fresh `SHOW ALL CLUSTER SESSIONS` snapshot,
within that same deadline. The exact observer must be present; the exact old
session may be present OR absent in that same snapshot. Missing observer,
incomplete results, mismatched IDs/applications, and duplicate owned sessions
fail using the existing parser and identity matcher. There is no wait or poll
for old-session termination, regardless of cause. The independent fence proof
establishes rollback/lock release, not session termination or timeout cause.
Unknown-cause runs can log `LIFETIME_ROLLBACK_OUTCOME` only after outcome proof.
They still strictly FAIL after all subsequent checks with `total_cause=unknown`;
known committed state cannot supply a missing or unrecognized original cause.

After independent proof, enabled cases invoke A Commit exactly once and require
an error; successful stale Commit is `UNSAFE`. The observer rechecks old absence
in mutation rows and counter 1; CockroachDB also rechecks one complete session
snapshot with the exact observer present and old either present or absent.
Both enabled and disabled cases then use the
existing new-term writer helper and verify counter 2 and the valid distinct new
key/payload. These post-proof steps have ordinary five-second operation bounds
under the original sixty-second case context; they are NOT claimed to finish
inside the three-second phase.

`LIFETIME_CASE`, `LIFETIME_FIRST_ERROR`, `LIFETIME_B`,
`LIFETIME_INDEPENDENT_PROOF`, and `LIFETIME_EVIDENCE` record settings, constants,
engine, policy, actual isolation, activity span/count, cause, and measured times.
`LIFETIME_TRACE` records the phase sequencer wired into actual fixture old I/O,
including fixture Commit and cleanup rollback/close. Passing enabled non-CockroachDB
cases use `QUALIFIED_TRANSACTION_LIFETIME_SINGLE_NODE`. CockroachDB instead uses
`QUALIFIED_ENGINE_MAPPED_TRANSACTION_LIFETIME_SINGLE_NODE`, with static cause
`ENGINE_MAPPED_TRANSACTION_TIMEOUT` and `Strict25P04Qualified=false`, never a
session-termination label. Passing zero cases use only
`QUALIFIED_DISABLED_CONTROL_ONLY`, never an indefinite-lifetime claim. Citus
remains coordinator-local. No result establishes a production, distributed,
failover, or partition guarantee or repairs a failing legacy strict profile.

### Database-Free Validation

`TestRevisionFenceLifetimeBounds`, `TestRevisionFenceLifetimeReceipt`,
`TestRevisionFenceLifetimeProof`, `TestRevisionFenceLifetimeCause`,
`TestRevisionFenceLifetimeVisibility`, and `TestRevisionFenceLifetimeTrace` exercise
deadline inheritance, exact elapsed/activity boundaries, original error identity
and pre-cancel receipt capture, late-cause rejection, expected state/counter/row
counterexamples, exact engine/phase/message mapping and contamination rejection,
present/absent session controls and invalid visibility, and positive/negative actual
operation sequencing, including forbidden cleanup and duplicate old Commit.

```bash
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go test ./test/revisionfence -short -count=1 -timeout=10m
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go vet ./test/revisionfence
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=1 go test -race ./test/revisionfence -short -run '^TestRevisionFenceLifetime(Bounds|Receipt|Proof|Cause|Visibility|Trace)$' -count=20 -timeout=2m
```

## Finite Protocol

`TestRevisionFenceFiniteProtocol` is a separate outcome profile, not a replacement
for any original contract, recovery, or transaction-lifetime assertion. In
particular, the previously observed strict YugabyteDB `transaction_timeout`
FAIL remains a FAIL; a passing finite profile cannot override it or make
`StrictTotalCauseQualified` true. Production fencing, all-engine bounded recovery,
and distributed/failover qualification remain future work.

There are 12 serial live cases per selected engine, 48 engine cases across the
four externally provisioned engines: six scenarios times two policies times
four engines. Exact names have the prefix
`TestRevisionFenceFiniteProtocol/real_update/<policy>/`, where `<policy>` is
`default` or `read_committed`:

| Scenario | Old Prefix Requests | Outcome Before B |
| --- | --- | --- |
| FiniteCompletes | 6 | Old transaction committed |
| AbandonAfterGuard | 2 | No further old I/O until independent proof |
| AbandonAfterMutation | 3 | No further old I/O until independent proof |
| AbandonAfterFirstRead | 4 | No further old I/O until independent proof |
| AbandonAfterSecondRead | 5 | No further old I/O until independent proof |
| ActiveStatementError | 4, fourth fails | Original first-read PgError `57014` required |

### Setup and Accounting

The profile reuses `newFixture`, but NEVER the existing `begin`/`beginContext`
helpers, which add isolation/settings queries and set statement timeout to 2s.
Before the pre-BEGIN clock, the new profile verifies exact session settings with
the existing SET/SHOW helper:

- A: `statement_timeout=200ms`, `idle_in_transaction_session_timeout=500ms`.
- B: `lock_timeout=150ms`, `statement_timeout=2s`, idle timeout zero.
- Observer: `statement_timeout=2s`, fresh autocommit observations.
- On A, B, and observer, `SHOW transaction_timeout` accepts only SQLSTATE `42704`
  as optional absence. If present, SET zero and SHOW zero must succeed and match
  exactly. SET/readback errors are never silently treated as absence. This
  optional enforcement rule is confined to this new profile; the strict lifetime
  profile still requires the setting, including on YugabyteDB.

For CockroachDB, old/observer session IDs and exact ID/application baseline
visibility are captured before the clock, after settings but with no old
transaction open. The existing complete `SHOW ALL CLUSTER SESSIONS` collector
is reused. No timeout settings, isolation SHOW, or other setup queries are
inserted inside the finite old transaction.

The immutable local request shape is exactly:

1. One `conn.BeginTx`, with bare default or explicit READ COMMITTED request.
2. Conditional real `UPDATE ... conflict_counter = conflict_counter + 1 WHERE
   epoch/owner ... RETURNING epoch, owner, current_setting('transaction_isolation')`.
3. One distinct-key old mutation INSERT.
4. `SELECT 1 FROM pg_sleep(0.05)`, returning exactly 1.
5. `SELECT 1 FROM pg_sleep(0.05)`, returning exactly 1.
6. One COMMIT.

The guard validates epoch/owner and captures actual isolation in the SAME
statement. Explicit READ COMMITTED must be reported on PostgreSQL/Citus;
CockroachDB/YugabyteDB may remap it to stronger reported isolation. Actual labels
are recorded, not treated as semantic proof. New-owner guard requests also
capture their own actual isolation without being counted as old requests.

`N=6` includes BEGIN, guard, mutation, both reads, and COMMIT. Partial traces have
exactly 2/3/4/5 old prefix calls; ActiveStatementError has four, including its
failing first read. Its read is `SELECT 1 FROM pg_sleep(1)` under the unchanged,
verified 200ms statement setting. The post-proof old COMMIT attempt in incomplete
cases is counted separately, not hidden inside N. Setup is outside N and outside
the phase clock. The local array validates expected shape only: it is not a
production protocol abstraction or proof by itself. Actual pgx call-site trace
entries and independent committed-state assertions are required.

Finite-bound ingredients are reported as **configuration**, `Sconfig=200ms` and
`Iconfig=500ms`, plus N. They are not measured effective server bounds. Merely
combining N statement budgets and inter-request idle budgets does not prove
server timer coverage, scheduling/transport overhead, or a universal maximum
transaction duration. This is a fixed finite experiment, NOT arbitrary
transaction TTL or a fixed production RTO.

### Fixed Phase and Proof

One deadline is `min(pre-BEGIN + 15s, fixture's original 60s deadline)`. Every
old request, B BEGIN/UPDATE/COMMIT, retry ROLLBACK, observer state/session query,
post-proof old COMMIT, new-writer request, and final observation inherits
`min(5s, remaining phase, remaining fixture)` without resetting the phase.
No phase operation falls back to `f.ctx`. Cleanup after success or failure has
the fixture's separate bounded cleanup contexts and is excluded from proof.
Transactions are registered immediately for cleanup even if later assertions
are fatal. The monotonic trace retains violations; cleanup cannot repair proof.

FiniteCompletes requires all six old requests to succeed. Before B, the observer
must see epoch 1/owner old/counter 1/one valid old mutation. B commits epoch 2,
owner new, counter 2, preserving that old row. A protected new writer then commits
counter 3 and one valid new distinct-key mutation.

Abandoned prefixes permit NO old read, write, Commit, Rollback, Ping, Close, or
session cancellation until B commits and independent proof is complete. B
retries only UPDATE `55P03`, after an actual nil ROLLBACK and transaction status
`I`, always in a fresh transaction. There is no three-attempt cap: retries may
continue through the 500ms idle interval within the same 15s phase. Other UPDATE
errors, including `40001`, `XX000`, cancellation, and client deadlines, are
INDETERMINATE failures. COMMIT errors never retry.

Before any old completion attempt, the observer must see committed epoch 2,
owner new, counter 1, no old or new mutations, and no invalid mutation rows.
This proves the old guard and any staged mutation did not commit. For abandoned
CockroachDB prefixes, a fresh complete independent session snapshot must also
show the exact old session absent and the exact observer present. ActiveStatementError
instead allows old present OR absent in the same complete snapshot: transaction
abort need not terminate the session. No session cancellation or old I/O is used
to obtain this evidence.

Only after this independent proof is sealed does incomplete A attempt COMMIT
exactly once; it must fail. The observer rechecks the same counter 1/no-old-row
state, then a protected new writer commits counter 2 and one valid new mutation.
All these post-proof steps and final observation remain inside the SAME 15s
phase. EOF alone is not proof: successful B COMMIT and every independent scalar,
row, ordering, and required visibility assertion remain mandatory.

ActiveStatementError must capture the ORIGINAL returned `*pgconn.PgError` with
`57014` on the first failing SQL, before B begins. Original operation-context Err
must be nil; cancellation, deadline, EOF, unexpected EOF, and network-timeout
contamination fail. The error/context, receipt time, passive closed/status flags,
and callback snapshot are captured before deferred cancellation of the completed
operation handle. Generic `57014` qualifies only this error/outcome contract, not
a specific timeout cause. A later Commit or callback cannot supply missing
original evidence. No raw server messages or connection details are logged.

Abandoned non-CockroachDB outcomes do NOT require `25P03`: a post-proof original
Commit PgError or retained callback can record `observed_25P03`, with its source
explicitly identified; otherwise cause stays `unknown`. Closed/context flags
remain explicit diagnostics, never inferred cause. Original strict idle tests
still require their own strict evidence. Finite-profile qualification always
reports `StrictIdleCauseQualified=false` and `StrictTotalCauseQualified=false`.

Successful labels are `QUALIFIED_FINITE_PROTOCOL_SINGLE_NODE`, or
`COORDINATOR_LOCAL profile=finite_protocol` for ordinary local Citus tables.
These qualify only the observed finite schedule/deployment, not all-engine
production safety, distributed tables, failover, partitions, or universal recovery.

### Validation and Handoff

Database-free units are `TestRevisionFenceFiniteTrace`, `FiniteContext`,
`FiniteOptionalTotal`, `FiniteReceipt`, and `FiniteProof` (each with the full
`TestRevisionFence` prefix). They exercise exact old prefix/post-proof counts,
forbidden old I/O, separate new-owner requests, monotonic stages, latched errors,
optional SHOW classification versus SET failures, original pre-cancel receipts,
retry/error boundaries, scalar proof counterexamples, and shorter parent/future
timer deadlines using `testing/synctest`. Unit subtests run in parallel safely;
live database cases remain serial with no added workers or global mutable state.

Local validation, without database operations:

```bash
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go test ./test/revisionfence -short -count=1 -timeout=10m
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go vet ./test/revisionfence
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=1 go test -race ./test/revisionfence -short -run '^TestRevisionFenceFinite(Trace|Context|OptionalTotal|Receipt|Proof)$' -count=20 -timeout=2m
```

After review, the parent runner owns live execution once per provisioned engine
with DSN and engine selector supplied externally. No live results are implied by
short/vet/race success:

```bash
PATH=/tmp/opencode/go1.26.6/bin:$PATH CGO_ENABLED=0 go test ./test/revisionfence -run '^TestRevisionFenceFiniteProtocol$' -v -count=1 -timeout=10m
```
