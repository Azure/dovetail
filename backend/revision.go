// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
	"errors"
	"math"
	"time"
)

var (
	ErrSchemaIncomplete           = errors.New("incomplete or inconsistent revision schema")
	ErrRevisionFencingRequired    = errors.New("revision fencing requires an explicit token")
	ErrRevisionFencingInactive    = errors.New("revision fencing is not initialized")
	ErrRevisionAdmissionClosed    = errors.New("revision admission closed or token stale")
	ErrRevisionClaimLost          = errors.New("revision leadership claim lost")
	ErrRevisionLimit              = errors.New("invalid or exhausted revision execution limit")
	ErrRevisionToken              = errors.New("invalid or mismatched revision token")
	ErrRevisionOverflow           = errors.New("revision space exhausted")
	ErrRevisionOfflineRequired    = errors.New("revision bootstrap requires confirmed offline maintenance")
	ErrRevisionConnectionsBusy    = errors.New("revision connection refresh requires idle backend pools")
	ErrRevisionPlanRequired       = errors.New("revision preparation requires a sealed commit plan")
	ErrRevisionPreparationChanged = errors.New("revision preparation observations changed")
	// ErrRevisionHorizon reports that a reservation would reach past the
	// highest revision kv_events has a partition for. Nothing was reserved
	// and the term is unaffected: the caller retries once the partition
	// maintainer has advanced the horizon.
	ErrRevisionHorizon = errors.New("revision reservation exceeds the kv_events partition horizon")
)

// RevisionToken identifies one durable term, never an instance name alone.
type RevisionToken struct {
	Epoch int64
	Owner string
}

func (t RevisionToken) Valid() bool { return t.Epoch > 0 && t.Owner != "" }

type RevisionClaim struct {
	ID    int64
	Owner string
}

// RevisionReservation owns [Start, EndExclusive). Lost/ambiguous reservations
// must be discarded and the local term retired, never reconstructed or reused.
type RevisionReservation struct {
	Token               RevisionToken
	Start, EndExclusive int64
}

type RevisionState struct {
	Active                                  bool
	Token                                   RevisionToken
	Claim                                   RevisionClaim
	Open, Ready                             bool
	Floor, ReservedThrough, VisibleRevision int64
}

// RevisionDiscovery is one consistent snapshot of the durable prefix and its
// current leadership address. Ready is false during claim/epoch transitions.
type RevisionDiscovery struct {
	State             RevisionState
	Address           string
	CompactedRevision int64
}

// RevisionDiscoveryProvider is separate from RevisionManager so control-only
// consumers need not implement routing discovery.
type RevisionDiscoveryProvider interface {
	LoadRevisionDiscovery(context.Context) (RevisionDiscovery, error)
}

// RevisionExecutionLimits bounds BEGIN, six setup statements, all reads/writes,
// the epoch guard and its allocator read, plan prerequisites, and COMMIT (cleanup is always allowed).
// Timeouts are transaction-local, verified before taking the epoch guard.
// Autocommit namespace/admission probes and LoadRevisionState are outside the
// transaction budget and use the caller's context. Known control operations and
// write plans must fit in full before BEGIN or the first guard, respectively.
type RevisionExecutionLimits struct {
	MaxStatements                 int
	StatementTimeout, IdleTimeout time.Duration
	// SharedGuard takes the epoch guard in shared mode, as write batches do:
	// it still fences takeover, but neither waits for nor blocks the write
	// batches holding it. Only for metadata statements that are safe against
	// concurrent writers on their own.
	SharedGuard bool
}

// RevisionPreparationLimits bounds actual SQL reads, not method calls or rows.
// Zero permits no preparatory SQL. Setup (seven executions) is counted separately.
// CommitBatch seals the remaining exact guard, validation, mutation and COMMIT
// budget once; unused read capacity is never transferred to the guarded phase.
// The sealed total is 7 + actual reads + 2 guard + validations + prerequisites + mutations + 1
// COMMIT, including nil/empty requests with no reads or mutations.
type RevisionPreparationLimits struct {
	MaxReadStatements             int
	StatementTimeout, IdleTimeout time.Duration
	// SharedGuard takes the epoch guard in shared mode: it still fences
	// takeover, but no longer serializes writers with each other. Only for
	// writes whose keys the caller already serializes.
	SharedGuard bool
}

func (l RevisionPreparationLimits) Validate() error {
	if l.MaxReadStatements < 0 || l.MaxReadStatements > math.MaxInt-8 {
		return ErrRevisionLimit
	}
	return (RevisionExecutionLimits{MaxStatements: 8 + l.MaxReadStatements, StatementTimeout: l.StatementTimeout, IdleTimeout: l.IdleTimeout}).Validate()
}

// RevisionPreparationReader is the complete read-only surface of Txn, plus
// single historical event lookup. All SQL results are observed automatically.
// Unlike a snapshot, reads may see different committed states during preparation;
// CommitBatch succeeds only if every observation still holds under the guard.
type RevisionPreparationReader interface {
	// IsLeaseAlive observes both exact expiry and SQL transaction-time liveness.
	IsLeaseAlive(context.Context, int64) (bool, error)
	// RangeRevisionEvents returns the complete key predicate before projection,
	// filtering or pagination. revision=0 reads current state; positive reads
	// historical state. The complete result is retained for guarded validation.
	RangeRevisionEvents(context.Context, []byte, []byte, int64) ([]*Event, error)
	GetLatestEvent(context.Context, []byte) (*Event, error)
	BatchGetLatestEvents(context.Context, [][]byte) (map[string]*Event, error)
	BatchGetEventsByIDs(context.Context, []EventRef) (map[int64]*Event, error)
	GetEventByID(context.Context, EventRef) (*Event, error)
	BatchGetLatestMetadata(context.Context, [][]byte) (map[string]*EventMetadata, error)
	ForEachDeleteCandidate(context.Context, []byte, []byte, bool, int64, func(*DeleteCandidate) bool) (int64, error)
	GetCompactedRevision(context.Context) (int64, error)
	GetLeaseNew(context.Context, int64) (*LeaseEntry, error)
	GetKeysForLease(context.Context, int64) ([][]byte, error)
	GetKeysForLeases(context.Context, []int64) (map[int64][][]byte, error)
}

// One compaction-marker read and one complete range predicate query.
const RevisionRangePreparationReadBudget = 2

// PreparedRevisionTxn deliberately excludes direct mutators and Commit. Requests
// and read arguments must not be concurrently modified during a method call.
// Read results belong to the caller; changing them cannot alter observations.
// Even an empty request guards the transaction's retained token, validates prior
// reads, and commits a real transaction. A zero request token never replaces it.
type PreparedRevisionTxn interface {
	RevisionPreparationReader
	RevisionOutcomeTxn
	CommitBatch(context.Context, *CommitBatchRequest) (*CommitBatchResult, error)
	Rollback() error
}

// RevisionGuardTxn lets fixed-budget metadata callers acquire serialization
// BEFORE making decisions with typed reads. It exposes no SQL/connection escape.
// Its two executions and COMMIT must fit the original execution limit.
type RevisionGuardTxn interface {
	Txn
	GuardRevision(context.Context) error
}

func (l RevisionExecutionLimits) Validate() error {
	if l.MaxStatements <= 0 || l.StatementTimeout < time.Millisecond || l.IdleTimeout < time.Millisecond ||
		l.StatementTimeout/time.Millisecond > 2147483647 || l.IdleTimeout/time.Millisecond > 2147483647 {
		return ErrRevisionLimit
	}
	return nil
}

type TransactionOutcome uint8

const (
	RevisionOutcomePending TransactionOutcome = iota
	RevisionOutcomeCommitted
	RevisionOutcomeAborted
	RevisionOutcomeUnknown
)

type RevisionOutcomeError struct {
	Outcome TransactionOutcome
	Err     error
}

func (e *RevisionOutcomeError) Error() string { return e.Err.Error() }
func (e *RevisionOutcomeError) Unwrap() error { return e.Err }

type RevisionOutcomeTxn interface{ TransactionOutcome() TransactionOutcome }

// RevisionBackend is dormant until an explicit, coordinated offline bootstrap.
// Untokened write transactions must fail once durable fencing metadata exists.
type RevisionBackend interface {
	// RefreshRevisionFencingConnections retires pre-bootstrap physical sessions.
	// Requires externally enforced global quiescence, with no concurrent pool
	// users. Local pool statistics cannot prove that condition. Call after a
	// successful offline bootstrap and before leadership/traffic is resumed.
	RefreshRevisionFencingConnections(offlineConfirmed bool) error
	BeginFenced(context.Context, RevisionToken, RevisionExecutionLimits) (Txn, error)
	BeginPipelinedFenced(context.Context, RevisionToken, RevisionExecutionLimits) (PipelinedTxn, error)
	BeginLeaseFenced(context.Context, RevisionToken, RevisionExecutionLimits) (PipelinedTxn, error)
	BeginRevisionPreparation(context.Context, RevisionToken, RevisionPreparationLimits) (PreparedRevisionTxn, error)
	BeginLeaseRevisionPreparation(context.Context, RevisionToken, RevisionPreparationLimits) (PreparedRevisionTxn, error)
}

// RevisionManager uses a separately budgeted caller-owned control pool. Callers
// install local runtime state before PublishReady, and retire the term on any
// unknown outcome. Owner must be a unique process incarnation. Restore/reset is
// supported only with all instances stopped once this protocol is activated.
// Successful bootstrap refreshes the caller-owned control pool, not other
// backends or pools. The caller must refresh those separately before use.
type RevisionManager interface {
	BootstrapRevisionFencing(context.Context, bool) (RevisionState, error)
	LoadRevisionState(context.Context) (RevisionState, error)
	ClaimRevisionLeadership(context.Context, string, string, time.Duration) (RevisionClaim, error)
	CloseRevisionAdmission(context.Context, RevisionClaim) error
	ActivateRevisionEpoch(context.Context, RevisionClaim, int64) (RevisionReservation, error)
	PublishReady(context.Context, RevisionClaim, RevisionToken) error
	HeartbeatRevisionLeadership(context.Context, RevisionClaim) error
	ReleaseRevisionLeadership(context.Context, RevisionClaim) error
	ReserveRevisions(context.Context, RevisionToken, int64) (RevisionReservation, error)
	PublishRevisionWatermark(context.Context, RevisionToken, int64) error
}
