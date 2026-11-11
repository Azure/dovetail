// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
)

// RevisionCoordinator never allocates or closes a pool. The caller must supply
// a separate control pool with at least two connections: closure must remain
// available while activation waits for an old writer's epoch guard.
// Successful offline bootstrap resets physical sessions in that caller-owned
// pool; it does not change cache configuration or permit concurrent pool users.
type RevisionCoordinator struct {
	pool      *pgxpool.Pool
	schema    string
	schemas   revisionSchemaCache
	limits    backend.RevisionExecutionLimits
	epochGate chan struct{}
	claimGate chan struct{}
	// rangeLayout is whether kv_events is range-partitioned: reservations
	// then stay below the horizon, and activation extends it when needed.
	rangeLayout bool
}

var _ backend.RevisionManager = (*RevisionCoordinator)(nil)

func NewRevisionCoordinator(ctx context.Context, controlPool *pgxpool.Pool, limits backend.RevisionExecutionLimits) (*RevisionCoordinator, error) {
	if controlPool == nil || controlPool.Config().MaxConns < 2 {
		return nil, errors.New("revision control pool requires at least two connections")
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	c := &RevisionCoordinator{pool: controlPool, limits: limits, epochGate: make(chan struct{}, 1), claimGate: make(chan struct{}, 1)}
	var err error
	c.schema, _, err = resolveRevisionSchema(ctx, controlPool, "")
	if err != nil {
		return nil, err
	}
	c.schemas.expected = c.schema
	if err := controlPool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_partitioned_table WHERE partrelid = to_regclass($1) AND partstrat = 'l') AND to_regclass($2) IS NOT NULL`,
		c.table("kv_events"), c.table(kvEventsPartitionState)).Scan(&c.rangeLayout); err != nil {
		return nil, fmt.Errorf("detect kv_events layout: %w", err)
	}
	return c, nil
}

// relation names a relation of the coordinator's schema.
func (c *RevisionCoordinator) relation(name string) string { return c.table(name) }

// ensureHorizon makes kv_events' horizon cover the reservation [from,
// need) (see coverKVEventsRange). It runs in transactions that hold the
// exclusive epoch guard (activation and offline maintenance), so it uses tx
// directly: the statements are bounded and must not consume the operation's
// statement budget.
func (c *RevisionCoordinator) ensureHorizon(ctx context.Context, tx pgx.Tx, from, need int64) error {
	if !c.rangeLayout {
		return nil
	}
	return coverKVEventsRange(ctx, tx, c.relation, from, need-1)
}

func (c *RevisionCoordinator) begin(ctx context.Context, statements int) (*revisionTx, error) {
	if err := revisionControlBudget(c.limits, statements); err != nil {
		return nil, err
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	if _, _, err := c.schemas.resolve(ctx, conn); err != nil {
		conn.Release()
		return nil, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		conn.Release()
		return nil, err
	}
	if err := setRevisionTimeouts(ctx, tx, c.limits, revisionCommitSynchronous); err != nil {
		rollbackWithTimeout(tx)
		conn.Release()
		return nil, err
	}
	return &revisionTx{Tx: tx, conn: revisionPoolConnection{conn}, limits: c.limits, used: 7, control: true}, nil
}

func revisionControlBudget(limits backend.RevisionExecutionLimits, statements int) error {
	if err := limits.Validate(); err != nil {
		return err
	}
	// BEGIN, six SET/SHOW statements, the complete operation, and COMMIT.
	if statements < 0 || limits.MaxStatements < 8 || statements > limits.MaxStatements-8 {
		return backend.ErrRevisionLimit
	}
	return nil
}

// Only explicit transaction-abort SQLSTATEs prove COMMIT failed. Transport,
// fatal and statement-completion-unknown errors remain ambiguous even if a
// subsequent cleanup ROLLBACK succeeds.
func revisionCommitError(err error) error {
	if err == nil {
		return nil
	}
	outcome := backend.RevisionOutcomeUnknown
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		outcome = backend.RevisionOutcomeAborted
	}
	if serverErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch serverErr.Code {
		case "40001", "40P01", "25P02", "23502", "23503", "23505", "23514":
			outcome = backend.RevisionOutcomeAborted
		}
	}
	return &backend.RevisionOutcomeError{Outcome: outcome, Err: err}
}

func commitRevisionControl(ctx context.Context, tx pgx.Tx) error {
	// Both control and token transactions already classify/latch their outcome.
	return tx.Commit(ctx)
}

func (c *RevisionCoordinator) LoadRevisionState(ctx context.Context) (backend.RevisionState, error) {
	d, err := c.LoadRevisionDiscovery(ctx)
	return d.State, err
}

// Gate before checkout: queued epoch work must not consume the connection that
// closure and heartbeat need. Bootstrap is offline and excludes all pool users.
func revisionControlLane(ctx context.Context, gate chan struct{}) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-gate
			return nil, err
		}
		return func() { <-gate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *RevisionCoordinator) LoadRevisionDiscovery(ctx context.Context) (backend.RevisionDiscovery, error) {
	var d backend.RevisionDiscovery
	release, err := revisionControlLane(ctx, c.claimGate)
	if err != nil {
		return d, err
	}
	defer release()
	s := &d.State
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return d, err
	}
	defer conn.Release()
	_, present, err := c.schemas.resolve(ctx, conn)
	if err != nil {
		return d, err
	}
	if !present {
		return d, nil
	}
	err = conn.QueryRow(ctx, `SELECT e.epoch,e.owner,a.open,l.claim_id,l.instance_id,
		(l.ready AND a.open AND l.epoch=e.epoch AND l.instance_id=e.owner AND l.claim_id=a.claim_id AND l.instance_id=a.claim_owner),
		r.floor,r.reserved_through,w.visible_revision,l.grpc_address,k.compacted_revision
		FROM `+c.table("revision_epoch")+` e JOIN `+c.table("revision_admission")+` a ON a.id=e.id AND a.epoch=e.epoch AND a.owner=e.owner
		JOIN `+c.table("revision_allocator")+` r ON r.epoch=e.epoch AND r.owner=e.owner
		JOIN `+c.table("revision_watermark")+` w ON w.id=e.id AND w.epoch=e.epoch AND w.owner=e.owner
		JOIN `+c.table("cluster_leader")+` l ON l.id=e.id
		JOIN `+c.table("kv_compaction")+` k ON k.id=1 WHERE e.id`).Scan(&s.Token.Epoch, &s.Token.Owner, &s.Open, &s.Claim.ID, &s.Claim.Owner, &s.Ready, &s.Floor, &s.ReservedThrough, &s.VisibleRevision, &d.Address, &d.CompactedRevision)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return d, fmt.Errorf("%w: missing revision metadata singleton: %w", backend.ErrSchemaIncomplete, err)
		}
		return d, fmt.Errorf("load revision discovery: %w", err)
	}
	s.Active = true
	if d.CompactedRevision < 0 || d.CompactedRevision > s.VisibleRevision {
		return d, fmt.Errorf("%w: invalid compaction marker", backend.ErrSchemaIncomplete)
	}
	return d, nil
}

func validClaim(claim backend.RevisionClaim) bool { return claim.ID > 0 && claim.Owner != "" }

func (c *RevisionCoordinator) ClaimRevisionLeadership(ctx context.Context, owner, address string, ttl time.Duration) (backend.RevisionClaim, error) {
	var claim backend.RevisionClaim
	if owner == "" || address == "" || ttl < time.Millisecond {
		return claim, backend.ErrRevisionClaimLost
	}
	release, err := revisionControlLane(ctx, c.claimGate)
	if err != nil {
		return claim, err
	}
	defer release()
	tx, err := c.begin(ctx, 2)
	if err != nil {
		return claim, err
	}
	defer rollbackWithTimeout(tx)
	// Same-incarnation acquisition is explicit recovery, not heartbeat. It always
	// increments the claim so stale tasks cannot act on a recovered incarnation.
	err = tx.QueryRow(ctx, `UPDATE `+c.table("cluster_leader")+` SET claim_id=claim_id+1,instance_id=$1,grpc_address=$2,ready=false,acquired_at=now(),heartbeat_at=now()
		WHERE id AND claim_id < 9223372036854775807 AND (instance_id='' OR instance_id=$1 OR heartbeat_at < statement_timestamp()-$3::bigint*interval '1 millisecond')
		RETURNING claim_id,instance_id`, owner, address, ttl.Milliseconds()).Scan(&claim.ID, &claim.Owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return claim, backend.ErrRevisionClaimLost
	}
	if err != nil {
		return backend.RevisionClaim{}, err
	}
	// Claim and close are atomic, and neither touches the epoch row.
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_admission")+` SET open=false,claim_id=$1,claim_owner=$2 WHERE id`, claim.ID, claim.Owner)); err != nil {
		return backend.RevisionClaim{}, err
	}
	if err := commitRevisionControl(ctx, tx); err != nil {
		return backend.RevisionClaim{}, err
	}
	return claim, nil
}

func (c *RevisionCoordinator) CloseRevisionAdmission(ctx context.Context, claim backend.RevisionClaim) error {
	return c.changeClaim(ctx, claim, false, false)
}

func (c *RevisionCoordinator) HeartbeatRevisionLeadership(ctx context.Context, claim backend.RevisionClaim) error {
	return c.changeClaim(ctx, claim, true, false)
}

func (c *RevisionCoordinator) ReleaseRevisionLeadership(ctx context.Context, claim backend.RevisionClaim) error {
	return c.changeClaim(ctx, claim, false, true)
}

func (c *RevisionCoordinator) changeClaim(ctx context.Context, claim backend.RevisionClaim, heartbeat, release bool) error {
	if !validClaim(claim) {
		return backend.ErrRevisionClaimLost
	}
	leave, err := revisionControlLane(ctx, c.claimGate)
	if err != nil {
		return err
	}
	defer leave()
	statements := 2
	if heartbeat {
		statements = 1
	}
	tx, err := c.begin(ctx, statements)
	if err != nil {
		return err
	}
	defer rollbackWithTimeout(tx)
	set := `ready=false`
	if heartbeat {
		set = `heartbeat_at=now()`
	}
	if release {
		set += `,instance_id='',grpc_address=''`
	}
	tag, err := tx.Exec(ctx, `UPDATE `+c.table("cluster_leader")+` SET `+set+` WHERE id AND claim_id=$1 AND instance_id=$2`, claim.ID, claim.Owner)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return backend.ErrRevisionClaimLost
	}
	if !heartbeat {
		tag, err = tx.Exec(ctx, `UPDATE `+c.table("revision_admission")+` SET open=false,claim_id=$1,claim_owner=$2 WHERE id`, claim.ID, claim.Owner)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return backend.ErrSchemaIncomplete
		}
	}
	return commitRevisionControl(ctx, tx)
}

func (c *RevisionCoordinator) ActivateRevisionEpoch(ctx context.Context, claim backend.RevisionClaim, blockSize int64) (backend.RevisionReservation, error) {
	var reservation backend.RevisionReservation
	if !validClaim(claim) {
		return reservation, backend.ErrRevisionClaimLost
	}
	if blockSize <= 0 {
		return reservation, backend.ErrRevisionLimit
	}
	release, err := revisionControlLane(ctx, c.epochGate)
	if err != nil {
		return reservation, err
	}
	defer release()
	tx, err := c.begin(ctx, 8)
	if err != nil {
		return reservation, err
	}
	defer rollbackWithTimeout(tx)
	var previous int64
	var previousOwner string
	// Real UPDATE is the serialization point, including on distributed engines.
	// Always lock epoch BEFORE leadership/admission; closure never locks epoch.
	err = tx.QueryRow(ctx, `UPDATE `+c.table("revision_epoch")+` SET counter=CASE WHEN counter=9223372036854775807 THEN 0 ELSE counter+1 END WHERE id RETURNING epoch,owner`).Scan(&previous, &previousOwner)
	if err != nil {
		return reservation, fmt.Errorf("%w: epoch singleton: %w", backend.ErrSchemaIncomplete, err)
	}
	if previous == math.MaxInt64 {
		return reservation, backend.ErrRevisionOverflow
	}
	tag, err := tx.Exec(ctx, `UPDATE `+c.table("cluster_leader")+` SET epoch=$3 WHERE id AND claim_id=$1 AND instance_id=$2 AND NOT ready`, claim.ID, claim.Owner, previous+1)
	if err != nil {
		return reservation, err
	}
	if tag.RowsAffected() != 1 {
		return reservation, backend.ErrRevisionClaimLost
	}
	var closed bool
	err = tx.QueryRow(ctx, `SELECT NOT open FROM `+c.table("revision_admission")+` WHERE id AND claim_id=$1 AND claim_owner=$2 FOR UPDATE`, claim.ID, claim.Owner).Scan(&closed)
	if errors.Is(err, pgx.ErrNoRows) {
		return reservation, backend.ErrSchemaIncomplete
	}
	if err != nil || !closed {
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return reservation, err
		}
		return reservation, backend.ErrRevisionAdmissionClosed
	}
	var floor int64
	if err := tx.QueryRow(ctx, `SELECT reserved_through FROM `+c.table("revision_allocator")+` WHERE epoch=$1 AND owner=$2`, previous, previousOwner).Scan(&floor); err != nil {
		return reservation, fmt.Errorf("%w: predecessor allocator: %w", backend.ErrSchemaIncomplete, err)
	}
	// Repair legacy zero-cap initialization only after the epoch barrier; never
	// substitute for retiring the entire positive predecessor reservation.
	floor = max(int64(1), floor)
	if floor > math.MaxInt64-1-blockSize {
		return reservation, backend.ErrRevisionOverflow
	}
	reservation = backend.RevisionReservation{Token: backend.RevisionToken{Epoch: previous + 1, Owner: claim.Owner}, Start: floor + 1, EndExclusive: floor + blockSize + 1}
	// The new term's first reservation needs partitions. The partition
	// maintainer only runs in a term, so activation extends the horizon itself
	// when the predecessor left too little room (as a term that stalled on
	// the horizon does).
	if err := c.ensureHorizon(ctx, tx.Tx, reservation.Start, reservation.EndExclusive); err != nil {
		return backend.RevisionReservation{}, err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_epoch")+` SET epoch=$1,owner=$2 WHERE id`, reservation.Token.Epoch, claim.Owner)); err != nil {
		return backend.RevisionReservation{}, err
	}
	if err := revisionSingleton(tx.Exec(ctx, `INSERT INTO `+c.table("revision_allocator")+` VALUES($1,$2,$3,$4)`, reservation.Token.Epoch, claim.Owner, floor, reservation.EndExclusive-1)); err != nil {
		return backend.RevisionReservation{}, err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_watermark")+` SET epoch=$1,owner=$2,visible_revision=$3,updated_at=now() WHERE id`, reservation.Token.Epoch, claim.Owner, floor)); err != nil {
		return backend.RevisionReservation{}, err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_admission")+` SET epoch=$1,owner=$2,open=true WHERE id`, reservation.Token.Epoch, claim.Owner)); err != nil {
		return backend.RevisionReservation{}, err
	}
	if err := commitRevisionControl(ctx, tx); err != nil {
		return backend.RevisionReservation{}, err
	}
	return reservation, nil
}

func (c *RevisionCoordinator) PublishReady(ctx context.Context, claim backend.RevisionClaim, token backend.RevisionToken) error {
	if !validClaim(claim) || !token.Valid() || token.Owner != claim.Owner {
		return backend.ErrRevisionToken
	}
	release, err := revisionControlLane(ctx, c.claimGate)
	if err != nil {
		return err
	}
	defer release()
	tx, err := c.begin(ctx, 2)
	if err != nil {
		return err
	}
	defer rollbackWithTimeout(tx)
	// Lock leadership first, matching closure, then inspect admission. A stale
	// readiness task cannot reopen a closed term or overwrite a new claim.
	tag, err := tx.Exec(ctx, `UPDATE `+c.table("cluster_leader")+` SET ready=true WHERE id AND claim_id=$1 AND instance_id=$2 AND epoch=$3`, claim.ID, claim.Owner, token.Epoch)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return backend.ErrRevisionClaimLost
	}
	var open bool
	err = tx.QueryRow(ctx, `SELECT open FROM `+c.table("revision_admission")+` WHERE id AND epoch=$1 AND owner=$2 AND claim_id=$3 AND claim_owner=$2`, token.Epoch, token.Owner, claim.ID).Scan(&open)
	if errors.Is(err, pgx.ErrNoRows) {
		return backend.ErrSchemaIncomplete
	}
	if err != nil {
		return err
	}
	if !open {
		return backend.ErrRevisionAdmissionClosed
	}
	return commitRevisionControl(ctx, tx)
}

// publicationTransaction is tokenTransaction without the epoch guard. Writers
// hold the revision_epoch row lock from their guard to COMMIT, so a guarded
// publication made every writer wait through the publication's synchronous
// WAL flush. Publication needs no epoch lock: it only raises
// revision_watermark for its own token, and every operation that changes
// that row's token (activation, maintenance, bootstrap) writes the same row.
// The watermark UPDATE therefore serializes with them on the row lock, and
// PostgreSQL re-checks its epoch/owner predicate against the committed row,
// so a superseded token updates nothing. An activation that commits after a
// publication sets the watermark to its floor, which is at or above the
// predecessor's reservation and so at or above anything it published.
// Closing admission never locks the epoch row, so the guard never ordered
// publication against it. Reservation keeps the guard: activation reads the
// predecessor's reservation under the epoch lock.
func (c *RevisionCoordinator) publicationTransaction(ctx context.Context, token backend.RevisionToken) (pgx.Tx, error) {
	if err := revisionControlBudget(c.limits, 1); err != nil {
		return nil, err
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := beginRevisionTx(ctx, conn, token, c.limits, &c.schemas, revisionCommitSynchronous)
	if err != nil {
		conn.Release()
		return nil, revisionAttemptError(err, err)
	}
	tx.control = true
	return tx, nil
}

// tokenTransaction begins a reservation transaction under the shared epoch
// guard. The allocator row's own UPDATE serializes reservations, and FOR SHARE
// still makes an activation's epoch UPDATE wait for the reservation to commit
// before it reads the predecessor's reserved_through, so a takeover never
// starts below a committed reservation. Unlike the exclusive guard, it does not
// wait for, or block, the write batches holding the shared guard.
func (c *RevisionCoordinator) tokenTransaction(ctx context.Context, token backend.RevisionToken) (pgx.Tx, error) {
	// Guard, allocator read, one mutation, plus setup/COMMIT.
	if err := revisionControlBudget(c.limits, 3); err != nil {
		return nil, err
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := beginRevisionTx(ctx, conn, token, c.limits, &c.schemas, revisionCommitSynchronous)
	if err != nil {
		conn.Release()
		return nil, revisionAttemptError(err, err)
	}
	tx.sharedGuard = true
	if err := tx.guard(ctx); err != nil {
		return nil, revisionAttemptError(err, tx.rollbackAttempt(ctx))
	}
	return tx, nil
}

func (c *RevisionCoordinator) ReserveRevisions(ctx context.Context, token backend.RevisionToken, count int64) (backend.RevisionReservation, error) {
	ctx, cancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
	defer cancel()
	var r backend.RevisionReservation
	if count <= 0 {
		return r, backend.ErrRevisionLimit
	}
	release, err := revisionControlLane(ctx, c.epochGate)
	if err != nil {
		return r, err
	}
	defer release()
	var high int64
	err = backend.RetryRevisionOperation(ctx, token, "reserve", c.LoadRevisionState, func(ctx context.Context) (attemptErr error) {
		tx, err := c.tokenTransaction(ctx, token)
		if err != nil {
			return err
		}
		defer func() { attemptErr = revisionAttemptError(attemptErr, tx.(*revisionTx).rollbackAttempt(ctx)) }()
		reserve := `UPDATE ` + c.table("revision_allocator") + ` SET reserved_through=reserved_through+$3 WHERE epoch=$1 AND owner=$2 AND reserved_through <= $4`
		if c.rangeLayout {
			// Every reserved revision needs a partition: the reservation must
			// end below the horizon, the exclusive bound of the partitions.
			reserve += ` AND reserved_through + $3 < (SELECT horizon FROM ` + c.table(kvEventsPartitionState) + ` WHERE id)`
		}
		err = tx.QueryRow(ctx, reserve+` RETURNING reserved_through`, token.Epoch, token.Owner, count, math.MaxInt64-1-count).Scan(&high)
		if errors.Is(err, pgx.ErrNoRows) {
			// The guard read reserved_through under the shared epoch lock,
			// and only this term's reservations change it.
			if c.rangeLayout && tx.(*revisionTx).reservedThrough <= math.MaxInt64-1-count {
				return backend.ErrRevisionHorizon
			}
			return backend.ErrRevisionOverflow
		}
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
	if err != nil {
		return r, err
	}
	return backend.RevisionReservation{Token: token, Start: high - count + 1, EndExclusive: high + 1}, nil
}

func (c *RevisionCoordinator) PublishRevisionWatermark(ctx context.Context, token backend.RevisionToken, revision int64) error {
	ctx, cancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
	defer cancel()
	if revision < 0 {
		return backend.ErrRevisionLimit
	}
	release, err := revisionControlLane(ctx, c.epochGate)
	if err != nil {
		return err
	}
	defer release()
	return backend.RetryRevisionOperation(ctx, token, "publish", c.LoadRevisionState, func(ctx context.Context) (attemptErr error) {
		tx, err := c.publicationTransaction(ctx, token)
		if err != nil {
			return err
		}
		defer func() { attemptErr = revisionAttemptError(attemptErr, tx.(*revisionTx).rollbackAttempt(ctx)) }()
		tag, err := tx.Exec(ctx, `UPDATE `+c.table("revision_watermark")+` SET visible_revision=GREATEST(visible_revision,$3),updated_at=now() WHERE id AND epoch=$1 AND owner=$2 AND $3 <= (SELECT reserved_through FROM `+c.table("revision_allocator")+` WHERE epoch=$1 AND owner=$2)`, token.Epoch, token.Owner, revision)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return backend.ErrRevisionToken
		}
		return tx.Commit(ctx)
	})
}
