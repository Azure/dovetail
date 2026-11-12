// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Azure/dovetail/backend"
)

var (
	ErrCanonicalShadowCompacted    = errors.New("canonical prefix shadow history compacted")
	ErrCanonicalShadowInvalidEvent = errors.New("invalid canonical prefix shadow event")
)

type CanonicalShadowRange struct {
	Start []byte
	End   []byte
}

// PrimeCurrentCanonicalShadow visits the current live key set and captures its
// maximum committed revision in the same repeatable-read snapshot. It does not
// read kv_events except for the revision aggregate and performs no event replay.
func (b *Backend) PrimeCurrentCanonicalShadow(ctx context.Context, ranges []CanonicalShadowRange, visit func([]byte) error) (int64, []int64, error) {
	if len(ranges) == 0 || visit == nil {
		return 0, nil, fmt.Errorf("%w: invalid current prime arguments", ErrCanonicalShadowInvalidEvent)
	}
	var revision int64
	counts := make([]int64, len(ranges))
	err := b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(revision), 0) FROM kv_events`).Scan(&revision); err != nil {
			return fmt.Errorf("failed to read canonical shadow baseline revision: %w", err)
		}
		bounds, args := shadowRangePredicate("l", ranges, 1)
		rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT l.key FROM kv_latest l WHERE l.event_type = 0 AND %s ORDER BY l.key`, bounds), args...)
		if err != nil {
			return fmt.Errorf("failed to query current canonical shadow baseline: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var key []byte
			if err := rows.Scan(&key); err != nil {
				return fmt.Errorf("failed to scan current canonical shadow baseline: %w", err)
			}
			if len(key) == 0 {
				return fmt.Errorf("%w: empty baseline key", ErrCanonicalShadowInvalidEvent)
			}
			if err := visit(key); err != nil {
				return err
			}
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("current canonical shadow baseline iteration failed: %w", err)
		}
		for i, keyRange := range ranges {
			if err := tx.QueryRow(ctx, `SELECT COUNT(*) FROM kv_latest WHERE event_type = 0 AND key >= $1 AND key < $2`, keyRange.Start, keyRange.End).Scan(&counts[i]); err != nil {
				return fmt.Errorf("failed to count current canonical shadow baseline: %w", err)
			}
		}
		return nil
	})
	return revision, counts, err
}

func shadowRangePredicate(alias string, ranges []CanonicalShadowRange, firstArg int) (string, []any) {
	parts := make([]string, 0, len(ranges))
	args := make([]any, 0, len(ranges)*2)
	arg := firstArg
	for _, keyRange := range ranges {
		parts = append(parts, fmt.Sprintf("(%s.key >= $%d AND %s.key < $%d)", alias, arg, alias, arg+1))
		args = append(args, keyRange.Start, keyRange.End)
		arg += 2
	}
	return "(" + strings.Join(parts, " OR ") + ")", args
}

func (b *Backend) withCanonicalShadowSnapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	acquireCtx, cancel := b.acquireCtx(ctx)
	defer cancel()
	conn, err := b.readShard().Acquire(acquireCtx)
	if err != nil {
		return fmt.Errorf("failed to acquire canonical shadow connection: %w", err)
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("failed to begin canonical shadow snapshot: %w", err)
	}
	defer rollbackWithTimeout(tx)
	return fn(tx)
}

func durableCompactedRevision(ctx context.Context, tx pgx.Tx) (int64, error) {
	var revision int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(compacted_revision, 0) FROM kv_compaction WHERE id = 1`).Scan(&revision); err != nil {
		return 0, fmt.Errorf("failed to read durable compacted revision: %w", err)
	}
	return revision, nil
}

// PrimeCanonicalShadow visits every key that is live at revision in one
// repeatable-read snapshot. Callback key bytes are valid only during the call.
func (b *Backend) PrimeCanonicalShadow(ctx context.Context, revision int64, ranges []CanonicalShadowRange, visit func([]byte) error) error {
	if revision < 0 || len(ranges) == 0 || visit == nil {
		return fmt.Errorf("%w: invalid prime arguments", ErrCanonicalShadowInvalidEvent)
	}
	return b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		compacted, err := durableCompactedRevision(ctx, tx)
		if err != nil {
			return err
		}
		if compacted > revision {
			return fmt.Errorf("%w: compacted=%d baseline=%d", ErrCanonicalShadowCompacted, compacted, revision)
		}
		if revision == 0 {
			return validateEmptyCanonicalShadowBaseline(ctx, tx, compacted)
		}
		return primeCanonicalShadowTx(ctx, tx, revision, ranges, visit)
	})
}

func validateEmptyCanonicalShadowBaseline(ctx context.Context, tx pgx.Tx, compacted int64) error {
	if compacted != 0 {
		return fmt.Errorf("%w: compacted=%d baseline=0", ErrCanonicalShadowCompacted, compacted)
	}
	var eventsExist, latestRowsExist bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM kv_events LIMIT 1),
		       EXISTS (SELECT 1 FROM kv_latest LIMIT 1)`).Scan(&eventsExist, &latestRowsExist); err != nil {
		return fmt.Errorf("failed to validate empty canonical shadow baseline: %w", err)
	}
	if eventsExist || latestRowsExist {
		return fmt.Errorf("%w: revision zero database is not empty", ErrCanonicalShadowInvalidEvent)
	}
	return nil
}

func primeCanonicalShadowTx(ctx context.Context, tx pgx.Tx, revision int64, ranges []CanonicalShadowRange, visit func([]byte) error) error {
	directBounds, directArgs := shadowRangePredicate("l", ranges, 2)
	aheadBounds, aheadArgs := shadowRangePredicate("current", ranges, 2+len(directArgs))
	args := []any{revision}
	args = append(args, directArgs...)
	args = append(args, aheadArgs...)
	query := fmt.Sprintf(`
			WITH reconstructed AS (
				SELECT l.key, l.event_type, l.version, false AS missing_prior,
				       l.create_revision, COALESCE(l.prev_event_id, 0)::bigint AS prev_event_id
				FROM kv_latest l
				WHERE l.revision <= $1 AND %s
				UNION ALL
				SELECT current.key, prior.event_type, prior.version, prior.event_id IS NULL AS missing_prior,
				       current.create_revision, COALESCE(current.prev_event_id, 0)::bigint AS prev_event_id
				FROM kv_latest current
				LEFT JOIN LATERAL (
					SELECT e.event_id, e.event_type, e.version
					FROM kv_events e
					WHERE e.key = current.key AND e.revision <= $1
					ORDER BY e.revision DESC, e.event_id DESC LIMIT 1
				) prior ON true
				WHERE current.revision > $1 AND %s
			)
			SELECT key, event_type, version, missing_prior, create_revision, prev_event_id
			FROM reconstructed ORDER BY key`, directBounds, aheadBounds)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to query canonical shadow baseline: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key []byte
		var eventType pgtype.Int2
		var version pgtype.Int8
		var missing bool
		var createRevision int64
		var prevEventID int64
		if err := rows.Scan(&key, &eventType, &version, &missing, &createRevision, &prevEventID); err != nil {
			return fmt.Errorf("failed to scan canonical shadow baseline: %w", err)
		}
		// A key first created after the baseline legitimately has no prior row.
		// A missing prior for an older key means required history was removed.
		if missing && createRevision > revision && prevEventID == 0 {
			continue
		}
		if missing || len(key) == 0 || createRevision <= 0 || !eventType.Valid || !version.Valid || version.Int64 <= 0 || (eventType.Int16 != int16(backend.EventTypePut) && eventType.Int16 != int16(backend.EventTypeDelete)) {
			return fmt.Errorf("%w: malformed baseline row", ErrCanonicalShadowInvalidEvent)
		}
		if backend.EventType(eventType.Int16) == backend.EventTypePut {
			if err := visit(key); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("canonical shadow baseline iteration failed: %w", err)
	}
	return nil
}

// AuditCanonicalShadowAtRevision rebuilds the authoritative live-key stream and
// verifies root counts in one repeatable-read snapshot at revision.
func (b *Backend) AuditCanonicalShadowAtRevision(ctx context.Context, revision int64, ranges []CanonicalShadowRange, visit func([]byte) error) ([]int64, error) {
	if revision < 0 || len(ranges) == 0 || visit == nil {
		return nil, fmt.Errorf("%w: invalid audit arguments", ErrCanonicalShadowInvalidEvent)
	}
	counts := make([]int64, len(ranges))
	err := b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		compacted, err := durableCompactedRevision(ctx, tx)
		if err != nil {
			return err
		}
		if compacted > revision {
			return fmt.Errorf("%w: compacted=%d audit=%d", ErrCanonicalShadowCompacted, compacted, revision)
		}
		if revision == 0 {
			return validateEmptyCanonicalShadowBaseline(ctx, tx, compacted)
		}
		if err := primeCanonicalShadowTx(ctx, tx, revision, ranges, visit); err != nil {
			return err
		}
		for i, keyRange := range ranges {
			count, err := countCanonicalShadowAtRevisionTx(ctx, tx, revision, keyRange)
			if err != nil {
				return err
			}
			counts[i] = count
		}
		return nil
	})
	return counts, err
}

func (b *Backend) CountCanonicalShadowAtRevision(ctx context.Context, revision int64, keyRange CanonicalShadowRange) (int64, error) {
	var count int64
	err := b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		compacted, err := durableCompactedRevision(ctx, tx)
		if err != nil {
			return err
		}
		if compacted > revision {
			return fmt.Errorf("%w: compacted=%d revision=%d", ErrCanonicalShadowCompacted, compacted, revision)
		}
		count, err = countCanonicalShadowAtRevisionTx(ctx, tx, revision, keyRange)
		return err
	})
	return count, err
}

func (b *Backend) ValidateCanonicalShadowRevision(ctx context.Context, revision int64) error {
	return b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		compacted, err := durableCompactedRevision(ctx, tx)
		if err != nil {
			return err
		}
		if compacted > revision {
			return fmt.Errorf("%w: compacted=%d revision=%d", ErrCanonicalShadowCompacted, compacted, revision)
		}
		return nil
	})
}

func countCanonicalShadowAtRevisionTx(ctx context.Context, tx pgx.Tx, revision int64, keyRange CanonicalShadowRange) (int64, error) {
	var count, invalid int64
	err := tx.QueryRow(ctx, `
			WITH reconstructed AS (
				SELECT l.event_type, l.version, false AS missing_prior,
				       l.create_revision, COALESCE(l.prev_event_id, 0)::bigint AS prev_event_id
				FROM kv_latest l
				WHERE l.key >= $2 AND l.key < $3 AND l.revision <= $1
				UNION ALL
				SELECT prior.event_type, prior.version, prior.event_id IS NULL AS missing_prior,
				       current.create_revision, COALESCE(current.prev_event_id, 0)::bigint AS prev_event_id
				FROM kv_latest current
				LEFT JOIN LATERAL (
					SELECT e.event_id, e.event_type, e.version
					FROM kv_events e WHERE e.key = current.key AND e.revision <= $1
					ORDER BY e.revision DESC, e.event_id DESC LIMIT 1
				) prior ON true
				WHERE current.key >= $2 AND current.key < $3 AND current.revision > $1
			)
			SELECT COUNT(*) FILTER (WHERE event_type = 0 AND NOT missing_prior),
			       COUNT(*) FILTER (
			           WHERE (missing_prior AND (create_revision <= $1 OR prev_event_id <> 0))
			              OR (NOT missing_prior AND (event_type IS NULL OR event_type NOT IN (0,1) OR version IS NULL OR version <= 0))
			              OR create_revision IS NULL OR create_revision <= 0)
			FROM reconstructed`, revision, keyRange.Start, keyRange.End).Scan(&count, &invalid)
	if err != nil {
		return 0, fmt.Errorf("failed to verify canonical shadow count: %w", err)
	}
	if invalid != 0 {
		return 0, fmt.Errorf("%w: verification found %d invalid rows", ErrCanonicalShadowInvalidEvent, invalid)
	}
	return count, nil
}
