// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Azure/dovetail/backend"
)

var (
	ErrCanonicalShadowCompacted        = errors.New("canonical prefix shadow history compacted")
	ErrCanonicalShadowInvalidEvent     = errors.New("invalid canonical prefix shadow event")
	ErrCanonicalShadowRevisionTooLarge = errors.New("canonical prefix shadow revision exceeds page size")
)

type CanonicalShadowRange struct {
	Start []byte
	End   []byte
}

type CanonicalShadowEvent struct {
	Revision  int64
	EventID   int64
	Key       []byte
	EventType backend.EventType
	Version   int64
}

type CanonicalShadowPage struct {
	Events          []CanonicalShadowEvent
	CompleteThrough int64
	CaughtUp        bool
	QueryDuration   time.Duration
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
	conn, err := b.readPool.Acquire(acquireCtx)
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

// ReadCanonicalShadowPage returns only complete revisions. If LIMIT+1 lands
// inside a revision, that entire revision is withheld for the next page.
func (b *Backend) ReadCanonicalShadowPage(ctx context.Context, afterRevision, throughRevision int64, ranges []CanonicalShadowRange, pageSize int) (CanonicalShadowPage, error) {
	if afterRevision < 0 || throughRevision < afterRevision || len(ranges) == 0 || pageSize <= 0 || pageSize == math.MaxInt {
		return CanonicalShadowPage{}, fmt.Errorf("%w: invalid page arguments", ErrCanonicalShadowInvalidEvent)
	}
	var result CanonicalShadowPage
	started := time.Now()
	err := b.withCanonicalShadowSnapshot(ctx, func(tx pgx.Tx) error {
		compacted, err := durableCompactedRevision(ctx, tx)
		if err != nil {
			return err
		}
		if compacted > afterRevision+1 {
			return fmt.Errorf("%w: compacted=%d cursor=%d", ErrCanonicalShadowCompacted, compacted, afterRevision)
		}
		bounds, boundArgs := shadowRangePredicate("e", ranges, 3)
		args := []any{afterRevision, throughRevision}
		args = append(args, boundArgs...)
		args = append(args, pageSize+1)
		query := fmt.Sprintf(`
			SELECT e.revision, e.event_id, e.key, e.event_type, e.version
			FROM kv_events e
			WHERE e.revision > $1 AND e.revision <= $2 AND %s
			  AND (
				e.event_type IS NULL OR e.event_type NOT IN (0, 1) OR
				e.version IS NULL OR e.version <= 0 OR
				e.event_type = 1 OR (e.event_type = 0 AND e.version = 1)
			  )
			ORDER BY e.revision, e.event_id
			LIMIT $%d`, bounds, 3+len(boundArgs))
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("failed to query canonical shadow events: %w", err)
		}
		defer rows.Close()
		events := make([]CanonicalShadowEvent, 0, pageSize+1)
		for rows.Next() {
			var event CanonicalShadowEvent
			var eventType pgtype.Int2
			var version pgtype.Int8
			if err := rows.Scan(&event.Revision, &event.EventID, &event.Key, &eventType, &version); err != nil {
				return fmt.Errorf("failed to scan canonical shadow event: %w", err)
			}
			if !eventType.Valid || !version.Valid {
				return fmt.Errorf("%w: null event metadata at revision %d", ErrCanonicalShadowInvalidEvent, event.Revision)
			}
			event.EventType = backend.EventType(eventType.Int16)
			event.Version = version.Int64
			if event.Revision <= 0 || event.EventID <= 0 || len(event.Key) == 0 || event.Version <= 0 ||
				(event.EventType == backend.EventTypePut && event.Version != 1) ||
				(event.EventType != backend.EventTypePut && event.EventType != backend.EventTypeDelete) {
				return fmt.Errorf("%w: malformed event at revision %d", ErrCanonicalShadowInvalidEvent, event.Revision)
			}
			event.Key = append([]byte(nil), event.Key...)
			events = append(events, event)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("canonical shadow event iteration failed: %w", err)
		}
		if len(events) <= pageSize {
			result.Events = events
			result.CompleteThrough = throughRevision
			result.CaughtUp = true
			return nil
		}
		boundary := events[pageSize].Revision
		cut := sortSearchRevision(events, boundary)
		if cut == 0 {
			return fmt.Errorf("%w: revision %d", ErrCanonicalShadowRevisionTooLarge, boundary)
		}
		result.Events = events[:cut]
		result.CompleteThrough = events[cut-1].Revision
		return nil
	})
	result.QueryDuration = time.Since(started)
	return result, err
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

func sortSearchRevision(events []CanonicalShadowEvent, revision int64) int {
	return sort.Search(len(events), func(i int) bool { return events[i].Revision >= revision })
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
