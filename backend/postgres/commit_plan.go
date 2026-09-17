// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/Azure/dovetail/backend"
)

type commitResultKind uint8

const (
	commitExec commitResultKind = iota
	commitTransition
	commitRequireOne
)

type commitStatement struct {
	query        string
	args         []any
	resultKind   commitResultKind
	errorContext string
	revision     int64
	key          []byte
}

// commitPlan owns its arguments. Its statement count is len(statements), excluding
// wrapper BEGIN/COMMIT. Input counts are not affected-row or SQL CPU estimates.
type commitPlan struct {
	revisionToken        backend.RevisionToken
	revisions            []int64
	statements           []commitStatement
	validations          []RevisionReadObservation
	prerequisites        []commitStatement
	trackLiveTransitions bool
	maxRevision          int64
	eventInputCount      int
	watchInputCount      int
	// logicalBytes counts event Key/Value and watch PatternKey/EventKey/EventValue
	// bytes once per input, including duplicates. It excludes fixed scalars, SQL,
	// encodings, slice/struct overhead, and additional argument/result copies.
	logicalBytes int
}

// checkedCommitAdd accounts for nonnegative counts without overflowing int.
func checkedCommitAdd(a, b int) (int, error) {
	if a < 0 || b < 0 || a > math.MaxInt-b {
		return 0, errors.New("commit plan size overflow")
	}
	return a + b, nil
}

func (p *commitPlan) appendStatement(s commitStatement) error {
	if _, err := checkedCommitAdd(len(p.statements), 1); err != nil {
		return err
	}
	p.statements = append(p.statements, s)
	return nil
}

// buildCommitPlan freezes the request once. The caller must keep the request and
// all reachable data immutable DURING this call; copying does not protect against
// concurrent caller writes. After it returns, no caller-owned data is retained.
// Wrappers perform their existing committed/nil/empty checks before calling it.
// fenced is trusted executor state, never inferred from the request token.
func buildCommitPlan(req *backend.CommitBatchRequest, fenced bool) (*commitPlan, error) {
	frozen := *req
	frozen.Events = slices.Clone(frozen.Events)
	frozen.WatchIndexes = slices.Clone(frozen.WatchIndexes)
	frozen.LeaseGrants = slices.Clone(frozen.LeaseGrants)
	frozen.LeaseKeepalives = slices.Clone(frozen.LeaseKeepalives)
	frozen.LeaseDeletes = slices.Clone(frozen.LeaseDeletes)
	frozen.LeaseExpiryDeletes = slices.Clone(frozen.LeaseExpiryDeletes)
	p := &commitPlan{
		revisionToken:        frozen.RevisionToken,
		trackLiveTransitions: frozen.TrackLiveTransitions,
		eventInputCount:      len(frozen.Events),
		watchInputCount:      len(frozen.WatchIndexes),
	}
	cloneBytes := func(b []byte) ([]byte, error) {
		var err error
		p.logicalBytes, err = checkedCommitAdd(p.logicalBytes, len(b))
		if err != nil {
			return nil, err
		}
		return bytes.Clone(b), nil
	}
	for i := range frozen.Events {
		ev := &frozen.Events[i]
		var err error
		if ev.Key, err = cloneBytes(ev.Key); err != nil {
			return nil, err
		}
		if ev.Value, err = cloneBytes(ev.Value); err != nil {
			return nil, err
		}
	}
	for i, entry := range frozen.WatchIndexes {
		w := *entry // Preserve the existing panic for a nil entry, rather than skip it.
		var err error
		if w.PatternKey, err = cloneBytes(w.PatternKey); err != nil {
			return nil, err
		}
		if w.EventKey, err = cloneBytes(w.EventKey); err != nil {
			return nil, err
		}
		if w.EventValue, err = cloneBytes(w.EventValue); err != nil {
			return nil, err
		}
		frozen.WatchIndexes[i] = &w
	}

	if fenced {
		minimum := make(map[string]int64)
		var keys []string
		for _, ev := range frozen.Events {
			key := string(ev.Key)
			if revision, exists := minimum[key]; !exists {
				keys = append(keys, key)
				minimum[key] = ev.Revision
			} else if ev.Revision < revision {
				minimum[key] = ev.Revision
			}
		}
		slices.Sort(keys)
		for _, key := range keys {
			p.prerequisites = append(p.prerequisites, commitStatement{
				query: `SELECT NOT EXISTS (SELECT 1 FROM kv_latest WHERE key=$1 AND mod_revision >= $2)`,
				args:  []any{[]byte(key), minimum[key]},
			})
		}
		seen := make(map[int64]struct{}, len(frozen.LeaseExpiryDeletes))
		for _, id := range frozen.LeaseExpiryDeletes {
			if _, duplicate := seen[id]; duplicate {
				return nil, backend.ErrRevisionPreparationChanged
			}
			seen[id] = struct{}{}
			p.prerequisites = append(p.prerequisites, commitStatement{
				query: `SELECT EXISTS (SELECT 1 FROM kv_leases WHERE lease_id=$1 AND expires_at <= now())`, args: []any{id},
			})
		}
	}

	for _, ev := range frozen.Events {
		p.revisions = append(p.revisions, ev.Revision)
		p.maxRevision = max(p.maxRevision, ev.Revision)
		eventType := backend.EventTypePut
		if ev.IsDelete {
			eventType = backend.EventTypeDelete
		}
		// Reuse the existing SQL builder only while constructing descriptors. A
		// pgx.Batch cannot be retained for reuse because SendBatch mutates it.
		var eventBatch pgx.Batch
		queueEventMutation(&eventBatch, ev, eventType, frozen.TrackLiveTransitions)
		for i, q := range eventBatch.QueuedQueries {
			// The epoch guard already serializes fenced writers across all keys.
			// Keep the transition CTE intact; omit only its advisory-lock descriptor.
			if fenced && frozen.TrackLiveTransitions && i == 0 {
				continue
			}
			s := commitStatement{query: q.SQL, args: q.Arguments, errorContext: "failed to execute batched event"}
			if frozen.TrackLiveTransitions {
				if i == 0 {
					s.errorContext = "failed to lock event key"
				} else {
					s.resultKind = commitTransition
					s.revision, s.key = ev.Revision, ev.Key
				}
			}
			if err := p.appendStatement(s); err != nil {
				return nil, err
			}
		}
		// Keep the existing mapping INSERT even for DELETE events with a lease.
		if ev.LeaseID != 0 {
			if err := p.appendStatement(commitStatement{
				query: `INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
				args:  []any{ev.LeaseID, ev.Key}, errorContext: "failed to insert lease mapping",
			}); err != nil {
				return nil, err
			}
		}
	}
	var watchBatch pgx.Batch
	for _, entry := range frozen.WatchIndexes {
		p.revisions = append(p.revisions, entry.Revision)
	}
	queueWatchIndexUnnest(&watchBatch, frozen.WatchIndexes)
	for _, q := range watchBatch.QueuedQueries {
		if err := p.appendStatement(commitStatement{query: q.SQL, args: q.Arguments, errorContext: "watch index bulk write failed"}); err != nil {
			return nil, err
		}
	}
	for _, grant := range frozen.LeaseGrants {
		if err := p.appendStatement(commitStatement{
			query: `INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at) VALUES ($1, $2, now() + interval '1 second' * $3::INTEGER)`,
			args:  []any{grant.LeaseID, grant.TTLSeconds, grant.TTLSeconds}, errorContext: "lease grant failed",
		}); err != nil {
			return nil, err
		}
	}
	for _, leaseID := range frozen.LeaseKeepalives {
		if err := p.appendStatement(commitStatement{
			query: `UPDATE kv_leases SET expires_at = now() + interval '1 second' * ttl_seconds WHERE lease_id = $1`,
			args:  []any{leaseID}, errorContext: "lease keepalive failed",
		}); err != nil {
			return nil, err
		}
	}
	for _, leaseID := range frozen.LeaseDeletes {
		if err := p.appendStatement(commitStatement{
			query: `DELETE FROM kv_leases WHERE lease_id = $1`,
			args:  []any{leaseID}, errorContext: "lease delete failed",
		}); err != nil {
			return nil, err
		}
	}
	for _, leaseID := range frozen.LeaseExpiryDeletes {
		kind := commitExec
		if fenced {
			kind = commitRequireOne
		}
		if err := p.appendStatement(commitStatement{
			query: `DELETE FROM kv_leases WHERE lease_id = $1 AND expires_at <= now()`,
			args:  []any{leaseID}, errorContext: "lease expiry delete failed",
			resultKind: kind,
		}); err != nil {
			return nil, err
		}
	}
	cleanupCount, err := checkedCommitAdd(len(frozen.LeaseDeletes), len(frozen.LeaseExpiryDeletes))
	if err != nil {
		return nil, err
	}
	if cleanupCount > 0 {
		// Preserve duplicates and revoke-before-expiry order, including mappings
		// for guarded expiry deletes that affect no rows.
		ids := make([]int64, 0, cleanupCount)
		ids = append(ids, frozen.LeaseDeletes...)
		ids = append(ids, frozen.LeaseExpiryDeletes...)
		if err := p.appendStatement(commitStatement{
			query: `DELETE FROM kv_key_leases WHERE lease_id = ANY($1::bigint[])`,
			args:  []any{ids}, errorContext: "lease key cleanup failed",
		}); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// queue returns fresh pgx bookkeeping on every call. Internal consumers must not
// mutate argument payloads, which remain owned by the immutable plan.
func (p *commitPlan) queue() *pgx.Batch {
	batch := &pgx.Batch{}
	for _, s := range p.statements {
		batch.Queue(s.query, slices.Clone(s.args)...)
	}
	return batch
}

// consume reads exactly the descriptor sequence; wrappers own Close and any
// BEGIN/COMMIT results. No partial result escapes on error.
func (p *commitPlan) consume(results pgx.BatchResults) (*backend.CommitBatchResult, error) {
	result := &backend.CommitBatchResult{MaxRevision: p.maxRevision}
	if p.trackLiveTransitions {
		result.LiveTransitions = make([]backend.LiveTransition, 0, p.eventInputCount)
	}
	for _, s := range p.statements {
		var err error
		if s.resultKind == commitTransition {
			var wasLive, isLive bool
			err = results.QueryRow().Scan(&wasLive, &isLive)
			if err == nil {
				result.LiveTransitions = append(result.LiveTransitions, backend.LiveTransition{
					Revision: s.revision, Key: append([]byte(nil), s.key...), WasLive: wasLive, IsLive: isLive,
				})
			}
		} else {
			tag, execErr := results.Exec()
			err = execErr
			if err == nil && s.resultKind == commitRequireOne && tag.RowsAffected() != 1 {
				err = backend.ErrRevisionPreparationChanged
			}
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.errorContext, err)
		}
	}
	return result, nil
}

// Prerequisites concern only the initial guarded database state, not earlier
// mutations in this batch. Consume all checks before submitting any DML.
func (t *revisionTx) validateCommitPrerequisites(ctx context.Context, plan *commitPlan) error {
	if err := t.guard(ctx); err != nil {
		return err
	}
	for _, check := range plan.prerequisites {
		var valid bool
		if err := t.QueryRow(ctx, check.query, check.args...).Scan(&valid); err != nil {
			return err
		}
		if !valid {
			t.failure = backend.ErrRevisionPreparationChanged
			return t.failure
		}
	}
	return nil
}
