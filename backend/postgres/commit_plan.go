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
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/Azure/dovetail/backend"
)

type commitResultKind uint8

const (
	commitExec commitResultKind = iota
	commitTransition
	commitRequireOne
	// commitRequireRows requires exactly commitStatement.rows affected rows.
	commitRequireRows
)

type commitStatement struct {
	query        string
	args         []any
	resultKind   commitResultKind
	errorContext string
	revision     int64
	key          []byte
	rows         int64
}

// fencedPrerequisitesQuery checks, in one statement, that no key in $1 has a
// kv_latest row at or above its paired minimum revision in $2. It is the
// conjunction of the single-key prerequisite over every pair, read from one
// statement snapshot instead of one per key.
const fencedPrerequisitesQuery = `SELECT NOT EXISTS (
	SELECT 1 FROM unnest($1::bytea[], $2::bigint[]) AS c(key, revision)
	JOIN kv_latest l ON l.key = c.key
	WHERE l.mod_revision >= c.revision)`

// fencedEventsQuery writes a batch of events on distinct keys in one
// statement: each row of the unnested arrays is inserted into kv_events and
// upserted into kv_latest exactly as the single-event statement would. Keys
// must be distinct, since one INSERT ... ON CONFLICT cannot update a row
// twice. Events are inserted in input order, so event_ids follow it as the
// single-event statements' do: events of one revision (a Txn's operations)
// are read back in (revision, event_id) order, which must be operation
// order. kv_latest rows are written in key order.
const fencedEventsQuery = `
	WITH input AS (
		SELECT * FROM unnest($1::bigint[], $2::bytea[], $3::bytea[], $4::smallint[], $5::bigint[],
		                     $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[]) WITH ORDINALITY
			AS t(revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id, ordinality)
	), inserted AS (
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		SELECT revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id
		FROM input ORDER BY ordinality
		RETURNING event_id, revision, key, event_type, lease_id, create_revision, mod_revision, version, prev_event_id
	)
	INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
	SELECT key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id
	FROM inserted ORDER BY key
	ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
	                                mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
	                                lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
	                                prev_event_id = EXCLUDED.prev_event_id`

// fencedSetMinimum is the fewest distinct keys a fenced plan writes or checks
// with set-based statements. Below it the array statements cost PostgreSQL
// more than per-key statements do; at 64 keys they took about 0.75x the time
// and at 160 keys about 0.65x, measured on one backend with 1 KiB values.
const fencedSetMinimum = 32

// fencedSetMaxBytes bounds the key and value bytes (logicalBytes) of a plan
// that uses set-based statements. They send every key, or every value, in
// one array parameter, and PostgreSQL caps a single value and a single
// protocol message at 1 GiB; larger plans keep per-key statements.
const fencedSetMaxBytes = 64 << 20

// fencedSetStatements enables the set-based fenced statements. Only a
// non-parallel test clears it, to write through the per-key statements.
var fencedSetStatements = true

// setBasedFencedEvents reports whether a fenced plan writes events with one
// set-based statement: at least fencedSetMinimum events, no live-transition tracking
// (which needs per-key prior state and locks), and every key distinct.
func setBasedFencedEvents(req *backend.CommitBatchRequest) bool {
	if !fencedSetStatements || req.TrackLiveTransitions || len(req.Events) < fencedSetMinimum {
		return false
	}
	seen := make(map[string]struct{}, len(req.Events))
	for _, ev := range req.Events {
		if _, dup := seen[string(ev.Key)]; dup {
			return false
		}
		seen[string(ev.Key)] = struct{}{}
	}
	return true
}

// fencedEventsStatement builds the set-based statement for events on
// distinct keys. Its arguments are column arrays in event order, which is
// the order the events are inserted in.
func fencedEventsStatement(events []backend.EventWrite) commitStatement {
	n := len(events)
	revisions, keys, values := make([]int64, n), make([][]byte, n), make([][]byte, n)
	types, leases, creates := make([]int16, n), make([]int64, n), make([]int64, n)
	mods, versions, prevs := make([]int64, n), make([]int64, n), make([]int64, n)
	for i, ev := range events {
		eventType := backend.EventTypePut
		if ev.IsDelete {
			eventType = backend.EventTypeDelete
		}
		revisions[i], keys[i], values[i] = ev.Revision, ev.Key, ev.Value
		types[i], leases[i], creates[i] = int16(eventType), ev.LeaseID, ev.CreateRevision
		mods[i], versions[i], prevs[i] = ev.ModRevision, ev.Version, ev.PrevEventID
	}
	return commitStatement{
		query:        fencedEventsQuery,
		args:         []any{revisions, keys, values, types, leases, creates, mods, versions, prevs},
		resultKind:   commitRequireRows,
		rows:         int64(n),
		errorContext: "failed to execute batched events",
	}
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
	// logicalBytes counts event Key/Value bytes once per input, including
	// duplicates. It excludes fixed scalars, SQL, encodings, slice/struct
	// overhead, and additional argument/result copies.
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
	return buildCommitPlanWithKeyLocks(req, fenced, false)
}

// buildCommitPlanWithKeyLocks is buildCommitPlan that, with keyLocks, keeps the
// per-key advisory lock of live-transition tracking even when fenced: a shared
// epoch guard no longer serializes writers.
func buildCommitPlanWithKeyLocks(req *backend.CommitBatchRequest, fenced, keyLocks bool) (*commitPlan, error) {
	frozen := *req
	frozen.Events = slices.Clone(frozen.Events)
	frozen.LeaseGrants = slices.Clone(frozen.LeaseGrants)
	frozen.LeaseKeepalives = slices.Clone(frozen.LeaseKeepalives)
	frozen.LeaseDeletes = slices.Clone(frozen.LeaseDeletes)
	frozen.LeaseExpiryDeletes = slices.Clone(frozen.LeaseExpiryDeletes)
	p := &commitPlan{
		revisionToken:        frozen.RevisionToken,
		trackLiveTransitions: frozen.TrackLiveTransitions,
		eventInputCount:      len(frozen.Events),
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
		switch {
		case len(keys) == 0:
		case len(keys) < fencedSetMinimum || !fencedSetStatements || p.logicalBytes > fencedSetMaxBytes:
			for _, key := range keys {
				p.prerequisites = append(p.prerequisites, commitStatement{
					query: `SELECT NOT EXISTS (SELECT 1 FROM kv_latest WHERE key=$1 AND mod_revision >= $2)`,
					args:  []any{[]byte(key), minimum[key]},
				})
			}
		default:
			// One statement for every key: a pipelined statement per key costs
			// PostgreSQL a bind and execute each, serially on the batch's
			// backend, while every later revision waits on this batch.
			keyArgs, revisionArgs := make([][]byte, len(keys)), make([]int64, len(keys))
			for i, key := range keys {
				keyArgs[i], revisionArgs[i] = []byte(key), minimum[key]
			}
			p.prerequisites = append(p.prerequisites, commitStatement{
				query: fencedPrerequisitesQuery,
				args:  []any{keyArgs, revisionArgs},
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

	// A fenced batch on distinct keys writes its events in one statement
	// instead of one per event; lease mappings stay per event.
	setBased := fenced && p.logicalBytes <= fencedSetMaxBytes && setBasedFencedEvents(&frozen)
	if setBased {
		if err := p.appendStatement(fencedEventsStatement(frozen.Events)); err != nil {
			return nil, err
		}
	}
	for _, ev := range frozen.Events {
		p.revisions = append(p.revisions, ev.Revision)
		p.maxRevision = max(p.maxRevision, ev.Revision)
		if setBased {
			if ev.LeaseID != 0 {
				if err := p.appendStatement(commitStatement{
					query: `INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
					args:  []any{ev.LeaseID, ev.Key}, errorContext: "failed to insert lease mapping",
				}); err != nil {
					return nil, err
				}
			}
			continue
		}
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
			if fenced && !keyLocks && frozen.TrackLiveTransitions && i == 0 {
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
			if err == nil && s.resultKind == commitRequireRows && tag.RowsAffected() != s.rows {
				err = fmt.Errorf("wrote %d of %d events", tag.RowsAffected(), s.rows)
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

// kvEventsPrevRevision is the revision of the event prev names, for the
// event of key being written: the key's kv_latest row as the statement
// started, which a write's previous value is, or else a lookup of the event
// among the key's own events (prev_event_id always names an event of the
// same key), through the (key, revision) index: the range layout has no
// index on event_id alone, and a lookup by event_id would read every leaf's
// primary key. 0 for no previous value.
func kvEventsPrevRevision(key, prev string) string {
	return fmt.Sprintf(`CASE WHEN %[2]s = 0 THEN 0 ELSE COALESCE(
		(SELECT pl.revision FROM kv_latest pl WHERE pl.key = %[1]s AND pl.event_id = %[2]s),
		(SELECT pe.revision FROM kv_events pe WHERE pe.key = %[1]s AND pe.event_id = %[2]s LIMIT 1), 0) END`, key, prev)
}

// prevRevisionRewriter makes the plan's kv_events inserts also write
// prev_revision (range layout): the set-based statement, and the per-event
// statements with and without live-transition tracking.
var prevRevisionRewriter = strings.NewReplacer(
	"INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)",
	"INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id, prev_revision)",
	"prev_event_id\n\t\tFROM input ORDER BY ordinality",
	"prev_event_id, "+kvEventsPrevRevision("input.key", "input.prev_event_id")+"\n\t\tFROM input ORDER BY ordinality",
	"VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
	"VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, "+kvEventsPrevRevision("$2::bytea", "$9::bigint")+")",
	"SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9\n",
	"SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, "+kvEventsPrevRevision("$2::bytea", "$9::bigint")+"\n",
)

// prevRevisionSQLCache memoizes prevRevisionRewriter over the plan's few
// kv_events insert statements.
var prevRevisionSQLCache = newSQLRewriteCache(prevRevisionRewriter.Replace)

// writePrevRevision rewrites the plan's kv_events inserts to write
// prev_revision, for the range layout, where lookups of an event's previous
// value carry its revision. It fails if an insert escaped the rewrite.
func (p *commitPlan) writePrevRevision() error {
	for i := range p.statements {
		q := p.statements[i].query
		if !strings.Contains(q, "INSERT INTO kv_events") {
			continue
		}
		q = prevRevisionSQLCache.get(q)
		if !strings.Contains(q, "prev_event_id, prev_revision)") || !strings.Contains(q, "pl.revision") {
			return fmt.Errorf("kv_events insert does not write prev_revision: %s", q)
		}
		p.statements[i].query = q
	}
	return nil
}
