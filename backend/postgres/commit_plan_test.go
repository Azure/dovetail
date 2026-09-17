// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// Independent SQL expectations: do not use the production queue helpers here.
const planTestEventSQL = `
WITH inserted AS (
 INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
 RETURNING event_id
)
INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
SELECT $2, event_id, $1, $7, $6, $5, $8, $4, $9 FROM inserted
ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
 mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
 lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
 prev_event_id = EXCLUDED.prev_event_id`

const planTestTrackedSQL = `
WITH prior AS MATERIALIZED (
 SELECT l.event_type FROM kv_latest l WHERE l.key = $2 FOR UPDATE OF l
), inserted AS (
 INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
 SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9
 FROM (SELECT COUNT(*) FROM prior) dependency
 RETURNING event_id
), updated AS (
 INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
 SELECT $2, event_id, $1, $7, $6, $5, $8, $4, $9 FROM inserted
 ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
 mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
 lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
 prev_event_id = EXCLUDED.prev_event_id
 RETURNING event_type
)
SELECT COALESCE((SELECT event_type = 0 FROM prior), false),
 COALESCE((SELECT event_type = 0 FROM updated), false)`

const planTestWatchSQL = `
INSERT INTO kv_watch_index
 (pattern_type, pattern_key, revision, sequence, event_key, event_type,
 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
SELECT * FROM unnest(
 $1::smallint[], $2::bytea[], $3::bigint[], $4::bigint[], $5::bytea[], $6::smallint[],
 $7::bytea[], $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[], $12::bigint[], $13::bigint[]
)`

func planTestRequest(track bool) *backend.CommitBatchRequest {
	return &backend.CommitBatchRequest{
		TrackLiveTransitions: track,
		Events: []backend.EventWrite{
			{Key: []byte("key"), Value: []byte("value"), Revision: 9, CreateRevision: 2, ModRevision: 9, Version: 3, LeaseID: 41, PrevEventID: 7},
			{Key: []byte("key"), Value: []byte{}, Revision: 10, CreateRevision: 2, ModRevision: 10, Version: 4, LeaseID: 41, PrevEventID: 8, IsDelete: true},
			{Key: nil, Value: nil, Revision: -1},
		},
		WatchIndexes: []*backend.WatchIndexEntry{{
			PatternType: backend.WatchPatternType(2), PatternKey: []byte("pat"), Revision: 999, Sequence: 12,
			EventKey: []byte("key"), EventType: backend.EventTypeDelete, EventValue: []byte("watch"),
			CreateRevision: 2, ModRevision: 10, Version: 4, LeaseID: 41, EventID: 21, PrevEventID: 20,
		}},
		LeaseGrants:     []backend.LeaseGrant{{LeaseID: 41, TTLSeconds: 30}},
		LeaseKeepalives: []int64{41}, LeaseDeletes: []int64{42, 42}, LeaseExpiryDeletes: []int64{43, 42},
	}
}

func planTestExpected(track bool) []commitStatement {
	eventSQL := planTestEventSQL
	kind := commitExec
	if track {
		eventSQL, kind = planTestTrackedSQL, commitTransition
	}
	var want []commitStatement
	events := []struct {
		args     []any
		key      []byte
		revision int64
	}{
		{[]any{int64(9), []byte("key"), []byte("value"), backend.EventTypePut, int64(41), int64(2), int64(9), int64(3), int64(7)}, []byte("key"), 9},
		{[]any{int64(10), []byte("key"), []byte{}, backend.EventTypeDelete, int64(41), int64(2), int64(10), int64(4), int64(8)}, []byte("key"), 10},
		{[]any{int64(-1), []byte(nil), []byte(nil), backend.EventTypePut, int64(0), int64(0), int64(0), int64(0), int64(0)}, nil, -1},
	}
	for i, ev := range events {
		if track {
			want = append(want, commitStatement{
				query: `SELECT pg_advisory_xact_lock(hashtextextended(encode($1::bytea, 'hex'), $2))`,
				args:  []any{ev.key, int64(4922247773505538380)}, errorContext: "failed to lock event key",
			})
		}
		s := commitStatement{query: eventSQL, args: ev.args, resultKind: kind, errorContext: "failed to execute batched event"}
		if track {
			s.key, s.revision = ev.key, ev.revision
		}
		want = append(want, s)
		if i < 2 {
			want = append(want, commitStatement{
				query: `INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
				args:  []any{int64(41), []byte("key")}, errorContext: "failed to insert lease mapping",
			})
		}
	}
	return append(want,
		commitStatement{query: planTestWatchSQL, args: []any{
			[]int16{2}, [][]byte{[]byte("pat")}, []int64{999}, []int64{12}, [][]byte{[]byte("key")}, []int16{1},
			[][]byte{[]byte("watch")}, []int64{2}, []int64{10}, []int64{4}, []int64{41}, []int64{21}, []int64{20},
		}, errorContext: "watch index bulk write failed"},
		commitStatement{query: `INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at) VALUES ($1, $2, now() + interval '1 second' * $3::INTEGER)`, args: []any{int64(41), int32(30), int32(30)}, errorContext: "lease grant failed"},
		commitStatement{query: `UPDATE kv_leases SET expires_at = now() + interval '1 second' * ttl_seconds WHERE lease_id = $1`, args: []any{int64(41)}, errorContext: "lease keepalive failed"},
		commitStatement{query: `DELETE FROM kv_leases WHERE lease_id = $1`, args: []any{int64(42)}, errorContext: "lease delete failed"},
		commitStatement{query: `DELETE FROM kv_leases WHERE lease_id = $1`, args: []any{int64(42)}, errorContext: "lease delete failed"},
		commitStatement{query: `DELETE FROM kv_leases WHERE lease_id = $1 AND expires_at <= now()`, args: []any{int64(43)}, errorContext: "lease expiry delete failed"},
		commitStatement{query: `DELETE FROM kv_leases WHERE lease_id = $1 AND expires_at <= now()`, args: []any{int64(42)}, errorContext: "lease expiry delete failed"},
		commitStatement{query: `DELETE FROM kv_key_leases WHERE lease_id = ANY($1::bigint[])`, args: []any{[]int64{42, 42, 43, 42}}, errorContext: "lease key cleanup failed"},
	)
}

func assertPlanStatements(t *testing.T, p *commitPlan, want []commitStatement) {
	t.Helper()
	batch := p.queue()
	require.Len(t, p.statements, len(want))
	require.Equal(t, len(want), batch.Len())
	for i, s := range want {
		got := p.statements[i]
		assert.Equal(t, strings.Fields(s.query), strings.Fields(got.query), "statement %d SQL", i)
		assert.Equal(t, s.args, got.args, "statement %d typed args", i)
		assert.Equal(t, s.resultKind, got.resultKind, "statement %d result kind", i)
		assert.Equal(t, s.errorContext, got.errorContext, "statement %d context", i)
		assert.Equal(t, s.revision, got.revision)
		assert.Equal(t, s.key, got.key)
		assert.Equal(t, got.query, batch.QueuedQueries[i].SQL)
		assert.Equal(t, s.args, batch.QueuedQueries[i].Arguments)
	}
}

func TestCommitPlanMixedOwnership(t *testing.T) {
	t.Parallel()
	for _, track := range []bool{false, true} {
		t.Run(fmt.Sprintf("tracking=%t", track), func(t *testing.T) {
			t.Parallel()
			req := planTestRequest(track)
			p, err := buildCommitPlan(req, false)
			require.NoError(t, err)
			// Mutate every reachable mutable input, then replace all slice headers.
			for i := range req.Events {
				for _, b := range [][]byte{req.Events[i].Key, req.Events[i].Value} {
					for j := range b {
						b[j] = 'x'
					}
				}
				req.Events[i] = backend.EventWrite{Revision: 5000}
			}
			for i, w := range req.WatchIndexes {
				for _, b := range [][]byte{w.PatternKey, w.EventKey, w.EventValue} {
					for j := range b {
						b[j] = 'x'
					}
				}
				*w = backend.WatchIndexEntry{Revision: 6000}
				req.WatchIndexes[i] = nil
			}
			req.LeaseGrants[0] = backend.LeaseGrant{LeaseID: 100, TTLSeconds: -1}
			for _, ids := range [][]int64{req.LeaseKeepalives, req.LeaseDeletes, req.LeaseExpiryDeletes} {
				for i := range ids {
					ids[i] = 100
				}
			}
			*req = backend.CommitBatchRequest{TrackLiveTransitions: !track}

			want := planTestExpected(track)
			assertPlanStatements(t, p, want)
			assert.Equal(t, 3, p.eventInputCount)
			assert.Equal(t, 1, p.watchInputCount)
			assert.Equal(t, 22, p.logicalBytes) // 3+5+3 event bytes, 3+3+5 watch bytes.
			assert.Equal(t, int64(10), p.maxRevision)
			// SendBatch may rewrite query bookkeeping. Never reuse a queued batch.
			first, second := p.queue(), p.queue()
			require.NotSame(t, first, second)
			require.NotSame(t, first.QueuedQueries[0], second.QueuedQueries[0])
			first.QueuedQueries[0].SQL = "rewritten"
			first.QueuedQueries[0].Arguments[0] = "replaced"
			assertPlanStatements(t, p, want)

			br := &planTestResults{t: t, want: want, failAt: -1}
			result, err := p.consume(br)
			require.NoError(t, err)
			assert.Equal(t, len(want), br.next)
			assert.Zero(t, br.closes)
			assert.Equal(t, int64(10), result.MaxRevision)
			if track {
				require.Equal(t, []backend.LiveTransition{
					{Revision: 9, Key: []byte("key"), WasLive: false, IsLive: true},
					{Revision: 10, Key: []byte("key"), WasLive: true, IsLive: false},
					{Revision: -1, Key: nil, WasLive: false, IsLive: true},
				}, result.LiveTransitions)
				result.LiveTransitions[0].Key[0] = 'z'
				assert.Equal(t, []byte("key"), result.LiveTransitions[1].Key)
				assert.Equal(t, 3, br.scans)
				assertPlanStatements(t, p, want)
			} else {
				assert.Nil(t, result.LiveTransitions)
				assert.Zero(t, br.scans)
			}
		})
	}
}

// Scripted results validate the method and typed Scan destinations at each index,
// independently of the production plan. No database or pool seam is required.
type planTestResults struct {
	t                   *testing.T
	want                []commitStatement
	next, scans, closes int
	failAt              int
	err, closeErr       error
}

func (r *planTestResults) Exec() (pgconn.CommandTag, error) {
	r.t.Helper()
	require.Less(r.t, r.next, len(r.want))
	require.Equal(r.t, commitExec, r.want[r.next].resultKind)
	i := r.next
	r.next++
	if i == r.failAt {
		return pgconn.CommandTag{}, r.err
	}
	return pgconn.NewCommandTag("UPDATE 0"), nil
}

type planTestRow func(...any) error

func (r planTestRow) Scan(dest ...any) error { return r(dest...) }

func (r *planTestResults) QueryRow() pgx.Row {
	r.t.Helper()
	require.Less(r.t, r.next, len(r.want))
	require.Equal(r.t, commitTransition, r.want[r.next].resultKind)
	i := r.next
	r.next++
	return planTestRow(func(dest ...any) error {
		require.Len(r.t, dest, 2)
		wasLive, ok := dest[0].(*bool)
		require.True(r.t, ok)
		isLive, ok := dest[1].(*bool)
		require.True(r.t, ok)
		*wasLive, *isLive = r.scans%2 != 0, r.scans%2 == 0
		r.scans++
		if i == r.failAt {
			return r.err
		}
		return nil
	})
}

func (r *planTestResults) Query() (pgx.Rows, error) {
	r.t.Fatal("unexpected Query")
	return nil, errors.New("unexpected Query")
}

func (r *planTestResults) Close() error { r.closes++; return r.closeErr }

func TestCommitPlanResultErrors(t *testing.T) {
	t.Parallel()
	for _, track := range []bool{false, true} {
		want := planTestExpected(track)
		for i := range want {
			t.Run(fmt.Sprintf("tracking=%t/statement=%d", track, i), func(t *testing.T) {
				t.Parallel()
				p, err := buildCommitPlan(planTestRequest(track), false)
				require.NoError(t, err)
				failure := errors.New("script failure")
				br := &planTestResults{t: t, want: want, failAt: i, err: failure}
				result, err := p.consume(br)
				require.Nil(t, result)
				require.ErrorIs(t, err, failure)
				assert.EqualError(t, err, want[i].errorContext+": script failure")
				assert.Equal(t, i+1, br.next)
				assert.Zero(t, br.closes)
			})
		}
	}
}

func TestCommitPlanStatementCount(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		req   backend.CommitBatchRequest
		count int
	}{
		{name: "empty"},
		{name: "tracking only", req: backend.CommitBatchRequest{TrackLiveTransitions: true}},
		{name: "put", req: backend.CommitBatchRequest{Events: []backend.EventWrite{{}}}, count: 1},
		{name: "delete", req: backend.CommitBatchRequest{Events: []backend.EventWrite{{IsDelete: true}}}, count: 1},
		{name: "leased delete", req: backend.CommitBatchRequest{Events: []backend.EventWrite{{IsDelete: true, LeaseID: 1}}}, count: 2},
		{name: "tracked put", req: backend.CommitBatchRequest{TrackLiveTransitions: true, Events: []backend.EventWrite{{}}}, count: 2},
		{name: "tracked leased delete", req: backend.CommitBatchRequest{TrackLiveTransitions: true, Events: []backend.EventWrite{{IsDelete: true, LeaseID: 1}}}, count: 3},
		{name: "watch only", req: backend.CommitBatchRequest{WatchIndexes: []*backend.WatchIndexEntry{{Revision: 100}}}, count: 1},
		{name: "tracked watch only", req: backend.CommitBatchRequest{TrackLiveTransitions: true, WatchIndexes: []*backend.WatchIndexEntry{{Revision: 100}}}, count: 1},
		{name: "grant", req: backend.CommitBatchRequest{LeaseGrants: []backend.LeaseGrant{{}}}, count: 1},
		{name: "keepalive", req: backend.CommitBatchRequest{LeaseKeepalives: []int64{1}}, count: 1},
		{name: "delete lease", req: backend.CommitBatchRequest{LeaseDeletes: []int64{1}}, count: 2},
		{name: "expiry", req: backend.CommitBatchRequest{LeaseExpiryDeletes: []int64{1}}, count: 2},
		{name: "duplicates", req: backend.CommitBatchRequest{LeaseDeletes: []int64{1, 1}, LeaseExpiryDeletes: []int64{1, 1}}, count: 5},
		{name: "negative revisions", req: backend.CommitBatchRequest{Events: []backend.EventWrite{{Revision: -5}, {Revision: -1}}}, count: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := buildCommitPlan(&tt.req, false)
			require.NoError(t, err)
			assert.Len(t, p.statements, tt.count)
			assert.Equal(t, tt.count, p.queue().Len())
			assert.Zero(t, p.maxRevision)
			assert.Equal(t, len(tt.req.Events), p.eventInputCount)
			assert.Equal(t, len(tt.req.WatchIndexes), p.watchInputCount)
			if len(tt.req.Events) == 0 {
				want := make([]commitStatement, tt.count) // Every non-event statement uses Exec.
				br := &planTestResults{t: t, want: want, failAt: -1}
				result, err := p.consume(br)
				require.NoError(t, err)
				assert.Equal(t, tt.count, br.next)
				assert.Equal(t, tt.req.TrackLiveTransitions, result.LiveTransitions != nil)
			}
		})
	}
	for _, track := range []bool{false, true} {
		t.Run(fmt.Sprintf("1000/tracking=%t", track), func(t *testing.T) {
			t.Parallel()
			req := backend.CommitBatchRequest{TrackLiveTransitions: track}
			for range 1000 {
				req.Events = append(req.Events, backend.EventWrite{Key: []byte("same"), Value: []byte("v"), LeaseID: 1})
				req.WatchIndexes = append(req.WatchIndexes, &backend.WatchIndexEntry{PatternKey: []byte("p"), EventKey: []byte("same"), EventValue: []byte("v")})
			}
			p, err := buildCommitPlan(&req, false)
			require.NoError(t, err)
			// Raw invariant: one mutation + one mapping per event; tracking adds
			// one lock per event; all 1000 watches share exactly one statement.
			count := 2001
			if track {
				count = 3001
			}
			assert.Len(t, p.statements, count)
			assert.Equal(t, count, p.queue().Len())
			assert.Equal(t, 1000, p.eventInputCount)
			assert.Equal(t, 1000, p.watchInputCount)
			assert.Equal(t, 11000, p.logicalBytes)
		})
	}
}

func TestCommitPlanNilAndEmptyBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		input, resultKey []byte
	}{
		{name: "nil remains nil"},
		{name: "empty result normalizes to nil", input: []byte{}},
		{name: "nonempty result owns copy", input: []byte("key"), resultKey: []byte("key")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b := tt.input
			p, err := buildCommitPlan(&backend.CommitBatchRequest{
				TrackLiveTransitions: true,
				Events:               []backend.EventWrite{{Key: b, Value: b}},
				WatchIndexes:         []*backend.WatchIndexEntry{{PatternKey: b, EventKey: b, EventValue: b}},
			}, false)
			require.NoError(t, err)
			batch := p.queue()
			assert.Equal(t, b, batch.QueuedQueries[0].Arguments[0])
			assert.Equal(t, b, batch.QueuedQueries[1].Arguments[1])
			assert.Equal(t, b, batch.QueuedQueries[1].Arguments[2])
			for _, i := range []int{1, 4, 6} {
				assert.Equal(t, [][]byte{b}, batch.QueuedQueries[2].Arguments[i])
			}
			br := &planTestResults{t: t, want: []commitStatement{{}, {resultKind: commitTransition}, {}}, failAt: -1}
			result, err := p.consume(br)
			require.NoError(t, err)
			require.Equal(t, tt.resultKey, result.LiveTransitions[0].Key)
			assert.Equal(t, 5*len(b), p.logicalBytes)
			if len(b) > 0 {
				result.LiveTransitions[0].Key[0] = 'x'
				assert.Equal(t, []byte("key"), b)
				assert.Equal(t, []byte("key"), p.statements[1].key)
				assert.Equal(t, []byte("key"), batch.QueuedQueries[1].Arguments[1])
			}
		})
	}
	assert.Panics(t, func() {
		_, _ = buildCommitPlan(&backend.CommitBatchRequest{WatchIndexes: []*backend.WatchIndexEntry{nil}}, false)
	})
}

func TestCheckedCommitAdd(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		a, b, want int
		fail       bool
	}{
		{name: "zero"},
		{name: "normal", a: 1000, b: 2000, want: 3000},
		{name: "maximum", a: math.MaxInt - 1, b: 1, want: math.MaxInt},
		{name: "maximum plus zero", a: math.MaxInt, want: math.MaxInt},
		{name: "overflow", a: math.MaxInt, b: 1, fail: true},
		{name: "aggregate overflow", a: math.MaxInt - 1, b: 2, fail: true},
		{name: "both maximum", a: math.MaxInt, b: math.MaxInt, fail: true},
		{name: "negative first", a: -1, fail: true},
		{name: "negative second", b: -1, fail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := checkedCommitAdd(tt.a, tt.b)
			if tt.fail {
				require.EqualError(t, err, "commit plan size overflow")
				assert.Zero(t, got)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

type planTestTx struct {
	pgx.Tx
	t                         *testing.T
	results                   *planTestResults
	afterSend                 func()
	commitErr                 error
	commits, rollbacks, sends int
}

func (tx *planTestTx) SendBatch(_ context.Context, batch *pgx.Batch) pgx.BatchResults {
	tx.sends++
	require.Equal(tx.t, len(tx.results.want), batch.Len())
	for i, want := range tx.results.want {
		assert.Equal(tx.t, strings.Fields(want.query), strings.Fields(batch.QueuedQueries[i].SQL))
		assert.Equal(tx.t, want.args, batch.QueuedQueries[i].Arguments)
	}
	if tx.afterSend != nil {
		tx.afterSend()
	}
	return tx.results
}

func (tx *planTestTx) Commit(context.Context) error   { tx.commits++; return tx.commitErr }
func (tx *planTestTx) Rollback(context.Context) error { tx.rollbacks++; return nil }

func TestCommitPlanTransactionWrapper(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                    string
		failAt                  int
		commitFails, closeFails bool
	}{
		{name: "success", failAt: -1},
		{name: "close ignored", failAt: -1, closeFails: true},
		{name: "commit failure", failAt: -1, commitFails: true},
	}
	for i := range planTestExpected(true) {
		tests = append(tests, struct {
			name                    string
			failAt                  int
			commitFails, closeFails bool
		}{name: fmt.Sprintf("result failure %d", i), failAt: i})
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			failure := errors.New("wrapper failure")
			want := planTestExpected(true)
			br := &planTestResults{t: t, want: want, failAt: tt.failAt, err: failure}
			req := planTestRequest(true)
			tx := &planTestTx{t: t, results: br, afterSend: func() { *req = backend.CommitBatchRequest{} }}
			if tt.commitFails {
				tx.commitErr = failure
			}
			if tt.closeFails {
				br.closeErr = failure
			}
			wrapper := &Transaction{tx: tx, ctx: context.Background()}
			result, err := wrapper.CommitBatch(context.Background(), req)
			assert.Equal(t, 1, tx.sends)
			assert.Equal(t, 1, br.closes)
			if tt.failAt >= 0 || tt.commitFails {
				require.Nil(t, result)
				require.ErrorIs(t, err, failure)
				prefix := "failed to commit transaction"
				if tt.failAt >= 0 {
					prefix = want[tt.failAt].errorContext
				}
				assert.EqualError(t, err, prefix+": wrapper failure")
				assert.False(t, wrapper.committed)
				assert.Equal(t, 1, tx.rollbacks)
			} else {
				require.NoError(t, err)
				assert.Equal(t, int64(10), result.MaxRevision)
				require.Len(t, result.LiveTransitions, 3)
				assert.True(t, wrapper.committed)
				assert.Zero(t, tx.rollbacks)
			}
			if tt.failAt >= 0 {
				assert.Zero(t, tx.commits)
			} else {
				assert.Equal(t, 1, tx.commits)
			}
		})
	}
}

func TestCommitPlanWrapperFastPaths(t *testing.T) {
	t.Parallel()
	for _, req := range []*backend.CommitBatchRequest{nil, {}, {TrackLiveTransitions: true}} {
		t.Run(fmt.Sprintf("request=%v", req), func(t *testing.T) {
			t.Parallel()
			tx := &planTestTx{t: t}
			regular := &Transaction{tx: tx, ctx: context.Background()}
			result, err := regular.CommitBatch(context.Background(), req)
			require.NoError(t, err)
			assert.Equal(t, &backend.CommitBatchResult{}, result)
			assert.True(t, regular.committed)
			assert.Equal(t, 1, tx.commits)
			assert.Zero(t, tx.sends)
			assert.Zero(t, tx.rollbacks)
			// A nil pool connection proves this path neither sends nor releases.
			pipeline := &PipelinedTxn{}
			result, err = pipeline.CommitBatch(context.Background(), req)
			require.NoError(t, err)
			assert.Equal(t, &backend.CommitBatchResult{}, result)
			assert.True(t, pipeline.committed)
		})
	}
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("already committed/pipeline=%t", pipeline), func(t *testing.T) {
			t.Parallel()
			// Invalid watch entry must never reach the builder after committed.
			req := &backend.CommitBatchRequest{WatchIndexes: []*backend.WatchIndexEntry{nil}}
			var result *backend.CommitBatchResult
			var err error
			if pipeline {
				result, err = (&PipelinedTxn{committed: true}).CommitBatch(context.Background(), req)
			} else {
				result, err = (&Transaction{committed: true}).CommitBatch(context.Background(), req)
			}
			assert.Nil(t, result)
			assert.EqualError(t, err, "transaction already committed")
		})
	}
	failure := errors.New("commit failed")
	tx := &planTestTx{t: t, commitErr: failure}
	wrapper := &Transaction{tx: tx, ctx: context.Background()}
	result, err := wrapper.CommitBatch(context.Background(), nil)
	assert.Nil(t, result)
	assert.ErrorIs(t, err, failure)
	assert.EqualError(t, err, "failed to commit transaction: commit failed")
	assert.False(t, wrapper.committed)
	assert.Equal(t, 1, tx.rollbacks)
}
