// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// newTestSnapshot returns a minimal Snapshot suitable for calling query-builder methods.
// No real database connection is needed for these unit tests.
func newTestSnapshot() *Snapshot {
	return &Snapshot{}
}

// TestBuildAtRevisionWithOptionsQuery_DeleteCorrectness verifies that the
// event_type = 0 (PUT) filter is in the OUTER WHERE clause, not the inner
// DISTINCT ON subquery.  If the filter were inner, DISTINCT ON would skip the
// DELETE event and fall back to a prior stale PUT, making a deleted key appear
// to still exist at that revision.
func TestBuildAtRevisionWithOptionsQuery_DeleteCorrectness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		revision int64
		opts     *backend.RangeQueryOptions
		// wantInnerNoEventType asserts event_type does NOT appear before DISTINCT ON
		// wantOuterEventType asserts event_type = 0 appears AFTER the inner subquery
	}{
		{
			name:     "basic range",
			revision: 300,
			opts: &backend.RangeQueryOptions{
				StartKey: []byte("/registry/pods/"),
				EndKey:   []byte("/registry/pods0"),
			},
		},
		{
			name:     "no end key",
			revision: 100,
			opts: &backend.RangeQueryOptions{
				StartKey: []byte("/registry/"),
			},
		},
		{
			name:     "with mod revision filters",
			revision: 500,
			opts: &backend.RangeQueryOptions{
				StartKey:       []byte("/registry/"),
				EndKey:         []byte("/registry0"),
				MinModRevision: 10,
				MaxModRevision: 400,
			},
		},
		{
			name:     "with create revision filters",
			revision: 500,
			opts: &backend.RangeQueryOptions{
				StartKey:          []byte("/registry/"),
				EndKey:            []byte("/registry0"),
				MinCreateRevision: 1,
				MaxCreateRevision: 200,
			},
		},
		{
			name:     "with limit",
			revision: 200,
			opts: &backend.RangeQueryOptions{
				StartKey: []byte("/registry/"),
				EndKey:   []byte("/registry0"),
				Limit:    100,
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestSnapshot()
			query, args := s.buildAtRevisionWithOptionsQuery(tc.revision, tc.opts)

			require.NotEmpty(t, query, "query must not be empty")
			require.NotEmpty(t, args, "args must include at least StartKey and revision")

			// The inner DISTINCT ON subquery must NOT filter on event_type.
			// We verify this by asserting that event_type does not appear before
			// the closing paren of the subquery (i.e. before "subq").
			innerEnd := strings.Index(query, "subq")
			require.Greater(t, innerEnd, 0, "query must contain 'subq' alias")
			inner := query[:innerEnd]
			assert.NotContains(t, inner, "event_type = 0",
				"event_type = 0 must NOT appear inside the DISTINCT ON subquery")

			// The outer query MUST filter on event_type = 0.
			outer := query[innerEnd:]
			assert.Contains(t, outer, "event_type = 0",
				"event_type = 0 must appear in the outer WHERE clause")

			// The inner SELECT must expose event_type so the outer filter can use it.
			assert.Contains(t, inner, "e.event_type",
				"inner SELECT must include e.event_type for the outer filter")
		})
	}
}

// TestBuildAtRevisionCountQuery_DeleteCorrectness verifies the same SQL
// correctness property for the COUNT variant of the historical range query.
func TestBuildAtRevisionCountQuery_DeleteCorrectness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		revision int64
		opts     *backend.RangeQueryOptions
	}{
		{
			name:     "basic range",
			revision: 300,
			opts: &backend.RangeQueryOptions{
				StartKey: []byte("/registry/pods/"),
				EndKey:   []byte("/registry/pods0"),
			},
		},
		{
			name:     "no end key",
			revision: 100,
			opts: &backend.RangeQueryOptions{
				StartKey: []byte("/registry/"),
			},
		},
		{
			name:     "with all revision filters",
			revision: 500,
			opts: &backend.RangeQueryOptions{
				StartKey:          []byte("/registry/"),
				EndKey:            []byte("/registry0"),
				MinModRevision:    10,
				MaxModRevision:    400,
				MinCreateRevision: 1,
				MaxCreateRevision: 200,
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newTestSnapshot()
			query, args := s.buildAtRevisionCountQuery(tc.revision, tc.opts)

			require.NotEmpty(t, query, "query must not be empty")
			require.NotEmpty(t, args, "args must include at least StartKey and revision")

			// The inner DISTINCT ON subquery must NOT filter on event_type.
			innerEnd := strings.Index(query, "subq")
			require.Greater(t, innerEnd, 0, "query must contain 'subq' alias")
			inner := query[:innerEnd]
			assert.NotContains(t, inner, "event_type = 0",
				"event_type = 0 must NOT appear inside the DISTINCT ON subquery")

			// The outer query MUST filter on event_type = 0.
			outer := query[innerEnd:]
			assert.Contains(t, outer, "event_type = 0",
				"event_type = 0 must appear in the outer WHERE clause")

			// The inner SELECT must expose event_type so the outer WHERE can use it.
			assert.Contains(t, inner, "e.event_type",
				"inner SELECT must include e.event_type for the outer filter")
		})
	}
}

// TestBuildAtRevisionWithOptionsQuery_ArgBinding verifies that query args are
// bound in the correct positional order.
func TestBuildAtRevisionWithOptionsQuery_ArgBinding(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/a/"),
		EndKey:   []byte("/b/"),
		Limit:    50,
	}
	s := newTestSnapshot()
	_, args := s.buildAtRevisionWithOptionsQuery(42, opts)

	// $1 = StartKey, $2 = revision, $3 = EndKey, $4 = Limit+1
	require.Len(t, args, 4, "expected 4 bound args: StartKey, revision, EndKey, Limit+1")
	assert.Equal(t, opts.StartKey, args[0])
	assert.Equal(t, int64(42), args[1])
	assert.Equal(t, opts.EndKey, args[2])
	assert.Equal(t, int64(51), args[3], "limit arg should be Limit+1 for has-more detection")
}

// TestBuildAtRevisionCountQuery_ArgBinding verifies count query arg ordering.
func TestBuildAtRevisionCountQuery_ArgBinding(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/a/"),
		EndKey:   []byte("/b/"),
	}
	s := newTestSnapshot()
	_, args := s.buildAtRevisionCountQuery(99, opts)

	// $1 = StartKey, $2 = revision, $3 = EndKey
	require.Len(t, args, 3, "expected 3 bound args: StartKey, revision, EndKey")
	assert.Equal(t, opts.StartKey, args[0])
	assert.Equal(t, int64(99), args[1])
	assert.Equal(t, opts.EndKey, args[2])
}

func TestBuildScanWatchIndexQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		minSequence int64
		limit       int
		wantCursor  string
		wantArgs    []interface{}
		wantLimit   string
	}{
		{
			name:        "compound cursor uses row comparison",
			minSequence: 7,
			limit:       5000,
			wantCursor:  "(revision, sequence) > ($3, $4)",
			wantArgs:    []interface{}{backend.WatchPatternExact, []byte("/registry/pods/a"), int64(42), int64(7), int64(100)},
			wantLimit:   "LIMIT 5000",
		},
		{
			name:        "simple revision cursor unchanged",
			minSequence: 0,
			limit:       0,
			wantCursor:  "revision >= $3",
			wantArgs:    []interface{}{backend.WatchPatternExact, []byte("/registry/pods/a"), int64(42), int64(100)},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			query, args := buildScanWatchIndexQuery(
				backend.WatchPatternExact,
				[]byte("/registry/pods/a"),
				42,
				100,
				tc.minSequence,
				tc.limit,
			)

			assert.Contains(t, query, tc.wantCursor)
			assert.NotContains(t, query, " OR ")
			assert.Contains(t, query, "ORDER BY revision, sequence")
			assert.Equal(t, tc.wantArgs, args)
			if tc.wantLimit == "" {
				assert.NotContains(t, query, "LIMIT")
			} else {
				assert.Contains(t, query, tc.wantLimit)
			}
		})
	}
}

func TestScanWatchIndexCompoundCursor(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}

	ctx := context.Background()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("failed to configure PostgreSQL pool: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("PostgreSQL is unavailable: %v", err)
	}

	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()

	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_watch_index (
			pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL,
			revision BIGINT NOT NULL,
			sequence BIGINT NOT NULL,
			event_key BYTEA NOT NULL,
			event_type SMALLINT NOT NULL,
			event_value BYTEA,
			create_revision BIGINT NOT NULL,
			mod_revision BIGINT NOT NULL,
			version BIGINT NOT NULL,
			lease_id BIGINT,
			event_id BIGINT NOT NULL,
			prev_event_id BIGINT
		);
		INSERT INTO kv_watch_index (
			pattern_type, pattern_key, revision, sequence, event_key, event_type,
			event_value, create_revision, mod_revision, version, event_id
		) VALUES
			(0, '/watched', 10, 1, '/watched/a', 0, 'a', 1, 10, 1, 1),
			(0, '/watched', 10, 2, '/watched/b', 0, 'b', 1, 10, 1, 2),
			(0, '/watched', 10, 3, '/watched/c', 0, 'c', 1, 10, 1, 3),
			(0, '/watched', 11, 1, '/watched/d', 0, 'd', 1, 11, 1, 4),
			(0, '/other', 11, 1, '/other/a', 0, 'x', 1, 11, 1, 5)
	`)
	require.NoError(t, err)

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	snapshot := &Snapshot{tx: tx}
	iterator, err := snapshot.ScanWatchIndex(ctx, backend.WatchPatternExact, []byte("/watched"), 10, 11, 2, 1)
	require.NoError(t, err)
	defer iterator.Close()

	require.NoError(t, iterator.Next())
	require.True(t, iterator.Valid())
	assert.Equal(t, int64(10), iterator.Entry().Revision)
	assert.Equal(t, int64(3), iterator.Entry().Sequence)
	require.NoError(t, iterator.Next())
	assert.False(t, iterator.Valid())
}

type replayCursorTestTx struct {
	pgx.Tx
	rows pgx.Rows
}

func (tx *replayCursorTestTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return tx.rows, nil
}

type replayCursorTestRows struct {
	pgx.Rows
	remaining int
	closed    bool
	closeErr  error
}

func (r *replayCursorTestRows) Close() { r.closed = true }

func (r *replayCursorTestRows) Next() bool {
	if r.closed || r.remaining == 0 {
		r.Close()
		return false
	}
	r.remaining--
	return true
}

func (r *replayCursorTestRows) Scan(...any) error { return nil }

func (r *replayCursorTestRows) Err() error {
	if r.closed {
		return r.closeErr
	}
	return nil
}

func TestForEachEventInRevisionRangeFilteredAfterCloseError(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		stopAfter int
		wantCalls int
	}{
		{name: "callback stop", stopAfter: 1, wantCalls: 1},
		{name: "full page callback stop", stopAfter: 2, wantCalls: 2},
		{name: "full page exhaustion", wantCalls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			closeErr := errors.New("terminal error surfaced by Close")
			rows := &replayCursorTestRows{remaining: 2, closeErr: closeErr}
			snapshot := &Snapshot{tx: &replayCursorTestTx{rows: rows}}
			calls := 0
			err := snapshot.ForEachEventInRevisionRangeFilteredAfter(context.Background(), 10, 11, 103, 2, nil, nil, func(*backend.Event) bool {
				calls++
				return calls != tt.stopAfter
			})
			require.ErrorIs(t, err, closeErr)
			assert.Equal(t, tt.wantCalls, calls)
			assert.True(t, rows.closed)
		})
	}
}

func TestForEachEventInRevisionRangeFilteredAfterClosed(t *testing.T) {
	t.Parallel()

	snapshot := &Snapshot{closed: true}
	err := snapshot.ForEachEventInRevisionRangeFilteredAfter(context.Background(), 10, 11, 0, 2, nil, nil, func(*backend.Event) bool {
		t.Fatal("closed snapshot must not invoke the callback")
		return true
	})
	require.EqualError(t, err, "snapshot is closed")
}

func TestForEachEventInRevisionRangeFilteredAfter(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("failed to configure PostgreSQL pool: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("PostgreSQL is unavailable: %v", err)
	}
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()

	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_events (
			event_id BIGINT PRIMARY KEY,
			revision BIGINT NOT NULL,
			key BYTEA NOT NULL,
			value BYTEA,
			event_type SMALLINT NOT NULL,
			lease_id BIGINT,
			create_revision BIGINT NOT NULL,
			mod_revision BIGINT NOT NULL,
			version BIGINT NOT NULL,
			prev_event_id BIGINT
		);
		INSERT INTO kv_events VALUES
			(100, 9, '/watched/a', 'previous', 0, 7, 1, 9, 3, NULL),
			(10, 10, '/watched/a', 'at cursor', 0, NULL, 1, 10, 4, 100),
			(11, 10, '/before', 'outside range', 0, NULL, 10, 10, 1, NULL),
			(12, 10, '/watched/a', 'updated', 0, 8, 1, 10, 4, 100),
			(13, 10, '/watched0', 'range end', 0, NULL, 10, 10, 1, NULL),
			(14, 10, '/watched/a', 'missing previous', 0, NULL, 1, 10, 5, 999),
			(15, 10, '/watched/b', 'in range', 0, NULL, 10, 10, 1, NULL),
			(16, 10, '/watched/a', 'no previous', 0, NULL, 1, 10, 6, NULL),
			(17, 10, '/other', 'outside range', 0, NULL, 10, 10, 1, NULL),
			(18, 10, '/watched/a', 'before delete', 0, 8, 1, 10, 7, 16),
			(20, 10, '/watched/a', NULL, 1, NULL, 1, 10, 8, 18),
			(2, 11, '/watched/a', 'upper revision', 0, NULL, 11, 11, 1, NULL),
			(3, 11, '/watched/b', 'upper revision', 0, NULL, 11, 11, 1, NULL),
			(1, 12, '/watched/a', 'above bound', 0, NULL, 11, 12, 2, 2)
	`)
	require.NoError(t, err)

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	snapshot := &Snapshot{tx: tx}

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
		wantIDs  []int64
	}{
		{name: "all", wantIDs: []int64{11, 12, 13, 14, 15, 16, 17, 18, 20, 2, 3}},
		{name: "nil key ignores range end", rangeEnd: []byte("/before"), wantIDs: []int64{11, 12, 13, 14, 15, 16, 17, 18, 20, 2, 3}},
		{name: "exact", key: []byte("/watched/a"), wantIDs: []int64{12, 14, 16, 18, 20, 2}},
		{name: "range", key: []byte("/watched/"), rangeEnd: []byte("/watched0"), wantIDs: []int64{12, 14, 15, 16, 18, 20, 2, 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Subtests share a transaction, so queries must run sequentially.
			minRevision, afterEventID := int64(10), int64(10)
			const limit = 2
			for offset := 0; ; offset += limit {
				var ids []int64
				err := snapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, minRevision, 11, afterEventID, limit, tc.key, tc.rangeEnd, func(event *backend.Event) bool {
					assert.True(t, event.Revision > minRevision || (event.Revision == minRevision && event.EventID > afterEventID))
					assert.LessOrEqual(t, event.Revision, int64(11))
					ids = append(ids, event.EventID)
					minRevision, afterEventID = event.Revision, event.EventID
					switch event.EventID {
					case 12:
						assert.Equal(t, []byte("updated"), event.Value)
						assert.Equal(t, int64(100), event.PrevEventID)
						assert.Equal(t, []byte("previous"), event.PrevKvValue)
						assert.Equal(t, int64(1), event.PrevKvCreateRevision)
						assert.Equal(t, int64(9), event.PrevKvModRevision)
						assert.Equal(t, int64(3), event.PrevKvVersion)
						assert.Equal(t, int64(7), event.PrevKvLease)
					case 14, 16:
						assert.Nil(t, event.PrevKvValue)
						assert.Zero(t, event.PrevKvCreateRevision)
						assert.Zero(t, event.PrevKvModRevision)
						assert.Zero(t, event.PrevKvVersion)
						assert.Zero(t, event.PrevKvLease)
					case 20:
						assert.Equal(t, backend.EventTypeDelete, event.EventType)
						assert.Nil(t, event.Value)
						assert.Equal(t, []byte("before delete"), event.PrevKvValue)
					}
					return true
				})
				require.NoError(t, err)
				if offset >= len(tc.wantIDs) {
					require.Empty(t, ids, "cursor must be exhausted")
					break
				}
				require.Equal(t, tc.wantIDs[offset:min(offset+limit, len(tc.wantIDs))], ids)
			}

			calls := 0
			err := snapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, 10, 11, 10, limit, tc.key, tc.rangeEnd, func(event *backend.Event) bool {
				calls++
				assert.Equal(t, tc.wantIDs[0], event.EventID)
				return false
			})
			require.NoError(t, err)
			require.Equal(t, 1, calls)

			// A subsequent query also verifies rows were closed on callback exit.
			var ids []int64
			err = snapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, 10, 11, 10, 0, tc.key, tc.rangeEnd, func(event *backend.Event) bool {
				ids = append(ids, event.EventID)
				return true
			})
			require.NoError(t, err)
			require.Equal(t, tc.wantIDs, ids)
		})
	}
}

func TestHistoricalRevisionFiltersApplyAfterReconstruction(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey:          []byte("/a/"),
		EndKey:            []byte("/b/"),
		MinModRevision:    10,
		MaxModRevision:    20,
		MinCreateRevision: 5,
		MaxCreateRevision: 15,
	}
	s := newTestSnapshot()

	for _, build := range []struct {
		name string
		fn   func() (string, []interface{})
		want bool
	}{
		{name: "range", fn: func() (string, []interface{}) { return s.buildAtRevisionWithOptionsQuery(42, opts) }, want: true},
		{name: "count", fn: func() (string, []interface{}) { return s.buildAtRevisionCountQuery(42, opts) }, want: false},
	} {
		build := build
		t.Run(build.name, func(t *testing.T) {
			t.Parallel()
			query, args := build.fn()
			innerEnd := strings.Index(query, ") subq")
			require.Greater(t, innerEnd, 0)
			inner := query[:innerEnd]
			outer := query[innerEnd:]

			assert.NotContains(t, inner, "e.mod_revision >=")
			assert.NotContains(t, inner, "e.mod_revision <=")
			assert.NotContains(t, inner, "e.create_revision >=")
			assert.NotContains(t, inner, "e.create_revision <=")
			if build.want {
				assert.Contains(t, outer, "mod_revision >=")
				assert.Contains(t, outer, "mod_revision <=")
				assert.Contains(t, outer, "create_revision >=")
				assert.Contains(t, outer, "create_revision <=")
				assert.Len(t, args, 7)
			} else {
				assert.NotContains(t, outer, "mod_revision")
				assert.NotContains(t, outer, "create_revision")
				assert.Equal(t, []interface{}{opts.StartKey, int64(42), opts.EndKey}, args)
			}
		})
	}
}
