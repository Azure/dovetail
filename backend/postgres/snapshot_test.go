// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"os"
	"strings"
	"testing"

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
