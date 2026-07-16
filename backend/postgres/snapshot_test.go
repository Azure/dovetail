// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// newTestSnapshot returns a minimal Snapshot suitable for calling query-builder methods.
// No real database connection is needed for these unit tests.
func newTestSnapshot() *Snapshot {
	return &Snapshot{}
}

func TestBuildScanWatchIndexQuery_CompoundCursorUsesRowComparisonWithoutReusableStatement(t *testing.T) {
	t.Parallel()

	query, args := buildScanWatchIndexQuery(backend.WatchPatternExact, []byte("key"), 42, 99, 7, 10)

	assert.Contains(t, query, "(revision, sequence) > ($3, $4)")
	assert.NotContains(t, query, " OR ")
	assert.Contains(t, query, "ORDER BY revision, sequence")
	assert.Contains(t, query, "LIMIT 10")
	require.Len(t, args, 6)
	assert.Equal(t, pgx.QueryExecModeExec, args[0])
	assert.Equal(t, backend.WatchPatternExact, args[1])
	assert.Equal(t, []byte("key"), args[2])
	assert.Equal(t, int64(42), args[3])
	assert.Equal(t, int64(7), args[4])
	assert.Equal(t, int64(99), args[5])
}

func TestBuildScanWatchIndexQuery_RevisionCursorUsesSameExecutionMode(t *testing.T) {
	t.Parallel()

	query, args := buildScanWatchIndexQuery(backend.WatchPatternPrefix, []byte("prefix"), 42, 99, 0, 0)

	assert.Contains(t, query, "revision >= $3")
	assert.Contains(t, query, "revision <= $4")
	assert.NotContains(t, query, "LIMIT")
	require.Len(t, args, 5)
	assert.Equal(t, pgx.QueryExecModeExec, args[0])
	assert.Equal(t, backend.WatchPatternPrefix, args[1])
	assert.Equal(t, []byte("prefix"), args[2])
	assert.Equal(t, int64(42), args[3])
	assert.Equal(t, int64(99), args[4])
}

func TestScanWatchIndexQueryRepeatedExecution(t *testing.T) {
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx := context.Background()
	conn, err := pgx.Connect(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(ctx)) })

	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_watch_index (
			pattern_type SMALLINT NOT NULL, pattern_key BYTEA NOT NULL,
			revision BIGINT NOT NULL, sequence BIGINT NOT NULL,
			event_key BYTEA NOT NULL, event_type SMALLINT NOT NULL, event_value BYTEA,
			create_revision BIGINT NOT NULL, mod_revision BIGINT NOT NULL,
			version BIGINT NOT NULL, lease_id BIGINT, event_id BIGINT NOT NULL,
			prev_event_id BIGINT
		)`, pgx.QueryExecModeExec)
	require.NoError(t, err)

	_, err = conn.Exec(ctx, `
		INSERT INTO kv_watch_index
			(pattern_type, pattern_key, revision, sequence, event_key, event_type,
			 event_value, create_revision, mod_revision, version, event_id)
		VALUES
			(0, 'key', 10, 1, 'a', 0, NULL, 10, 10, 1, 1),
			(0, 'key', 10, 2, 'b', 0, NULL, 10, 10, 1, 2),
			(0, 'key', 10, 3, 'c', 0, NULL, 10, 10, 1, 3),
			(0, 'key', 11, 1, 'd', 0, NULL, 11, 11, 1, 4),
			(0, 'key', 13, 1, 'e', 0, NULL, 13, 13, 1, 5),
			(1, 'key', 11, 1, 'other', 0, NULL, 11, 11, 1, 6)`, pgx.QueryExecModeExec)
	require.NoError(t, err)

	query, args := buildScanWatchIndexQuery(backend.WatchPatternExact, []byte("key"), 10, 12, 2, 0)
	for range 10 {
		rows, err := conn.Query(ctx, query, args...)
		require.NoError(t, err)

		var got [][2]int64
		for rows.Next() {
			var patternType int16
			var patternKey, eventKey, eventValue []byte
			var revision, sequence, createRevision, modRevision, version, leaseID, eventID, prevEventID int64
			var eventType int16
			require.NoError(t, rows.Scan(&patternType, &patternKey, &revision, &sequence, &eventKey, &eventType,
				&eventValue, &createRevision, &modRevision, &version, &leaseID, &eventID, &prevEventID))
			got = append(got, [2]int64{revision, sequence})
		}
		require.NoError(t, rows.Err())
		rows.Close()
		assert.Equal(t, [][2]int64{{10, 3}, {11, 1}}, got)
	}

	var preparedCount int
	err = conn.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_statements WHERE statement = $1`,
		pgx.QueryExecModeExec, query).Scan(&preparedCount)
	require.NoError(t, err)
	assert.Zero(t, preparedCount, "watch scan must not create a reusable named server statement")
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
