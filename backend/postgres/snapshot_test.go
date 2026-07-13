// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"strings"
	"testing"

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
