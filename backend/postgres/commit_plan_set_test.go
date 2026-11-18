// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// Fenced plans on distinct keys write every event in one statement and check
// every key's prerequisite in one statement; anything else keeps the
// per-event statements.
func TestFencedCommitPlanSetBased(t *testing.T) {
	t.Parallel()
	const n = fencedSetMinimum
	// events returns count events on keys k0, k1, ...; every leaseEvery-th
	// event (when nonzero) has a lease, and dupAt (when >= 0) reuses key k0.
	events := func(count, leaseEvery, dupAt int) []backend.EventWrite {
		out := make([]backend.EventWrite, count)
		for i := range out {
			key := fmt.Sprintf("k%d", i)
			if i == dupAt {
				key = "k0"
			}
			out[i] = backend.EventWrite{Key: []byte(key), Value: []byte("v"), Revision: int64(i + 1), ModRevision: int64(i + 1)}
			if leaseEvery > 0 && i%leaseEvery == 0 {
				out[i].LeaseID = 7
			}
		}
		return out
	}
	tests := []struct {
		name          string
		req           backend.CommitBatchRequest
		fenced        bool
		statements    int
		setBased      bool
		prerequisites int
	}{
		{name: "fenced distinct", fenced: true, req: backend.CommitBatchRequest{Events: events(n, 0, -1)},
			statements: 1, setBased: true, prerequisites: 1},
		{name: "fenced distinct leased", fenced: true, req: backend.CommitBatchRequest{Events: events(n, 8, -1)},
			statements: 1 + n/8, setBased: true, prerequisites: 1},
		{name: "fenced below minimum", fenced: true, req: backend.CommitBatchRequest{Events: events(n-1, 0, -1)},
			statements: n - 1, prerequisites: n - 1},
		{name: "fenced single", fenced: true, req: backend.CommitBatchRequest{Events: events(1, 0, -1)},
			statements: 1, prerequisites: 1},
		{name: "fenced duplicate key", fenced: true, req: backend.CommitBatchRequest{Events: events(n+1, 0, n)},
			statements: n + 1, setBased: false, prerequisites: 1},
		{name: "fenced tracked", fenced: true, req: backend.CommitBatchRequest{TrackLiveTransitions: true, Events: events(n, 0, -1)},
			statements: n, prerequisites: 1},
		{name: "unfenced distinct", req: backend.CommitBatchRequest{Events: events(n, 0, -1)},
			statements: n},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := buildCommitPlan(&tt.req, tt.fenced)
			require.NoError(t, err)
			require.Len(t, p.statements, tt.statements)
			assert.Equal(t, tt.setBased, p.statements[0].query == fencedEventsQuery)
			require.Len(t, p.prerequisites, tt.prerequisites)
			assert.Len(t, p.revisions, len(tt.req.Events))
			if tt.setBased {
				s := p.statements[0]
				assert.Equal(t, commitRequireRows, s.resultKind)
				assert.Equal(t, int64(len(tt.req.Events)), s.rows)
				require.Len(t, s.args, 9)
				for i, arg := range s.args {
					assert.Equal(t, len(tt.req.Events), sliceLen(arg), "argument %d", i)
				}
			}
		})
	}
}

// The set-based prerequisite carries each distinct key once, paired with
// the lowest revision any of its events writes, in key order.
func TestFencedCommitPlanPrerequisiteMinimum(t *testing.T) {
	t.Parallel()
	var req backend.CommitBatchRequest
	wantKeys, wantRevisions := make([][]byte, 0, fencedSetMinimum), make([]int64, 0, fencedSetMinimum)
	for i := range fencedSetMinimum {
		key := []byte(fmt.Sprintf("k%02d", i))
		// Each key is written twice, the lower revision second.
		req.Events = append(req.Events, backend.EventWrite{Key: key, Revision: int64(1000 + i)}, backend.EventWrite{Key: key, Revision: int64(100 + i)})
		wantKeys, wantRevisions = append(wantKeys, key), append(wantRevisions, int64(100+i))
	}
	p, err := buildCommitPlan(&req, true)
	require.NoError(t, err)
	require.Len(t, p.prerequisites, 1)
	assert.Equal(t, fencedPrerequisitesQuery, p.prerequisites[0].query)
	assert.Equal(t, wantKeys, p.prerequisites[0].args[0])
	assert.Equal(t, wantRevisions, p.prerequisites[0].args[1])
}

// A plan whose key and value bytes exceed fencedSetMaxBytes keeps per-key
// statements: set-based ones send all keys or values in one parameter, and
// PostgreSQL caps a value and a message at 1 GiB.
func TestFencedCommitPlanByteCap(t *testing.T) {
	t.Parallel()
	const n = fencedSetMinimum
	plan := func(valueBytes int) *commitPlan {
		value := make([]byte, valueBytes) // shared; the plan clones it
		req := backend.CommitBatchRequest{}
		for i := range n {
			req.Events = append(req.Events, backend.EventWrite{Key: fmt.Appendf(nil, "k%02d", i), Value: value, Revision: int64(i + 1)})
		}
		p, err := buildCommitPlan(&req, true)
		require.NoError(t, err)
		return p
	}
	// Keys are 3 bytes each, so this value size puts the plan exactly at the cap.
	atCap := fencedSetMaxBytes/n - 3
	p := plan(atCap)
	require.Equal(t, fencedSetMaxBytes, p.logicalBytes)
	require.Len(t, p.statements, 1)
	assert.Equal(t, fencedEventsQuery, p.statements[0].query)
	require.Len(t, p.prerequisites, 1)
	assert.Equal(t, fencedPrerequisitesQuery, p.prerequisites[0].query)

	p = plan(atCap + 1)
	require.Greater(t, p.logicalBytes, fencedSetMaxBytes)
	require.Len(t, p.statements, n)
	for _, s := range p.statements {
		assert.NotEqual(t, fencedEventsQuery, s.query)
	}
	require.Len(t, p.prerequisites, n)
}

// A short write fails the result check instead of being reported committed.
func TestCommitPlanRequireRows(t *testing.T) {
	t.Parallel()
	p := &commitPlan{statements: []commitStatement{{resultKind: commitRequireRows, rows: 3, errorContext: "events"}}}
	_, err := p.consume(rowsResults{rows: 2})
	require.ErrorContains(t, err, "wrote 2 of 3 events")
	_, err = p.consume(rowsResults{rows: 3})
	require.NoError(t, err)
}

// rowsResults answers every Exec with an INSERT of rows rows.
type rowsResults struct{ rows int }

func (r rowsResults) Exec() (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag(fmt.Sprintf("INSERT 0 %d", r.rows)), nil
}
func (rowsResults) Query() (pgx.Rows, error) { return nil, errors.New("unexpected Query") }
func (rowsResults) QueryRow() pgx.Row        { return nil }
func (rowsResults) Close() error             { return nil }
func (rowsResults) Tx() pgx.Tx               { return nil }

func sliceLen(v any) int {
	switch s := v.(type) {
	case []int64:
		return len(s)
	case []int16:
		return len(s)
	case [][]byte:
		return len(s)
	default:
		panic(fmt.Sprintf("unexpected argument type %T", v))
	}
}
