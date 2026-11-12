// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// The kv_latest reconstruction must return exactly what the DISTINCT ON
// reconstruction over full kv_events history returns, for every revision a
// read may use, including after kv_latest tombstone compaction.
func TestRangeAtRevisionFromLatestMatchesHistory(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seed    uint64
		compact bool
	}{
		{"history", 1, false},
		{"history-2", 2, false},
		{"compacted tombstones", 3, true},
		{"compacted tombstones-2", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pool, _ := NewRevisionFencingTestBackend(t)
			ctx := t.Context()
			_, err := pool.Exec(ctx, `CREATE INDEX ON kv_events (key, revision)`)
			require.NoError(t, err)
			rng := rand.New(rand.NewPCG(tc.seed, 0x1a7e57))

			keys := make([]string, 0, 32)
			for i := range 30 {
				keys = append(keys, fmt.Sprintf("k/%02d", i))
			}
			keys = append(keys, "a/outside", "z/outside")
			live := map[string]bool{}
			const revisions = 400
			for rev := int64(1); rev <= revisions; rev++ {
				key := keys[rng.IntN(len(keys))]
				eventType := 0
				if live[key] && rng.Float64() < 0.35 {
					eventType = 1
				}
				var value []byte
				if eventType == 0 {
					value = fmt.Appendf(nil, "v%d", rev)
				}
				_, err := pool.Exec(ctx, `
					WITH inserted AS (
						INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version)
						VALUES ($1, $2, $3, $4, 0, $1, $1, 1) RETURNING event_id
					)
					INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, version, event_type)
					SELECT $2, event_id, $1, $1, $1, 1, $4 FROM inserted
					ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
						mod_revision = EXCLUDED.mod_revision, event_type = EXCLUDED.event_type`,
					rev, []byte(key), value, eventType)
				require.NoError(t, err)
				live[key] = eventType == 0
			}
			floor := int64(1)
			if tc.compact {
				// Compaction removes kv_latest tombstones below the compacted
				// revision; reads never use a revision below it.
				floor = revisions / 2
				_, err := pool.Exec(ctx, `DELETE FROM kv_latest WHERE event_type = 1 AND revision < $1`, floor)
				require.NoError(t, err)
			}

			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.Background()) }()
			s := &Snapshot{}
			page := func(query string, args []any) []string {
				rows, err := tx.Query(ctx, query, args...)
				require.NoError(t, err)
				var out []string
				for rows.Next() {
					var key []byte
					var eventID, revision int64
					require.NoError(t, rows.Scan(&key, &eventID, &revision))
					out = append(out, fmt.Sprintf("%s@%d/%d", key, revision, eventID))
				}
				require.NoError(t, rows.Err())
				return out
			}
			count := func(query string, args []any) int64 {
				var n int64
				require.NoError(t, tx.QueryRow(ctx, query, args...).Scan(&n))
				return n
			}
			bounds := []struct{ start, end string }{
				{"k/", "k0"}, {"", ""}, {"k/07", "k0"}, {"k/15", "k/16"}, {"k/29", "k0"}, {"k/99", "k0"}, {"a", "z"},
			}
			for range 300 {
				revision := floor + rng.Int64N(revisions-floor+10)
				b := bounds[rng.IntN(len(bounds))]
				opts := &backend.RangeQueryOptions{StartKey: []byte(b.start), Limit: []int64{0, 1, 3, 7, 50}[rng.IntN(5)]}
				if b.end != "" {
					opts.EndKey = []byte(b.end)
				}
				require.True(t, latestReconstructable(opts))
				label := fmt.Sprintf("rev=%d range=[%q,%q) limit=%d", revision, b.start, b.end, opts.Limit)
				wantQuery, wantArgs := s.buildAtRevisionWithOptionsQuery(revision, opts)
				gotQuery, gotArgs := buildAtRevisionFromLatestQuery(revision, opts)
				require.Equal(t, page(wantQuery, wantArgs), page(gotQuery, gotArgs), label)
				wantCount, wantCountArgs := s.buildAtRevisionCountQuery(revision, opts)
				gotCount, gotCountArgs := buildAtRevisionFromLatestCountQuery(revision, opts)
				require.Equal(t, count(wantCount, wantCountArgs), count(gotCount, gotCountArgs), label)
			}
		})
	}
}

func TestLatestReconstructable(t *testing.T) {
	t.Parallel()
	require.True(t, latestReconstructable(&backend.RangeQueryOptions{}))
	require.False(t, latestReconstructable(&backend.RangeQueryOptions{SortOrder: backend.SortDescend}))
	require.False(t, latestReconstructable(&backend.RangeQueryOptions{SortTarget: backend.SortByMod}))
	require.False(t, latestReconstructable(&backend.RangeQueryOptions{MinModRevision: 1}))
	require.False(t, latestReconstructable(&backend.RangeQueryOptions{MaxCreateRevision: 1}))
}
