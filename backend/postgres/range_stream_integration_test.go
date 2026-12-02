// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRangeStreamHistoricalPages(t *testing.T) {
	t.Parallel()
	for _, layout := range []kvEventsLayout{kvEventsLayoutHashPartitioned, kvEventsLayoutRangePartitioned} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			pool := schemaTestDatabase(t)
			require.NoError(t, createSchema(pool, 1000, layout))
			ctx := t.Context()
			write := func(rev, created, version int64, key string, value []byte, kind EventType) {
				t.Helper()
				_, err := pool.Exec(ctx, `
					WITH event AS (
						INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version)
						VALUES ($1, $2, $3, $4, 77, $5, $1, $6) RETURNING event_id
					)
					INSERT INTO kv_latest (key, event_id, revision, event_type, lease_id, create_revision, mod_revision, version)
					SELECT $2, event_id, $1, $4, 77, $5, $1, $6 FROM event
					ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
						event_type = EXCLUDED.event_type, create_revision = EXCLUDED.create_revision,
						mod_revision = EXCLUDED.mod_revision, version = EXCLUDED.version`,
					rev, []byte(key), value, kind, created, version)
				require.NoError(t, err)
			}
			large := bytes.Repeat([]byte("x"), 2<<20)
			write(1, 1, 1, "k/a", []byte("old"), EventTypePut)
			write(2, 2, 1, "k/a\x00", large, EventTypePut)
			write(3, 3, 1, "k/dead", []byte("gone"), EventTypePut)
			write(4, 3, 1, "k/dead", nil, EventTypeDelete)
			write(5, 5, 1, "k/z", []byte("last"), EventTypePut)
			write(6, 6, 1, "k0", []byte("outside"), EventTypePut)
			write(7, 1, 2, "k/a", []byte("new"), EventTypePut)
			write(8, 8, 1, "k/new", []byte("future"), EventTypePut)
			write(9, 2, 1, "k/a\x00", nil, EventTypeDelete)
			if layout == kvEventsLayoutRangePartitioned {
				_, err := pool.Exec(ctx, `UPDATE kv_events SET tier = 1 WHERE revision = 2`)
				require.NoError(t, err)
			}

			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.Background()) }()
			s := &Snapshot{tx: tx}
			const revision, targetBytes, maxBytes = 6, 1024, 4 << 20
			opts := &backend.RangeQueryOptions{StartKey: []byte("k/"), EndKey: []byte("k0"), Limit: 5}
			preview, more, err := s.RangeStreamPage(ctx, revision, opts, targetBytes, targetBytes)
			require.NoError(t, err)
			require.True(t, more)
			require.Len(t, preview, 1)
			require.Equal(t, "k/a", string(preview[0].Key))
			opts.StartKey = append(bytes.Clone(preview[0].Key), 0)
			page, more, err := s.RangeStreamPage(ctx, revision, opts, targetBytes, targetBytes)
			require.ErrorIs(t, err, backend.ErrRangeStreamKVTooLarge)
			require.Empty(t, page)
			require.False(t, more)
			opts.StartKey = []byte("k/")
			for i, want := range []struct{ key, value string }{{"k/a", "old"}, {"k/a\x00", ""}, {"k/z", "last"}} {
				page, more, err := s.RangeStreamPage(ctx, revision, opts, targetBytes, maxBytes)
				require.NoError(t, err)
				require.Len(t, page, 1)
				kv := page[0]
				require.Equal(t, want.key, string(kv.Key))
				if i == 1 {
					require.True(t, bytes.Equal(large, kv.Value), "oversized historical KV must be returned intact")
				} else {
					require.Equal(t, want.value, string(kv.Value))
				}
				wantRevision := []int64{1, 2, 5}[i]
				require.Equal(t, wantRevision, kv.CreateRevision)
				require.Equal(t, wantRevision, kv.ModRevision)
				require.EqualValues(t, 1, kv.Version)
				require.EqualValues(t, 77, kv.Lease)
				require.Equal(t, i < 2, more)
				opts.StartKey = append(bytes.Clone(kv.Key), 0)
			}

			opts.StartKey, opts.Limit, opts.KeysOnly = []byte("k/"), 3, true
			page, more, err = s.RangeStreamPage(ctx, revision, opts, targetBytes, maxBytes)
			require.NoError(t, err)
			require.False(t, more)
			require.Len(t, page, 3)
			for i, key := range []string{"k/a", "k/a\x00", "k/z"} {
				require.Equal(t, key, string(page[i].Key))
				require.Nil(t, page[i].Value)
			}
		})
	}
}
