// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCompactionTombstoneGuardHotKey times every compaction query on a hot
// key with tombstones, on whatever engine DOVETAIL_COMPACTION_PLAN_DSN names
// (PostgreSQL, CockroachDB or YugabyteDB; the database must allow CREATE
// DATABASE). Each tombstone's previous-event lookup must stay a per-row index
// probe: CockroachDB planned a correlated form as a hash join over two full
// scans of kv_events, a minute per delete.
func TestCompactionTombstoneGuardHotKey(t *testing.T) {
	dsn := os.Getenv("DOVETAIL_COMPACTION_PLAN_DSN")
	if testing.Short() || dsn == "" {
		t.Skip("set DOVETAIL_COMPACTION_PLAN_DSN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "tombplan_" + uuid.NewString()[:8]
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE "+pgx.Identifier{name}.Sanitize())
	})
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	require.NoError(t, err)
	defer pool.Close()

	const events, hotEvery, compactedBelow = 150000, 3, 149000
	for _, stmt := range []string{
		`CREATE TABLE kv_events (event_id BIGINT NOT NULL, revision BIGINT NOT NULL, key BYTEA NOT NULL, value BYTEA,
			event_type SMALLINT NOT NULL DEFAULT 0, prev_event_id BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (revision, event_id))`,
		`CREATE INDEX kv_events_key_revision_idx ON kv_events (key, revision)`,
		`CREATE INDEX kv_events_revision_idx ON kv_events (revision)`,
		`CREATE INDEX kv_events_key_idx ON kv_events (key)`,
		`CREATE INDEX kv_events_event_id_idx ON kv_events (event_id)`,
		`CREATE TABLE kv_latest (key BYTEA PRIMARY KEY, event_id BIGINT, prev_event_id BIGINT)`,
	} {
		_, err := pool.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	// Two in three events are on one hot key, every seventh of them a
	// tombstone; the rest spread over 10000 keys.
	for from := 1; from <= events; from += 10000 {
		_, err := pool.Exec(ctx, `INSERT INTO kv_events (event_id, revision, key, value, event_type, prev_event_id)
			SELECT i, i,
			       CASE WHEN i % $3 <> 0 THEN 'hot'::bytea ELSE convert_to('k' || (i % 10000)::text, 'UTF8') END,
			       'v'::bytea,
			       CASE WHEN i % $3 <> 0 AND i % 7 = 1 THEN 1 ELSE 0 END,
			       CASE WHEN i % $3 <> 0 THEN i - 1 ELSE 0 END
			FROM generate_series($1::int, $2::int) AS i`, from, min(from+9999, events), hotEvery)
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, `INSERT INTO kv_latest (key, event_id, prev_event_id)
		SELECT key, max(event_id), max(event_id) - 1 FROM kv_events GROUP BY key`)
	require.NoError(t, err)
	for _, stmt := range []string{`ANALYZE kv_events`, `ANALYZE kv_latest`} {
		_, err := pool.Exec(ctx, stmt)
		require.NoError(t, err)
	}
	// Three hot-key tombstones whose previous event is a put, each with
	// about 67000 older events of its key.
	var tombstones []int64
	rows, err := pool.Query(ctx, `SELECT event_id FROM kv_events WHERE key = 'hot' AND event_type = 1 AND revision > 100000 ORDER BY revision LIMIT 3`)
	require.NoError(t, err)
	tombstones, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	require.Len(t, tombstones, 3)

	var version string
	require.NoError(t, pool.QueryRow(ctx, "SELECT version()").Scan(&version))
	tables := productionCompactionTables
	// CockroachDB and YugabyteDB check tombstone order with point probes
	// (see discoverFencedStreams); PostgreSQL in the statements.
	tables.probeTombstoneOrder = strings.Contains(version, "CockroachDB") || strings.Contains(version, "-YB-")
	// YugabyteDB cannot serve the first-successor lookup's row comparison
	// from the index either, so its selections are slow on a hot key with or
	// without tombstone order; only the parts tombstone order adds are timed
	// strictly there.
	yugabyte := strings.Contains(version, "-YB-")
	t.Logf("engine: %s", version)
	if os.Getenv("DOVETAIL_COMPACTION_PLAN_EXPLAIN") != "" {
		for what, q := range map[string]string{"selection": buildEventSweepSelectionQuery(tables)} {
			rows, err := pool.Query(ctx, "EXPLAIN "+q, int64(compactedBelow), int64(0), int64(0), 1000)
			require.NoError(t, err)
			lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			t.Logf("EXPLAIN %s:\n%s", what, strings.Join(lines, "\n"))
		}
	}
	timed := func(what string, strict bool, fn func(pgx.Tx) error) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(context.Background()) }()
		begin := time.Now()
		require.NoError(t, fn(tx), what)
		took := time.Since(begin)
		t.Logf("%s took %s", what, took)
		if strict {
			assert.Less(t, took, 5*time.Second, "%s must probe each tombstone's previous event by index", what)
		}
	}
	var last, lastID *int64
	var candidates, deleted int64
	var revisions, ids []int64
	var keys [][]byte
	// Batches at the start of the history and deep into the hot key's.
	for _, cursor := range []int64{0, 100000} {
		at := fmt.Sprintf(" from %d", cursor)
		timed("event sweep selection"+at, !yugabyte, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, buildEventSweepSelectionQuery(tables), int64(compactedBelow), cursor, cursor, 1000).
				Scan(&last, &lastID, &candidates, &revisions, &ids)
		})
		require.Equal(t, int64(1000), candidates)
		if tables.probeTombstoneOrder {
			timed("tombstone probes of the selection"+at, true, func(pgx.Tx) error {
				var err error
				revisions, ids, err = probeTombstoneOrder(ctx, pool, tables, revisions, ids)
				return err
			})
		}
		timed("unreferenced candidates"+at, true, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, buildUnreferencedCandidatesQuery(tables), int64(compactedBelow), cursor, cursor, 1000).
				Scan(&last, &lastID, &candidates, &revisions, &ids, &keys)
		})
	}
	if !tables.probeTombstoneOrder {
		// The single-statement sweep serves the unfenced path, which only
		// runs on backends without revision fencing, never on CockroachDB
		// or YugabyteDB.
		for _, cursor := range []int64{0, 100000} {
			timed(fmt.Sprintf("orphan sweep from %d", cursor), true, func(tx pgx.Tx) error {
				return tx.QueryRow(ctx, buildOrphanSweepQuery(tables), int64(compactedBelow), cursor, cursor, 1000).
					Scan(&last, &lastID, &candidates, &deleted)
			})
		}
	}
	timed("delete of three tombstones", true, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT revision FROM kv_events WHERE event_id = ANY($1) ORDER BY event_id`, tombstones)
		if err != nil {
			return err
		}
		revs, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		chosen := slices.Clone(tombstones)
		if tables.probeTombstoneOrder {
			if revs, chosen, err = probeTombstoneOrder(ctx, pool, tables, revs, chosen); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, buildEventSweepDeleteQuery(tables), revs, chosen)
		if err == nil {
			assert.Zero(t, tag.RowsAffected(), "each tombstone follows a put of its key")
		}
		return err
	})
}
