// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestNewKVEventsLayout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		flavor   PGFlavor
		version  int
		override string
		want     kvEventsLayout
		wantErr  bool
	}{
		{name: "vanilla 16", flavor: PGFlavorVanilla, version: 160000, want: kvEventsLayoutRangePartitioned},
		{name: "vanilla 18", flavor: PGFlavorVanilla, version: 180001, want: kvEventsLayoutRangePartitioned},
		{name: "vanilla 18 auto", flavor: PGFlavorVanilla, version: 180001, override: "auto", want: kvEventsLayoutRangePartitioned},
		{name: "vanilla 15 falls back to hash", flavor: PGFlavorVanilla, version: 150013, want: kvEventsLayoutHashPartitioned},
		{name: "vanilla 18 forced hash", flavor: PGFlavorVanilla, version: 180001, override: "hash", want: kvEventsLayoutHashPartitioned},
		{name: "citus keeps hash", flavor: PGFlavorCitus, version: 170000, want: kvEventsLayoutHashPartitioned},
		{name: "cockroach unpartitioned", flavor: PGFlavorCockroach, version: 130000, want: kvEventsLayoutUnpartitioned},
		{name: "yugabyte unpartitioned", flavor: PGFlavorYugabyte, version: 150000, want: kvEventsLayoutUnpartitioned},
		{name: "unknown unpartitioned", flavor: PGFlavorUnknown, want: kvEventsLayoutUnpartitioned},
		{name: "invalid override", flavor: PGFlavorVanilla, version: 170000, override: "range", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, reason, err := newKVEventsLayout(tt.flavor, tt.version, tt.override)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.NotEmpty(t, reason)
		})
	}
}

func TestKVEventsRangeBounds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		bound  string
		lo, hi int64
		ok     bool
	}{
		{bound: "forvaluesfrom(minvalue)to(1048576)", lo: 0, hi: 1048576, ok: true},
		{bound: "forvaluesfrom(1048576)to(2097152)", lo: 1048576, hi: 2097152, ok: true},
		{bound: "forvaluesfrom(0,minvalue)to(0,10)"},
		{bound: "forvaluesin(1)"},
		{bound: "forvaluesfrom(5)to(5)"},
		{bound: "forvaluesfrom(0)to(5)"},
		{bound: "forvalueswith(modulus8,remainder0)"},
	}
	for _, tt := range tests {
		lo, hi, ok := kvEventsRangeBounds(tt.bound)
		assert.Equal(t, tt.ok, ok, tt.bound)
		if tt.ok {
			assert.Equal(t, tt.lo, lo, tt.bound)
			assert.Equal(t, tt.hi, hi, tt.bound)
		}
	}
	assert.Equal(t, "kv_events_r00000000000001048576", kvEventsRangePartitionName(1048576))
}

// serverVersionNum returns the server's server_version_num.
func serverVersionNum(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var version int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT current_setting('server_version_num')::int`).Scan(&version))
	return version
}

// TestRangeLayoutSchema creates the range layout in a new database and
// checks its tables, partitions, indexes, identity and routing, and that a
// restart is a no-op.
func TestRangeLayoutSchema(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	version := serverVersionNum(t, pool)
	layout := kvEventsLayoutRangePartitioned
	require.NoError(t, createSchema(pool, 1000, layout))

	got, err := existingKVEventsLayout(ctx, pool)
	require.NoError(t, err)
	require.Equal(t, layout, got)
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))
	complete, err := schemaIsComplete(ctx, pool, layout)
	require.NoError(t, err)
	require.True(t, complete)

	// Partitions: kv_events_live and kv_events_retained by tier, and three
	// tier-0 leaves up to the horizon.
	top, err := kvEventsChildBounds(ctx, pool, "kv_events")
	require.NoError(t, err)
	require.Equal(t, map[string]string{kvEventsLivePartition: "forvaluesin(0)", kvEventsRetainedPartition: "forvaluesin(1)"}, top)
	leaves, err := kvEventsChildBounds(ctx, pool, kvEventsLivePartition)
	require.NoError(t, err)
	want := map[string]string{}
	for i := range int64(kvEventsRangeInitialPartitions) {
		lo, hi := i*kvEventsRangeMinWidth, (i+1)*kvEventsRangeMinWidth
		from := strconv.FormatInt(lo, 10)
		if lo == 0 {
			from = "minvalue"
		}
		want[kvEventsRangePartitionName(lo)] = fmt.Sprintf("forvaluesfrom(%s)to(%d)", from, hi)
	}
	require.Equal(t, want, leaves)
	want[kvEventsRetainedPartition] = top[kvEventsRetainedPartition]
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	require.NoError(t, err)
	require.Equal(t, kvEventsRangeInitialPartitions*kvEventsRangeMinWidth, horizon)
	var logged int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events_partition_log WHERE state = 'attached'`).Scan(&logged))
	require.Equal(t, kvEventsRangeInitialPartitions, logged)

	// Indexes: the reduced set, on the parent and every partition.
	var indexes []string
	require.NoError(t, pool.QueryRow(ctx, `SELECT array_agg(indexname ORDER BY indexname) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'kv_events'`).Scan(&indexes))
	require.Equal(t, []string{"kv_events_key_revision_idx", "kv_events_pkey"}, indexes, "no index on event_id alone")
	var primaryKey string
	require.NoError(t, pool.QueryRow(ctx, `SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'kv_events'::regclass AND contype = 'p'`).Scan(&primaryKey))
	require.Equal(t, "PRIMARY KEY (revision, event_id, tier)", primaryKey)
	for name := range want {
		var n int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pg_index WHERE indrelid = $1::regclass`, name).Scan(&n))
		require.Equal(t, 2, n, "indexes of %s", name)
	}

	// Identity: the parent's event_id is an identity. PostgreSQL 17 and later
	// also give each attached partition the parent's identity; 16 does not.
	identity := func(relation string) string {
		var attidentity string
		require.NoError(t, pool.QueryRow(ctx, `SELECT attidentity::text FROM pg_attribute WHERE attrelid = $1::regclass AND attname = 'event_id'`, relation).Scan(&attidentity))
		return attidentity
	}
	require.Equal(t, "a", identity("kv_events"))
	var prevRevision int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pg_attribute WHERE attrelid = 'kv_events'::regclass AND attname = 'prev_revision'`).Scan(&prevRevision))
	require.Equal(t, 1, prevRevision, "lookups of a previous value carry its revision")
	wantPartitionIdentity := ""
	if version >= 170000 {
		wantPartitionIdentity = "a"
	}
	for name := range want {
		require.Equal(t, wantPartitionIdentity, identity(name), "identity of %s on %d", name, version)
	}
	var storage string
	require.NoError(t, pool.QueryRow(ctx, `SELECT string_agg(attstorage::text, '' ORDER BY attname) FROM pg_attribute WHERE attrelid = $1::regclass AND attname IN ('key', 'value')`, kvEventsRangePartitionName(kvEventsRangeMinWidth)).Scan(&storage))
	require.Equal(t, "mm", storage, "key and value are stored inline")

	// Routing through the parent: event_id from the parent's sequence, tier 0
	// by default, tier 1 to the retained partition, and no partition at or
	// above the horizon.
	insert := `INSERT INTO kv_events (revision, key, value, event_type) VALUES ($1, 'k', 'v', 0) RETURNING event_id, tableoid::regclass::text`
	var id1, id2 int64
	var table string
	require.NoError(t, pool.QueryRow(ctx, insert, 5).Scan(&id1, &table))
	require.Equal(t, kvEventsRangePartitionName(0), table)
	require.NoError(t, pool.QueryRow(ctx, insert, kvEventsRangeMinWidth+5).Scan(&id2, &table))
	require.Equal(t, kvEventsRangePartitionName(kvEventsRangeMinWidth), table)
	require.Greater(t, id2, id1)
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO kv_events (revision, key, value, event_type, tier) VALUES (7, 'k', 'v', 0, 1) RETURNING tableoid::regclass::text`).Scan(&table))
	require.Equal(t, kvEventsRetainedPartition, table)
	_, err = pool.Exec(ctx, insert, horizon)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "23514", pgErr.Code, "no partition at the horizon: %v", err)

	// A restart takes the fast path: nothing is recreated or re-logged.
	oids := map[string]uint32{}
	for name := range want {
		var oid uint32
		require.NoError(t, pool.QueryRow(ctx, `SELECT $1::regclass::oid`, name).Scan(&oid))
		oids[name] = oid
	}
	require.NoError(t, createSchema(pool, 1000, layout))
	for name, oid := range oids {
		var now uint32
		require.NoError(t, pool.QueryRow(ctx, `SELECT $1::regclass::oid`, name).Scan(&now))
		require.Equal(t, oid, now, "%s was recreated", name)
	}
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events_partition_log`).Scan(&logged))
	require.Equal(t, kvEventsRangeInitialPartitions, logged)
}

// TestRangeLayoutAttachIdentity documents why partitions are created with
// LIKE, which does not copy the identity: PostgreSQL 17 and later refuse to
// attach a table with its own identity column.
func TestRangeLayoutAttachIdentity(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `CREATE TABLE with_identity (LIKE kv_events INCLUDING DEFAULTS INCLUDING IDENTITY)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE kv_events_live ATTACH PARTITION with_identity FOR VALUES FROM (%d) TO (%d)`, horizon, horizon+10))
	if serverVersionNum(t, pool) >= 170000 {
		require.Error(t, err, "PostgreSQL 17 and later reject a partition with its own identity")
	} else {
		t.Logf("PostgreSQL 16 attach of a table with its own identity: %v", err)
	}
}

// TestRangeLayoutKeepsExistingLayouts checks that a database created with
// the hash layout, or with an ordinary kv_events table, keeps its layout on
// a server where a new database gets the range layout.
func TestRangeLayoutKeepsExistingLayouts(t *testing.T) {
	t.Parallel()
	for _, layout := range []kvEventsLayout{kvEventsLayoutHashPartitioned, kvEventsLayoutUnpartitioned} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			pool := schemaTestDatabase(t)
			ctx := t.Context()
			require.NoError(t, createSchema(pool, 1000, layout))

			chosen, err := chooseKVEventsLayout(ctx, pool, PGFlavorVanilla)
			require.NoError(t, err)
			existing, err := existingKVEventsLayout(ctx, pool)
			require.NoError(t, err)
			require.Equal(t, layout, existing)
			if layout == kvEventsLayoutUnpartitioned {
				// The flavor's layout is passed on and ensureKVEvents keeps
				// the ordinary table, as before.
				require.Equal(t, kvEventsLayoutHashPartitioned, chosen)
			} else {
				require.Equal(t, layout, chosen)
			}
			complete, err := schemaIsComplete(ctx, pool, chosen)
			require.NoError(t, err)
			require.True(t, complete)
			require.NoError(t, createSchema(pool, 1000, chosen))
			existing, err = existingKVEventsLayout(ctx, pool)
			require.NoError(t, err)
			require.Equal(t, layout, existing)
			var rangeTables int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pg_tables WHERE tablename = ANY($1::text[])`, rangeSchemaTables).Scan(&rangeTables))
			require.Zero(t, rangeTables)
		})
	}
}

// TestNewDatabaseLayoutFollowsServerVersion checks the layout a new database
// gets on this server: range on PostgreSQL 16 or later, hash before.
func TestNewDatabaseLayoutFollowsServerVersion(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	chosen, err := chooseKVEventsLayout(ctx, pool, PGFlavorVanilla)
	require.NoError(t, err)
	version := serverVersionNum(t, pool)
	want, _, err := newKVEventsLayout(PGFlavorVanilla, version, envKVEventsLayout())
	require.NoError(t, err)
	require.Equal(t, want, chosen)
	if version < kvEventsRangeMinServerVersion {
		require.Equal(t, kvEventsLayoutHashPartitioned, chosen)
	} else if envKVEventsLayout() == "" {
		require.Equal(t, kvEventsLayoutRangePartitioned, chosen)
	}
}

// TestRangeLayoutRepairsMissingPieces checks that schema setup completes a
// range layout whose retained partition was never created, fills a gap
// between tier-0 partitions (refusing while a table holds the gap's name),
// and reconciles a horizon apart from the partitions' end.
func TestRangeLayoutRepairsMissingPieces(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	layout := kvEventsLayoutRangePartitioned
	require.NoError(t, createSchema(pool, 1000, layout))
	_, err := pool.Exec(ctx, `DROP TABLE kv_events_retained`)
	require.NoError(t, err)
	complete, err := schemaIsComplete(ctx, pool, layout)
	require.NoError(t, err)
	require.False(t, complete)
	require.NoError(t, createSchema(pool, 1000, layout))
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))

	// A gap: refused while the detached table keeps the name, or while
	// kv_latest or an event's prev_revision references the lost range;
	// filled once none holds.
	middle := kvEventsRangePartitionName(kvEventsRangeMinWidth)
	_, err = pool.Exec(ctx, `INSERT INTO kv_latest (key, event_id, revision) VALUES ('lost', 1, $1)`, kvEventsRangeMinWidth+5)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ALTER TABLE kv_events_live DETACH PARTITION `+middle)
	require.NoError(t, err)
	require.Error(t, createSchema(pool, 1000, layout), "a table holding the gap's name is not overwritten")
	_, err = pool.Exec(ctx, `DROP TABLE `+middle)
	require.NoError(t, err)
	err = createSchema(pool, 1000, layout)
	require.ErrorContains(t, err, "which kv_latest references", "a gap holding live data is not replaced by an empty partition")
	var exists bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, middle).Scan(&exists))
	require.False(t, exists, "nothing was filled in")
	_, err = pool.Exec(ctx, `DELETE FROM kv_latest WHERE key = 'lost'`)
	require.NoError(t, err)
	// An event above the gap whose previous value was in it.
	_, err = pool.Exec(ctx, `INSERT INTO kv_events (revision, key, value, event_type, mod_revision, create_revision, prev_revision)
		VALUES ($1, 'lost', 'v', 0, $1, $1, $2)`, 2*kvEventsRangeMinWidth+1, kvEventsRangeMinWidth+5)
	require.NoError(t, err)
	err = createSchema(pool, 1000, layout)
	require.ErrorContains(t, err, "which kv_events.prev_revision references", "a gap holding a previous value is not filled")
	_, err = pool.Exec(ctx, `DELETE FROM kv_events WHERE key = 'lost'`)
	require.NoError(t, err)
	require.NoError(t, createSchema(pool, 1000, layout))
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))

	// A horizon past the partitions' end, then one short of it.
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE kv_events_partition_state SET horizon = $1`, horizon+100)
	require.NoError(t, err)
	require.NoError(t, createSchema(pool, 1000, layout))
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))
	_, err = pool.Exec(ctx, `UPDATE kv_events_partition_state SET horizon = $1`, horizon)
	require.NoError(t, err)
	require.NoError(t, createSchema(pool, 1000, layout))
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))
	got, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	require.NoError(t, err)
	require.Equal(t, horizon+100, got)

	// After retirements the chain starts above MINVALUE.
	_, err = pool.Exec(ctx, `ALTER TABLE kv_events_live DETACH PARTITION `+kvEventsRangePartitionName(0)+`; DROP TABLE `+kvEventsRangePartitionName(0))
	require.NoError(t, err)
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))
	complete, err = schemaIsComplete(ctx, pool, layout)
	require.NoError(t, err)
	require.True(t, complete)
}

// TestCreateKVEventsRangePartitionRequiresHorizon checks that a partition is
// created only at the current horizon, and that a creation that loses the
// race leaves nothing behind.
func TestCreateKVEventsRangePartitionRequiresHorizon(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	require.NoError(t, err)
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// A stale view of the horizon: the range below it is taken.
		return createKVEventsRangePartition(ctx, tx, unqualifiedRelation, horizon+kvEventsRangeMinWidth, horizon+2*kvEventsRangeMinWidth)
	})
	require.True(t, errors.Is(err, errKVEventsHorizonMoved), "%v", err)
	var exists bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, kvEventsRangePartitionName(horizon+kvEventsRangeMinWidth)).Scan(&exists))
	require.False(t, exists)
	require.NoError(t, checkKVEventsRangeTopology(ctx, pool))
}

// TestCommitPlanWritesPrevRevision checks that every kv_events insert of a
// commit plan writes prev_revision once rewritten for the range layout: the
// set-based statement and the per-event ones with and without tracking.
func TestCommitPlanWritesPrevRevision(t *testing.T) {
	t.Parallel()
	events := func(n int, sameKey bool) []backend.EventWrite {
		out := make([]backend.EventWrite, n)
		for i := range out {
			key := fmt.Appendf(nil, "k%03d", i)
			if sameKey {
				key = []byte("k")
			}
			out[i] = backend.EventWrite{Key: key, Value: []byte("v"), Revision: int64(10 + i), ModRevision: int64(10 + i), Version: 1, PrevEventID: int64(i)}
		}
		return out
	}
	tests := []struct {
		name   string
		req    backend.CommitBatchRequest
		fenced bool
	}{
		{name: "per event", req: backend.CommitBatchRequest{Events: events(3, false)}},
		{name: "per event tracked", req: backend.CommitBatchRequest{Events: events(3, false), TrackLiveTransitions: true}},
		{name: "per event fenced tracked", req: backend.CommitBatchRequest{Events: events(3, false), TrackLiveTransitions: true}, fenced: true},
		{name: "set-based", req: backend.CommitBatchRequest{Events: events(fencedSetMinimum+8, false)}, fenced: true},
		{name: "same key", req: backend.CommitBatchRequest{Events: events(2, true)}, fenced: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			plan, err := buildCommitPlan(&tt.req, tt.fenced)
			require.NoError(t, err)
			require.NoError(t, plan.writePrevRevision())
			inserts := 0
			for _, s := range plan.statements {
				if strings.Contains(s.query, "INSERT INTO kv_events") {
					inserts++
					require.Contains(t, s.query, "prev_event_id, prev_revision)")
				}
			}
			require.Positive(t, inserts)
		})
	}
}

// TestCommitPlanPrevRevisionValues runs rewritten commit plans on the range
// layout and checks the prev_revision they write: the revision of the event
// prev_event_id names, from kv_latest or, for an older event, by lookup.
func TestCommitPlanPrevRevisionValues(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	run := func(events []backend.EventWrite, fenced bool) {
		t.Helper()
		plan, err := buildCommitPlan(&backend.CommitBatchRequest{Events: events}, fenced)
		require.NoError(t, err)
		require.NoError(t, plan.writePrevRevision())
		require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			results := tx.SendBatch(ctx, plan.queue())
			if _, err := plan.consume(results); err != nil {
				_ = results.Close()
				return err
			}
			return results.Close()
		}))
	}
	latest := func(key []byte) int64 {
		t.Helper()
		var id int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT event_id FROM kv_latest WHERE key = $1`, key).Scan(&id))
		return id
	}
	keys := make([][]byte, fencedSetMinimum+8)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "k%03d", i)
	}
	put := func(key []byte, rev, prev int64) backend.EventWrite {
		return backend.EventWrite{Key: key, Value: []byte("v"), Revision: rev, ModRevision: rev, CreateRevision: 10, Version: 1, PrevEventID: prev}
	}
	// First versions: set-based for many keys, per event for three.
	var first []backend.EventWrite
	for i, key := range keys {
		first = append(first, put(key, int64(10+i), 0))
	}
	run(first, true)
	run([]backend.EventWrite{put([]byte("x"), 100, 0), put([]byte("y"), 101, 0), put([]byte("z"), 102, 0)}, false)
	// Second versions name their previous event.
	var second []backend.EventWrite
	for i, key := range keys {
		second = append(second, put(key, int64(200+i), latest(key)))
	}
	run(second, true)
	older := latest([]byte("x"))
	run([]backend.EventWrite{put([]byte("x"), 300, older), put([]byte("y"), 301, latest([]byte("y")))}, false)
	// An event naming an older event than kv_latest's takes the lookup.
	run([]backend.EventWrite{put([]byte("x"), 302, older)}, false)

	var named, wrong int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE p.revision IS DISTINCT FROM e.prev_revision)
		FROM kv_events e LEFT JOIN kv_events p ON p.event_id = e.prev_event_id WHERE e.prev_event_id <> 0`).Scan(&named, &wrong))
	require.Equal(t, len(keys)+3, named)
	require.Zero(t, wrong, "prev_revision is the revision of the event prev_event_id names")
	var fallback int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT prev_revision FROM kv_events WHERE key = 'x' AND revision = 302`).Scan(&fallback))
	require.Equal(t, int64(100), fallback)
}

// TestRangeLatestAtSQL checks that the range layout splits the safe-latest
// CTE's latest-at probe by tier in both of its forms and in the count query,
// and that other layouts keep their statements.
func TestRangeLatestAtSQL(t *testing.T) {
	t.Parallel()
	opts := &backend.RangeQueryOptions{StartKey: []byte("a"), EndKey: []byte("b"), CountOnly: true}
	count, _ := buildCountQuery(opts, 42)
	paged, _ := buildDirectLatestQuery(&backend.RangeQueryOptions{StartKey: []byte("a"), EndKey: []byte("b"), Limit: 10}, 42)
	tests := []struct {
		name string
		sql  string
	}{
		{"count", count},
		{"unordered CTE", buildSafeLatestCTE(3, true, false)},
		{"ordered CTE", buildSafeLatestCTE(3, true, true)},
		{"paged", paged},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Contains(t, tt.sql, "ORDER BY e.revision DESC, e.event_id DESC")
			assert.Equal(t, tt.sql, rangeLookupSQL(false, tt.sql), "other layouts are unchanged")
			got := rangeLookupSQL(true, tt.sql)
			assert.Equal(t, 1, strings.Count(got, "e.tier = 0 AND e.key = current.key"), got)
			assert.Equal(t, 1, strings.Count(got, "e.tier = 1 AND e.key = current.key"), got)
			assert.Contains(t, got, "ORDER BY u.revision DESC, u.event_id DESC LIMIT 1")
		})
	}
	// GetEventAtRevisionDirect's probe, on a parameter key, is split too.
	getAt := `SELECT e.event_id, e.revision, e.value FROM kv_events e WHERE e.key = $1 AND e.revision <= $2 ORDER BY e.revision DESC, e.event_id DESC LIMIT 1`
	assert.Contains(t, rangeLatestAtSQL(getAt), "e.tier = 1 AND e.key = $1 AND e.revision <= $2")
	// A probe without the ordering columns is left alone.
	probe := `SELECT e.value FROM kv_events e WHERE e.key = l.key AND e.revision <= $2 ORDER BY e.revision DESC, e.event_id DESC LIMIT 1`
	assert.Equal(t, probe, rangeLatestAtSQL(probe))
}

// TestRangeLatestAtReadsRetainedTier runs latest-at reads whose answer lies
// in kv_events_retained: a key whose newest event at or before r was moved
// there, and which was written again after r in a tier-0 leaf. Both the
// count at a safe revision and GetEventAtRevisionDirect must find it.
func TestRangeLatestAtReadsRetainedTier(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	b := &Backend{pool: f.pool, readPool: f.pool, kvEventsLayout: kvEventsLayoutRangePartitioned}
	f.write("k/retained", 5, false)
	f.write("k/live", 6, false)
	// Survivors of the first leaf move to the retained tier.
	_, err := f.pool.Exec(ctx, `UPDATE kv_events SET tier = 1 WHERE tier = 0 AND revision < 10`)
	require.NoError(t, err)
	f.write("k/live", w+5, false)
	r := w + 10
	f.write("k/retained", r+1, false) // kv_latest is now ahead of r
	f.write("k/live", r+2, false)

	count, err := b.queryRangeCount(ctx, &backend.RangeQueryOptions{StartKey: []byte("k/"), EndKey: []byte("k0"), CountOnly: true}, r)
	require.NoError(t, err)
	require.Equal(t, int64(2), count, "both keys existed at r")

	ev, err := b.GetEventAtRevisionDirect(ctx, []byte("k/retained"), r)
	require.NoError(t, err)
	require.NotNil(t, ev, "the event at r is in the retained tier")
	require.Equal(t, int64(5), ev.Revision)
	require.Equal(t, "k/retained@5", string(ev.Value))
	ev, err = b.GetEventAtRevisionDirect(ctx, []byte("k/live"), r)
	require.NoError(t, err)
	require.NotNil(t, ev)
	require.Equal(t, w+5, ev.Revision, "the newer tier-0 event wins over the retained one")
}
