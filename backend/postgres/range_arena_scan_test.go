// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
)

// selectDirectLatestCols is the 9-column projection (same order as
// buildDirectLatestQuery) used to exercise scanDirectLatestRows against an
// arbitrary temp table.
const selectDirectLatestCols = `SELECT key, value, event_id, revision, mod_revision,
	create_revision, COALESCE(lease_id,0), COALESCE(version,1), event_type
	FROM arena_scan_test ORDER BY key`

type arenaRow struct {
	key, value                                  []byte
	eventID, rev, modRev, createRev, lease, ver int64
	eventType                                   int16
}

func setupArenaScanTable(t *testing.T, ctx context.Context, conn *pgx.Conn, rows []arenaRow) {
	t.Helper()
	_, err := conn.Exec(ctx, `DROP TABLE IF EXISTS arena_scan_test`)
	if err != nil {
		t.Fatalf("drop: %v", err)
	}
	_, err = conn.Exec(ctx, `CREATE TABLE arena_scan_test (
		key bytea, value bytea, event_id int8, revision int8, mod_revision int8,
		create_revision int8, lease_id int8, version int8, event_type int2)`)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, r := range rows {
		if _, err := conn.Exec(ctx, `INSERT INTO arena_scan_test VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			r.key, r.value, r.eventID, r.rev, r.modRev, r.createRev, r.lease, r.ver, r.eventType); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
}

func assertScanned(t *testing.T, got []DirectLatestRow, want []arenaRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("row count: got %d want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if !bytes.Equal(g.Key, w.key) {
			t.Errorf("row %d key: got %q want %q", i, g.Key, w.key)
		}
		if !bytes.Equal(g.Value, w.value) {
			t.Errorf("row %d value: got %d bytes want %d bytes", i, len(g.Value), len(w.value))
		}
		if g.EventID != w.eventID || g.Revision != w.rev || g.ModRevision != w.modRev ||
			g.CreateRevision != w.createRev || g.LeaseID != w.lease || g.Version != w.ver ||
			g.EventType != w.eventType {
			t.Errorf("row %d scalars mismatch: got %+v want %+v", i, g, w)
		}
	}
}

// TestScanDirectLatestRows_ArenaMatchesGeneric verifies the arena/binary fast path
// produces identical results to the generic allocating fallback, across value
// shapes that exercise arena growth (large values force reallocation), an empty
// value, and an empty result set. It runs the query in both binary (extended
// protocol, hits the fast path) and simple protocol (text, hits the fallback).
func TestScanDirectLatestRows_ArenaMatchesGeneric(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()
	ctx := context.Background()

	big := bytes.Repeat([]byte("x"), 4096) // multi-KB value to force arena realloc
	rows := []arenaRow{
		{key: []byte("/registry/cm/a"), value: []byte("v1"), eventID: 10, rev: 100, modRev: 100, createRev: 90, lease: 0, ver: 1, eventType: 0},
		{key: []byte("/registry/cm/b"), value: big, eventID: 11, rev: 101, modRev: 101, createRev: 91, lease: 7, ver: 3, eventType: 0},
		{key: []byte("/registry/cm/c"), value: []byte{}, eventID: 12, rev: 102, modRev: 102, createRev: 92, lease: 0, ver: 1, eventType: 0},
		{key: []byte("/registry/cm/d"), value: bytes.Repeat([]byte("y"), 2048), eventID: 13, rev: 103, modRev: 103, createRev: 93, lease: 42, ver: 9, eventType: 0},
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	setupArenaScanTable(t, ctx, conn.Conn(), rows)

	// Binary/extended protocol -> hits the arena fast path.
	r1, err := conn.Query(ctx, selectDirectLatestCols)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	fastPath, err := scanDirectLatestRows(r1)
	if err != nil {
		t.Fatalf("scan (fast): %v", err)
	}
	assertScanned(t, fastPath, rows)

	// Simple protocol -> text format -> hits the generic fallback.
	r2, err := conn.Query(ctx, selectDirectLatestCols, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatalf("query (simple): %v", err)
	}
	fallback, err := scanDirectLatestRows(r2)
	if err != nil {
		t.Fatalf("scan (fallback): %v", err)
	}
	assertScanned(t, fallback, rows)

	// Empty result.
	if _, err := conn.Conn().Exec(ctx, `DELETE FROM arena_scan_test`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	r3, err := conn.Query(ctx, selectDirectLatestCols)
	if err != nil {
		t.Fatalf("query (empty): %v", err)
	}
	empty, err := scanDirectLatestRows(r3)
	if err != nil {
		t.Fatalf("scan (empty): %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("empty: got %d rows", len(empty))
	}
}

func TestBuildDirectLatestQuery_Shape(t *testing.T) {
	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/a"), EndKey: []byte("/b"), Limit: 500,
		MinModRevision: 10, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
	}
	q, args := buildDirectLatestQuery(opts)
	if !strings.Contains(q, "FROM kv_latest") || !strings.Contains(q, "ORDER BY") {
		t.Fatalf("unexpected query: %s", q)
	}
	// Fetches Limit+1 to detect pagination.
	if got := args[len(args)-1]; got != int64(501) {
		t.Fatalf("limit arg = %v, want 501", got)
	}
	// key range + min mod revision + limit = 4 args.
	if len(args) != 4 {
		t.Fatalf("args = %d (%v), want 4", len(args), args)
	}
}

func TestBuildCountQuery_Shape(t *testing.T) {
	opts := &backend.RangeQueryOptions{StartKey: []byte("/p"), EndKey: []byte("/q")}
	q, args := buildCountQuery(opts)
	if !strings.Contains(q, "SELECT COUNT(*)") {
		t.Fatalf("unexpected count query: %s", q)
	}
	if len(args) != 2 {
		t.Fatalf("args = %d, want 2", len(args))
	}
}
