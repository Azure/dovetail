// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// A fenced batch on distinct keys, written by the set-based statements, must
// leave exactly the rows the per-event statements leave: every kv_events
// column (NULL and empty values kept apart), kv_latest pointing at each
// key's newest event, lease mappings, the prerequisite rejecting a stale
// write without writing anything, and duplicate keys falling back.
func TestFencedSetBasedCommitRows(t *testing.T) {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "set")
	ctx := coreTestContext(t)
	commit := func(events []backend.EventWrite) error {
		tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: events})
		return err
	}
	key := func(s string) []byte { return []byte(prefix + s) }
	put := func(k string, value []byte, revision, create, version, lease, prev int64) backend.EventWrite {
		return backend.EventWrite{Key: key(k), Value: value, Revision: revision, CreateRevision: create, ModRevision: revision, Version: version, LeaseID: lease, PrevEventID: prev}
	}
	type row struct {
		eventID, revision                 int64
		key, value                        []byte
		eventType                         int16
		lease, create, mod, version, prev int64
	}
	events := func() []row {
		rows, err := pool.Query(ctx, `SELECT event_id, revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id
			FROM kv_events WHERE key >= $1 ORDER BY revision`, []byte(prefix))
		require.NoError(t, err)
		defer rows.Close()
		var out []row
		for rows.Next() {
			var x row
			require.NoError(t, rows.Scan(&x.eventID, &x.revision, &x.key, &x.value, &x.eventType, &x.lease, &x.create, &x.mod, &x.version, &x.prev))
			out = append(out, x)
		}
		require.NoError(t, rows.Err())
		return out
	}
	// requireRows checks kv_events against the written events in revision
	// order, and kv_latest against each key's newest event.
	requireRows := func(written []backend.EventWrite) {
		t.Helper()
		got := events()
		require.Len(t, got, len(written))
		newest := map[string]row{}
		for i, ev := range written {
			g := got[i]
			wantType := int16(backend.EventTypePut)
			if ev.IsDelete {
				wantType = int16(backend.EventTypeDelete)
			}
			require.Equal(t, ev.Revision, g.revision)
			require.Equal(t, ev.Key, g.key)
			require.Equal(t, ev.Value == nil, g.value == nil, "NULL value at revision %d", ev.Revision)
			require.Equal(t, string(ev.Value), string(g.value))
			require.Equal(t, wantType, g.eventType)
			require.Equal(t, []int64{ev.LeaseID, ev.CreateRevision, ev.ModRevision, ev.Version, ev.PrevEventID}, []int64{g.lease, g.create, g.mod, g.version, g.prev})
			newest[string(g.key)] = g
		}
		rows, err := pool.Query(ctx, `SELECT key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id
			FROM kv_latest WHERE key >= $1 ORDER BY key`, []byte(prefix))
		require.NoError(t, err)
		defer rows.Close()
		var keys []string
		for rows.Next() {
			var k []byte
			var eventID, revision, mod, create, lease, version, prev int64
			var eventType int16
			require.NoError(t, rows.Scan(&k, &eventID, &revision, &mod, &create, &lease, &version, &eventType, &prev))
			want := newest[string(k)]
			require.Equal(t, []int64{want.eventID, want.revision, want.mod, want.create, want.lease, want.version, want.prev}, []int64{eventID, revision, mod, create, lease, version, prev}, "kv_latest %q", k)
			require.Equal(t, want.eventType, eventType)
			keys = append(keys, string(k))
		}
		require.NoError(t, rows.Err())
		want := make([]string, 0, len(newest))
		for k := range newest {
			want = append(want, k)
		}
		slices.Sort(want)
		require.Equal(t, want, keys)
	}

	ext, err := c.ReserveRevisions(ctx, r.Token, 4*fencedSetMinimum+16)
	require.NoError(t, err)
	revision := r.Start
	next := func() int64 {
		require.Less(t, revision, ext.EndExclusive)
		revision++
		return revision - 1
	}
	// pad appends puts on keys tag0, tag1, ... until batch reaches the
	// set-based minimum.
	pad := func(batch []backend.EventWrite, tag string, version int64) []backend.EventWrite {
		for i := 0; len(batch) < fencedSetMinimum; i++ {
			rev := next()
			batch = append(batch, put(fmt.Sprintf("%s%02d", tag, i), []byte(tag), rev, rev, version, 0, 0))
		}
		return batch
	}

	aRev, bRev, cRev, dRev := next(), next(), next(), next()
	first := pad([]backend.EventWrite{
		put("a", []byte("va"), aRev, aRev, 1, 0, 0),
		put("b", nil, bRev, bRev, 1, 0, 0),
		put("c", []byte{}, cRev, cRev, 1, 42, 0),
		{Key: key("d"), Revision: dRev, ModRevision: dRev, IsDelete: true},
	}, "f", 1)
	require.True(t, setBasedFencedEvents(&backend.CommitBatchRequest{Events: first}))
	require.NoError(t, commit(first))
	requireRows(first)
	var mapped int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_key_leases WHERE lease_id = 42 AND key = $1`, key("c")).Scan(&mapped))
	require.Equal(t, 1, mapped)

	// Updates, of a, b and every pad key, take the ON CONFLICT path.
	firstRows := events()
	b2, a2 := next(), next()
	second := pad([]backend.EventWrite{
		put("b", []byte("vb"), b2, bRev, 2, 0, firstRows[1].eventID),
		put("a", []byte("va2"), a2, aRev, 2, 0, firstRows[0].eventID),
	}, "f", 2)
	require.NoError(t, commit(second))
	written := append(slices.Clone(first), second...)
	requireRows(written)

	// a's newest row is at a2, so a write that claims a's previous state
	// from before it is stale: the whole batch aborts, e included.
	e := next()
	stale := pad([]backend.EventWrite{
		put("e", []byte("ve"), e, e, 1, 0, 0),
		put("a", []byte("stale"), a2, aRev, 3, 0, 0),
	}, "s", 1)
	require.ErrorIs(t, commit(stale), backend.ErrRevisionPreparationChanged)
	requireRows(written)

	// A duplicate key keeps the per-event writes (the prerequisite stays one
	// statement); kv_latest takes the later event.
	e1, e2 := next(), next()
	dup := pad([]backend.EventWrite{
		put("e", []byte("e1"), e1, e1, 1, 0, 0),
		put("e", []byte("e2"), e2, e1, 2, 0, 0),
	}, "g", 1)
	require.False(t, setBasedFencedEvents(&backend.CommitBatchRequest{Events: dup}))
	require.NoError(t, commit(dup))
	requireRows(append(written, dup...))
}

// setTestStore is a fenced fixture for writing event batches and reading
// back every row they leave, with key prefixes and revision offsets removed
// so two fixtures can be compared.
type setTestStore struct {
	t      *testing.T
	commit func([]backend.EventWrite) error
	key    func(string) []byte
	rev    func(int64) int64
	dump   func() []string
	// byEventID returns the keys of kv_events rows in event_id order.
	byEventID func() []string
}

func newSetTestStore(t *testing.T) *setTestStore {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "set")
	ctx := coreTestContext(t)
	ext, err := c.ReserveRevisions(ctx, r.Token, 1000)
	require.NoError(t, err)
	s := &setTestStore{t: t}
	s.key = func(k string) []byte { return []byte(prefix + k) }
	s.rev = func(offset int64) int64 {
		require.Less(t, r.Start+offset, ext.EndExclusive)
		return r.Start + offset
	}
	s.commit = func(events []backend.EventWrite) error {
		tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 10 * time.Second, IdleTimeout: 10 * time.Second})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: events})
		return err
	}
	strip := func(key []byte) string { return strings.TrimPrefix(string(key), prefix) }
	value := func(v []byte) string {
		if v == nil {
			return "NULL"
		}
		return fmt.Sprintf("%q", v)
	}
	s.dump = func() []string {
		var out []string
		rows, err := pool.Query(ctx, `SELECT event_id, revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id
			FROM kv_events WHERE key >= $1 ORDER BY revision, event_id`, []byte(prefix))
		require.NoError(t, err)
		for rows.Next() {
			var id, revision, lease, create, mod, version, prev int64
			var key, v []byte
			var typ int16
			require.NoError(t, rows.Scan(&id, &revision, &key, &v, &typ, &lease, &create, &mod, &version, &prev))
			out = append(out, fmt.Sprintf("event id=%d rev=+%d key=%s value=%s type=%d lease=%d create=+%d mod=+%d version=%d prev=%d",
				id, revision-r.Start, strip(key), value(v), typ, lease, create-r.Start, mod-r.Start, version, prev))
		}
		require.NoError(t, rows.Err())
		rows, err = pool.Query(ctx, `SELECT key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id
			FROM kv_latest WHERE key >= $1 ORDER BY key`, []byte(prefix))
		require.NoError(t, err)
		for rows.Next() {
			var id, revision, mod, create, lease, version, prev int64
			var key []byte
			var typ int16
			require.NoError(t, rows.Scan(&key, &id, &revision, &mod, &create, &lease, &version, &typ, &prev))
			out = append(out, fmt.Sprintf("latest key=%s id=%d rev=+%d mod=+%d create=+%d lease=%d version=%d type=%d prev=%d",
				strip(key), id, revision-r.Start, mod-r.Start, create-r.Start, lease, version, typ, prev))
		}
		require.NoError(t, rows.Err())
		rows, err = pool.Query(ctx, `SELECT lease_id, key FROM kv_key_leases WHERE key >= $1 ORDER BY lease_id, key`, []byte(prefix))
		require.NoError(t, err)
		for rows.Next() {
			var lease int64
			var key []byte
			require.NoError(t, rows.Scan(&lease, &key))
			out = append(out, fmt.Sprintf("lease %d key=%s", lease, strip(key)))
		}
		require.NoError(t, rows.Err())
		return out
	}
	s.byEventID = func() []string {
		rows, err := pool.Query(ctx, `SELECT key FROM kv_events WHERE key >= $1 ORDER BY event_id`, []byte(prefix))
		require.NoError(t, err)
		defer rows.Close()
		var keys []string
		for rows.Next() {
			var key []byte
			require.NoError(t, rows.Scan(&key))
			keys = append(keys, strip(key))
		}
		require.NoError(t, rows.Err())
		return keys
	}
	return s
}

// setTestBatches returns two batches of distinct keys whose events share
// revisions (as a Txn's operations do) in an order that is neither key nor
// event order: puts, NULL and empty values, leases and deletes, then
// updates of half the keys and new keys.
func setTestBatches(s *setTestStore) [][]backend.EventWrite {
	var first, second []backend.EventWrite
	for i := range 48 {
		k := fmt.Sprintf("k%02d", 47-i) // keys descend while operations advance
		rev := s.rev(int64(i / 6))      // six operations per revision
		ev := backend.EventWrite{Key: s.key(k), Value: []byte(k), Revision: rev, CreateRevision: rev, ModRevision: rev, Version: 1}
		switch i % 8 {
		case 1:
			ev.Value = nil
		case 2:
			ev.Value = []byte{}
		case 3:
			ev.LeaseID = int64(100 + i)
		case 4:
			ev.Value, ev.IsDelete = nil, true
		}
		first = append(first, ev)
	}
	for i := range 40 {
		k := fmt.Sprintf("k%02d", 2*i) // even keys are updates, the rest new
		if i >= 24 {
			k = fmt.Sprintf("n%02d", 79-i)
		}
		rev := s.rev(int64(10 + i/4))
		second = append(second, backend.EventWrite{Key: s.key(k), Value: []byte("v2-" + k), Revision: rev, CreateRevision: s.rev(0), ModRevision: rev, Version: 2, PrevEventID: int64(i + 1), LeaseID: int64(i % 3)})
	}
	return [][]backend.EventWrite{first, second}
}

// The set-based and per-event statements, given the same batches, must
// leave identical rows in kv_events, kv_latest and kv_key_leases, event_ids
// included.
func TestFencedSetBasedMatchesPerEvent(t *testing.T) {
	perEvent, set := newSetTestStore(t), newSetTestStore(t)
	t.Cleanup(func() { fencedSetStatements = true })
	write := func(s *setTestStore, setBased bool) {
		fencedSetStatements = setBased
		for _, batch := range setTestBatches(s) {
			require.Equal(t, setBased, setBasedFencedEvents(&backend.CommitBatchRequest{Events: batch}))
			require.NoError(t, s.commit(batch))
		}
	}
	write(perEvent, false)
	write(set, true)
	want, got := perEvent.dump(), set.dump()
	// 88 events, 64 kv_latest keys, 6+26 lease mappings.
	require.Len(t, want, 88+64+32)
	require.Equal(t, want, got)
}

// One revision's events, a Txn's operations, are read in (revision,
// event_id) order, so event_ids must follow operation order, as the
// per-event statements assign them: for one revision's operations in any
// key order, and for any input order, sorted by revision or not.
func TestFencedSetBasedEventOrderWithinRevision(t *testing.T) {
	s := newSetTestStore(t)
	const n = 1000
	rev := s.rev(0)
	batch := make([]backend.EventWrite, n)
	for i := range batch {
		// Interleave key order against operation order.
		k := fmt.Sprintf("k%04d", (i*7919)%n)
		batch[i] = backend.EventWrite{Key: s.key(k), Value: []byte(k), Revision: rev, CreateRevision: rev, ModRevision: rev, Version: 1}
	}
	require.True(t, setBasedFencedEvents(&backend.CommitBatchRequest{Events: batch}))
	require.NoError(t, s.commit(batch))
	rows := s.dump()[:n] // kv_events rows, in (revision, event_id) order
	for i, row := range rows {
		require.Contains(t, row, fmt.Sprintf(" key=k%04d ", (i*7919)%n), "event %d out of operation order", i)
	}

	// Input whose revisions interleave: PostgreSQL's sort keeps input order
	// for presorted input but not for this, so only an explicit input order
	// keeps event_ids in it.
	want := make([]string, n)
	for i := range batch {
		k := fmt.Sprintf("u%04d", (i*7919)%n)
		rev := s.rev(1 + int64((i*7)%100))
		batch[i] = backend.EventWrite{Key: s.key(k), Value: []byte(k), Revision: rev, CreateRevision: rev, ModRevision: rev, Version: 1}
		want[i] = k
	}
	require.True(t, setBasedFencedEvents(&backend.CommitBatchRequest{Events: batch}))
	require.NoError(t, s.commit(batch))
	require.Equal(t, want, s.byEventID()[n:])
}
