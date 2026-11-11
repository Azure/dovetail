// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Azure/dovetail/server"
)

// This file holds a model-based history checker. A driver applies a random
// mix of puts, deletes, range deletes, multi-key transactions, lease-attached
// puts and lease revokes (which also recreate deleted keys) to the server and
// to an in-memory model of etcd's MVCC history, and compacts at chosen
// revisions. After each compaction the checker compares the server with the
// model:
//
//   - a historical Range at every revision R >= C, the compacted revision, in
//     key order and in other sort orders, with counts, limits and sub-ranges;
//     a Range below C fails with ErrCompacted;
//   - a watch replayed from C, with each event's PrevKv, which covers the
//     previous value of every key's first event at or after C;
//   - that no deleted key reappears at any revision R >= C;
//   - on Dovetail, that the kv_events rows compaction keeps below C are, for
//     every key, a suffix of that key's events below C, so compaction never
//     deletes a newer event (a tombstone in particular) while an older event
//     of the same key remains.
//
// Compaction on Dovetail runs in the background, so the checks repeat until
// the rows below C stop changing; each repetition checks the state compaction
// has reached so far.
//
// The checker only uses the etcd API plus, on Dovetail, read-only SQL on
// kv_events through its parent table, so it is independent of the kv_events
// layout. ETCD=1 runs it against embedded etcd, which validates the model.

// modelKV is a key's value in the model.
type modelKV struct {
	Value                       string
	Create, Mod, Version, Lease int64
}

// modelEvent is one change in the model's history.
type modelEvent struct {
	Rev    int64
	Key    string
	Delete bool
	KV     modelKV // the new value of a put
}

// modelState is the model's key space after a revision.
type modelState struct {
	rev int64
	kvs map[string]modelKV
}

// modelChange is one requested write of an operation.
type modelChange struct {
	key   string
	del   bool
	value string
	lease int64
}

// historyModel is an in-memory model of etcd's MVCC history for the keys
// under one prefix. Only the model's driver writes under that prefix.
type historyModel struct {
	base    int64 // the revision before the first write
	rev     int64 // the current revision
	current map[string]modelKV
	states  []modelState // after each revision that changed a key, ascending
	events  []modelEvent // ascending by revision
}

func newHistoryModel(base int64) *historyModel {
	return &historyModel{base: base, rev: base, current: map[string]modelKV{}}
}

// apply applies one operation's changes, in order, and returns the revision
// the operation must report: a new revision when it changed a key, otherwise
// the current one. etcd applies an operation's changes at one revision.
func (m *historyModel) apply(changes []modelChange) int64 {
	next := m.rev + 1
	changed := false
	for _, c := range changes {
		old, exists := m.current[c.key]
		if c.del {
			if !exists {
				continue
			}
			delete(m.current, c.key)
			m.events = append(m.events, modelEvent{Rev: next, Key: c.key, Delete: true})
			changed = true
			continue
		}
		kv := modelKV{Value: c.value, Create: next, Mod: next, Version: 1, Lease: c.lease}
		if exists {
			kv.Create, kv.Version = old.Create, old.Version+1
		}
		m.current[c.key] = kv
		m.events = append(m.events, modelEvent{Rev: next, Key: c.key, KV: kv})
		changed = true
	}
	if !changed {
		return m.rev
	}
	m.rev = next
	snapshot := make(map[string]modelKV, len(m.current))
	for k, v := range m.current {
		snapshot[k] = v
	}
	m.states = append(m.states, modelState{rev: next, kvs: snapshot})
	return next
}

// skip advances the current revision to rev without changing any key.
func (m *historyModel) skip(rev int64) {
	m.rev = max(m.rev, rev)
}

// stateAt returns the key space at revision rev (rev >= base).
func (m *historyModel) stateAt(rev int64) map[string]modelKV {
	i := sort.Search(len(m.states), func(i int) bool { return m.states[i].rev > rev })
	if i == 0 {
		return map[string]modelKV{}
	}
	return m.states[i-1].kvs
}

// sortedKVs returns state's keys in [start, end), in key order; an empty end
// means no upper bound.
func sortedKVs(state map[string]modelKV, start, end string) []string {
	keys := make([]string, 0, len(state))
	for k := range state {
		if k >= start && (end == "" || k < end) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// historyDriver drives one server, or cluster, and the model together.
type historyDriver struct {
	t      *testing.T
	cli    *clientv3.Client
	pool   *pgxpool.Pool // nil on etcd
	rng    *rand.Rand
	prefix string
	m      *historyModel
	hot    []string
	cold   []string
	leases []clientv3.LeaseID
	// compactions are the revisions compacted so far.
	compactions []int64
	// inFlightChecks also checks the history while compaction is still
	// deleting, not only once it has settled.
	inFlightChecks bool
	// concurrent is whether other writers take revisions meanwhile.
	concurrent bool
	// rangeLayout is whether kv_events is range-partitioned.
	rangeLayout bool
	// turn alternates the driver's operations with the concurrent writer's,
	// so a response revision is its own operation's: Dovetail may answer a
	// write batched with a concurrent one with a later revision.
	turn sync.Mutex
	// expiries counts the short leases left to expire so far.
	expiries int
}

func newHistoryDriver(t *testing.T, cli *clientv3.Client, pool *pgxpool.Pool, seed uint64) *historyDriver {
	t.Helper()
	ctx := t.Context()
	prefix := fmt.Sprintf("oracle-%d/", seed)
	resp, err := cli.Get(ctx, prefix+"base")
	require.NoError(t, err)
	d := &historyDriver{t: t, cli: cli, pool: pool, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		prefix: prefix, m: newHistoryModel(resp.Header.Revision)}
	for i := range 8 {
		d.hot = append(d.hot, fmt.Sprintf("%shot/%02d", prefix, i))
	}
	for i := range 16 {
		d.cold = append(d.cold, fmt.Sprintf("%scold/%02d", prefix, i))
	}
	// By default the history is checked once compaction has settled.
	// ORACLE_STRICT=1 also checks it while compaction runs, which on the
	// hash layout's parallel per-partition streams takes minutes longer.
	d.inFlightChecks = os.Getenv("ORACLE_STRICT") == "1"
	if pool != nil {
		var strategy string
		require.NoError(t, pool.QueryRow(ctx, `SELECT COALESCE((SELECT partstrat::text FROM pg_partitioned_table WHERE partrelid = 'kv_events'::regclass), '')`).Scan(&strategy))
		d.rangeLayout = strategy == "l"
	}
	return d
}

func (d *historyDriver) key() string {
	if d.rng.IntN(5) == 0 {
		return d.cold[d.rng.IntN(len(d.cold))]
	}
	return d.hot[d.rng.IntN(len(d.hot))]
}

// distinctKeys returns n distinct keys: etcd rejects a transaction that
// writes one key twice.
func (d *historyDriver) distinctKeys(n int) []string {
	seen := map[string]bool{}
	var keys []string
	for len(keys) < n {
		k := d.key()
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	return keys
}

func (d *historyDriver) value() string { return strconv.FormatUint(d.rng.Uint64(), 36) }

func (d *historyDriver) requireRevision(op string, got int64, changes []modelChange) {
	d.t.Helper()
	before := d.m.rev
	if d.concurrent && got > before+1 {
		// Revisions other writers took: no key under the prefix changed.
		d.m.skip(got - 1)
		before = d.m.rev
	}
	want := d.m.apply(changes)
	if want == before {
		// etcd keeps the revision for an operation that changes nothing, such
		// as a delete of an absent key; Dovetail consumes a revision with no
		// events. Either way no key changes at the revisions skipped.
		require.GreaterOrEqual(d.t, got, before, "%s: response revision of an operation that changed nothing", op)
		d.m.skip(got)
		return
	}
	require.Equal(d.t, want, got, "%s: response revision", op)
}

// step applies one random operation.
func (d *historyDriver) step(ctx context.Context) {
	d.t.Helper()
	d.turn.Lock()
	defer d.turn.Unlock()
	switch n := d.rng.IntN(100); {
	case n < 35: // put
		k, v := d.key(), d.value()
		resp, err := d.cli.Put(ctx, k, v)
		require.NoError(d.t, err)
		d.requireRevision("put", resp.Header.Revision, []modelChange{{key: k, value: v}})
	case n < 50: // delete one key, which may not exist
		k := d.key()
		resp, err := d.cli.Delete(ctx, k)
		require.NoError(d.t, err)
		_, existed := d.m.current[k]
		require.Equal(d.t, existed, resp.Deleted == 1, "delete %s: deleted count", k)
		d.requireRevision("delete", resp.Header.Revision, []modelChange{{key: k, del: true}})
	case n < 55: // delete a range of keys, hot, cold or both, at one revision
		all := append(slices.Clone(d.cold), d.hot...) // cold/ sorts before hot/
		lo := d.rng.IntN(len(all))
		start, end := all[lo], clientv3.GetPrefixRangeEnd(d.prefix)
		if hi := lo + 1 + d.rng.IntN(len(all)-lo); hi < len(all) {
			end = all[hi]
		}
		resp, err := d.cli.Delete(ctx, start, clientv3.WithRange(end))
		require.NoError(d.t, err)
		var changes []modelChange
		for _, k := range sortedKVs(d.m.current, start, end) {
			changes = append(changes, modelChange{key: k, del: true})
		}
		require.Equal(d.t, int64(len(changes)), resp.Deleted, "delete range [%s,%s): deleted count", start, end)
		d.requireRevision("delete range", resp.Header.Revision, changes)
	case n < 75: // a transaction that writes several keys
		keys := d.distinctKeys(5)
		cmp, succeeded := d.compare(keys[0])
		vb, vc, ve := d.value(), d.value(), d.value()
		resp, err := d.cli.Txn(ctx).
			If(cmp).
			Then(clientv3.OpPut(keys[1], vb), clientv3.OpPut(keys[2], vc), clientv3.OpDelete(keys[3])).
			Else(clientv3.OpPut(keys[4], ve), clientv3.OpDelete(keys[0])).
			Commit()
		require.NoError(d.t, err)
		require.Equal(d.t, succeeded, resp.Succeeded, "txn on %v: branch", keys)
		changes := []modelChange{{key: keys[4], value: ve}, {key: keys[0], del: true}}
		if succeeded {
			changes = []modelChange{{key: keys[1], value: vb}, {key: keys[2], value: vc}, {key: keys[3], del: true}}
		}
		d.requireRevision("txn", resp.Header.Revision, changes)
	case n < 78 && d.expiries < 3: // keys attached to a short lease that expires
		d.expireShortLease(ctx)
	case n < 90: // a put attached to a lease, granting one when needed
		if len(d.leases) == 0 || d.rng.IntN(4) == 0 {
			lease, err := d.cli.Grant(ctx, 3600)
			require.NoError(d.t, err)
			d.leases = append(d.leases, lease.ID)
		}
		id := d.leases[d.rng.IntN(len(d.leases))]
		k, v := d.key(), d.value()
		resp, err := d.cli.Put(ctx, k, v, clientv3.WithLease(id))
		require.NoError(d.t, err)
		d.requireRevision("lease put", resp.Header.Revision, []modelChange{{key: k, value: v, lease: int64(id)}})
	default: // revoke a lease, deleting the keys still attached to it
		if len(d.leases) == 0 {
			return
		}
		i := d.rng.IntN(len(d.leases))
		id := d.leases[i]
		d.leases = slices.Delete(d.leases, i, i+1)
		var changes []modelChange
		for _, k := range sortedKVs(d.m.current, "", "") {
			if d.m.current[k].Lease == int64(id) {
				changes = append(changes, modelChange{key: k, del: true})
			}
		}
		resp, err := d.cli.Revoke(ctx, id)
		require.NoError(d.t, err)
		d.requireRevision("revoke", resp.Header.Revision, changes)
	}
}

// compare returns a random comparison on key and whether the model says it
// holds: on its version, value, create or mod revision, true or false.
func (d *historyDriver) compare(key string) (clientv3.Cmp, bool) {
	kv, exists := d.m.current[key]
	miss := d.rng.IntN(3) == 0 // aim for the else branch
	switch d.rng.IntN(4) {
	case 0:
		version := kv.Version
		if miss {
			version++
		}
		return clientv3.Compare(clientv3.Version(key), "=", version), kv.Version == version
	case 1:
		value := kv.Value
		if miss || !exists {
			value = "no-such-value"
		}
		return clientv3.Compare(clientv3.Value(key), "=", value), exists && kv.Value == value
	case 2:
		rev := kv.Mod + 1
		if miss {
			rev = kv.Mod
		}
		// An absent key's mod revision is 0.
		return clientv3.Compare(clientv3.ModRevision(key), "<", rev), kv.Mod < rev
	default:
		create := kv.Create
		if miss {
			create = d.m.rev + 1
		}
		return clientv3.Compare(clientv3.CreateRevision(key), "=", create), kv.Create == create
	}
}

// expireShortLease attaches one or two keys to a 2s lease, waits for the
// lease to expire, and applies the deletion, which a watch reports, to the
// model. Nothing else writes meanwhile; etcd deletes all of a lease's keys at
// one revision.
func (d *historyDriver) expireShortLease(ctx context.Context) {
	d.t.Helper()
	d.expiries++
	lease, err := d.cli.Grant(ctx, 2)
	require.NoError(d.t, err)
	keys := d.distinctKeys(1 + d.rng.IntN(2))
	slices.Sort(keys)
	for _, k := range keys {
		v := d.value()
		resp, err := d.cli.Put(ctx, k, v, clientv3.WithLease(lease.ID))
		require.NoError(d.t, err)
		d.requireRevision("short lease put", resp.Header.Revision, []modelChange{{key: k, value: v, lease: int64(lease.ID)}})
	}
	watchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ch := d.cli.Watch(watchCtx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(d.m.rev+1))
	var deleted []*clientv3.Event
	for len(deleted) < len(keys) {
		select {
		case resp, ok := <-ch:
			require.True(d.t, ok, "watch for the expiry of lease %x closed", lease.ID)
			require.NoError(d.t, resp.Err())
			deleted = append(deleted, resp.Events...)
		case <-watchCtx.Done():
			d.t.Fatalf("lease %x did not expire", lease.ID)
		}
	}
	require.Len(d.t, deleted, len(keys), "only the lease's keys change")
	var changes []modelChange
	for i, e := range deleted {
		require.Equal(d.t, mvccpb.DELETE, e.Type, "expiry of lease %x", lease.ID)
		require.Equal(d.t, keys[i], string(e.Kv.Key), "expiry of lease %x deletes its keys in key order", lease.ID)
		require.Equal(d.t, deleted[0].Kv.ModRevision, e.Kv.ModRevision, "expiry of lease %x deletes its keys at one revision", lease.ID)
		changes = append(changes, modelChange{key: keys[i], del: true})
	}
	d.m.skip(deleted[0].Kv.ModRevision - 1)
	d.requireRevision("lease expiry", deleted[0].Kv.ModRevision, changes)
}

// chooseCompaction picks the next revision to compact, above the last one:
// a tombstone's revision, a multi-key revision, or any revision.
func (d *historyDriver) chooseCompaction(kind string) int64 {
	last := d.m.base
	if n := len(d.compactions); n > 0 {
		last = d.compactions[n-1]
	}
	var candidates []int64
	perRevision := map[int64]int{}
	for _, e := range d.m.events {
		perRevision[e.Rev]++
	}
	for _, e := range d.m.events {
		if e.Rev <= last || e.Rev >= d.m.rev {
			continue
		}
		switch kind {
		case "tombstone":
			if e.Delete {
				candidates = append(candidates, e.Rev)
			}
		case "multi":
			if perRevision[e.Rev] > 1 {
				candidates = append(candidates, e.Rev)
			}
		}
	}
	if len(candidates) > 0 {
		return candidates[d.rng.IntN(len(candidates))]
	}
	return last + 1 + d.rng.Int64N(d.m.rev-last)
}

// compact compacts the server at c and checks it until compaction settles.
func (d *historyDriver) compact(ctx context.Context, c int64) {
	d.t.Helper()
	require.Greater(d.t, c, d.m.base, "compaction must be above the model's base revision")
	_, err := d.cli.Compact(ctx, c)
	require.NoError(d.t, err)
	d.compactions = append(d.compactions, c)
	d.t.Logf("compacted at %d (current revision %d, %d events)", c, d.m.rev, len(d.m.events))
	if d.pool == nil {
		require.Empty(d.t, d.check(ctx, c), "history after compaction at %d", c)
		return
	}
	// Compaction has settled once the rows below c are the minimum set its
	// rules keep, or, failing that, once they stop changing for longer than
	// the compaction's revisit interval (30s).
	deadline := time.Now().Add(150 * time.Second)
	minimum := d.minimumRetained(c)
	if d.rangeLayout {
		// Rows in tier-0 partitions are only removed with their partition,
		// once it is entirely below c: expect them all until then.
		minimum = d.rangeRetained(ctx, c, minimum)
	}
	var previous map[string]map[int64]bool
	changed := time.Now()
	for {
		retained := d.retainedBelow(ctx, c)
		if !maps.EqualFunc(retained, previous, maps.Equal) {
			previous, changed = retained, time.Now()
		}
		retiring := false
		if d.rangeLayout {
			minimum = d.rangeRetained(ctx, c, d.minimumRetained(c))
			// Retirement is done once no tier-0 leaf is entirely below c.
			require.NoError(d.t, d.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM kv_events_partition_log l
				WHERE l.hi <= $1 AND EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = to_regclass(l.name) AND i.inhparent = 'kv_events_live'::regclass))`, c).Scan(&retiring))
		}
		settled := (!retiring && maps.EqualFunc(retained, minimum, maps.Equal)) || time.Since(changed) > 35*time.Second
		if settled || d.inFlightChecks {
			problems := d.check(ctx, c)
			problems = append(problems, d.checkRetainedSuffix(retained, c, settled)...)
			for key, revs := range minimum {
				for rev := range revs {
					if !retained[key][rev] {
						problems = append(problems, fmt.Sprintf("compaction at %d deleted %s's event at %d, which it must keep", c, key, rev))
					}
				}
			}
			if len(problems) > 0 {
				d.logKeys(ctx, problems)
			}
			require.Empty(d.t, problems, "history after compaction at %d (settled: %v)", c, settled)
		}
		if settled {
			break
		}
		require.True(d.t, time.Now().Before(deadline), "compaction at %d did not settle", c)
		time.Sleep(300 * time.Millisecond)
	}
	below, kept, least := 0, 0, 0
	for _, e := range d.m.events {
		if e.Rev < c {
			below++
		}
	}
	for _, revs := range previous {
		kept += len(revs)
	}
	for _, revs := range minimum {
		least += len(revs)
	}
	d.t.Logf("compaction at %d settled: %d of %d events below it retained (minimum %d)", c, kept, below, least)
	if least < below && !d.rangeLayout {
		require.Less(d.t, kept, below, "compaction at %d deleted nothing", c)
	}
}

// rangeRetained returns what compaction keeps below c on the range layout:
// minimum below the lowest tier-0 partition still attached, and every event
// from there to c. A leaf whose DETACH CONCURRENTLY is pending counts as
// gone: reads through kv_events (retainedBelow) no longer see it, though
// pg_inherits still lists it. Call it after retainedBelow: a detach that
// goes pending in between only makes the expectation smaller.
func (d *historyDriver) rangeRetained(ctx context.Context, c int64, minimum map[string]map[int64]bool) map[string]map[int64]bool {
	d.t.Helper()
	var lowest int64
	require.NoError(d.t, d.pool.QueryRow(ctx, `SELECT COALESCE(min(lo), 0) FROM kv_events_partition_log l
		WHERE EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = to_regclass(l.name) AND i.inhparent = 'kv_events_live'::regclass
			AND NOT i.inhdetachpending)`).Scan(&lowest))
	keep := map[string]map[int64]bool{}
	add := func(key string, rev int64) {
		if keep[key] == nil {
			keep[key] = map[int64]bool{}
		}
		keep[key][rev] = true
	}
	for key, revs := range minimum {
		for rev := range revs {
			if rev < lowest {
				add(key, rev)
			}
		}
	}
	for _, e := range d.m.events {
		if e.Rev >= lowest && e.Rev < c {
			add(e.Key, e.Rev)
		}
	}
	return keep
}

// minimumRetained returns, per key, the revisions below c of the events that
// Dovetail's compaction must keep: a key's last event below c when it is a
// put and either is still the key's latest event or is the previous value of
// the key's first event at or after c, and the previous value of a latest
// put below c.
func (d *historyDriver) minimumRetained(c int64) map[string]map[int64]bool {
	below, after := map[string][]modelEvent{}, map[string][]modelEvent{}
	for _, e := range d.m.events {
		if e.Rev < c {
			below[e.Key] = append(below[e.Key], e)
		} else {
			after[e.Key] = append(after[e.Key], e)
		}
	}
	keep := map[string]map[int64]bool{}
	add := func(key string, rev int64) {
		if keep[key] == nil {
			keep[key] = map[int64]bool{}
		}
		keep[key][rev] = true
	}
	for key, events := range below {
		last := events[len(events)-1]
		if last.Delete {
			continue
		}
		if next := after[key]; len(next) > 0 {
			if first := next[0]; first.Delete || first.KV.Version > 1 {
				add(key, last.Rev)
			}
			continue
		}
		add(key, last.Rev)
		if last.KV.Version > 1 {
			add(key, events[len(events)-2].Rev)
		}
	}
	return keep
}

// check compares the server's history at and after c with the model and
// returns every mismatch.
func (d *historyDriver) check(ctx context.Context, c int64) []string {
	d.t.Helper()
	var problems []string
	add := func(format string, args ...any) {
		if len(problems) < 20 {
			problems = append(problems, fmt.Sprintf(format, args...))
		}
	}
	end := clientv3.GetPrefixRangeEnd(d.prefix)
	if c-1 > d.m.base {
		_, err := d.cli.Get(ctx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(c-1))
		if !errors.Is(err, rpctypes.ErrCompacted) {
			add("range at %d, below compaction %d: got error %v, want ErrCompacted", c-1, c, err)
		}
	}
	for r := c; r <= d.m.rev; r++ {
		state := d.m.stateAt(r)
		want := sortedKVs(state, d.prefix, end)
		resp, err := d.cli.Get(ctx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(r))
		if err != nil {
			add("range at %d: %v", r, err)
			continue
		}
		d.compareKVs(add, fmt.Sprintf("range at %d", r), resp, state, want, true)
		if resp.Count != int64(len(want)) || resp.More {
			add("range at %d: count %d more %v, want %d false", r, resp.Count, resp.More, len(want))
		}
		// The full set of checks every third revision and at both ends.
		if r != c && r != d.m.rev && (r-c)%3 != 0 {
			continue
		}
		if limited, err := d.cli.Get(ctx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(r), clientv3.WithLimit(3)); err != nil {
			add("limited range at %d: %v", r, err)
		} else {
			n := min(3, len(want))
			d.compareKVs(add, fmt.Sprintf("limited range at %d", r), limited, state, want[:n], true)
			if limited.Count != int64(len(want)) || limited.More != (len(want) > 3) {
				add("limited range at %d: count %d more %v, want %d %v", r, limited.Count, limited.More, len(want), len(want) > 3)
			}
		}
		if counted, err := d.cli.Get(ctx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(r), clientv3.WithCountOnly()); err != nil {
			add("count at %d: %v", r, err)
		} else if counted.Count != int64(len(want)) || len(counted.Kvs) != 0 {
			add("count at %d: %d (%d kvs), want %d", r, counted.Count, len(counted.Kvs), len(want))
		}
		lo, hi := d.hot[1], d.hot[len(d.hot)-2]
		if sub, err := d.cli.Get(ctx, lo, clientv3.WithRange(hi), clientv3.WithRev(r)); err != nil {
			add("sub-range at %d: %v", r, err)
		} else {
			d.compareKVs(add, fmt.Sprintf("sub-range [%s,%s) at %d", lo, hi, r), sub, state, sortedKVs(state, lo, hi), true)
		}
		for _, order := range []struct {
			target clientv3.SortTarget
			order  clientv3.SortOrder
			field  func(*mvccpb.KeyValue) int64
		}{
			{clientv3.SortByModRevision, clientv3.SortDescend, func(kv *mvccpb.KeyValue) int64 { return -kv.ModRevision }},
			{clientv3.SortByCreateRevision, clientv3.SortAscend, func(kv *mvccpb.KeyValue) int64 { return kv.CreateRevision }},
			{clientv3.SortByVersion, clientv3.SortDescend, func(kv *mvccpb.KeyValue) int64 { return -kv.Version }},
		} {
			sorted, err := d.cli.Get(ctx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(r), clientv3.WithSort(order.target, order.order))
			if err != nil {
				add("sorted range at %d: %v", r, err)
				continue
			}
			label := fmt.Sprintf("range at %d sorted by %v %v", r, order.target, order.order)
			d.compareKVs(add, label, sorted, state, want, false)
			for i := 1; i < len(sorted.Kvs); i++ {
				if order.field(sorted.Kvs[i-1]) > order.field(sorted.Kvs[i]) {
					add("%s: out of order at %d", label, i)
					break
				}
			}
		}
	}
	problems = append(problems, d.checkReplay(ctx, c)...)
	if len(problems) > 20 {
		problems = problems[:20]
	}
	return problems
}

// compareKVs compares a range response with the model's keys want at state.
// Unless ordered, it compares the keys as a set. A key the model has deleted
// is reported as resurrected.
func (d *historyDriver) compareKVs(add func(string, ...any), label string, resp *clientv3.GetResponse, state map[string]modelKV, want []string, ordered bool) {
	got := make([]string, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		got[i] = string(kv.Key)
		w, ok := state[got[i]]
		if !ok {
			add("%s: deleted or absent key %s resurrected (mod %d)", label, got[i], kv.ModRevision)
			continue
		}
		if string(kv.Value) != w.Value || kv.CreateRevision != w.Create || kv.ModRevision != w.Mod || kv.Version != w.Version || kv.Lease != w.Lease {
			add("%s: key %s = {value %q create %d mod %d version %d lease %d}, want %+v",
				label, got[i], kv.Value, kv.CreateRevision, kv.ModRevision, kv.Version, kv.Lease, w)
		}
	}
	if !ordered {
		got = slices.Clone(got)
		sort.Strings(got)
	}
	if !slices.Equal(got, want) {
		add("%s: keys %v, want %v", label, got, want)
	}
}

// checkReplay replays a watch from c and compares its events, and their
// PrevKv, with the model; a watch from below c must report compaction.
func (d *historyDriver) checkReplay(ctx context.Context, c int64) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	var want []modelEvent
	for _, e := range d.m.events {
		if e.Rev >= c {
			want = append(want, e)
		}
	}
	watchCtx, cancel := context.WithTimeout(clientv3.WithRequireLeader(ctx), 20*time.Second)
	defer cancel()
	if c-1 > d.m.base {
		ch := d.cli.Watch(watchCtx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(c-1))
		select {
		case resp, ok := <-ch:
			if !ok || resp.CompactRevision == 0 {
				add("watch from %d, below compaction %d: got %+v, want a compacted response", c-1, c, resp)
			}
		case <-watchCtx.Done():
			add("watch from %d, below compaction %d: no response", c-1, c)
		}
	}
	if len(want) == 0 {
		return problems
	}
	var got []*clientv3.Event
	ch := d.cli.Watch(watchCtx, d.prefix, clientv3.WithPrefix(), clientv3.WithRev(c), clientv3.WithPrevKV())
	for len(got) < len(want) {
		select {
		case resp, ok := <-ch:
			if !ok {
				add("watch from %d closed after %d of %d events", c, len(got), len(want))
				return problems
			}
			if err := resp.Err(); err != nil {
				add("watch from %d: %v", c, err)
				return problems
			}
			got = append(got, resp.Events...)
		case <-watchCtx.Done():
			add("watch from %d: %d of %d events before timeout", c, len(got), len(want))
			return problems
		}
	}
	// No event may follow the model's last: wait briefly for a stray one.
	grace := time.NewTimer(300 * time.Millisecond)
	defer grace.Stop()
	for waiting := true; waiting; {
		select {
		case resp, ok := <-ch:
			if !ok || resp.Err() != nil {
				waiting = false
				continue
			}
			got = append(got, resp.Events...)
		case <-grace.C:
			waiting = false
		}
	}
	if len(got) != len(want) {
		add("watch from %d: %d events, want %d", c, len(got), len(want))
		return problems
	}
	// The order must be the model's: by revision, and within a revision in
	// the operation's order (a transaction's operations, a range or a
	// lease's keys in key order).
	firstSeen := map[string]bool{}
	for i, w := range want {
		g := got[i]
		label := fmt.Sprintf("watch from %d, event %d (%s at %d)", c, i, w.Key, w.Rev)
		if string(g.Kv.Key) != w.Key || g.Kv.ModRevision != w.Rev || (g.Type == mvccpb.DELETE) != w.Delete {
			add("%s: got %s %s at %d", label, g.Type, g.Kv.Key, g.Kv.ModRevision)
			continue
		}
		if !w.Delete && (string(g.Kv.Value) != w.KV.Value || g.Kv.CreateRevision != w.KV.Create || g.Kv.Version != w.KV.Version || g.Kv.Lease != w.KV.Lease) {
			add("%s: got {value %q create %d version %d lease %d}, want %+v", label, g.Kv.Value, g.Kv.CreateRevision, g.Kv.Version, g.Kv.Lease, w.KV)
		}
		first := !firstSeen[w.Key]
		firstSeen[w.Key] = true
		prev, existed := d.m.stateAt(w.Rev - 1)[w.Key]
		if !existed || (!w.Delete && w.KV.Version == 1) {
			if g.PrevKv != nil {
				add("%s: PrevKv %q at %d, want none", label, g.PrevKv.Value, g.PrevKv.ModRevision)
			}
			continue
		}
		if g.PrevKv == nil {
			// etcd reads PrevKv at w.Rev-1, which is compacted for an event
			// at c itself; Dovetail keeps it, so it must return it too.
			if w.Rev > c || d.pool != nil {
				add("%s: no PrevKv (first event at or after %d: %v), want value %q at %d", label, c, first, prev.Value, prev.Mod)
			}
			continue
		}
		if string(g.PrevKv.Key) != w.Key || string(g.PrevKv.Value) != prev.Value || g.PrevKv.ModRevision != prev.Mod ||
			g.PrevKv.CreateRevision != prev.Create || g.PrevKv.Version != prev.Version || g.PrevKv.Lease != prev.Lease {
			add("%s: PrevKv {value %q create %d mod %d version %d lease %d} (first event at or after %d: %v), want %+v",
				label, g.PrevKv.Value, g.PrevKv.CreateRevision, g.PrevKv.ModRevision, g.PrevKv.Version, g.PrevKv.Lease, c, first, prev)
		}
	}
	return problems
}

// logKeys logs the model's events and the kv_events rows of every key that
// problems name, to diagnose a failure.
func (d *historyDriver) logKeys(ctx context.Context, problems []string) {
	d.t.Helper()
	for _, key := range append(slices.Clone(d.hot), d.cold...) {
		named := false
		for _, p := range problems {
			if strings.Contains(p, key+" ") || strings.Contains(p, key+"'") || strings.Contains(p, key+"]") {
				named = true
				break
			}
		}
		if !named {
			continue
		}
		var model []string
		for _, e := range d.m.events {
			if e.Key == key {
				model = append(model, fmt.Sprintf("%d:del=%v:v%d", e.Rev, e.Delete, e.KV.Version))
			}
		}
		var rows []string
		result, err := d.pool.Query(ctx, `SELECT event_id, revision, event_type, version, prev_event_id FROM kv_events WHERE key = $1 ORDER BY revision`, []byte(key))
		require.NoError(d.t, err)
		for result.Next() {
			var id, rev, version, prev int64
			var typ int16
			require.NoError(d.t, result.Scan(&id, &rev, &typ, &version, &prev))
			rows = append(rows, fmt.Sprintf("%d@%d:type=%d:v%d:prev=%d", id, rev, typ, version, prev))
		}
		require.NoError(d.t, result.Err())
		var latest string
		var lid, lrev, lprev int64
		var ltyp int16
		if err := d.pool.QueryRow(ctx, `SELECT event_id, revision, event_type, prev_event_id FROM kv_latest WHERE key = $1`, []byte(key)).Scan(&lid, &lrev, &ltyp, &lprev); err == nil {
			latest = fmt.Sprintf("%d@%d:type=%d:prev=%d", lid, lrev, ltyp, lprev)
		}
		d.t.Logf("key %s: model %v; kv_events %v; kv_latest %s", key, model, rows, latest)
	}
}

// retainedBelow returns, per key, the revisions of the kv_events rows under
// the prefix below c.
func (d *historyDriver) retainedBelow(ctx context.Context, c int64) map[string]map[int64]bool {
	d.t.Helper()
	rows, err := d.pool.Query(ctx, `SELECT key, revision FROM kv_events WHERE key >= $1 AND key < $2 AND revision < $3`,
		[]byte(d.prefix), []byte(clientv3.GetPrefixRangeEnd(d.prefix)), c)
	require.NoError(d.t, err)
	retained := map[string]map[int64]bool{}
	for rows.Next() {
		var key []byte
		var rev int64
		require.NoError(d.t, rows.Scan(&key, &rev))
		if retained[string(key)] == nil {
			retained[string(key)] = map[int64]bool{}
		}
		retained[string(key)][rev] = true
	}
	require.NoError(d.t, rows.Err())
	return retained
}

// checkRetainedSuffix checks the kv_events rows compaction keeps below c,
// per key. At all times, a historical read at or after c that finds a
// key's newest kept event below c must see what the key's newest event
// below c says: that event itself if it is a put, and if it is a
// tombstone, a tombstone (an older one may remain while compaction runs,
// since a tombstone goes once the event before it is no put). Otherwise
// the read returns an older value or shows the deleted key again. Once
// compaction has settled, the kept events must also be a suffix of the
// key's events below c: no event is gone while an older one remains.
func (d *historyDriver) checkRetainedSuffix(retained map[string]map[int64]bool, c int64, settled bool) []string {
	var problems []string
	perKey := map[string][]modelEvent{}
	for _, e := range d.m.events {
		if e.Rev < c {
			perKey[e.Key] = append(perKey[e.Key], e)
		}
	}
	kind := func(e modelEvent) string {
		if e.Delete {
			return "tombstone"
		}
		return "put"
	}
	for key, events := range perKey {
		kept := retained[key]
		if len(kept) == 0 {
			continue
		}
		if last := events[len(events)-1]; !kept[last.Rev] {
			var newest modelEvent
			for _, e := range events {
				if kept[e.Rev] {
					newest = e
				}
			}
			if !settled && last.Delete && newest.Delete {
				continue
			}
			problems = append(problems, fmt.Sprintf("compaction at %d deleted %s's newest event below it, a %s at %d, but kept older events %v",
				c, key, kind(last), last.Rev, slices.Sorted(maps.Keys(kept))))
			continue
		}
		if !settled {
			continue
		}
		for i := 0; i+1 < len(events); i++ {
			if kept[events[i].Rev] && !kept[events[i+1].Rev] {
				problems = append(problems, fmt.Sprintf("compaction at %d settled with %s's %s at %d deleted but its older event at %d kept",
					c, key, kind(events[i+1]), events[i+1].Rev, events[i].Rev))
				break
			}
		}
	}
	return problems
}

// historyOracleSeed is the oracle's random seed: ORACLE_SEED, or a fresh one.
func historyOracleSeed(t *testing.T) uint64 {
	if v := os.Getenv("ORACLE_SEED"); v != "" {
		seed, err := strconv.ParseUint(v, 10, 64)
		require.NoError(t, err)
		return seed
	}
	return uint64(time.Now().UnixNano())
}

// mustSetupHistoryOracle starts the server (or the DOVETAIL_INSTANCES
// servers, or embedded etcd with ETCD=1) for the history oracle, with
// background compaction running every 100ms in small batches, and returns
// its client and, on Dovetail, a pool on its database.
func mustSetupHistoryOracle(t *testing.T) (*clientv3.Client, *pgxpool.Pool) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		return mustSetupEtcd(t), nil
	}
	checkDockerRunning(t)
	fastCompaction := func(opts *server.Options) {
		opts.CompactionInterval = 100 * time.Millisecond
		opts.CompactionBatchSize = 20
		// Small reservations, so that activation never needs a partition far
		// wider than DOVETAIL_KV_EVENTS_PARTITION_WIDTH.
		opts.SequenceBumpSize = 50
	}
	var cli *clientv3.Client
	if isMultiInstance() {
		cli, _ = mustSetupMultiPostgresWithOptions(t, fastCompaction)
	} else {
		cli = mustSetupPostgresWithOptions(t, fastCompaction)
	}
	return cli, GetSharedPostgres(t.Context()).Pool()
}

// runHistoryOracle drives ops random operations, compacting after each
// third of them, and checks the history after every compaction.
func runHistoryOracle(t *testing.T, cli *clientv3.Client, pool *pgxpool.Pool, seed uint64, ops int, concurrent bool) {
	t.Helper()
	t.Logf("history oracle seed %d (rerun with ORACLE_SEED=%d)", seed, seed)
	ctx := t.Context()
	d := newHistoryDriver(t, cli, pool, seed)
	if concurrent {
		d.concurrent = true
		stop := startNoiseWriter(t, cli, fmt.Sprintf("oracle-noise-%d/", seed), &d.turn)
		defer stop()
	}
	for i, kind := range []string{"tombstone", "multi", "any"} {
		for range ops / 3 {
			d.step(ctx)
		}
		c := d.chooseCompaction(kind)
		if i == 2 {
			// Finally compact close to the head, so most keys' first event at
			// or after it needs its previous value from below it.
			c = max(c, d.m.rev-3)
		}
		d.compact(ctx, c)
	}
	if d.rangeLayout {
		var retired int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events_partition_log WHERE state = 'dropped'`).Scan(&retired))
		t.Logf("range layout: %d partitions retired", retired)
	}
}

func TestHistoryOracle(t *testing.T) {
	cli, pool := mustSetupHistoryOracle(t)
	runHistoryOracle(t, cli, pool, historyOracleSeed(t), 360, false)
}

// TestHistoryOracleConcurrentWriters runs the oracle while another client
// writes and deletes keys under another prefix, so compaction, partition
// creation and retirement run against concurrent writes.
func TestHistoryOracleConcurrentWriters(t *testing.T) {
	cli, pool := mustSetupHistoryOracle(t)
	runHistoryOracle(t, cli, pool, historyOracleSeed(t), 360, true)
}

// startNoiseWriter writes and deletes keys under prefix until the returned
// function is called, which waits for it to stop.
func startNoiseWriter(t *testing.T, cli *clientv3.Client, prefix string, turn *sync.Mutex) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var writes, failures int
	go func() {
		defer close(done)
		for i := 0; ctx.Err() == nil; i++ {
			key := fmt.Sprintf("%s%02d", prefix, i%16)
			var err error
			turn.Lock()
			if i%5 == 4 {
				_, err = cli.Delete(ctx, key)
			} else {
				_, err = cli.Put(ctx, key, strconv.Itoa(i))
			}
			turn.Unlock()
			if err != nil && ctx.Err() == nil {
				failures++
			}
			writes++
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return func() {
		cancel()
		<-done
		t.Logf("noise writer: %d writes, %d failures", writes, failures)
		require.Zero(t, failures, "concurrent writes must not fail")
	}
}
