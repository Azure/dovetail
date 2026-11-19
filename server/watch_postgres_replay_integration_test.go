// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
)

type postgresReplayEvent struct {
	key, value        string
	revision, eventID int64
	create, version   int64
}

// A gate's independent deadline starts at its first cursor-method entry, not at
// Snapshot acquisition (whose context production cancels before scanning).
type postgresReplayGate struct {
	mu         sync.Mutex
	ctx        context.Context
	started    time.Time
	release    chan struct{}
	once       sync.Once
	wg         sync.WaitGroup
	stopped    bool
	expired    atomic.Bool
	releasedAt atomic.Int64
}

func newPostgresReplayGate() *postgresReplayGate {
	return &postgresReplayGate{release: make(chan struct{})}
}

func (g *postgresReplayGate) unblock() {
	g.once.Do(func() {
		g.releasedAt.Store(time.Now().UnixNano())
		close(g.release)
	})
}

func (g *postgresReplayGate) start(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped || g.ctx != nil {
		return
	}
	g.started = time.Now()
	deadline := g.started.Add(3 * time.Second)
	budget, cancel := context.WithDeadline(ctx, deadline)
	g.ctx = budget
	// Explicit release, method cancellation or deadline terminates this worker;
	// cleanup prevents later starts, releases the gate and joins it.
	g.wg.Go(func() {
		defer cancel()
		select {
		case <-budget.Done():
		case <-g.release:
		}
		g.unblock()
		if g.releasedAt.Load() >= deadline.UnixNano() {
			g.expired.Store(true)
		}
	})
}

func (g *postgresReplayGate) close() {
	g.mu.Lock()
	g.stopped = true
	g.unblock()
	g.mu.Unlock()
	g.wg.Wait()
}

type postgresReplayCall struct {
	key, rangeEnd     string
	min, high, after  int64
	limit             int
	rows              []postgresReplayEvent
	enter, closed     int
	scanErr, closeErr error
}

type postgresReplayTrace struct {
	mu    sync.Mutex
	order int
	calls []*postgresReplayCall
	gates map[string]*postgresReplayGate
	seen  map[string]bool
}

type postgresReplayStore struct {
	*Store
	trace *postgresReplayTrace
}

func (s *postgresReplayStore) Snapshot(ctx context.Context) (*Snapshot, error) {
	snap, err := s.Store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	snap.snapshot = &postgresReplaySnapshot{Snapshot: snap.snapshot, trace: s.trace}
	return snap, nil
}

type postgresReplaySnapshot struct {
	backend.Snapshot
	trace *postgresReplayTrace
	call  *postgresReplayCall
}

var _ backend.EventCursorSnapshot = (*postgresReplaySnapshot)(nil)

func (s *postgresReplaySnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, high, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	tr := s.trace
	tr.mu.Lock()
	tr.order++
	call := &postgresReplayCall{key: string(key), rangeEnd: string(rangeEnd), min: min, high: high, after: after, limit: limit, enter: tr.order}
	s.call = call
	var gate *postgresReplayGate
	if !tr.seen[call.key] {
		tr.seen[call.key] = true
		gate = tr.gates[call.key]
		if gate != nil {
			gate.start(ctx)
		}
	}
	tr.calls = append(tr.calls, call)
	tr.mu.Unlock()
	if gate != nil {
		select {
		case <-gate.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Explicitly retain the optional capability; embedding backend.Snapshot
	// alone would silently select the legacy fallback instead of the real SQL.
	provider, ok := s.Snapshot.(backend.EventCursorSnapshot)
	if !ok {
		return errors.New("real PostgreSQL snapshot lacks EventCursorSnapshot")
	}
	err := provider.ForEachEventInRevisionRangeFilteredAfter(ctx, min, high, after, limit, key, rangeEnd, func(event *backend.Event) bool {
		// PostgreSQL owns/reuses callback data. Retain only copied metadata.
		row := postgresReplayEvent{key: string(event.Key), value: string(event.Value), revision: event.Revision,
			eventID: event.EventID, create: event.CreateRevision, version: event.Version}
		tr.mu.Lock()
		call.rows = append(call.rows, row)
		tr.mu.Unlock()
		return fn(event)
	})
	tr.mu.Lock()
	call.scanErr = err
	tr.mu.Unlock()
	return err
}

func (s *postgresReplaySnapshot) Close() error {
	err := s.Snapshot.Close()
	s.trace.mu.Lock()
	if s.call != nil {
		s.trace.order++
		s.call.closed = s.trace.order // Close RETURN, not physical pool release.
		s.call.closeErr = err
	}
	s.trace.mu.Unlock()
	return err
}

type postgresReplayRun struct {
	f        *postgresWatchFixture
	ctx      context.Context
	trace    *postgresReplayTrace
	errors   chan error
	wg       sync.WaitGroup
	mu       sync.Mutex
	received map[string][]postgresReplayEvent
}

func newPostgresReplayRun(t *testing.T, options postgresWatchFixtureOptions, gates map[string]*postgresReplayGate) *postgresReplayRun {
	t.Helper()
	trace := &postgresReplayTrace{gates: gates, seen: make(map[string]bool)}
	options.newBroadcaster = func(store Storer) Broadcaster {
		return NewBroadcaster(&postgresReplayStore{Store: store.(*Store), trace: trace}).(*DefaultBroadcaster)
	}
	f := newPostgresWatchFixture(t, options)
	ctx, cancel := context.WithCancel(f.ctx)
	r := &postgresReplayRun{f: f, ctx: ctx, trace: trace, errors: make(chan error, 16), received: make(map[string][]postgresReplayEvent)}
	t.Cleanup(func() {
		// Preserve lifecycle handles before cancel lets the supervisor remove
		// membership; the fixture joins all of these after stopping transport.
		f.broadcaster.watchers.Range(func(_, value any) bool {
			wi := value.(*WatcherInfo)
			if sender := wi.snd.Load(); sender != nil {
				if aw := sender.watch(wi.watchID); aw != nil {
					f.watches[string(wi.key)] = aw
				}
			}
			return true
		})
		cancel()
		for _, gate := range gates {
			gate.close()
		}
		r.wg.Wait()
		for _, gate := range gates {
			require.False(t, gate.expired.Load(), "cursor gate exceeded its independent 3s evidence deadline")
		}
		select {
		case err := <-r.errors:
			t.Error(err)
		default:
		}
	})
	return r
}

func (r *postgresReplayRun) wait(t *testing.T, ctx context.Context, what string, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		require.NoError(t, ctx.Err(), what)
		select {
		case err := <-r.errors:
			t.Fatal(what, ": ", err)
		default:
		}
		if condition() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(what, ": ", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (r *postgresReplayRun) admission(occupied, queued int) bool {
	a := r.f.broadcaster.replayAdmission
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.occupied == occupied && a.waiters.Len() == queued
}

func (r *postgresReplayRun) watch(t *testing.T, budget context.Context, key string, revision int64) {
	t.Helper()
	ch := r.f.cli.Watch(r.ctx, key, clientv3.WithRev(revision), clientv3.WithCreatedNotify())
	select {
	case response, ok := <-ch:
		require.True(t, ok, "watch closed before Created")
		require.NoError(t, response.Err())
		require.False(t, response.Canceled)
		require.True(t, response.Created)
		require.Empty(t, response.Events)
	case <-budget.Done():
		t.Fatal("Created: ", budget.Err())
	}
	// Continuously drain the shared client's logical channel until cleanup.
	r.wg.Go(func() {
		for {
			select {
			case <-r.ctx.Done():
				return
			case response, ok := <-ch:
				if r.ctx.Err() != nil {
					return
				}
				if !ok || response.Err() != nil || response.Canceled || response.Created || len(response.Events) != 1 {
					r.errors <- fmt.Errorf("watch %s unexpected response (open=%t): %+v", key, ok, response)
					return
				}
				e := response.Events[0]
				if e.Kv == nil || e.Type != clientv3.EventTypePut || string(e.Kv.Key) != key || response.Header.Revision != e.Kv.ModRevision {
					r.errors <- fmt.Errorf("watch %s malformed event: %+v", key, response)
					return
				}
				r.mu.Lock()
				r.received[key] = append(r.received[key], postgresReplayEvent{key: string(e.Kv.Key), value: string(e.Kv.Value),
					revision: e.Kv.ModRevision, create: e.Kv.CreateRevision, version: e.Kv.Version})
				r.mu.Unlock()
			}
		}
	})
}

func (r *postgresReplayRun) seed(t *testing.T, key, value string, previous []postgresReplayEvent) postgresReplayEvent {
	t.Helper()
	response, err := r.f.cli.Put(r.ctx, key, value)
	require.NoError(t, err)
	e := postgresReplayEvent{key: key, value: value, revision: response.Header.Revision, create: response.Header.Revision, version: int64(len(previous) + 1)}
	if len(previous) != 0 {
		e.create = previous[0].create
	}
	var actual postgresReplayEvent
	var rawKey, rawValue []byte
	var eventType int
	var modRevision int64
	require.NoError(t, r.f.observer.QueryRow(r.ctx, `SELECT event_id,key,value,revision,create_revision,mod_revision,version,event_type
		FROM kv_events WHERE key=$1 AND revision=$2`,
		[]byte(key), e.revision).Scan(&e.eventID, &rawKey, &rawValue, &actual.revision, &actual.create, &modRevision, &actual.version, &eventType))
	require.Positive(t, e.eventID)
	actual.key, actual.value = string(rawKey), string(rawValue)
	require.Equal(t, e.revision, modRevision, "event mod_revision")
	actual.eventID = e.eventID
	require.Equal(t, e, actual)
	require.Equal(t, int(clientv3.EventTypePut), eventType)
	return e
}

func (r *postgresReplayRun) finish(t *testing.T, keys []string, expected map[string][]postgresReplayEvent) {
	t.Helper()
	r.wait(t, r.ctx, "all replay finished and live attached before sentinels", func() bool {
		r.f.broadcaster.watchers.Range(func(_, value any) bool {
			wi := value.(*WatcherInfo)
			if !wi.isReplaying() && tailerHas(r.f.broadcaster, wi) {
				if sender := wi.snd.Load(); sender != nil {
					if aw := sender.watch(wi.watchID); aw != nil && aw.streamStarted.Load() {
						r.f.watches[string(wi.key)] = aw
					}
				}
			}
			return true
		})
		return len(r.f.watches) == len(keys) && r.admission(0, 0)
	})
	for _, key := range keys {
		response, err := r.f.cli.Put(r.ctx, key, "sentinel")
		require.NoError(t, err)
		previous := expected[key]
		expected[key] = append(previous, postgresReplayEvent{key: key, value: "sentinel", revision: response.Header.Revision,
			create: previous[0].create, version: int64(len(previous) + 1)})
	}
	r.wait(t, r.ctx, "complete ordered delivery including live sentinels", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, key := range keys {
			want := expected[key]
			got := r.received[key]
			require.LessOrEqual(t, len(got), len(want), "duplicate delivery for %s", key)
			if len(got) != len(want) {
				return false
			}
			for i, event := range want {
				event.eventID = 0 // Wire protocol does not expose backend event IDs.
				require.Equal(t, event, got[i], "%s event %d", key, i)
			}
			w := r.f.watches[key].watcher
			w.deliveryMu.Lock()
			pending, queued := len(w.outstanding), len(w.ch)
			w.deliveryMu.Unlock()
			delivered := w.eventsDelivered.Load()
			require.LessOrEqual(t, delivered, int64(len(want)))
			if pending != 0 || queued != 0 || delivered != int64(len(want)) {
				return false
			}
		}
		return true
	})
	require.True(t, r.admission(0, 0))
	var session *watchSession
	for _, aw := range r.f.watches {
		if session == nil {
			session = aw.session
		}
		require.Same(t, session, aw.session)
		require.False(t, aw.finalized.Load())
		require.NoError(t, aw.session.ctx.Err())
		require.Zero(t, aw.watcher.deliveryErrors.Load())
		require.Zero(t, aw.watcher.eventsDropped.Load())
	}
	require.Equal(t, int64(1), r.f.rpcCount.Load())
	require.Equal(t, int64(len(keys)), r.f.createCount.Load())
	require.Zero(t, r.f.rpcErrors.Load())
	require.Equal(t, int64(1), r.f.srv.activeWatchStreams.Load())
	require.Equal(t, watchStreamFailureStats{}, r.f.srv.watchStreamFailureStats())
	require.Equal(t, ReplayStats{}, r.f.broadcaster.ReplayStats())
	require.Zero(t, r.f.broadcaster.WatchDeliveryStats().DeliveryStalls)
	r.trace.mu.Lock()
	defer r.trace.mu.Unlock()
	for _, call := range r.trace.calls {
		require.Greater(t, call.closed, call.enter, "all real snapshots must have returned from Close")
		require.NoError(t, call.scanErr)
		require.NoError(t, call.closeErr)
	}
}

// TestWatchPostgresReplayAdmission assumes source completeness through
// pre-registration before writes. This tests local admission and retention, not
// production capacity, reconnects, HTTP/2 backpressure or multi-instance safety.
// Run each subtest separately with a fresh parent-created database, using the
// exact opt-in/DSN contract documented in watch_postgres_integration_test.go.
// No parallelism: the fixture briefly overrides NewBroadcasterFn during Open.
func TestWatchPostgresReplayAdmission(t *testing.T) {
	t.Run("FIFO", testWatchPostgresReplayFIFO)
	t.Run("LargePages", testWatchPostgresReplayLargePages)
	t.Run("FiniteWrites", testWatchPostgresReplayFiniteWrites)
}

func testWatchPostgresReplayLargePages(t *testing.T) {
	keys := []string{"watch-pg-a", "replay-pg-b", "replay-pg-c"}
	a, b, c := newPostgresReplayGate(), newPostgresReplayGate(), newPostgresReplayGate()
	r := newPostgresReplayRun(t, postgresWatchFixtureOptions{replayConcurrency: 2, pageSize: 5000, bufferSize: 2, compactionGap: 32},
		map[string]*postgresReplayGate{keys[0]: a, keys[1]: b, keys[2]: c})
	expected := make(map[string][]postgresReplayEvent)
	var last int64
	for i := range 5 {
		for _, key := range keys {
			event := r.seed(t, key, fmt.Sprintf("seed-%d", i), expected[key])
			require.Greater(t, event.revision, last)
			last = event.revision
			expected[key] = append(expected[key], event)
		}
	}
	start := expected[keys[0]][0].revision
	r.wait(t, r.ctx, "all fifteen historical revisions available", func() bool { return r.f.store.SafeRevision() >= last })
	r.watch(t, r.ctx, keys[0], start)
	r.wait(t, r.ctx, "A gated cursor entry", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 1
	})
	r.watch(t, a.ctx, keys[1], start)
	r.wait(t, a.ctx, "A and B gated cursor entries", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 2 && r.admission(2, 0)
	})
	r.watch(t, a.ctx, keys[2], start)
	r.wait(t, a.ctx, "C queued behind two actual SQL pages", func() bool { return r.admission(2, 1) })
	// All Created responses have crossed the shared RPC before blocking its
	// first event send. No delivery ACK can release replay admission afterward.
	r.f.gate.armed.Store(true)
	a.unblock()
	var blocked postgresWatchGateEntry
	select {
	case blocked = <-r.f.gate.entered:
	case <-r.ctx.Done():
		t.Fatal("first event did not enter gated SendMsg: ", r.ctx.Err())
	}
	b.unblock()
	r.wait(t, blocked.ctx, "C enters SQL while the shared transport is blocked", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return r.trace.seen[keys[2]]
	})
	r.trace.mu.Lock()
	first := *r.trace.calls[0]
	secondLimit := r.trace.calls[1].limit
	var third postgresReplayCall
	for _, call := range r.trace.calls {
		if call.key == keys[2] {
			third = *call
			break
		}
	}
	r.trace.mu.Unlock()
	require.Equal(t, 2, first.limit, "configured SQL limit 5000 must be bounded by two free slots")
	require.Equal(t, 2, secondLimit)
	require.Equal(t, 2, third.limit)
	require.Equal(t, expected[keys[0]][:2], first.rows)
	require.Greater(t, third.enter, first.closed, "C entry follows A snapshot Close return")
	c.unblock()
	r.wait(t, blocked.ctx, "all channels full with no page owner or FIFO waiter", func() bool {
		full := 0
		r.f.broadcaster.watchers.Range(func(_, value any) bool {
			w := value.(*WatcherInfo)
			require.Zero(t, w.eventsDelivered.Load(), "SQL progress cannot depend on any successful send")
			if len(w.ch) == cap(w.ch) {
				full++
			}
			return true
		})
		return full == 3 && r.admission(0, 0)
	})
	r.trace.mu.Lock()
	for _, call := range r.trace.calls {
		require.Positive(t, call.limit)
		require.LessOrEqual(t, call.limit, 2)
		require.LessOrEqual(t, len(call.rows), call.limit)
		require.Equal(t, last, call.high)
		require.Greater(t, call.closed, call.enter)
		require.NoError(t, call.scanErr)
	}
	second := *r.trace.calls[1]
	r.trace.mu.Unlock()
	require.Equal(t, expected[keys[1]][:2], second.rows)
	r.mu.Lock()
	for _, received := range r.received {
		require.Empty(t, received)
	}
	r.mu.Unlock()
	require.NoError(t, blocked.ctx.Err())
	t.Log("bounded replay: K=2 N=3 configured=5000 buffer=2 batch=1 seed=5/key; C entered SQL before any successful event send; all capacity waits hold no lease")
	r.f.gate.unblock()
	r.finish(t, keys, expected)
	require.False(t, r.f.gate.expired.Load())
	r.trace.mu.Lock()
	defer r.trace.mu.Unlock()
	for _, call := range r.trace.calls {
		require.Positive(t, call.limit)
		require.LessOrEqual(t, call.limit, 2, "all continuation SQL limits stay capacity bounded")
	}
}

func testWatchPostgresReplayFIFO(t *testing.T) {
	keys := []string{"replay-pg-a", "replay-pg-b"}
	a, b := newPostgresReplayGate(), newPostgresReplayGate()
	r := newPostgresReplayRun(t, postgresWatchFixtureOptions{replayConcurrency: 1, pageSize: 2, bufferSize: 8, compactionGap: 16},
		map[string]*postgresReplayGate{keys[0]: a, keys[1]: b})
	expected := make(map[string][]postgresReplayEvent)
	var last int64
	for i := range 5 {
		for _, key := range keys {
			event := r.seed(t, key, fmt.Sprintf("seed-%d", i), expected[key])
			require.Greater(t, event.revision, last)
			last = event.revision
			expected[key] = append(expected[key], event)
		}
	}
	start := expected[keys[0]][0].revision
	require.Less(t, last-start, int64(16))
	var marker int64
	var available int
	require.NoError(t, r.f.observer.QueryRow(r.ctx, `SELECT
		(SELECT compacted_revision FROM kv_compaction WHERE id=1),
		(SELECT count(*) FROM kv_events WHERE key=ANY($1::bytea[]) AND revision BETWEEN $2 AND $3)`,
		[][]byte{[]byte(keys[0]), []byte(keys[1])}, start, last).Scan(&marker, &available))
	require.Less(t, marker, start)
	require.Equal(t, 10, available)
	r.wait(t, r.ctx, "all ten historical revisions available", func() bool { return r.f.store.SafeRevision() >= last })
	r.watch(t, r.ctx, keys[0], start)
	r.wait(t, r.ctx, "A first real filtered cursor gate", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 1
	})
	r.watch(t, a.ctx, keys[1], start)
	r.wait(t, a.ctx, "B queues behind occupied A", func() bool { return r.admission(1, 1) })
	require.Equal(t, int64(1), r.f.rpcCount.Load())
	require.Equal(t, int64(2), r.f.createCount.Load())
	r.trace.mu.Lock()
	first := *r.trace.calls[0]
	r.trace.mu.Unlock()
	require.Equal(t, keys[0], first.key)
	require.Equal(t, start, first.min)
	require.Equal(t, last, first.high)
	require.Zero(t, first.after)
	require.Equal(t, 2, first.limit)
	require.Empty(t, first.rangeEnd)
	require.NoError(t, a.ctx.Err())
	a.unblock()
	r.wait(t, r.ctx, "B must enter before A continuation", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) >= 2
	})
	r.trace.mu.Lock()
	first = *r.trace.calls[0]
	second := *r.trace.calls[1]
	r.trace.mu.Unlock()
	require.Equal(t, expected[keys[0]][:2], first.rows)
	require.NoError(t, first.scanErr)
	require.NoError(t, first.closeErr)
	require.Greater(t, first.closed, first.enter)
	require.Greater(t, second.enter, first.closed, "B entry must follow A Close RETURN, not merely connection release")
	require.Equal(t, keys[1], second.key, "A must not barge ahead of queued B")
	r.wait(t, b.ctx, "A continuation queues behind occupied B (only other watch)", func() bool { return r.admission(1, 1) })
	require.NoError(t, b.ctx.Err())
	b.unblock()
	r.wait(t, r.ctx, "A continuation cursor", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) >= 3
	})
	r.trace.mu.Lock()
	third := *r.trace.calls[2]
	r.trace.mu.Unlock()
	require.Equal(t, keys[0], third.key)
	require.Equal(t, expected[keys[0]][1].revision, third.min)
	require.Equal(t, expected[keys[0]][1].eventID, third.after)
	require.Equal(t, first.high, third.high, "continuation must preserve fixed H")
	require.Equal(t, 2, third.limit)
	a.close()
	b.close()
	require.False(t, a.expired.Load())
	require.False(t, b.expired.Load())
	r.finish(t, keys, expected)
}

func testWatchPostgresReplayFiniteWrites(t *testing.T) {
	keys := make([]string, 8)
	gates := make(map[string]*postgresReplayGate)
	gate := newPostgresReplayGate()
	for i := range keys {
		keys[i] = fmt.Sprintf("replay-pg-%d", i)
		if i < 2 {
			gates[keys[i]] = gate // One deadline starts at the FIRST entry.
		}
	}
	r := newPostgresReplayRun(t, postgresWatchFixtureOptions{replayConcurrency: 2, pageSize: 8, bufferSize: 32, compactionGap: 160}, gates)
	control := "replay-pg-control"
	value := func(key, phase string, i int) string {
		identity := fmt.Sprintf("%s/%s/%03d/", key, phase, i)
		return identity + strings.Repeat("x", 256-len(identity))
	}
	expected := make(map[string][]postgresReplayEvent)
	var controls []postgresReplayEvent
	for i := range 16 {
		controls = append(controls, r.seed(t, control, value(control, "seed", i), controls))
	}
	var last int64
	for i := range 17 {
		for _, key := range keys {
			e := r.seed(t, key, value(key, "seed", i), expected[key])
			require.Greater(t, e.revision, last)
			last = e.revision
			expected[key] = append(expected[key], e)
		}
	}
	oldControl, oldWatch := controls[0], expected[keys[0]][0]
	start := oldWatch.revision
	var initialMarker int64
	require.NoError(t, r.f.observer.QueryRow(r.ctx, `SELECT compacted_revision FROM kv_compaction WHERE id=1`).Scan(&initialMarker))
	require.Less(t, initialMarker, oldControl.revision)
	r.wait(t, r.ctx, "all seed revisions available", func() bool { return r.f.store.SafeRevision() >= last })
	r.watch(t, r.ctx, keys[0], start)
	r.wait(t, r.ctx, "first SQL entry starts shared evidence deadline", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 1
	})
	r.watch(t, gate.ctx, keys[1], start)
	r.wait(t, gate.ctx, "second gated SQL page before creating remaining six watches", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 2 && r.admission(2, 0)
	})
	for _, key := range keys[2:] {
		r.watch(t, gate.ctx, key, start)
	}
	r.wait(t, gate.ctx, "exactly two occupied SQL gates and six queued watches", func() bool {
		r.trace.mu.Lock()
		defer r.trace.mu.Unlock()
		return len(r.trace.calls) == 2 && r.admission(2, 6)
	})
	require.Equal(t, int64(8), r.f.createCount.Load())
	require.Equal(t, int64(1), r.f.rpcCount.Load())

	type writeResult struct {
		events   []postgresReplayEvent
		duration time.Duration
		err      error
	}
	results := make(chan writeResult, 1)
	var successful, reads atomic.Int64
	var writerDone atomic.Bool
	// One bounded writer, no retry and no catch-up burst. Cleanup cancels Put
	// and pacing waits, then joins this worker before closing the client.
	r.wg.Go(func() {
		defer writerDone.Store(true)
		ctx, cancel := context.WithTimeout(r.ctx, 45*time.Second)
		defer cancel()
		started := time.Now()
		result := writeResult{}
		defer func() {
			result.duration = time.Since(started)
			results <- result
			if result.err != nil && r.ctx.Err() == nil {
				r.errors <- result.err
			}
		}()
		var issued time.Time
		for i := range 500 {
			if !issued.IsZero() {
				timer := time.NewTimer(max(time.Until(issued.Add(20*time.Millisecond)), 0))
				select {
				case <-ctx.Done():
					timer.Stop()
					result.err = ctx.Err()
					return
				case <-timer.C:
				}
			}
			key := keys[i%len(keys)]
			v := value(key, "write", i)
			issued = time.Now()
			response, err := r.f.cli.Put(ctx, key, v)
			if err != nil {
				result.err = fmt.Errorf("paced Put %d: %w", i, err)
				return
			}
			result.events = append(result.events, postgresReplayEvent{key: key, value: v, revision: response.Header.Revision,
				create: expected[key][0].create, version: int64(18 + i/len(keys))})
			successful.Add(1)
		}
	})
	readerCtx, stopReader := context.WithCancel(r.ctx)
	defer stopReader()
	// At most one KV read in flight: two gated snapshots occupy only two of
	// the real read pool's four connections. No per-write SQL probing.
	r.wg.Go(func() {
		for {
			ctx, cancel := context.WithTimeout(readerCtx, time.Second)
			response, err := r.f.cli.Get(ctx, keys[0])
			cancel()
			if readerCtx.Err() != nil {
				return
			}
			if err != nil || len(response.Kvs) != 1 || len(response.Kvs[0].Value) != 256 {
				r.errors <- fmt.Errorf("concurrent KV reader: response=%+v error=%v", response, err)
				return
			}
			reads.Add(1)
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-readerCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})
	var marker int64
	var controlEvent, controlLatest, watchEvent, watchLatest bool
	// The range layout deletes kv_events rows only when a whole tier-0 leaf
	// (at least 2^20 revisions) retires, so its compaction never removes these
	// rows within the test; the compaction marker is the evidence there.
	// deletionEvidenceMet requires a row's deletion only where it is
	// observable.
	rangeLayout := r.f.store.backend.(*postgres.Backend).KVEventsRangePartitioned()
	deletionEvidenceMet := func(rowExists bool) bool { return rangeLayout || !rowExists }
	// rowState is what the logs report of a compacted row: the checks of
	// every layout but range observe its deletion.
	rowState := func(rowExists bool) string {
		if rowExists {
			return "retained (range layout; marker passed it)"
		}
		return "deleted"
	}
	// The gate opens only after a compaction pass sampled a candidate past
	// the watched start, the active watcher capped it below, and the pass
	// persisted that: a marker alone may predate the candidate crossing
	// start, and on the range layout no row deletion follows to order the
	// passes. The hook runs after persistence and the wait loads the signal
	// before reading the marker, so the marker checked is at least that
	// pass's. The marker is bounded only by start, not by the last control
	// revision: revisions are not contiguous (a retried write consumes its
	// sequence value), so the cap at start-1 may lie above every control.
	var cappedAboveStart atomic.Bool
	observeCap := func(candidate, capped int64, err error) {
		if err == nil && candidate > start && capped < start {
			cappedAboveStart.Store(true)
		}
	}
	r.f.store.autoCompactionHook.Store(&observeCap)
	defer r.f.store.autoCompactionHook.Store(nil)
	probe := func(ctx context.Context) {
		t.Helper()
		require.NoError(t, r.f.observer.QueryRow(ctx, `SELECT
			(SELECT compacted_revision FROM kv_compaction WHERE id=1),
			EXISTS(SELECT 1 FROM kv_events WHERE revision=$1 AND event_id=$2),
			EXISTS(SELECT 1 FROM kv_latest WHERE event_id=$2 OR prev_event_id=$2),
			EXISTS(SELECT 1 FROM kv_events WHERE revision=$3 AND event_id=$4),
			EXISTS(SELECT 1 FROM kv_latest WHERE event_id=$4 OR prev_event_id=$4)`,
			oldControl.revision, oldControl.eventID, oldWatch.revision, oldWatch.eventID).
			Scan(&marker, &controlEvent, &controlLatest, &watchEvent, &watchLatest))
	}
	r.wait(t, gate.ctx, "gated automatic compaction passes old control, deleting it where observable, but retains old watched source", func() bool {
		capped := cappedAboveStart.Load()
		probe(gate.ctx)
		require.Less(t, marker, start)
		require.True(t, watchEvent)
		return capped && marker > initialMarker && marker > oldControl.revision &&
			deletionEvidenceMet(controlEvent) && !controlLatest && !watchLatest && reads.Load() > 0
	})
	require.True(t, r.admission(2, 6))
	require.NoError(t, gate.ctx.Err())
	require.False(t, gate.expired.Load())
	select {
	case <-gate.release:
		t.Fatal("safety release occurred before all gated evidence")
	default:
	}
	t.Logf("gated: elapsed=%s writes=%d reads=%d candidate=%d marker=%d watchStart=%d control=(%d,%d) %s watched=(%d,%d) retained",
		time.Since(gate.started), successful.Load(), reads.Load(), r.f.store.Revision()-r.f.store.compactionGap, marker, start,
		oldControl.revision, oldControl.eventID, rowState(controlEvent), oldWatch.revision, oldWatch.eventID)
	gate.unblock()
	gate.close()
	require.False(t, gate.expired.Load())
	r.wait(t, r.ctx, "all eight watches enter real SQL and deliver while writer is still running", func() bool {
		require.False(t, writerDone.Load(), "progress must precede writer completion, not merely replay exit")
		r.trace.mu.Lock()
		entered := make(map[string]bool)
		for _, call := range r.trace.calls {
			if len(call.rows) > 0 {
				entered[call.key] = true
			}
		}
		r.trace.mu.Unlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, key := range keys {
			if !entered[key] || len(r.received[key]) == 0 {
				return false
			}
		}
		require.False(t, writerDone.Load(), "writer must still be running when all progress evidence is observed")
		require.Less(t, successful.Load(), int64(500))
		return true
	})
	var result writeResult
	select {
	case result = <-results:
	case <-r.ctx.Done():
		t.Fatal("finite writer: ", r.ctx.Err())
	}
	require.NoError(t, result.err)
	require.Len(t, result.events, 500)
	require.Equal(t, int64(500), successful.Load())
	require.Less(t, result.duration, 45*time.Second)
	t.Logf("paced writer: successful=%d duration=%s actual-rate=%.2f Put/s (issuance cap 50/s)", len(result.events), result.duration, float64(len(result.events))/result.duration.Seconds())
	for _, e := range result.events {
		require.Greater(t, e.revision, last)
		last = e.revision
		expected[e.key] = append(expected[e.key], e)
	}
	stopReader()
	r.finish(t, keys, expected)
	r.wait(t, r.ctx, "registered live watches no longer pin old watched SQL rows", func() bool {
		for _, aw := range r.f.watches {
			wi, exists := r.f.broadcaster.watchers.Load(aw.id)
			require.True(t, exists)
			require.Same(t, aw.watcher, wi)
			require.False(t, aw.finalized.Load())
			require.NoError(t, aw.session.ctx.Err())
		}
		probe(r.ctx)
		return marker > oldWatch.revision && deletionEvidenceMet(watchEvent) && !watchLatest
	})
	require.True(t, r.admission(0, 0))
	require.Equal(t, int64(1), r.f.rpcCount.Load())
	require.Equal(t, int64(8), r.f.createCount.Load())
	require.Zero(t, r.f.rpcErrors.Load())
	require.Equal(t, watchStreamFailureStats{}, r.f.srv.watchStreamFailureStats())
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, key := range keys {
		require.Len(t, r.received[key], len(expected[key]), "no post-sentinel duplicate")
		w := r.f.watches[key].watcher
		w.deliveryMu.Lock()
		pending, queued := len(w.outstanding), len(w.ch)
		w.deliveryMu.Unlock()
		require.Zero(t, pending)
		require.Zero(t, queued)
		require.Equal(t, int64(len(expected[key])), w.eventsDelivered.Load())
		require.Zero(t, w.deliveryErrors.Load())
		require.Zero(t, w.eventsDropped.Load())
	}
	t.Logf("registered-watch cleanup: marker=%d passed watched revision=%d; source %s", marker, oldWatch.revision, rowState(watchEvent))
}
