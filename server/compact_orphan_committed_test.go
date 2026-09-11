// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type orphanWriteSample struct {
	start, end time.Time
	id, prev   int64
}

func orphanCommittedLoad(t *testing.T, ctx context.Context, pool *pgxpool.Pool, percent int) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	var version int
	require.NoError(t, conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))
	require.Equal(t, 18, version/10000, "qualification requires PostgreSQL 18")
	_, err = conn.Exec(ctx, "SET statement_timeout='120s'; ALTER TABLE kv_events ALTER COLUMN value SET STORAGE MAIN")
	require.NoError(t, err)
	rng := rand.New(rand.NewSource(20260911))
	payload := make([]byte, 2048)
	i := int64(0)
	loaded, err := conn.Conn().CopyFrom(ctx, pgx.Identifier{"kv_events"}, []string{"revision", "event_id", "key", "value"}, pgx.CopyFromFunc(func() ([]any, error) {
		i++
		if i > 100000 {
			return nil, nil
		}
		_, err := rng.Read(payload)
		return []any{i, i, []byte(fmt.Sprintf("key%d", i)), payload}, err
	}))
	require.NoError(t, err)
	require.Equal(t, int64(100000), loaded)
	_, err = conn.Exec(ctx, `INSERT INTO kv_latest SELECT key,CASE WHEN event_id%3=0 THEN event_id ELSE -event_id END,
		CASE WHEN event_id%3=1 THEN event_id ELSE 0 END FROM kv_events WHERE event_id%100 >= $1 AND event_id%3<>2`, percent)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, "INSERT INTO kv_watch_index SELECT event_id FROM kv_events WHERE event_id%100 >= $1 AND event_id%3=2", percent)
	require.NoError(t, err)
	for child := 0; child < 32; child++ {
		_, err = conn.Exec(ctx, fmt.Sprintf("ANALYZE events_p%d", child))
		require.NoError(t, err)
	}
	_, err = conn.Exec(ctx, "ANALYZE kv_events; ANALYZE kv_latest; ANALYZE kv_watch_index; SET statement_timeout='10s'")
	require.NoError(t, err)
}

func TestOrphanCommittedQualification(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_ORPHAN_COMMITTED_QUALIFY") != "1" {
		t.Skip("opt-in committed orphan qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel() // Caller allows one additional minute for bounded cleanup.
	t.Log("HASH32 100k old events; 2048B seeded high-entropy payload; two writers on distinct hot keys, 2ms pause/transaction; fresh matched fixtures, not cold caches; auto plan cache; database counters include concurrent activity and statistics lag")
	for _, percent := range []int{0, 23, 100} {
		for repeat := 0; repeat < 2; repeat++ {
			for order := 0; order < 2; order++ {
				candidate := (repeat+order)%2 == 1
				t.Run(fmt.Sprintf("orphans=%d/repeat=%d/candidate=%t", percent, repeat, candidate), func(t *testing.T) {
					runOrphanCommitted(t, ctx, percent, candidate)
				})
			}
		}
	}
}

// Run exactly one fixed-window trial per fresh local PostgreSQL instance. The
// external qualification driver owns container lifecycle; this test owns schema.
func TestOrphanFixedWindowQualification(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_ORPHAN_FIXED_QUALIFY") != "1" {
		t.Skip("opt-in fixed-window orphan qualification")
	}
	percent, err := strconv.Atoi(os.Getenv("DOVETAIL_ORPHAN_PERCENT"))
	require.NoError(t, err)
	require.Contains(t, []int{23, 100}, percent)
	candidate, err := strconv.ParseBool(os.Getenv("DOVETAIL_ORPHAN_CANDIDATE"))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	t.Logf("fixed_window=12s sweep_at=2s percent=%d candidate=%t; host caches not reset", percent, candidate)
	runOrphanCommitted(t, ctx, percent, candidate, true)
}

func runOrphanCommitted(t *testing.T, parent context.Context, percent int, candidate bool, fixedOption ...bool) {
	t.Helper()
	setup, setupCancel := context.WithTimeout(parent, 2*time.Minute)
	defer setupCancel()
	pool := orphanQueryFixture(t, setup, true)
	orphanCommittedLoad(t, setup, pool, percent)
	setupCancel()
	trial, trialCancel := context.WithTimeout(parent, 45*time.Second)
	defer trialCancel()
	parent = trial
	fixed := len(fixedOption) != 0 && fixedOption[0]
	workerCtx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var stopOnce sync.Once
	t.Cleanup(func() { stopOnce.Do(func() { close(stop) }); cancel(); wg.Wait() })
	var nextID atomic.Int64
	nextID.Store(200000)
	var samples [2][]orphanWriteSample
	workerErrors := make(chan error, 2)
	ready := make(chan struct{}, 2)
	startWriters := make(chan struct{})
	var windowStart, windowEnd time.Time
	for worker := 0; worker < 2; worker++ {
		wg.Add(1)
		// Shutdown: stop ends the loop between bounded operations; cancellation
		// and join run before the fixture drops its schema on any test failure.
		go func() {
			defer wg.Done()
			conn, err := pgx.ConnectConfig(workerCtx, pool.Config().ConnConfig.Copy())
			if err != nil {
				workerErrors <- err
				return
			}
			defer func() {
				cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				_ = conn.Close(cleanup)
			}()
			ready <- struct{}{}
			select {
			case <-startWriters:
			case <-workerCtx.Done():
				return
			}
			var previous int64
			for {
				select {
				case <-stop:
					return
				case <-workerCtx.Done():
					return
				default:
				}
				started := time.Now()
				if fixed && !started.Before(windowEnd) {
					return
				}
				id := nextID.Add(1)
				queryCtx, done := context.WithTimeout(workerCtx, 5*time.Second)
				_, err := conn.Exec(queryCtx, `WITH inserted AS (
					INSERT INTO kv_events(revision,event_id,key,value) VALUES($1,$1,$2,$3) RETURNING key,event_id
				) INSERT INTO kv_latest SELECT key,event_id,0 FROM inserted
				ON CONFLICT(key) DO UPDATE SET prev_event_id=kv_latest.event_id,event_id=EXCLUDED.event_id`, id, []byte(fmt.Sprintf("foreground%d", worker)), make([]byte, 2048))
				done()
				if err != nil {
					// An error near commit is ambiguous: invalidate this trial rather
					// than silently assume rollback or report successful throughput.
					workerErrors <- err
					return
				}
				samples[worker] = append(samples[worker], orphanWriteSample{started, time.Now(), id, previous})
				previous = id
				select {
				case <-stop:
					return
				case <-workerCtx.Done():
					return
				case <-time.After(2 * time.Millisecond):
				}
			}
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ready:
		case err := <-workerErrors:
			t.Fatal(err)
		case <-parent.Done():
			t.Fatal(parent.Err())
		}
	}
	stats := func() string {
		var raw string
		err := pool.QueryRow(parent, `SELECT json_build_object('time',clock_timestamp(),
			'database',(SELECT row_to_json(d) FROM pg_stat_database d WHERE datname=current_database()),
			'wal',(SELECT row_to_json(w) FROM pg_stat_wal w))::text`).Scan(&raw)
		require.NoError(t, err)
		return raw
	}
	t.Logf("before=%s", stats())
	production := buildOrphanSweepQuery(productionCompactionTables)
	wrapper := &orphanQueryPool{Pool: pool, expected: production, replacement: legacyOrphanQuery(productionCompactionTables)}
	if candidate {
		wrapper.replacement = candidateOrphanQuery(productionCompactionTables)
	}
	store := &Store{compactionWorkMem: "256MB", compactionLockTimeout: 5 * time.Second, compactionStatementTimeout: 10 * time.Second}
	windowStart = time.Now()
	windowEnd = windowStart.Add(12 * time.Second)
	close(startWriters) // Publishes the common immutable window bounds to workers.
	if fixed {
		select {
		case <-time.After(time.Until(windowStart.Add(2 * time.Second))):
		case <-parent.Done():
			t.Fatal(parent.Err())
		}
	}
	start := time.Now()
	for page := 1; page <= 11; page++ {
		pageStart := time.Now()
		require.NoError(t, store.sweepOrphanEventRows(parent, wrapper, productionCompactionTables, 100001, 10000))
		t.Logf("page=%d elapsed_ms=%.3f cursor=%d deleted_total=%d", page, float64(time.Since(pageStart).Microseconds())/1000, store.orphanSweepEventID, store.compactionDeletedTotal)
		if page <= 10 {
			require.Equal(t, int64(page*10000), store.orphanSweepEventID)
		}
	}
	end := time.Now()
	if fixed && end.Before(windowEnd) {
		select {
		case <-time.After(time.Until(windowEnd)):
		case <-parent.Done():
			t.Fatal(parent.Err())
		}
	}
	stopOnce.Do(func() { close(stop) })
	wg.Wait() // Normal finish allows the final bounded write to finish, avoiding commit ambiguity.
	close(workerErrors)
	for err := range workerErrors {
		require.NoError(t, err)
	}
	require.Equal(t, 11, wrapper.calls)
	require.Zero(t, store.orphanSweepBoundary)
	require.Zero(t, store.orphanSweepRevision)
	require.Zero(t, store.orphanSweepEventID)
	require.Equal(t, int64(1000*percent), store.compactionDeletedTotal)
	var wrong int64
	require.NoError(t, pool.QueryRow(parent, `SELECT count(*) FROM generate_series(1,100000) i
		WHERE EXISTS(SELECT 1 FROM kv_events WHERE event_id=i) <> (i%100 >= $1)`, percent).Scan(&wrong))
	require.Zero(t, wrong, "exact old survivors must match independent eligibility")
	for worker, writes := range samples {
		require.NotEmpty(t, writes)
		var within []float64
		for _, write := range writes {
			if !write.start.Before(start) && !write.end.After(end) {
				within = append(within, float64(write.end.Sub(write.start).Microseconds())/1000)
			}
		}
		require.NotEmpty(t, within, "each writer must commit inside the sweep window")
		sort.Float64s(within)
		var count, current, previous int64
		key := []byte(fmt.Sprintf("foreground%d", worker))
		require.NoError(t, pool.QueryRow(parent, "SELECT count(*) FROM kv_events WHERE key=$1", key).Scan(&count))
		require.Equal(t, int64(len(writes)), count, "no committed foreground history may be swept")
		require.NoError(t, pool.QueryRow(parent, "SELECT event_id,prev_event_id FROM kv_latest WHERE key=$1", key).Scan(&current, &previous))
		require.Equal(t, writes[len(writes)-1].id, current)
		require.Equal(t, writes[len(writes)-1].prev, previous)
		t.Logf("writer=%d overlap_commits=%d ops_s=%.2f p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f max_ms=%.3f", worker, len(within), float64(len(within))/end.Sub(start).Seconds(), within[len(within)/2], within[(len(within)-1)*95/100], within[(len(within)-1)*99/100], within[len(within)-1])
	}
	if fixed {
		all := append(append([]orphanWriteSample(nil), samples[0]...), samples[1]...)
		for worker, writes := range [][]orphanWriteSample{samples[0], samples[1], all} {
			for _, phase := range []string{"full", "warm", "active", "post"} {
				var durations []float64
				for _, write := range writes {
					if write.start.Before(windowStart) || !write.start.Before(windowEnd) {
						continue
					}
					if phase == "warm" && !write.start.Before(start) || phase == "active" && (write.start.Before(start) || !write.start.Before(end)) || phase == "post" && write.start.Before(end) {
						continue
					}
					durations = append(durations, float64(write.end.Sub(write.start).Microseconds())/1000)
				}
				if len(durations) == 0 {
					t.Logf("cohort worker=%d phase=%s n=0 tails=unavailable", worker, phase)
					continue
				}
				sort.Float64s(durations)
				t.Logf("cohort worker=%d phase=%s n=%d ops_per_12s=%.3f p95_ms=%.3f p99_ms=%.3f max_ms=%.3f sparse=%t", worker, phase, len(durations), float64(len(durations))/12, durations[(len(durations)-1)*95/100], durations[(len(durations)-1)*99/100], durations[len(durations)-1], len(durations) < 100)
			}
		}
		t.Logf("sweep_beyond_window=%t", end.After(windowEnd))
	}
	t.Logf("sweep_total_ms=%.3f after=%s", float64(end.Sub(start).Microseconds())/1000, stats())
}
