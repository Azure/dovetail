// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// These tests never initialize a Backend schema or use an implicit database URL.
// Supply an isolated PostgreSQL database via DOVETAIL_TEST_DSN; -short skips all SQL.
func newRangeTimeoutIntegrationBackend(t *testing.T, adminTimeout string) (*Backend, *pgx.Conn) {
	t.Helper()
	return newRangeTimeoutIntegrationBackendWith(t, adminTimeout, nil)
}

// newRangeTimeoutIntegrationBackendWith lets configure adjust the read pool's
// configuration before the pool is created.
func newRangeTimeoutIntegrationBackendWith(t *testing.T, adminTimeout string, configure func(*pgxpool.Config)) (*Backend, *pgx.Conn) {
	t.Helper()
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_TEST_DSN to an isolated PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.MaxConns = 1
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.MaxConnLifetime = time.Hour
	cfg.MaxConnIdleTime = time.Hour
	cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = adminTimeout
	cfg.ConnConfig.RuntimeParams["application_name"] = "range-timeout-" + rand.Text()
	observerConfig := cfg.ConnConfig.Copy()
	if configure != nil {
		configure(cfg)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, pool.Ping(ctx))

	observerConfig.RuntimeParams["statement_timeout"] = "5s"
	observerConfig.RuntimeParams["application_name"] += "-observer"
	observer, err := pgx.ConnectConfig(ctx, observerConfig)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		assert.NoError(t, observer.Close(ctx))
	})
	return &Backend{ctx: context.Background(), readPool: pool, rangeStatementTimeouts: true}, observer
}

// MaxConns=1 makes a leaked checkout observable. Checking the PID also proves
// SET LOCAL was reset on the same physical connection, not on a replacement.
func requireRangePoolRecovered(t *testing.T, b *Backend, pid uint32, timeout int64) {
	t.Helper()
	if pid == 0 {
		// pgxpool destroys a discarded connection asynchronously; it counts
		// as acquired until the destructor finishes.
		assert.Eventually(t, func() bool { return b.readPool.Stat().AcquiredConns() == 0 }, 5*time.Second, 5*time.Millisecond)
	} else {
		assert.Zero(t, b.readPool.Stat().AcquiredConns())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := b.readPool.Acquire(ctx)
	require.NoError(t, err, "Range must release the sole pool connection")
	defer conn.Release()
	if pid != 0 {
		assert.Equal(t, pid, conn.Conn().PgConn().PID(), "expected physical connection reuse")
	}
	assert.Equal(t, byte('I'), conn.Conn().PgConn().TxStatus(), "connection must not remain in a transaction")
	var got int64
	require.NoError(t, conn.QueryRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&got))
	assert.Equal(t, timeout, got, "Range must not leak its transaction-local timeout")
	var jitReset bool
	var readOnly string
	require.NoError(t, conn.QueryRow(ctx, `SELECT current_setting('jit') = reset_val,
		current_setting('transaction_read_only') FROM pg_settings WHERE name = 'jit'`).Scan(&jitReset, &readOnly))
	assert.True(t, jitReset, "Range must not leak its transaction-local jit setting")
	assert.Equal(t, "off", readOnly, "Range must not leak its read-only transaction")
	var one int
	require.NoError(t, conn.QueryRow(ctx, "SELECT 1").Scan(&one))
	assert.Equal(t, 1, one)
}

func TestRangeTimeoutIntegrationStatementTimeout(t *testing.T) {
	t.Parallel()
	for _, queryRow := range []bool{false, true} {
		t.Run(fmt.Sprintf("QueryRow=%t", queryRow), func(t *testing.T) {
			t.Parallel()
			b, _ := newRangeTimeoutIntegrationBackend(t, "200ms")
			ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 30*time.Second)
			defer cancel()
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			var err error
			if queryRow {
				var value any
				err = b.queryRangeRow(ctx, "SELECT pg_sleep(10)").Scan(&value)
			} else {
				var rows pgx.Rows
				rows, err = b.queryRange(ctx, "SELECT pg_sleep(10)")
				if err == nil {
					defer rows.Close()
					for rows.Next() {
					}
					err = rows.Err()
				}
			}
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr, "must be PostgreSQL timeout, not a client deadline")
			assert.Equal(t, "57014", pgErr.Code)
			assert.Equal(t, "canceling statement due to statement timeout", pgErr.Message)
			require.NoError(t, ctx.Err(), "stricter administrative timeout must win")
			requireRangePoolRecovered(t, b, pid, 200)
		})
	}
}

func TestRangeTimeoutIntegrationCleanup(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		run  func(*testing.T, *Backend, context.Context)
	}{
		{name: "Query EOF", run: func(t *testing.T, b *Backend, ctx context.Context) {
			rows, err := b.queryRange(ctx, "SELECT generate_series(1, 3), setting::bigint FROM pg_settings WHERE name = 'statement_timeout'")
			require.NoError(t, err)
			defer rows.Close()
			var values []int
			for rows.Next() {
				var value int
				var timeout int64
				require.NoError(t, rows.Scan(&value, &timeout))
				assert.Positive(t, timeout, "serving Query must have a deadline-derived timeout")
				assert.LessOrEqual(t, timeout, int64(15000))
				values = append(values, value)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, []int{1, 2, 3}, values)
			assert.Zero(t, b.readPool.Stat().AcquiredConns(), "EOF must release before deferred Close")
		}},
		{name: "Query early Close", run: func(t *testing.T, b *Backend, ctx context.Context) {
			rows, err := b.queryRange(ctx, "SELECT generate_series(1, 3)")
			require.NoError(t, err)
			defer rows.Close()
			require.True(t, rows.Next())
			rows.Close()
			rows.Close()
			assert.False(t, rows.Next())
		}},
		{name: "Query scan error", run: func(t *testing.T, b *Backend, ctx context.Context) {
			rows, err := b.queryRange(ctx, "SELECT 'not-an-integer'::text")
			require.NoError(t, err)
			defer rows.Close()
			require.True(t, rows.Next())
			var value int
			require.Error(t, rows.Scan(&value))
			require.Error(t, rows.Err())
			assert.False(t, rows.Next())
			assert.Zero(t, b.readPool.Stat().AcquiredConns(), "Scan error must release before deferred Close")
		}},
		{name: "Query SQL error", run: func(t *testing.T, b *Backend, ctx context.Context) {
			rows, err := b.queryRange(ctx, "SELECT 1 / 0")
			if err == nil {
				defer rows.Close()
				for rows.Next() {
				}
				err = rows.Err()
			}
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			assert.Equal(t, "22012", pgErr.Code)
			assert.Zero(t, b.readPool.Stat().AcquiredConns(), "SQL error must release before deferred Close")
		}},
		{name: "QueryRow success", run: func(t *testing.T, b *Backend, ctx context.Context) {
			var timeout int64
			require.NoError(t, b.queryRangeRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&timeout))
			assert.Positive(t, timeout, "serving QueryRow must have a deadline-derived timeout")
			assert.LessOrEqual(t, timeout, int64(15000))
		}},
		{name: "QueryRow no rows", run: func(t *testing.T, b *Backend, ctx context.Context) {
			var value int
			require.ErrorIs(t, b.queryRangeRow(ctx, "SELECT 1 WHERE false").Scan(&value), pgx.ErrNoRows)
		}},
		{name: "QueryRow scan error", run: func(t *testing.T, b *Backend, ctx context.Context) {
			var value int
			require.Error(t, b.queryRangeRow(ctx, "SELECT 'not-an-integer'::text").Scan(&value))
		}},
		{name: "QueryRow SQL error", run: func(t *testing.T, b *Backend, ctx context.Context) {
			var value int
			var pgErr *pgconn.PgError
			require.ErrorAs(t, b.queryRangeRow(ctx, "SELECT 1 / 0").Scan(&value), &pgErr)
			assert.Equal(t, "22012", pgErr.Code)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, _ := newRangeTimeoutIntegrationBackend(t, "0")
			ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 15*time.Second)
			defer cancel()
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			tt.run(t, b, ctx)
			if tt.name == "Query early Close" {
				// Closing unread rows cancels their context and may discard the socket.
				pid = 0
			}
			requireRangePoolRecovered(t, b, pid, 0)
		})
	}
}

func TestRangeTimeoutIntegrationCancellation(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"Query", "QueryRow", "Snapshot"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			b, observer := newRangeTimeoutIntegrationBackend(t, "0")
			ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 30*time.Second)
			defer cancel()
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			result := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			// Cancellation (including test failure) stops SQL; join before closing the pool.
			t.Cleanup(func() { cancel(); wg.Wait() })
			go func() {
				defer wg.Done()
				var value any
				switch method {
				case "QueryRow":
					result <- b.queryRangeRow(ctx, "SELECT pg_sleep(60) /* range_cancel_probe */").Scan(&value)
				case "Snapshot":
					snapshot, err := b.GetSnapshot(ctx)
					if err != nil {
						result <- err
						return
					}
					err = snapshot.(*Snapshot).tx.QueryRow(ctx, "SELECT pg_sleep(60) /* range_cancel_probe */").Scan(&value)
					_ = snapshot.Close()
					result <- err
				default:
					rows, err := b.queryRange(ctx, "SELECT pg_sleep(60) /* range_cancel_probe */")
					if err == nil {
						for rows.Next() {
						}
						err = rows.Err()
						rows.Close()
					}
					result <- err
				}
			}()

			// Observe the serving SQL from a different physical connection, not just
			// client completion or pool counters. The observer never shares ctx.
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				observeCtx, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				var sleeping bool
				err := observer.QueryRow(observeCtx, `SELECT EXISTS (
					SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active'
					AND wait_event = 'PgSleep' AND query LIKE '%range_cancel_probe%'
				)`, pid).Scan(&sleeping)
				assert.NoError(c, err)
				assert.True(c, sleeping, "must cancel after PostgreSQL starts serving SQL")
			}, 5*time.Second, 20*time.Millisecond)
			cancel()
			select {
			case err := <-result:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("Range SQL did not return after cancellation")
			}
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				observeCtx, stop := context.WithTimeout(context.Background(), time.Second)
				defer stop()
				var stopped bool
				err := observer.QueryRow(observeCtx, `SELECT NOT EXISTS (
					SELECT 1 FROM pg_stat_activity WHERE pid = $1
					AND (state IS DISTINCT FROM 'idle' OR xact_start IS NOT NULL)
				)`, pid).Scan(&stopped)
				assert.NoError(c, err)
				assert.True(c, stopped, "backend SQL/transaction must terminate, not just the client call")
			}, 5*time.Second, 20*time.Millisecond)
			// pgx may discard the canceled connection; a replacement must be usable.
			requireRangePoolRecovered(t, b, 0, 0)
		})
	}
}

func TestRangeTimeoutIntegrationHistoricalSnapshot(t *testing.T) {
	t.Parallel()
	for _, admin := range []string{"0", "60s"} {
		t.Run("admin="+admin, func(t *testing.T) {
			t.Parallel()
			b, writer := newRangeTimeoutIntegrationBackend(t, admin)
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			schema := pgx.Identifier{"range_timeout_" + rand.Text()}.Sanitize()
			_, err := writer.Exec(ctx, "CREATE SCHEMA "+schema)
			require.NoError(t, err)
			t.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				// Drop only this test's table and schema, never cascade into other objects.
				_, err := writer.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+schema+".kv_events")
				assert.NoError(t, err)
				_, err = writer.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+schema+".kv_latest")
				assert.NoError(t, err)
				_, err = writer.Exec(cleanupCtx, "DROP SCHEMA "+schema)
				assert.NoError(t, err)
			})
			_, err = writer.Exec(ctx, "CREATE TABLE "+schema+`.kv_events (
				event_id bigint PRIMARY KEY, revision bigint NOT NULL, key bytea NOT NULL,
				value bytea, event_type smallint NOT NULL DEFAULT 0,
				create_revision bigint NOT NULL DEFAULT 1, mod_revision bigint NOT NULL DEFAULT 1,
				version bigint NOT NULL DEFAULT 1, lease_id bigint, prev_event_id bigint
			)`)
			require.NoError(t, err)
			_, err = writer.Exec(ctx, "INSERT INTO "+schema+`.kv_events (event_id, revision, key, value) VALUES
				(1, 1, '/a', 'old-a'), (2, 2, '/b', 'b'), (3, 3, '/c', 'c'), (4, 4, '/a', 'new-a')`)
			require.NoError(t, err)
			// kv_latest holds each key's latest event, as the write path keeps it.
			_, err = writer.Exec(ctx, "CREATE TABLE "+schema+`.kv_latest (
				key bytea PRIMARY KEY, event_id bigint NOT NULL, revision bigint NOT NULL,
				event_type smallint NOT NULL DEFAULT 0
			)`)
			require.NoError(t, err)
			_, err = writer.Exec(ctx, "INSERT INTO "+schema+`.kv_latest (key, event_id, revision) VALUES
				('/a', 4, 4), ('/b', 2, 2), ('/c', 3, 3)`)
			require.NoError(t, err)
			_, err = b.readPool.Exec(ctx, "SET search_path = "+schema)
			require.NoError(t, err)
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))

			firstCtx, firstCancel := context.WithTimeout(backend.WithRangeRequest(ctx), 5*time.Second)
			defer firstCancel()
			snapshot, err := b.GetSnapshot(firstCtx)
			require.NoError(t, err)
			s := snapshot.(*Snapshot)
			t.Cleanup(func() { assert.NoError(t, s.Close()) })
			tx, ok := s.tx.(*rangeTimeoutTx)
			require.True(t, ok, "historical Range must wrap the existing RR transaction")
			opts := &backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), Limit: 1}
			entries, count, more, err := s.RangeAtRevisionWithOptions(firstCtx, 3, opts)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			assert.Equal(t, int64(1), entries[0].EventID)
			assert.Equal(t, int64(3), count)
			assert.True(t, more)
			var firstTimeout int64
			require.NoError(t, tx.Tx.QueryRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&firstTimeout))
			assert.Positive(t, firstTimeout)
			assert.LessOrEqual(t, firstTimeout, int64(5000))

			// A separately committed event at the requested revision must not change
			// the page/count/value view of this snapshot. A new snapshot sees it.
			_, err = writer.Exec(ctx, "WITH e AS (INSERT INTO "+schema+".kv_events (event_id, revision, key, value) VALUES (5, 3, '/d', 'd') RETURNING 1) "+
				"INSERT INTO "+schema+".kv_latest (key, event_id, revision) SELECT '/d', 5, 3 FROM e")
			require.NoError(t, err)
			for _, budget := range []time.Duration{30 * time.Second, 2 * time.Second} {
				requestCtx, stop := context.WithTimeout(backend.WithRangeRequest(ctx), budget)
				defer stop()
				before := time.Now()
				got, total, hasMore, err := s.RangeAtRevisionWithOptions(requestCtx, 3, opts)
				require.NoError(t, err)
				assert.Equal(t, entries, got)
				assert.Equal(t, count, total)
				assert.True(t, hasMore)
				var timeout int64
				var isolation, readOnly string
				require.NoError(t, tx.Tx.QueryRow(ctx, `SELECT setting::bigint,
					current_setting('transaction_isolation'), current_setting('transaction_read_only')
					FROM pg_settings WHERE name = 'statement_timeout'`).Scan(&timeout, &isolation, &readOnly))
				assert.Equal(t, "repeatable read", isolation)
				assert.Equal(t, "on", readOnly)
				assert.LessOrEqual(t, timeout, budget.Milliseconds())
				assert.GreaterOrEqual(t, timeout, (budget - time.Since(before)).Milliseconds())
				if budget == 30*time.Second {
					assert.Greater(t, timeout, firstTimeout, "must retain original admin ceiling, not the previous SET LOCAL")
				} else {
					assert.Less(t, timeout, firstTimeout, "must refresh shrinking statement budget")
				}
				event, err := s.GetEventAtRevision(requestCtx, []byte("/a"), 3)
				require.NoError(t, err)
				require.NotNil(t, event)
				assert.Equal(t, []byte("old-a"), event.Value)
			}
			require.NoError(t, s.Close())
			require.NoError(t, s.Close())
			adminMS := int64(0)
			if admin == "60s" {
				adminMS = 60000
			}
			requireRangePoolRecovered(t, b, pid, adminMS)
			fresh, err := b.GetSnapshot(backend.WithRangeRequest(ctx))
			require.NoError(t, err)
			defer fresh.Close()
			_, total, _, err := fresh.(*Snapshot).RangeAtRevisionWithOptions(backend.WithRangeRequest(ctx), 3, opts)
			require.NoError(t, err)
			assert.Equal(t, int64(4), total, "writer committed, but old RR snapshot did not see it")
		})
	}
}

func TestRangeTimeoutIntegrationSuccessfulLookaheadReuse(t *testing.T) {
	t.Parallel()
	t.Run("encoded page", func(t *testing.T) {
		t.Parallel()
		b, _ := newRangeTimeoutIntegrationBackend(t, "0")
		ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 15*time.Second)
		defer cancel()
		var pid uint32
		require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
		_, err := b.readPool.Exec(ctx, `
			CREATE TEMP TABLE kv_events (event_id BIGINT PRIMARY KEY, value BYTEA);
			CREATE TEMP TABLE kv_latest (
				key BYTEA PRIMARY KEY, event_id BIGINT, revision BIGINT,
				mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT,
				version BIGINT, event_type SMALLINT
			);
			INSERT INTO kv_events VALUES (1, 'a'), (2, 'b'), (3, 'c');
			INSERT INTO kv_latest VALUES
				('/a', 1, 1, 1, 1, 0, 1, 0),
				('/b', 2, 2, 2, 2, 0, 1, 0),
				('/c', 3, 3, 3, 3, 0, 1, 0)
		`)
		require.NoError(t, err)
		encoder := &collectingDirectRangeEncoder{}
		count, more, err := b.RangeLatestDirectEncoded(ctx, &backend.RangeQueryOptions{
			StartKey: []byte("/"), EndKey: []byte("0"), Limit: 1,
			SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
		}, 0, encoder)
		require.NoError(t, err)
		require.True(t, more)
		require.Equal(t, int64(3), count)
		require.Len(t, encoder.rows, 1)
		assert.Equal(t, []byte("/a"), encoder.rows[0].Key)
		assert.Equal(t, []byte("a"), encoder.rows[0].Value)
		requireRangePoolRecovered(t, b, pid, 0)
	})
	t.Run("delayed protocol completion", func(t *testing.T) {
		t.Parallel()
		b, observer := newRangeTimeoutIntegrationBackend(t, "0")
		ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 15*time.Second)
		defer cancel()
		var pid uint32
		require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
		// Large rows flush the protocol buffer before the final branch sleeps
		// without returning a row. This models a page plus lookahead whose
		// CommandComplete/ReadyForQuery have not arrived yet.
		rows, err := b.queryRange(ctx, `
			SELECT repeat('x', 32768) FROM generate_series(1, 2)
			UNION ALL
			SELECT '' WHERE pg_sleep(1)::text = 'never'
		`)
		require.NoError(t, err)
		defer rows.Close()
		require.True(t, rows.Next(), "page row")
		require.True(t, rows.Next(), "lookahead row")
		var sleeping bool
		require.NoError(t, observer.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE pid = $1
			AND state = 'active' AND wait_event = 'PgSleep'
		)`, pid).Scan(&sleeping))
		require.True(t, sleeping, "protocol completion must still be pending")
		// The successful encoded path must reach this real EOF, not Close
		// while the lookahead is current (which cancels the healthy socket).
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		rows.Close()
		require.NoError(t, ctx.Err())
		requireRangePoolRecovered(t, b, pid, 0)
	})
}

// The serving SQL is pipelined behind the statement that installs its timeout.
// The context reports a deadline but never cancels, so only PostgreSQL's own
// statement timeout can stop the sleep. With a 60s administrative timeout a
// timer may already be armed; PostgreSQL must re-arm it with the lower value.
func TestRangeTimeoutIntegrationPipelinedTimeout(t *testing.T) {
	t.Parallel()
	for _, admin := range []string{"0", "60s"} {
		for _, method := range []string{"Query", "QueryRow", "Snapshot"} {
			t.Run(fmt.Sprintf("admin=%s/%s", admin, method), func(t *testing.T) {
				t.Parallel()
				b, _ := newRangeTimeoutIntegrationBackend(t, admin)
				setup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				var pid uint32
				require.NoError(t, b.readPool.QueryRow(setup, "SELECT pg_backend_pid()").Scan(&pid))
				ctx := &rangeTestContext{Context: backend.WithRangeRequest(context.Background()), deadline: time.Now().Add(150 * time.Millisecond)}
				started := time.Now()
				var err error
				var value any
				switch method {
				case "QueryRow":
					err = b.queryRangeRow(ctx, "SELECT pg_sleep(5)").Scan(&value)
				case "Snapshot":
					// The snapshot deadline is checked at acquisition; serve later.
					ctx.deadline = time.Now().Add(time.Minute)
					snapshot, snapErr := b.GetSnapshot(ctx)
					require.NoError(t, snapErr)
					ctx.deadline = time.Now().Add(150 * time.Millisecond)
					err = snapshot.(*Snapshot).tx.QueryRow(ctx, "SELECT pg_sleep(5)").Scan(&value)
					require.NoError(t, snapshot.Close())
				default:
					var rows pgx.Rows
					rows, err = b.queryRange(ctx, "SELECT pg_sleep(5)")
					if err == nil {
						for rows.Next() {
						}
						err = rows.Err()
						rows.Close()
					}
				}
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				assert.Equal(t, "57014", pgErr.Code)
				assert.Equal(t, "canceling statement due to statement timeout", pgErr.Message)
				assert.Less(t, time.Since(started), 3*time.Second, "deadline-derived timeout must apply, not the sleep")
				requireRangePoolRecovered(t, b, pid, map[string]int64{"0": 0, "60s": 60000}[admin])
			})
		}
	}
}

// current_setting renders statement_timeout with the largest exact unit; each
// rendering must parse back to the administrative ceiling in milliseconds.
// A later statement in the same transaction must use that ceiling, not the
// transaction-local value installed for the previous statement.
func TestRangeTimeoutIntegrationAdministrativeUnits(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		admin string
		want  int64
	}{
		{"0", 0}, {"250ms", 250}, {"1500ms", 1500}, {"30s", 30000}, {"2min", 120000},
		{"1h", 3600000}, {"1d", 86400000}, {"2147483647ms", math.MaxInt32},
	} {
		t.Run(tt.admin, func(t *testing.T) {
			t.Parallel()
			b, _ := newRangeTimeoutIntegrationBackend(t, tt.admin)
			ctx := &rangeTestContext{Context: backend.WithRangeRequest(context.Background()), deadline: time.Now().Add(time.Minute)}
			snapshot, err := b.GetSnapshot(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, snapshot.Close()) }()
			tx := snapshot.(*Snapshot).tx.(*rangeTimeoutTx)
			var local string
			require.NoError(t, tx.QueryRow(ctx, "SELECT current_setting('statement_timeout')").Scan(&local))
			assert.Equal(t, tt.want, tx.adminTimeout)
			ctx.deadline = time.Now().Add(10 * time.Second)
			var got int64
			require.NoError(t, tx.QueryRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&got))
			want := int64(10000)
			if tt.want > 0 {
				want = min(want, tt.want)
			}
			assert.InDelta(t, want, got, 50)
			// Without a deadline the ceiling itself is restored, not the 10s above.
			noDeadline := backend.WithRangeRequest(context.Background())
			require.NoError(t, tx.QueryRow(noDeadline, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&got))
			assert.Equal(t, tt.want, got)
		})
	}
}

// Range statements run with JIT off for their transaction only.
func TestRangeTimeoutIntegrationDisablesJIT(t *testing.T) {
	t.Parallel()
	b, _ := newRangeTimeoutIntegrationBackend(t, "0")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var sessionJIT string
	require.NoError(t, b.readPool.QueryRow(ctx, "SELECT current_setting('jit')").Scan(&sessionJIT))
	var rangeJIT string
	require.NoError(t, b.queryRangeRow(backend.WithRangeRequest(ctx), "SELECT current_setting('jit')").Scan(&rangeJIT))
	assert.Equal(t, "off", rangeJIT)
	var after string
	require.NoError(t, b.readPool.QueryRow(ctx, "SELECT current_setting('jit')").Scan(&after))
	assert.Equal(t, sessionJIT, after, "the setting is transaction-local")
}

// rangeSQLTrace records every statement pgx sends, including batch members.
type rangeSQLTrace struct {
	mu  sync.Mutex
	sql []string
}

func (tr *rangeSQLTrace) record(sql string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.sql = append(tr.sql, sql)
}

func (tr *rangeSQLTrace) take() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	sql := tr.sql
	tr.sql = nil
	return sql
}

func (tr *rangeSQLTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	tr.record(data.SQL)
	return ctx
}
func (*rangeSQLTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (*rangeSQLTrace) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}
func (tr *rangeSQLTrace) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	tr.record(data.SQL)
}
func (*rangeSQLTrace) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// A direct Range statement is one batch on a connection outside any
// transaction: no BEGIN or ROLLBACK, yet the serving SQL still runs with the
// transaction-local timeout, jit = off and a read-only transaction, all of
// which are gone from the same connection afterwards.
func TestRangeStatementIntegrationSingleBatch(t *testing.T) {
	t.Parallel()
	const probe = `SELECT setting::bigint, current_setting('jit'), current_setting('transaction_read_only')
		FROM pg_settings WHERE name = 'statement_timeout'`
	for _, method := range []string{"Query", "QueryRow"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			trace := &rangeSQLTrace{}
			b, _ := newRangeTimeoutIntegrationBackendWith(t, "0", func(cfg *pgxpool.Config) {
				cfg.ConnConfig.Tracer = trace
			})
			ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 15*time.Second)
			defer cancel()
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			// Prepare the statements first so the traced call is the steady state.
			for range 2 {
				trace.take()
				var timeout int64
				var jit, readOnly string
				if method == "QueryRow" {
					require.NoError(t, b.queryRangeRow(ctx, probe).Scan(&timeout, &jit, &readOnly))
				} else {
					rows, err := b.queryRange(ctx, probe)
					require.NoError(t, err)
					require.True(t, rows.Next())
					require.NoError(t, rows.Scan(&timeout, &jit, &readOnly))
					require.False(t, rows.Next())
					require.NoError(t, rows.Err())
					rows.Close()
				}
				assert.Positive(t, timeout, "serving SQL must run under the deadline-derived timeout")
				assert.LessOrEqual(t, timeout, int64(15000))
				assert.Equal(t, "off", jit)
				assert.Equal(t, "on", readOnly)
			}
			assert.Equal(t, []string{rangeStatementSQL, probe}, trace.take(), "no BEGIN or ROLLBACK around the batch")
			requireRangePoolRecovered(t, b, pid, 0)
		})
	}
}

// The serving SQL runs in a read-only transaction, as it did under BEGIN READ ONLY.
func TestRangeStatementIntegrationReadOnly(t *testing.T) {
	t.Parallel()
	b, writer := newRangeTimeoutIntegrationBackend(t, "0")
	ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 15*time.Second)
	defer cancel()
	table := pgx.Identifier{"range_read_only_" + rand.Text()}.Sanitize()
	_, err := writer.Exec(ctx, "CREATE TABLE "+table+" (a int)")
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := writer.Exec(cleanupCtx, "DROP TABLE "+table)
		assert.NoError(t, err)
	})
	var pid uint32
	require.NoError(t, b.readPool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	var value int
	var pgErr *pgconn.PgError
	require.ErrorAs(t, b.queryRangeRow(ctx, "INSERT INTO "+table+" VALUES (1) RETURNING a").Scan(&value), &pgErr)
	assert.Equal(t, "25006", pgErr.Code, "read_only_sql_transaction")
	var count int
	require.NoError(t, writer.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count))
	assert.Zero(t, count)
	requireRangePoolRecovered(t, b, pid, 0)
}

// With a cancel-request context handler pgx keeps the socket when a context
// is cancelled: PostgreSQL cancels the statement, rolls back the implicit
// transaction at the batch's Sync, and the same connection goes back to the
// pool with its session settings. (The default handler closes the socket
// instead; TestRangeTimeoutIntegrationCancellation covers that.)
func TestRangeStatementIntegrationCancelKeepsCleanConnection(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"Query", "QueryRow"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			b, observer := newRangeTimeoutIntegrationBackendWith(t, "250s", func(cfg *pgxpool.Config) {
				cfg.ConnConfig.BuildContextWatcherHandler = func(pgConn *pgconn.PgConn) ctxwatch.Handler {
					return &pgconn.CancelRequestContextWatcherHandler{Conn: pgConn, DeadlineDelay: 10 * time.Second}
				}
			})
			setup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			var pid uint32
			require.NoError(t, b.readPool.QueryRow(setup, "SELECT pg_backend_pid()").Scan(&pid))
			ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), 30*time.Second)
			defer cancel()
			result := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			// Cancellation (including test failure) stops SQL; join before closing the pool.
			t.Cleanup(func() { cancel(); wg.Wait() })
			go func() {
				defer wg.Done()
				const sql = "SELECT pg_sleep(60) /* range_cancel_probe */"
				if method == "QueryRow" {
					var value any
					result <- b.queryRangeRow(ctx, sql).Scan(&value)
					return
				}
				rows, err := b.queryRange(ctx, sql)
				if err == nil {
					for rows.Next() {
					}
					err = rows.Err()
					rows.Close()
				}
				result <- err
			}()
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				var sleeping bool
				err := observer.QueryRow(setup, `SELECT EXISTS (
					SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active'
					AND wait_event = 'PgSleep' AND query LIKE '%range_cancel_probe%'
				)`, pid).Scan(&sleeping)
				assert.NoError(c, err)
				assert.True(c, sleeping)
			}, 5*time.Second, 20*time.Millisecond)
			cancel()
			select {
			case err := <-result:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("Range SQL did not return after cancellation")
			}
			requireRangePoolRecovered(t, b, pid, 250000)
		})
	}
}
