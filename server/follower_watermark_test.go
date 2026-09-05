package server

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend/postgres"
)

func followerWatermarkTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("requires an explicit private PostgreSQL database")
	}
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = os.Getenv("TEST_DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN or TEST_DATABASE_URL must name a private database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	admin, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	require.NoError(t, admin.Ping(ctx))
	schema := fmt.Sprintf("follower_watermark_%d", time.Now().UnixNano())
	identifier := pgx.Identifier{schema}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+identifier)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, err := admin.Exec(cleanupCtx, "DROP SCHEMA "+identifier+" CASCADE")
		assert.NoError(t, err)
	})
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, `
		CREATE TABLE kv_events (revision BIGINT NOT NULL);
		CREATE TABLE revision_watermark (
			id BOOLEAN PRIMARY KEY DEFAULT true,
			visible_revision BIGINT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		);
		INSERT INTO revision_watermark (visible_revision) VALUES (100);
		CREATE SEQUENCE revision_seq INCREMENT BY 100000 START WITH 100000;
	`)
	require.NoError(t, err)
	return pool
}

type followerWatermarkDBState struct {
	VisibleRevision int64
	UpdatedAt       time.Time
	LastValue       int64
	IsCalled        bool
}

func followerWatermarkState(t *testing.T, pool *pgxpool.Pool) followerWatermarkDBState {
	t.Helper()
	var state followerWatermarkDBState
	err := pool.QueryRow(context.Background(), `
		SELECT visible_revision, updated_at, last_value, is_called
		FROM revision_watermark CROSS JOIN revision_seq WHERE id = true
	`).Scan(&state.VisibleRevision, &state.UpdatedAt, &state.LastValue, &state.IsCalled)
	require.NoError(t, err)
	return state
}

func TestFollowerInitialize_PendingGap(t *testing.T) {
	pool := followerWatermarkTestPool(t)
	ctx := context.Background()
	pending, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer pending.Rollback(ctx)
	_, err = pending.Exec(ctx, `INSERT INTO kv_events (revision) VALUES (101)`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO kv_events (revision) VALUES (102)`)
	require.NoError(t, err)
	before := followerWatermarkState(t, pool)
	seq := NewRevisionSequencer(pool, "follower")
	require.NoError(t, seq.Initialize(ctx))
	assert.Equal(t, int64(100), seq.GetVisibleRevision())
	assert.Zero(t, seq.nextRevision.Load())
	assert.Zero(t, seq.upperBound.Load())
	assert.Equal(t, int64(100), seq.lastVisibleRevision)
	assert.False(t, seq.lastAdvanceTime.IsZero())
	assert.Equal(t, before, followerWatermarkState(t, pool))
}

func TestFollowerInitialize_DurableWatermark(t *testing.T) {
	tests := []struct {
		name    string
		durable int64
		max     int64
		want    int64
	}{
		{name: "below maximum", durable: 100, max: 102, want: 100},
		{name: "equal maximum", durable: 102, max: 102, want: 102},
		{name: "above maximum", durable: 110, max: 102, want: 110},
		{name: "empty zero", want: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool := followerWatermarkTestPool(t)
			ctx := context.Background()
			_, err := pool.Exec(ctx, `UPDATE revision_watermark SET visible_revision = $1`, test.durable)
			require.NoError(t, err)
			if test.max != 0 {
				_, err = pool.Exec(ctx, `INSERT INTO kv_events (revision) VALUES ($1)`, test.max)
				require.NoError(t, err)
			}
			before := followerWatermarkState(t, pool)
			seq := NewRevisionSequencer(pool, "follower")
			require.NoError(t, seq.Initialize(ctx))
			assert.Equal(t, test.want, seq.SafeRevision())
			assert.Equal(t, test.want, seq.lastVisibleRevision)
			assert.False(t, seq.lastAdvanceTime.IsZero())
			assert.Zero(t, seq.nextRevision.Load())
			assert.Zero(t, seq.upperBound.Load())
			assert.Equal(t, before, followerWatermarkState(t, pool))
		})
	}
}

func TestFollowerInitialize_Error(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "missing singleton", sql: `UPDATE revision_watermark SET id = false`},
		{name: "query error", sql: `DROP TABLE revision_watermark`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool := followerWatermarkTestPool(t)
			ctx := context.Background()
			_, err := pool.Exec(ctx, test.sql)
			require.NoError(t, err)
			seq := NewRevisionSequencer(pool, "follower")
			err = seq.Initialize(ctx)
			require.ErrorContains(t, err, "failed to query durable revision watermark")
			if test.name == "missing singleton" {
				assert.ErrorIs(t, err, pgx.ErrNoRows)
			} else {
				var pgErr *pgconn.PgError
				require.ErrorAs(t, err, &pgErr)
				assert.Equal(t, "42P01", pgErr.Code)
			}
			assert.Zero(t, seq.SafeRevision())
			assert.Zero(t, seq.nextRevision.Load())
			assert.Zero(t, seq.upperBound.Load())
			assert.Zero(t, seq.lastVisibleRevision)
			assert.True(t, seq.lastAdvanceTime.IsZero())
		})
	}
}

func TestWatermarkRevisionSyncer_Bootstrap(t *testing.T) {
	t.Parallel()
	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(100)
	store := &Store{revisionSequencer: seq}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		store.wg.Wait()
		assert.Empty(t, seq.subscribers)
	})
	store.startWatermarkRevisionSyncer(ctx)
	assert.Equal(t, int64(100), store.MaxCommittedRevision())
	seq.subscribersMu.RLock()
	assert.Len(t, seq.subscribers, 1)
	seq.subscribersMu.RUnlock()
}

func TestWatermarkRevisionSyncer_Wakeups(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		payload int64
		prior   int64
		want    int64
	}{
		{name: "coalesced advance", payload: 100, want: 200},
		{name: "payload is not authoritative", payload: 900, want: 200},
		{name: "diagnostic maximum never decreases", payload: 100, prior: 300, want: 300},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			seq := newTestRevisionSequencer()
			store := &Store{revisionSequencer: seq}
			store.SetMaxCommittedRevision(test.prior)
			ch := seq.Subscribe()
			seq.notifySubscribers(test.payload)
			seq.visibleRevision.Store(200)
			seq.notifySubscribers(200)
			require.Len(t, ch, 1)
			seq.Unsubscribe(ch)
			store.wg.Add(1)
			store.watermarkRevisionSyncer(context.Background(), ch)
			store.wg.Wait()
			assert.Equal(t, test.want, store.MaxCommittedRevision())
			assert.Equal(t, int64(200), store.SafeRevision())
			assert.Empty(t, seq.subscribers)
		})
	}
}

func followerWatermarkTestStore(t *testing.T) (*Store, *postgres.Backend) {
	t.Helper()
	pool := followerWatermarkTestPool(t)
	_, err := pool.Exec(context.Background(), `DROP TABLE kv_events, revision_watermark; DROP SEQUENCE revision_seq`)
	require.NoError(t, err)
	dsn, err := url.Parse(pool.Config().ConnConfig.ConnString())
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, dsn.Scheme)
	query := dsn.Query()
	query.Set("search_path", pool.Config().ConnConfig.RuntimeParams["search_path"])
	dsn.RawQuery = query.Encode()
	be, err := postgres.NewBackend(dsn.String(), postgres.PoolConfig{WriteMaxConns: 4, ReadMaxConns: 4})
	require.NoError(t, err)
	store := NewStore(be).(*Store)
	t.Cleanup(func() {
		store.closed.Store(true)
		if store.canonicalPrefixShadow != nil {
			store.canonicalPrefixShadow.Stop()
		}
		if store.cancelFn != nil {
			store.cancelFn()
		}
		if store.revisionSequencer != nil && store.revisionSequencer.cancelFn != nil {
			assert.NoError(t, store.revisionSequencer.Stop())
		}
		store.wg.Wait()
		assert.NoError(t, store.watchRegistry.Stop())
		assert.NoError(t, store.sequenceManager.Close())
		assert.NoError(t, be.Close())
	})
	return store, be
}

func TestFollowerStoreOpen_NilElectionAllocates(t *testing.T) {
	store, _ := followerWatermarkTestStore(t)
	require.NoError(t, store.Open(context.Background()))
	require.NotNil(t, store.GetRevisionClient())
	assert.True(t, store.revisionSequencer.IsLeader())
	assert.Positive(t, store.revisionSequencer.upperBound.Load())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start, end, err := store.GetRevisionClient().AllocateRevisions(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, int64(2), start)
	assert.Equal(t, start, end)
	store.revisionSequencer.MarkComplete(end)
}

func TestFollowerStoreOpen_InitializationFailure(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "durable read", sql: `DELETE FROM revision_watermark`, want: "failed to initialize revision sequencer"},
		{name: "allocation activation", sql: `DROP SEQUENCE revision_seq`, want: "failed to reinitialize revision sequencer"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, be := followerWatermarkTestStore(t)
			store.canonicalPrefixShadowEnabled = true
			_, err := be.GetPool().Exec(context.Background(), test.sql)
			require.NoError(t, err)
			err = store.Open(context.Background())
			require.ErrorContains(t, err, test.want)
			require.NotNil(t, store.revisionSequencer)
			assert.Nil(t, store.revisionSequencer.ctx)
			assert.Nil(t, store.revisionSequencer.cancelFn)
			assert.Nil(t, store.revisionSequencer.leaderCancel)
			assert.False(t, store.revisionSequencer.IsLeader())
			assert.Nil(t, store.GetRevisionClient())
			assert.Nil(t, store.canonicalPrefixShadow)
			assert.Nil(t, store.compactionCancel)
			assert.Empty(t, store.revisionSequencer.subscribers)
			store.wg.Wait()
		})
	}
}

func TestFollowerStoreOpen_Bootstrap(t *testing.T) {
	tests := []struct {
		name  string
		prior int64
		want  int64
	}{
		{name: "seed before return", want: 100},
		{name: "preserve diagnostic maximum", prior: 150, want: 150},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, be := followerWatermarkTestStore(t)
			store.SetMaxCommittedRevision(test.prior)
			store.SetLeaderElection(&LeaderElection{})
			_, err := be.GetPool().Exec(context.Background(), `UPDATE revision_watermark SET visible_revision = 100`)
			require.NoError(t, err)
			before := followerWatermarkState(t, be.GetPool())
			require.NoError(t, store.Open(context.Background()))
			assert.Equal(t, test.want, store.MaxCommittedRevision())
			assert.Equal(t, int64(100), store.SafeRevision())
			assert.Zero(t, store.revisionSequencer.nextRevision.Load())
			assert.Zero(t, store.revisionSequencer.upperBound.Load())
			assert.False(t, store.revisionSequencer.IsLeader())
			assert.Equal(t, before, followerWatermarkState(t, be.GetPool()))
		})
	}
}
