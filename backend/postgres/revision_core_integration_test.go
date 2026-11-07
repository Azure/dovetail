// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func newRevisionCoreFixture(t *testing.T) (*Backend, *RevisionCoordinator, *pgxpool.Pool, string) {
	t.Helper()
	b, c, pool, prefix := newRevisionCoreUninitialized(t)
	ctx := coreTestContext(t)
	_, err := c.BootstrapRevisionFencing(ctx, false)
	require.ErrorIs(t, err, backend.ErrRevisionOfflineRequired)
	state, err := c.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, b.RefreshRevisionFencingConnections(true))
	require.True(t, state.Active)
	require.False(t, state.Open)
	return b, c, pool, prefix
}

func newRevisionCoreUninitialized(t *testing.T) (*Backend, *RevisionCoordinator, *pgxpool.Pool, string) {
	t.Helper()
	b, pool, prefix := NewRevisionFencingTestBackend(t)
	ctx := coreTestContext(t)
	_, err := pool.Exec(ctx, `CREATE TABLE cluster_leader (id BOOLEAN PRIMARY KEY CHECK(id),instance_id TEXT NOT NULL,grpc_address TEXT NOT NULL,acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now());
		CREATE TABLE kv_compaction (id INTEGER PRIMARY KEY CHECK(id=1),compacted_revision BIGINT NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
		INSERT INTO kv_compaction VALUES(1,0,now());
		CREATE TABLE kv_leases (lease_id BIGINT PRIMARY KEY,ttl_seconds INTEGER NOT NULL,expires_at TIMESTAMPTZ NOT NULL);
		CREATE TABLE kv_key_leases (lease_id BIGINT NOT NULL,key BYTEA NOT NULL,PRIMARY KEY(lease_id,key));
		CREATE TABLE kv_watch_index (
			id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL, revision BIGINT NOT NULL, sequence BIGINT NOT NULL,
			event_key BYTEA NOT NULL, event_type SMALLINT NOT NULL, event_value BYTEA,
			create_revision BIGINT NOT NULL, mod_revision BIGINT NOT NULL, version BIGINT NOT NULL,
			lease_id BIGINT, event_id BIGINT NOT NULL, prev_event_id BIGINT);`)
	require.NoError(t, err)
	config := pool.Config().Copy()
	config.MaxConns = 2
	control, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { closeRevisionTestPool(t, control) })
	c, err := NewRevisionCoordinator(ctx, control, coreTestLimits())
	require.NoError(t, err)
	state, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.False(t, state.Active)
	return b, c, pool, prefix
}

func coreTestLimits() backend.RevisionExecutionLimits {
	return backend.RevisionExecutionLimits{MaxStatements: 100, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second}
}

func coreTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func coreTestCleanupTxn(t *testing.T, tx backend.Txn) {
	t.Helper()
	if tx != nil {
		t.Cleanup(func() {
			_ = tx.Rollback()
			if pipeline, ok := tx.(backend.PipelinedTxn); ok {
				pipeline.Release()
			}
		})
	}
}

func coreTestActivate(t *testing.T, c *RevisionCoordinator, owner string) (backend.RevisionClaim, backend.RevisionReservation) {
	t.Helper()
	ctx := coreTestContext(t)
	claim, err := c.ClaimRevisionLeadership(ctx, owner, "address", time.Minute)
	require.NoError(t, err)
	r, err := c.ActivateRevisionEpoch(ctx, claim, 100)
	require.NoError(t, err)
	require.NoError(t, c.PublishReady(ctx, claim, r.Token))
	return claim, r
}

func TestRevisionCoreTakeover(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		for _, track := range []bool{false, true} {
			t.Run(fmt.Sprintf("pipeline=%t/track=%t", pipeline, track), func(t *testing.T) {
				b, c, pool, prefix := newRevisionCoreFixture(t)
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				claimA, a := coreTestActivate(t, c, "A")
				begin := func(token backend.RevisionToken) (backend.Txn, error) {
					var tx backend.Txn
					var err error
					if pipeline {
						tx, err = b.BeginPipelinedFenced(ctx, token, coreTestLimits())
					} else {
						tx, err = b.BeginFenced(ctx, token, coreTestLimits())
					}
					coreTestCleanupTxn(t, tx)
					return tx, err
				}
				tx, err := b.Begin(ctx)
				coreTestCleanupTxn(t, tx)
				require.ErrorIs(t, err, backend.ErrRevisionFencingRequired)
				tx, err = b.BeginPipelined(ctx)
				coreTestCleanupTxn(t, tx)
				require.ErrorIs(t, err, backend.ErrRevisionFencingRequired)
				tx, err = b.BeginLease(ctx)
				coreTestCleanupTxn(t, tx)
				require.ErrorIs(t, err, backend.ErrRevisionFencingRequired)
				old, err := begin(a.Token)
				require.NoError(t, err)
				defer old.Rollback()
				queued, err := begin(a.Token)
				require.NoError(t, err)
				defer queued.Rollback()
				// Direct mutation takes the production guard, without committing.
				require.NoError(t, old.GrantLease(ctx, 11, 30))
				// Expiration is simulated only in this UUID-owned fixture.
				_, err = pool.Exec(ctx, `UPDATE cluster_leader SET heartbeat_at=now()-interval '1 hour' WHERE id`)
				require.NoError(t, err)
				claimB, err := c.ClaimRevisionLeadership(ctx, "B", "address", time.Second)
				require.NoError(t, err)
				require.NoError(t, c.CloseRevisionAdmission(ctx, claimB))
				_, err = begin(a.Token)
				require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
				require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, claimA), backend.ErrRevisionClaimLost)
				require.ErrorIs(t, c.ReleaseRevisionLeadership(ctx, claimA), backend.ErrRevisionClaimLost)
				require.ErrorIs(t, c.PublishReady(ctx, claimA, a.Token), backend.ErrRevisionClaimLost)
				// Activation must block at the real epoch UPDATE while old owns it.
				waitCtx, waitCancel := context.WithTimeout(ctx, 100*time.Millisecond)
				_, err = c.ActivateRevisionEpoch(waitCtx, claimB, 100)
				waitCancel()
				require.Error(t, err)
				req := &backend.CommitBatchRequest{RevisionToken: a.Token, TrackLiveTransitions: track, Events: []backend.EventWrite{{Key: []byte(prefix + "K"), Value: []byte("old"), Revision: a.Start, ModRevision: a.Start, CreateRevision: a.Start, Version: 1}}}
				_, err = old.CommitBatch(ctx, req)
				require.NoError(t, err)
				require.Equal(t, backend.RevisionOutcomeCommitted, old.(backend.RevisionOutcomeTxn).TransactionOutcome())
				next, err := c.ActivateRevisionEpoch(ctx, claimB, 100)
				require.NoError(t, err)
				require.Equal(t, a.EndExclusive, next.Start)
				_, err = begin(next.Token)
				require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
				require.NoError(t, c.PublishReady(ctx, claimB, next.Token))
				_, err = queued.CommitBatch(ctx, req)
				require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
				require.Equal(t, backend.RevisionOutcomeAborted, queued.(backend.RevisionOutcomeTxn).TransactionOutcome())
				require.ErrorIs(t, c.PublishRevisionWatermark(ctx, a.Token, a.Start), backend.ErrRevisionAdmissionClosed)
				fresh, err := begin(next.Token)
				require.NoError(t, err)
				defer fresh.Rollback()
				req.RevisionToken = next.Token
				req.Events[0].Revision = next.Start
				req.Events[0].ModRevision = next.Start
				req.Events[0].Value = []byte("new")
				_, err = fresh.CommitBatch(ctx, req)
				require.NoError(t, err)
				var revision int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT revision FROM kv_latest WHERE key=$1`, []byte(prefix+"K")).Scan(&revision))
				require.Equal(t, next.Start, revision)
				r, err := c.ReserveRevisions(ctx, next.Token, 5)
				require.NoError(t, err)
				require.Equal(t, next.EndExclusive, r.Start)
				r2, err := c.ReserveRevisions(ctx, next.Token, 5)
				require.NoError(t, err)
				require.Equal(t, r.EndExclusive, r2.Start)
				require.NoError(t, c.PublishRevisionWatermark(ctx, next.Token, next.Start))
			})
		}
	}
}

func TestRevisionCoreLeaseAndFailure(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "owner")
	ctx := coreTestContext(t)
	for _, mode := range []string{"normal", "pipeline", "lease"} {
		t.Run(mode, func(t *testing.T) {
			begin := func(l backend.RevisionExecutionLimits) (backend.Txn, error) {
				var tx backend.Txn
				var err error
				switch mode {
				case "pipeline":
					tx, err = b.BeginPipelinedFenced(ctx, r.Token, l)
				case "lease":
					tx, err = b.BeginLeaseFenced(ctx, r.Token, l)
				default:
					tx, err = b.BeginFenced(ctx, r.Token, l)
				}
				coreTestCleanupTxn(t, tx)
				return tx, err
			}
			tx, err := begin(coreTestLimits())
			require.NoError(t, err)
			require.NoError(t, tx.GrantLease(ctx, 22, 30))
			_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: backend.RevisionToken{Epoch: r.Token.Epoch + 1, Owner: r.Token.Owner}})
			require.ErrorIs(t, err, backend.ErrRevisionToken)
			require.Equal(t, backend.RevisionOutcomeAborted, tx.(backend.RevisionOutcomeTxn).TransactionOutcome())
			var count int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=22`).Scan(&count))
			require.Zero(t, count)
			limits := coreTestLimits()
			limits.MaxStatements = 10 // setup + guard + allocator read + grant; no room for COMMIT
			tx, err = begin(limits)
			require.NoError(t, err)
			require.ErrorIs(t, tx.GrantLease(ctx, 22, 30), backend.ErrRevisionLimit)
			require.ErrorIs(t, tx.Commit(ctx), backend.ErrRevisionLimit)
			require.Equal(t, backend.RevisionOutcomeAborted, tx.(backend.RevisionOutcomeTxn).TransactionOutcome())
			tx, err = begin(coreTestLimits())
			require.NoError(t, err)
			require.NoError(t, tx.GrantLease(ctx, 22, 30))
			renewed, err := tx.KeepaliveLeasesBatch(ctx, []int64{22})
			require.NoError(t, err)
			require.Equal(t, int32(30), renewed[22])
			_, err = tx.CommitBatch(ctx, nil)
			require.NoError(t, err)
			tx, err = begin(coreTestLimits())
			require.NoError(t, err)
			require.NoError(t, tx.DeleteLease(ctx, 22))
			require.NoError(t, tx.Commit(ctx))
		})
	}
}

func TestRevisionCoreSameOwnerRecovery(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	old, r := coreTestActivate(t, c, "incarnation")
	ctx := coreTestContext(t)
	claim, err := c.ClaimRevisionLeadership(ctx, "incarnation", "address", time.Minute)
	require.NoError(t, err)
	require.Greater(t, claim.ID, old.ID)
	require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, old), backend.ErrRevisionClaimLost)
	require.ErrorIs(t, c.CloseRevisionAdmission(ctx, old), backend.ErrRevisionClaimLost)
	require.ErrorIs(t, c.ReleaseRevisionLeadership(ctx, old), backend.ErrRevisionClaimLost)
	next, err := c.ActivateRevisionEpoch(ctx, claim, 10)
	require.NoError(t, err)
	require.Equal(t, r.EndExclusive, next.Start)
	require.Greater(t, next.Token.Epoch, r.Token.Epoch)
	require.NoError(t, c.PublishReady(ctx, claim, next.Token))
	_, err = c.ReserveRevisions(ctx, r.Token, 1)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	tx, err := b.BeginFenced(ctx, next.Token, coreTestLimits())
	coreTestCleanupTxn(t, tx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.PutEvent(ctx, r.Start, []byte("outside-term"), nil, 0, r.Start, r.Start, 1)
	require.ErrorIs(t, err, backend.ErrRevisionToken)
	require.ErrorIs(t, tx.Commit(ctx), backend.ErrRevisionToken)
}

func TestRevisionCoreSearchPath(t *testing.T) {
	_, c, pool, _ := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "owner")
	ctx := coreTestContext(t)
	neighbor := pgx.Identifier{uuid.NewString()}.Sanitize()
	_, err := pool.Exec(ctx, `CREATE SCHEMA `+neighbor)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := pool.Exec(cleanup, `DROP SCHEMA `+neighbor+` CASCADE`)
		require.NoError(t, err)
	})
	config := pool.Config().Copy()
	config.ConnConfig.RuntimeParams["search_path"] = neighbor + "," + pgx.Identifier{c.schema}.Sanitize()
	prefixed, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { closeRevisionTestPool(t, prefixed) })
	b := &Backend{pool: prefixed, leasePool: prefixed, ctx: ctx, acquireTimeout: 3 * time.Second}
	manager, err := NewRevisionCoordinator(ctx, prefixed, coreTestLimits())
	require.NoError(t, err)
	require.Equal(t, c.schema, manager.schema)
	state, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, r.Token, state.Token)
	check := func(t *testing.T, b *Backend, want error) {
		t.Helper()
		tx, err := b.Begin(ctx)
		coreTestCleanupTxn(t, tx)
		require.ErrorIs(t, err, want)
		tx, err = b.BeginPipelined(ctx)
		coreTestCleanupTxn(t, tx)
		require.ErrorIs(t, err, want)
		tx, err = b.BeginLease(ctx)
		coreTestCleanupTxn(t, tx)
		require.ErrorIs(t, err, want)
	}
	check(t, b, backend.ErrRevisionFencingRequired)
	for _, mode := range []string{"normal", "pipeline", "lease"} {
		var tx backend.Txn
		switch mode {
		case "normal":
			tx, err = b.BeginFenced(ctx, r.Token, coreTestLimits())
		case "pipeline":
			tx, err = b.BeginPipelinedFenced(ctx, r.Token, coreTestLimits())
		case "lease":
			tx, err = b.BeginLeaseFenced(ctx, r.Token, coreTestLimits())
		}
		coreTestCleanupTxn(t, tx)
		require.NoError(t, err)
		require.NoError(t, tx.GrantLease(ctx, 42, 30))
		require.NoError(t, tx.Rollback())
	}
	// Shadow each protected relation individually, including a fake epoch
	// table. A running process resolves the schema once fencing is active and
	// a layout change requires a restart, so each case starts a fresh backend
	// and coordinator, as a restarted process would.
	for _, relation := range []string{"kv_latest", "kv_leases", "kv_watch_index", "revision_epoch", "revision_watermark"} {
		t.Run(relation, func(t *testing.T) {
			_, err := pool.Exec(ctx, `CREATE TABLE `+neighbor+`.`+pgx.Identifier{relation}.Sanitize()+` (shadow INTEGER)`)
			require.NoError(t, err)
			defer func() {
				_, err := pool.Exec(ctx, `DROP TABLE `+neighbor+`.`+pgx.Identifier{relation}.Sanitize())
				require.NoError(t, err)
			}()
			fresh := &Backend{pool: prefixed, leasePool: prefixed, ctx: ctx, acquireTimeout: 3 * time.Second}
			check(t, fresh, backend.ErrSchemaIncomplete)
			tx, err := fresh.BeginFenced(ctx, r.Token, coreTestLimits())
			coreTestCleanupTxn(t, tx)
			require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
			require.Nil(t, tx)
			_, err = NewRevisionCoordinator(ctx, prefixed, coreTestLimits())
			require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
		})
	}
}

func TestRevisionCoreCorruptSingletons(t *testing.T) {
	for _, relation := range []string{"revision_epoch", "revision_admission", "revision_allocator", "revision_watermark", "cluster_leader", "allocator-owner"} {
		t.Run(relation, func(t *testing.T) {
			_, c, pool, _ := newRevisionCoreFixture(t)
			ctx := coreTestContext(t)
			claim, err := c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
			require.NoError(t, err)
			if relation == "allocator-owner" {
				_, err = pool.Exec(ctx, `UPDATE revision_allocator SET owner='wrong' WHERE epoch=0`)
			} else {
				_, err = pool.Exec(ctx, `DELETE FROM `+c.table(relation))
			}
			require.NoError(t, err)
			before := revisionCoreMetadata(t, ctx, pool, c)
			_, err = c.ActivateRevisionEpoch(ctx, claim, 10)
			require.Error(t, err)
			if relation != "cluster_leader" {
				require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
			}
			require.Equal(t, before, revisionCoreMetadata(t, ctx, pool, c), "failed activation must roll back every metadata change")
		})
	}
	t.Run("claim without admission", func(t *testing.T) {
		_, c, pool, _ := newRevisionCoreFixture(t)
		ctx := coreTestContext(t)
		_, err := pool.Exec(ctx, `DELETE FROM revision_admission`)
		require.NoError(t, err)
		before := revisionCoreMetadata(t, ctx, pool, c)
		_, err = c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
		require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
		require.Equal(t, before, revisionCoreMetadata(t, ctx, pool, c))
	})
}

// Snapshot every permanent row, including timestamps, to detect partial commits.
func revisionCoreMetadata(t *testing.T, ctx context.Context, pool *pgxpool.Pool, c *RevisionCoordinator) []string {
	t.Helper()
	var result []string
	for _, name := range []string{"revision_epoch", "revision_admission", "revision_allocator", "revision_watermark", "cluster_leader"} {
		var rows string
		require.NoError(t, pool.QueryRow(ctx, `SELECT COALESCE(json_agg(t ORDER BY row_to_json(t)::text)::text,'[]') FROM `+c.table(name)+` t`).Scan(&rows))
		result = append(result, rows)
	}
	return result
}

func TestRevisionCoreControlBudgets(t *testing.T) {
	for _, name := range []string{"bootstrap", "claim", "close", "activate", "ready", "heartbeat", "release", "reserve", "watermark"} {
		t.Run(name, func(t *testing.T) {
			ctx := coreTestContext(t)
			var c *RevisionCoordinator
			var b *Backend
			var pool *pgxpool.Pool
			var claim backend.RevisionClaim
			var r backend.RevisionReservation
			if name == "bootstrap" {
				b, c, pool, _ = newRevisionCoreUninitialized(t)
			} else {
				_, c, pool, _ = newRevisionCoreFixture(t)
				if name != "claim" {
					var err error
					claim, err = c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
					require.NoError(t, err)
					if name != "activate" {
						r, err = c.ActivateRevisionEpoch(ctx, claim, 100)
						require.NoError(t, err)
						if name != "ready" {
							require.NoError(t, c.PublishReady(ctx, claim, r.Token))
						}
					}
				}
			}
			counts := map[string]int{"bootstrap": 21, "claim": 10, "close": 10, "activate": 16, "ready": 10, "heartbeat": 9, "release": 10, "reserve": 11, "watermark": 9}
			invoke := func() error {
				switch name {
				case "bootstrap":
					_, err := c.BootstrapRevisionFencing(ctx, true)
					if err == nil {
						err = b.RefreshRevisionFencingConnections(true)
					}
					return err
				case "claim":
					_, err := c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
					return err
				case "close":
					return c.CloseRevisionAdmission(ctx, claim)
				case "activate":
					_, err := c.ActivateRevisionEpoch(ctx, claim, 100)
					return err
				case "ready":
					return c.PublishReady(ctx, claim, r.Token)
				case "heartbeat":
					return c.HeartbeatRevisionLeadership(ctx, claim)
				case "release":
					return c.ReleaseRevisionLeadership(ctx, claim)
				case "reserve":
					_, err := c.ReserveRevisions(ctx, r.Token, 10)
					return err
				default:
					return c.PublishRevisionWatermark(ctx, r.Token, r.Start)
				}
			}
			var before []string
			if name != "bootstrap" {
				before = revisionCoreMetadata(t, ctx, pool, c)
			}
			c.limits.MaxStatements = counts[name] - 1
			require.ErrorIs(t, invoke(), backend.ErrRevisionLimit)
			if name != "bootstrap" {
				require.Equal(t, before, revisionCoreMetadata(t, ctx, pool, c))
			} else {
				state, err := c.LoadRevisionState(ctx)
				require.NoError(t, err)
				require.False(t, state.Active)
			}
			c.limits.MaxStatements = counts[name]
			require.NoError(t, invoke(), "exact-fit operation")
		})
	}
}

// Publication takes no epoch guard; the revision_watermark row lock orders it
// against a token change, and the re-checked predicate rejects a superseded
// token.
func TestRevisionCorePublicationFencedByWatermarkRow(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("token change commits=%t", commit), func(t *testing.T) {
			_, c, pool, _ := newRevisionCoreFixture(t)
			_, a := coreTestActivate(t, c, "A")
			ctx := coreTestContext(t)
			var before int64
			require.NoError(t, pool.QueryRow(ctx, `SELECT visible_revision FROM revision_watermark WHERE id`).Scan(&before))
			change, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = change.Rollback(context.Background()) }()
			_, err = change.Exec(ctx, `UPDATE revision_watermark SET epoch=$1, owner='B' WHERE id`, a.Token.Epoch+1)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- c.PublishRevisionWatermark(ctx, a.Token, a.Start) }()
			select {
			case err := <-done:
				t.Fatalf("publication did not wait for the token change: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			if commit {
				require.NoError(t, change.Commit(ctx))
				require.ErrorIs(t, <-done, backend.ErrRevisionToken)
				var after int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT visible_revision FROM revision_watermark WHERE id`).Scan(&after))
				require.Equal(t, before, after, "a superseded token must not raise the watermark")
				return
			}
			require.NoError(t, change.Rollback(ctx))
			require.NoError(t, <-done)
			var after int64
			require.NoError(t, pool.QueryRow(ctx, `SELECT visible_revision FROM revision_watermark WHERE id`).Scan(&after))
			require.Equal(t, a.Start, after)
		})
	}
}

func TestRevisionCoreWriteBudgets(t *testing.T) {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "owner")
	ctx := coreTestContext(t)
	for _, mode := range []string{"normal", "pipeline", "lease"} {
		for _, operation := range []string{"batch", "tracked batch", "lease batch", "put", "put with lease", "delete", "delete with lease", "grant"} {
			t.Run(mode+"/"+operation, func(t *testing.T) {
				key := []byte(prefix + mode + "/" + operation)
				req := &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: key, Revision: r.Start, ModRevision: r.Start, CreateRevision: r.Start, Version: 1}}}
				statements := 1
				switch operation {
				case "batch":
					statements = 2
				case "tracked batch":
					statements = 2
					req.TrackLiveTransitions = true
				case "lease batch":
					req.Events = nil
					req.LeaseKeepalives = []int64{123}
				case "put", "delete":
					statements = 2
				case "put with lease", "delete with lease":
					statements = 3
				}
				for _, short := range []bool{true, false} {
					limits := coreTestLimits()
					limits.MaxStatements = 10 + statements
					if short {
						limits.MaxStatements--
					}
					var tx backend.Txn
					var err error
					switch mode {
					case "normal":
						tx, err = b.BeginFenced(ctx, r.Token, limits)
					case "pipeline":
						tx, err = b.BeginPipelinedFenced(ctx, r.Token, limits)
					case "lease":
						tx, err = b.BeginLeaseFenced(ctx, r.Token, limits)
					}
					coreTestCleanupTxn(t, tx)
					require.NoError(t, err)
					var gate *revisionTx
					if regular, ok := tx.(*Transaction); ok {
						gate = regular.fenced
					} else {
						gate = tx.(*fencedPipeline).fenced
					}
					lease := int64(0)
					if operation == "put with lease" || operation == "delete with lease" {
						lease = 123
					}
					switch operation {
					case "put", "put with lease":
						_, err = tx.PutEvent(ctx, r.Start, key, nil, lease, r.Start, r.Start, 1)
					case "delete", "delete with lease":
						_, err = tx.DeleteEvent(ctx, r.Start, key, r.Start, r.Start, 1, lease)
					case "grant":
						err = tx.GrantLease(ctx, 123, 30)
					default:
						_, err = tx.CommitBatch(ctx, req)
					}
					if short {
						require.ErrorIs(t, err, backend.ErrRevisionLimit)
						require.False(t, gate.guarded)
						require.Equal(t, 7, gate.used)
						require.NoError(t, tx.Rollback())
					} else {
						require.NoError(t, err)
						if !gate.finished {
							require.NoError(t, tx.Commit(ctx))
						}
						require.Equal(t, limits.MaxStatements, gate.used)
						require.Equal(t, backend.RevisionOutcomeCommitted, gate.outcome)
					}
				}
				if operation == "grant" {
					_, err := pool.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id=123`)
					require.NoError(t, err)
				}
			})
		}
	}
	t.Run("later direct overflow rolls back prior write", func(t *testing.T) {
		limits := coreTestLimits()
		limits.MaxStatements = 11
		tx, err := b.BeginFenced(ctx, r.Token, limits)
		coreTestCleanupTxn(t, tx)
		require.NoError(t, err)
		require.NoError(t, tx.GrantLease(ctx, 456, 30))
		require.ErrorIs(t, tx.GrantLease(ctx, 457, 30), backend.ErrRevisionLimit)
		require.ErrorIs(t, tx.Commit(ctx), backend.ErrRevisionLimit)
		var count int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id IN(456,457)`).Scan(&count))
		require.Zero(t, count)
	})
}
