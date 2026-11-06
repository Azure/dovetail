// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// PostgreSQL trigger fault injection uses a nontransactional sequence to raise
// exactly once, including a deferred trigger fired by COMMIT itself.
func TestRevisionCoreWholeTransactionRetries(t *testing.T) {
	for _, phase := range []string{"guard", "body", "commit"} {
		for _, code := range []string{"40001", "40P01"} {
			t.Run(phase+"/"+code, func(t *testing.T) {
				b, c, pool, _ := newRevisionCoreFixture(t)
				b.revisionManager = c
				ctx := coreTestContext(t)
				_, r := coreTestActivate(t, c, "retry")
				flavor := b.Features(ctx).Flavor
				switch flavor {
				case PGFlavorVanilla, PGFlavorCitus, PGFlavorYugabyte:
				default:
					t.Skipf("trigger fault injection is not qualified for flavor %s", flavor)
				}
				if phase == "commit" && flavor != PGFlavorVanilla {
					t.Skip("deferred constraint-trigger COMMIT injection is vanilla PostgreSQL only")
				}
				// Register cleanup before any fault-injection DDL. Each statement
				// gets an independent bounded context, including after a failed case.
				t.Cleanup(func() {
					var cleanupErrors []error
					statements := []string{}
					for _, table := range []string{"kv_leases", "revision_epoch", "revision_allocator", "revision_watermark"} {
						statements = append(statements, `DROP TRIGGER IF EXISTS retry_fault_trigger ON `+pgx.Identifier{table}.Sanitize())
					}
					statements = append(statements, `DROP FUNCTION IF EXISTS retry_once()`, `DROP SEQUENCE IF EXISTS retry_fault`)
					for _, sql := range statements {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
						conn, err := pgx.ConnectConfig(cleanupCtx, pool.Config().ConnConfig.Copy())
						if err == nil {
							_, err = conn.Exec(cleanupCtx, sql)
							closeErr := conn.Close(cleanupCtx)
							if closeErr != nil {
								cleanupErrors = append(cleanupErrors, closeErr)
							}
						}
						cancel()
						if err != nil {
							cleanupErrors = append(cleanupErrors, err)
						}
					}
					for _, err := range cleanupErrors {
						t.Errorf("retry trigger cleanup: %v", err)
					}
				})
				_, err := pool.Exec(ctx, `CREATE SEQUENCE retry_fault; CREATE FUNCTION retry_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('retry_fault')=1 THEN RAISE EXCEPTION 'injected retry' USING ERRCODE='`+code+`'; END IF; RETURN NEW; END $$`)
				require.NoError(t, err)
				relation := "kv_leases"
				trigger := `CREATE TRIGGER retry_fault_trigger BEFORE INSERT ON kv_leases FOR EACH ROW EXECUTE FUNCTION retry_once()`
				if phase == "guard" {
					relation = "revision_epoch"
					trigger = `CREATE TRIGGER retry_fault_trigger BEFORE UPDATE ON revision_epoch FOR EACH ROW EXECUTE FUNCTION retry_once()`
				}
				if phase == "commit" {
					trigger = `CREATE CONSTRAINT TRIGGER retry_fault_trigger AFTER INSERT ON kv_leases DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION retry_once()`
				}
				_, err = pool.Exec(ctx, trigger)
				require.NoError(t, err)
				calls := 0
				err = b.RunRevisionMetadataTxn(ctx, r.Token, coreTestLimits(), false, func(ctx context.Context, tx backend.Txn) error { calls++; return tx.GrantLease(ctx, 42, 60) })
				require.NoError(t, err)
				want := 2
				if phase == "guard" {
					want = 1
				}
				require.Equal(t, want, calls)
				var count int
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=42`).Scan(&count))
				require.Equal(t, 1, count)
				state, err := c.LoadRevisionState(ctx)
				require.NoError(t, err)
				require.Equal(t, r.Token, state.Token)
				require.True(t, state.Ready)
				_, err = pool.Exec(ctx, `DROP TRIGGER retry_fault_trigger ON `+pgx.Identifier{relation}.Sanitize())
				require.NoError(t, err)
				for _, operation := range []string{"reserve", "publish"} {
					_, err = pool.Exec(ctx, `SELECT setval('retry_fault',1,false)`)
					require.NoError(t, err)
					table := "revision_allocator"
					if operation == "publish" {
						table = "revision_watermark"
					}
					if phase == "guard" {
						table = "revision_epoch"
					}
					trigger = fmt.Sprintf(`CREATE TRIGGER retry_fault_trigger BEFORE UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION retry_once()`, pgx.Identifier{table}.Sanitize())
					if phase == "commit" {
						trigger = fmt.Sprintf(`CREATE CONSTRAINT TRIGGER retry_fault_trigger AFTER UPDATE ON %s DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION retry_once()`, pgx.Identifier{table}.Sanitize())
					}
					_, err = pool.Exec(ctx, trigger)
					require.NoError(t, err)
					before, err := c.LoadRevisionState(ctx)
					require.NoError(t, err)
					if operation == "reserve" {
						allocated, err := c.ReserveRevisions(ctx, r.Token, 5)
						require.NoError(t, err)
						require.Equal(t, before.ReservedThrough+1, allocated.Start)
					} else {
						require.NoError(t, c.PublishRevisionWatermark(ctx, r.Token, r.Start))
					}
					after, err := c.LoadRevisionState(ctx)
					require.NoError(t, err)
					require.Equal(t, r.Token, after.Token)
					if operation == "reserve" {
						require.Equal(t, before.ReservedThrough+5, after.ReservedThrough)
					} else {
						require.Equal(t, r.Start, after.VisibleRevision)
					}
					_, err = pool.Exec(ctx, `DROP TRIGGER retry_fault_trigger ON `+pgx.Identifier{table}.Sanitize())
					require.NoError(t, err)
				}
			})
		}
	}
}

func TestRevisionCorePublicationLeavesClaimLaneAvailable(t *testing.T) {
	_, c, pool, _ := newRevisionCoreFixture(t)
	ctx := coreTestContext(t)
	claim, r := coreTestActivate(t, c, "lanes")
	// Publication waits on the revision_watermark row, not the epoch guard.
	blocker, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(context.Background()) }()
	_, err = blocker.Exec(ctx, `UPDATE revision_watermark SET updated_at=now() WHERE id`)
	require.NoError(t, err)
	publicationCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.PublishRevisionWatermark(publicationCtx, r.Token, r.Start) }()
	require.Eventually(t, func() bool { return c.pool.Stat().AcquiredConns() == 1 }, time.Second, time.Millisecond)
	claimCtx, claimCancel := context.WithTimeout(ctx, time.Second)
	defer claimCancel()
	require.NoError(t, c.HeartbeatRevisionLeadership(claimCtx, claim))
	require.NoError(t, c.CloseRevisionAdmission(claimCtx, claim))
	cancel()
	require.Error(t, <-done)
	require.Zero(t, c.pool.Stat().AcquiredConns())
}

func TestRevisionCoreMetadataUnknownAndClosedNeverRetry(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	ctx := coreTestContext(t)
	claim, r := coreTestActivate(t, c, "metadata-outcome")
	unknown := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}
	calls := 0
	err := b.RunRevisionMetadataTxn(ctx, r.Token, coreTestLimits(), false, func(ctx context.Context, tx backend.Txn) error {
		calls++
		if err := tx.GrantLease(ctx, 123, 60); err != nil {
			return err
		}
		return unknown
	})
	require.ErrorIs(t, err, unknown)
	require.Equal(t, 1, calls)
	calls = 0
	err = b.RunRevisionMetadataTxn(ctx, r.Token, coreTestLimits(), false, func(ctx context.Context, tx backend.Txn) error {
		calls++
		require.NoError(t, c.CloseRevisionAdmission(ctx, claim))
		return &pgconn.PgError{Code: "40001"}
	})
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	require.Equal(t, 1, calls)
}
