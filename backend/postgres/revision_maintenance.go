// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Azure/dovetail/backend"
)

// RunOfflineRevisionMaintenance requires external global quiescence, including
// old binaries and direct SQL writers. Confirmation is an attestation, not proof.
// Closure and a fresh epoch are durable BEFORE import. Failure leaves admission
// closed; successful import and its monotonic revision floor commit atomically.
// The callback is offline-only and must not perform transaction control.
func (c *RevisionCoordinator) RunOfflineRevisionMaintenance(ctx context.Context, confirmed bool, importData func(pgx.Tx) (int64, error)) error {
	if !confirmed {
		return backend.ErrRevisionOfflineRequired
	}
	state, err := c.LoadRevisionState(ctx)
	if err != nil {
		return err
	}
	if !state.Active {
		return backend.ErrRevisionFencingInactive
	}
	if state.Claim.ID > 0 && state.Claim.Owner != "" {
		if err := c.ReleaseRevisionLeadership(ctx, state.Claim); err != nil {
			return err
		}
	}
	claim, err := c.ClaimRevisionLeadership(ctx, "offline-"+uuid.NewString(), "offline", 15*time.Second)
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.CloseRevisionAdmission(cleanupCtx, claim)
	}()
	r, err := c.ActivateRevisionEpoch(ctx, claim, 1)
	if err != nil {
		return err
	}
	if err := c.CloseRevisionAdmission(ctx, claim); err != nil {
		return err
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer rollbackWithTimeout(tx)
	// The offline import can use a pool configured with relaxed durability.
	// Verify transaction-local durability before acquiring the epoch barrier.
	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = 'on'`); err != nil {
		return err
	}
	var durability string
	if err := tx.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&durability); err != nil {
		return err
	}
	if durability != "on" {
		return errors.New("offline revision maintenance requires synchronous_commit=on")
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_epoch")+` SET counter=CASE WHEN counter=9223372036854775807 THEN 0 ELSE counter+1 END WHERE id AND epoch=$1 AND owner=$2`, r.Token.Epoch, r.Token.Owner)); err != nil {
		return err
	}
	var closed bool
	if err := tx.QueryRow(ctx, `SELECT NOT a.open AND NOT l.ready FROM `+c.table("revision_admission")+` a JOIN `+c.table("cluster_leader")+` l ON l.id=a.id WHERE a.id AND a.epoch=$1 AND a.owner=$2 AND a.claim_id=$3 AND l.claim_id=$3 AND l.instance_id=$2 FOR UPDATE`, r.Token.Epoch, r.Token.Owner, claim.ID).Scan(&closed); err != nil {
		return err
	}
	if !closed {
		return backend.ErrRevisionAdmissionClosed
	}
	floor, err := importData(tx)
	if err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `UPDATE `+c.table("revision_allocator")+` SET floor=GREATEST(reserved_through,$3),reserved_through=GREATEST(reserved_through,$3) WHERE epoch=$1 AND owner=$2 RETURNING floor`, r.Token.Epoch, r.Token.Owner, floor).Scan(&floor); err != nil {
		return err
	}
	// Keep every reserved revision below the horizon; imported events above
	// it need EnsureKVEventsCoverage before they are inserted.
	if err := c.ensureHorizon(ctx, tx, floor, floor+1); err != nil {
		return err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_watermark")+` SET visible_revision=$3,updated_at=now() WHERE id AND epoch=$1 AND owner=$2`, r.Token.Epoch, r.Token.Owner, floor)); err != nil {
		return err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("cluster_leader")+` SET instance_id='',grpc_address='',ready=false WHERE id AND claim_id=$1 AND instance_id=$2`, claim.ID, claim.Owner)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit offline maintenance: %w", revisionCommitError(err))
	}
	return nil
}
