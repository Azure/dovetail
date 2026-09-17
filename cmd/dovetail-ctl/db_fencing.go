// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
)

func NewDBFencingInitCommand() *cobra.Command {
	var flags dbFlags
	var confirmed, dryRun bool
	cmd := &cobra.Command{
		Use: "fencing-init", Short: "Initialize revision fencing during confirmed offline maintenance",
		Long: "Stop ALL dovetail processes, old binaries, and other database writers before initialization. --confirm-offline is an operator attestation, not proof that writers are stopped. Already initialized metadata is validated, not reset.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !confirmed {
				return backend.ErrRevisionOfflineRequired
			}
			if dryRun {
				cmd.Println("Dry-run: no connection or metadata changes; offline attestation remains the operator's responsibility.")
				return nil
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), flags.timeout)
			defer cancel()
			be, err := connectDB(ctx, flags.dsn)
			if err != nil {
				return err
			}
			defer be.Close()
			manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{
				MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
			})
			if err != nil {
				return err
			}
			state, err := manager.LoadRevisionState(ctx)
			if err != nil {
				return err
			}
			if !state.Active {
				state, err = manager.BootstrapRevisionFencing(ctx, true)
				if err != nil {
					return fmt.Errorf("initialize offline revision fencing: %w", err)
				}
				if err := be.RefreshRevisionFencingConnections(true); err != nil {
					return err
				}
			}
			cmd.Printf("Revision fencing initialized; epoch=%d durable_revision=%d reserved_through=%d. Start only fencing-capable processes.\n", state.Token.Epoch, state.VisibleRevision, state.ReservedThrough)
			return nil
		},
	}
	addCommonFlags(cmd, &flags)
	cmd.Flags().BoolVar(&confirmed, "confirm-offline", false, "Attest that all processes and database writers are stopped")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report intent without connecting or changing metadata")
	return cmd
}
