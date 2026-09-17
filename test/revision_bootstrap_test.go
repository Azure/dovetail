// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"
	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/stretchr/testify/require"
)

// Only call while this test owns the isolated database and no servers run.
func bootstrapTestRevisionFencing(t *testing.T, be *postgresbackend.Backend) {
	t.Helper()
	manager, err := postgresbackend.NewRevisionCoordinator(t.Context(), be.GetControlPool(), backend.RevisionExecutionLimits{
		MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
	})
	require.NoError(t, err)
	state, err := manager.LoadRevisionState(t.Context())
	require.NoError(t, err)
	if !state.Active {
		_, err = manager.BootstrapRevisionFencing(t.Context(), true)
		require.NoError(t, err)
	}
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
}
