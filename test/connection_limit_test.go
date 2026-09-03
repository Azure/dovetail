// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	postgresbackend "github.com/Azure/dovetail/backend/postgres"
)

func TestDetectConnectionLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		t.Skip("PostgreSQL connection-limit test")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	limit, err := postgresbackend.DetectConnectionLimit(ctx, pg.DSN())
	require.NoError(t, err)
	// The integration container is PostgreSQL 15 with max_connections=500 and
	// the default three superuser-reserved slots.
	require.Equal(t, int32(497), limit)
}
