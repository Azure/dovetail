// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bytes"
	"testing"

	"github.com/Azure/dovetail/backend"
	"github.com/stretchr/testify/require"
)

func TestFencingInitOfflineAttestation(t *testing.T) {
	t.Parallel()
	cmd := NewDBFencingInitCommand()
	cmd.SetArgs([]string{"--dsn=invalid"})
	require.ErrorIs(t, cmd.Execute(), backend.ErrRevisionOfflineRequired)
}

func TestFencingInitDryRunDoesNotConnect(t *testing.T) {
	t.Parallel()
	cmd := NewDBFencingInitCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--dsn=invalid", "--confirm-offline", "--dry-run"})
	require.NoError(t, cmd.Execute())
	require.Contains(t, out.String(), "no connection or metadata changes")
}
