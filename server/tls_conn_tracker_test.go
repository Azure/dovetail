// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTLSConnRegistry_PutGetDelete(t *testing.T) {
	t.Parallel()
	r := newTLSConnRegistry()
	state := &tls.ConnectionState{ServerName: "example"}

	assert.Nil(t, r.get("1.2.3.4:5678"))
	r.put("1.2.3.4:5678", state)
	assert.Same(t, state, r.get("1.2.3.4:5678"))
	r.delete("1.2.3.4:5678")
	assert.Nil(t, r.get("1.2.3.4:5678"))
}

func TestTLSConnRegistry_ContextWithTLSState(t *testing.T) {
	t.Parallel()
	r := newTLSConnRegistry()
	state := &tls.ConnectionState{ServerName: "example"}
	r.put("1.2.3.4:5678", state)

	ctx := r.contextWithTLSState(context.Background(), "1.2.3.4:5678")
	got, ok := tlsStateFromContext(ctx)
	require.True(t, ok)
	assert.Same(t, state, got)

	// Unknown peer leaves context unchanged.
	ctx2 := r.contextWithTLSState(context.Background(), "9.9.9.9:1")
	_, ok = tlsStateFromContext(ctx2)
	assert.False(t, ok)
}

func TestTrackedConn_CloseRemovesEntry(t *testing.T) {
	t.Parallel()
	r := newTLSConnRegistry()
	r.put("1.2.3.4:5678", &tls.ConnectionState{})

	// fakeConn satisfies net.Conn with no-op methods for Close testing.
	tc := &trackedConn{Conn: nopConn{}, registry: r, key: "1.2.3.4:5678"}
	require.NoError(t, tc.Close())
	assert.Nil(t, r.get("1.2.3.4:5678"))
	// Double-close is safe and idempotent.
	require.NoError(t, tc.Close())
}

type nopConn struct{ net.Conn }

func (nopConn) Close() error { return nil }
