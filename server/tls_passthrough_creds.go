// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"net"

	"google.golang.org/grpc/credentials"
)

// tlsPassthroughCreds implements grpc/credentials.TransportCredentials for
// connections where TLS has already been terminated at the listener level
// (e.g. via tls.NewListener + cmux). It does NOT perform a TLS handshake
// itself; instead it extracts the TLS connection state from the already-
// established *tls.Conn and exposes it as credentials.TLSInfo so that
// gRPC peer info is populated correctly.
type tlsPassthroughCreds struct {
	info credentials.ProtocolInfo
}

func newTLSPassthroughCreds() credentials.TransportCredentials {
	return &tlsPassthroughCreds{
		info: credentials.ProtocolInfo{SecurityProtocol: "tls"},
	}
}

func (c *tlsPassthroughCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tlsConn, ok := rawConn.(*tls.Conn)
	if !ok {
		// Not a TLS connection — return without auth info.
		// The interceptor will reject if client-cert-auth is required.
		return rawConn, nil, nil
	}
	return tlsConn, credentials.TLSInfo{State: tlsConn.ConnectionState()}, nil
}

func (c *tlsPassthroughCreds) ClientHandshake(_ context.Context, _ string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	// Not used for server-side credentials.
	return rawConn, nil, nil
}

func (c *tlsPassthroughCreds) Info() credentials.ProtocolInfo {
	return c.info
}

func (c *tlsPassthroughCreds) Clone() credentials.TransportCredentials {
	return &tlsPassthroughCreds{info: c.info}
}

func (c *tlsPassthroughCreds) OverrideServerName(_ string) error {
	return nil
}
