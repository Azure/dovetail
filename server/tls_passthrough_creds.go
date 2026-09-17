// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"net"
	"reflect"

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
	tlsConn := extractTLSConn(rawConn)
	if tlsConn == nil {
		// Not a TLS connection — return without auth info.
		// The interceptor will reject if client-cert-auth is required.
		return rawConn, nil, nil
	}
	return rawConn, credentials.TLSInfo{State: tlsConn.ConnectionState()}, nil
}

// extractTLSConn unwraps a net.Conn (which may be wrapped by cmux or other
// middleware) to find the underlying *tls.Conn. cmux.MuxConn embeds net.Conn
// as a promoted field, so we use reflect to access it when interface methods
// are not available.
func extractTLSConn(conn net.Conn) *tls.Conn {
	// Direct type assertion
	if tc, ok := conn.(*tls.Conn); ok {
		return tc
	}
	// cmux.MuxConn and similar wrappers often embed the net.Conn directly.
	// Try interface-based unwrapping patterns.
	type netConner interface {
		NetConn() net.Conn
	}
	if nc, ok := conn.(netConner); ok {
		return extractTLSConn(nc.NetConn())
	}
	// Some wrappers expose the underlying conn via a field implementing Conn.
	type unwrapper interface {
		Unwrap() net.Conn
	}
	if u, ok := conn.(unwrapper); ok {
		return extractTLSConn(u.Unwrap())
	}
	// Use reflect to find an embedded net.Conn field (e.g. cmux.MuxConn).
	v := reflect.ValueOf(conn)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() == reflect.Struct {
		for fieldIndex := range v.NumField() {
			field := v.Field(fieldIndex)
			if !field.CanInterface() {
				continue
			}
			if inner, ok := field.Interface().(net.Conn); ok {
				if tc := extractTLSConn(inner); tc != nil {
					return tc
				}
			}
		}
	}
	return nil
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
