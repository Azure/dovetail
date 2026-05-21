// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"net"
	"sync"

	"github.com/soheilhy/cmux"
)

// tlsStateKey is the context key under which the captured *tls.ConnectionState
// for the current gRPC connection is stored. It is populated by the listener
// wrapper and read by the auth interceptor.
type tlsStateKey struct{}

// tlsConnRegistry maps RemoteAddr() strings to captured TLS connection state.
// Connections are recorded on Accept and removed on Close.
//
// This indirection exists because dovetail terminates TLS on a listener that
// is then multiplexed by cmux. gRPC therefore receives an already-decrypted
// net.Conn and has no TransportCredentials configured, so peer.AuthInfo is
// always nil and the standard credentials.TLSInfo path is unavailable. We
// instead capture *tls.ConnectionState ourselves at Accept time and surface
// it to interceptors via context.
type tlsConnRegistry struct {
	mu     sync.RWMutex
	states map[string]*tls.ConnectionState
}

func newTLSConnRegistry() *tlsConnRegistry {
	return &tlsConnRegistry{states: make(map[string]*tls.ConnectionState)}
}

func (r *tlsConnRegistry) put(key string, st *tls.ConnectionState) {
	r.mu.Lock()
	r.states[key] = st
	r.mu.Unlock()
}

func (r *tlsConnRegistry) get(key string) *tls.ConnectionState {
	r.mu.RLock()
	st := r.states[key]
	r.mu.RUnlock()
	return st
}

func (r *tlsConnRegistry) delete(key string) {
	r.mu.Lock()
	delete(r.states, key)
	r.mu.Unlock()
}

// trackedConn wraps a net.Conn so its Close removes the cached TLS state.
type trackedConn struct {
	net.Conn
	registry *tlsConnRegistry
	key      string
	once     sync.Once
}

func (c *trackedConn) Close() error {
	c.once.Do(func() { c.registry.delete(c.key) })
	return c.Conn.Close()
}

// tlsTrackingListener wraps a listener whose accepted connections may be
// *tls.Conn (possibly nested inside cmux's MuxConn). On Accept it captures the
// TLS ConnectionState into the registry, and returns a connection whose Close
// cleans up the registry entry.
type tlsTrackingListener struct {
	net.Listener
	registry *tlsConnRegistry
}

func newTLSTrackingListener(l net.Listener, r *tlsConnRegistry) *tlsTrackingListener {
	return &tlsTrackingListener{Listener: l, registry: r}
}

func (l *tlsTrackingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tc := findTLSConn(c); tc != nil {
		// Handshake is a no-op if already complete. tls.NewListener does not
		// itself force a handshake on Accept; gRPC will trigger it on first
		// I/O. We force it here so ConnectionState is populated before TagConn
		// runs.
		if err := tc.HandshakeContext(context.Background()); err != nil {
			_ = c.Close()
			return nil, err
		}
		state := tc.ConnectionState()
		key := c.RemoteAddr().String()
		l.registry.put(key, &state)
		return &trackedConn{Conn: c, registry: l.registry, key: key}, nil
	}
	return c, nil
}

// findTLSConn walks through cmux's MuxConn wrapper (and any other transparent
// wrappers we recognise) to locate the underlying *tls.Conn, if any.
func findTLSConn(c net.Conn) *tls.Conn {
	for i := 0; i < 4; i++ { // bounded depth as defense against cycles
		switch v := c.(type) {
		case *tls.Conn:
			return v
		case *cmux.MuxConn:
			c = v.Conn
		default:
			return nil
		}
	}
	return nil
}

// contextWithTLSState returns ctx with the captured TLS ConnectionState for
// the connection identified by remoteAddr, if one is known.
func (r *tlsConnRegistry) contextWithTLSState(ctx context.Context, remoteAddr string) context.Context {
	if st := r.get(remoteAddr); st != nil {
		return context.WithValue(ctx, tlsStateKey{}, st)
	}
	return ctx
}

// tlsStateFromContext returns the captured TLS ConnectionState, if any.
func tlsStateFromContext(ctx context.Context) (*tls.ConnectionState, bool) {
	st, ok := ctx.Value(tlsStateKey{}).(*tls.ConnectionState)
	return st, ok
}
