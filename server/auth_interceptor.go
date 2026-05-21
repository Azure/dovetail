// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// peerCertUnaryInterceptor rejects requests that do not present a verified
// TLS client certificate. It is a defense-in-depth layer: the TLS listener
// already requires client certs, but this interceptor guards against
// accidental handler wiring that bypasses TLS termination.
func peerCertUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := requireVerifiedPeerCert(ctx); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// peerCertStreamInterceptor is the streaming counterpart of
// peerCertUnaryInterceptor.
func peerCertStreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := requireVerifiedPeerCert(ss.Context()); err != nil {
		return err
	}
	return handler(srv, ss)
}

// requireVerifiedPeerCert extracts TLS peer info from the gRPC context and
// returns codes.Unauthenticated if no verified certificate chain is present.
//
// dovetail terminates TLS on the listener (so cmux can match HTTP/2 vs HTTP/1
// content-type headers on decrypted bytes), which means gRPC's standard
// credentials.TLSInfo path is unavailable: peer.AuthInfo is nil because no
// TransportCredentials were configured. The connection-tracking stats handler
// captures *tls.ConnectionState at Accept time and surfaces it here via
// context; we fall back to peer.AuthInfo for compatibility with future
// configurations that wire TLS through gRPC directly.
func requireVerifiedPeerCert(ctx context.Context) error {
	if state, ok := tlsStateFromContext(ctx); ok && state != nil {
		if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
			return status.Error(codes.Unauthenticated, "no verified client certificate")
		}
		return nil
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "no peer information")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return status.Error(codes.Unauthenticated, "connection is not TLS")
	}
	if len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return status.Error(codes.Unauthenticated, "no verified client certificate")
	}
	return nil
}
