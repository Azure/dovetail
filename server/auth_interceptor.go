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
func requireVerifiedPeerCert(ctx context.Context) error {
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
