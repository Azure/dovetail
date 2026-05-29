// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestRequireVerifiedPeerCert(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		ctx     context.Context
		wantErr codes.Code
	}{
		{
			name:    "no peer info",
			ctx:     context.Background(),
			wantErr: codes.Unauthenticated,
		},
		{
			name: "non-TLS auth info",
			ctx: peer.NewContext(context.Background(), &peer.Peer{
				AuthInfo: nil,
			}),
			wantErr: codes.Unauthenticated,
		},
		{
			name: "TLS but no verified chains",
			ctx: peer.NewContext(context.Background(), &peer.Peer{
				AuthInfo: credentials.TLSInfo{
					State: tls.ConnectionState{
						VerifiedChains: nil,
					},
				},
			}),
			wantErr: codes.Unauthenticated,
		},
		{
			name: "TLS with verified chain",
			ctx: peer.NewContext(context.Background(), &peer.Peer{
				AuthInfo: credentials.TLSInfo{
					State: tls.ConnectionState{
						VerifiedChains: [][]*x509.Certificate{
							{&x509.Certificate{}},
						},
					},
				},
			}),
			wantErr: codes.OK,
		},
		{
			name: "ctx TLS state with verified chain",
			ctx: context.WithValue(context.Background(), tlsStateKey{}, &tls.ConnectionState{
				VerifiedChains: [][]*x509.Certificate{
					{&x509.Certificate{}},
				},
			}),
			wantErr: codes.OK,
		},
		{
			name: "ctx TLS state without verified chains",
			ctx: context.WithValue(context.Background(), tlsStateKey{}, &tls.ConnectionState{
				VerifiedChains: nil,
			}),
			wantErr: codes.Unauthenticated,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := requireVerifiedPeerCert(tc.ctx)
			if tc.wantErr == codes.OK {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Equal(t, tc.wantErr, status.Code(err))
			}
		})
	}
}
