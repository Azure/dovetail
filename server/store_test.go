// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// ---------- mock types for BeginLease fallback tests ----------

// mockBackendTxn implements backend.PipelinedTxn with a label to identify
// which pool it came from.
type mockBackendTxn struct {
	backend.PipelinedTxn // embed to satisfy interface; individual methods are not called
	label                string
}

// plainBackend only implements backend.Backend (no lease pool, no pipelined).
type plainBackend struct {
	txn *mockBackendTxn
	err error
}

func (b *plainBackend) Begin(_ context.Context) (backend.Txn, error)            { return b.txn, b.err }
func (b *plainBackend) GetSnapshot(_ context.Context) (backend.Snapshot, error) { return nil, nil }
func (b *plainBackend) GetClusterID() uint64                                    { return 0 }
func (b *plainBackend) DatabaseSize(_ context.Context) (int64, error)           { return 0, nil }
func (b *plainBackend) Close() error                                            { return nil }

// pipelinedOnlyBackend implements PipelinedBackend but NOT LeasePoolBackend.
type pipelinedOnlyBackend struct {
	plainBackend
	pipelinedTxn *mockBackendTxn
	pipelinedErr error
}

func (b *pipelinedOnlyBackend) BeginPipelined(_ context.Context) (backend.PipelinedTxn, error) {
	return b.pipelinedTxn, b.pipelinedErr
}

var _ backend.PipelinedBackend = (*pipelinedOnlyBackend)(nil)

// leasePoolBackendMock implements LeasePoolBackend.
type leasePoolBackendMock struct {
	pipelinedOnlyBackend
	leaseTxn *mockBackendTxn
	leaseErr error
}

func (b *leasePoolBackendMock) BeginLease(_ context.Context) (backend.PipelinedTxn, error) {
	return b.leaseTxn, b.leaseErr
}

var _ backend.LeasePoolBackend = (*leasePoolBackendMock)(nil)

// ---------- TestBeginLease ----------

func TestBeginLease(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		backend    backend.Backend
		wantLabel  string
		wantErr    string
		wantNilTxn bool
	}{
		{
			name: "lease pool backend",
			backend: &leasePoolBackendMock{
				leaseTxn: &mockBackendTxn{label: "lease"},
			},
			wantLabel: "lease",
		},
		{
			name: "pipelined fallback",
			backend: &pipelinedOnlyBackend{
				pipelinedTxn: &mockBackendTxn{label: "pipelined"},
			},
			wantLabel: "pipelined",
		},
		{
			name: "plain backend fallback",
			backend: &plainBackend{
				txn: &mockBackendTxn{label: "plain"},
			},
			wantLabel: "plain",
		},
		{
			name: "lease pool error",
			backend: &leasePoolBackendMock{
				leaseErr: errors.New("lease pool exhausted"),
			},
			wantErr:    "lease pool exhausted",
			wantNilTxn: true,
		},
		{
			name: "store closed",
			backend: &plainBackend{
				txn: &mockBackendTxn{label: "should-not-reach"},
			},
			wantErr:    "store is closed",
			wantNilTxn: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Store{
				backend: tt.backend,
			}

			if tt.name == "store closed" {
				s.closed.Store(true)
			}

			txn, err := s.BeginLease(context.Background())

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Nil(t, txn)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, txn)

			// Verify the correct backend method was called by checking
			// the label on the underlying mock txn.
			mock, ok := txn.backendTxn.(*mockBackendTxn)
			require.True(t, ok, "expected *mockBackendTxn")
			assert.Equal(t, tt.wantLabel, mock.label)
		})
	}
}
