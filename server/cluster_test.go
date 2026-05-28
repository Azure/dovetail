// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mockStorer implements the Storer interface for testing
type mockStorer struct {
	revision          int64
	compactedRevision int64
	maxCommitted      int64
	safeRevision      int64
}

func (m *mockStorer) Open(_ context.Context) error                     { return nil }
func (m *mockStorer) Close() error                                     { return nil }
func (m *mockStorer) Revision() int64                                  { return m.revision }
func (m *mockStorer) CompactedRevision() int64                         { return m.compactedRevision }
func (m *mockStorer) RefreshCompactedRevision(_ context.Context) int64 { return m.compactedRevision }
func (m *mockStorer) MaxCommittedRevision() int64                      { return m.maxCommitted }
func (m *mockStorer) SafeRevision() int64                              { return m.safeRevision }
func (m *mockStorer) Begin(_ context.Context) (*Transaction, error)    { return nil, nil }
func (m *mockStorer) BeginLease(_ context.Context) (*Transaction, error) {
	return nil, nil
}
func (m *mockStorer) Snapshot(_ context.Context) (*Snapshot, error) { return nil, nil }
func (m *mockStorer) LivePollSnapshot(_ context.Context) (*Snapshot, error) {
	return nil, nil
}
func (m *mockStorer) GetBackendSnapshot(_ context.Context) (backend.Snapshot, error) {
	return nil, nil
}
func (m *mockStorer) CompactEvents(_ context.Context, _ int64) error { return nil }
func (m *mockStorer) RegisterExactWatch(_ []byte) int64              { return 0 }
func (m *mockStorer) RegisterPrefixWatch(_ []byte) int64             { return 0 }
func (m *mockStorer) RegisterRangeWatch(_, _ []byte) int64           { return 0 }
func (m *mockStorer) UnregisterExactWatch(_ []byte)                  {}
func (m *mockStorer) UnregisterPrefixWatch(_ []byte)                 {}
func (m *mockStorer) UnregisterRangeWatch(_, _ []byte)               {}
func (m *mockStorer) WatchRegistryStats() WatchStats                 { return WatchStats{} }
func (m *mockStorer) WatchRegistryPatternStats() []WatchPatternInfo  { return nil }
func (m *mockStorer) DatabaseSize(_ context.Context) (int64, error)  { return 0, nil }
func (m *mockStorer) MatchWatchPatternKeys(_ []string) map[string]struct{} {
	return nil
}

func TestClusterHandler_MemberList(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		opts            *Options
		clusterInfo     clusterInfo
		storeRevision   int64
		wantMemberCount int
	}{
		{
			name: "basic member list",
			opts: &Options{
				Port: "2379",
			},
			clusterInfo: clusterInfo{
				clusterId: 123,
				memberId:  456,
				raftTerm:  789,
			},
			storeRevision:   100,
			wantMemberCount: 1,
		},
		{
			name: "different port",
			opts: &Options{
				Port: "8080",
			},
			clusterInfo: clusterInfo{
				clusterId: 1,
				memberId:  2,
				raftTerm:  3,
			},
			storeRevision:   50,
			wantMemberCount: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &mockStorer{revision: tt.storeRevision}
			handler := &clusterHandler{
				opts:        tt.opts,
				clusterInfo: tt.clusterInfo,
				store:       store,
			}

			resp, err := handler.MemberList(context.Background(), &etcdserverpb.MemberListRequest{})
			if err != nil {
				t.Fatalf("MemberList() error = %v", err)
			}

			// Check header
			if resp.Header.ClusterId != tt.clusterInfo.clusterId {
				t.Errorf("Header.ClusterId = %d, want %d", resp.Header.ClusterId, tt.clusterInfo.clusterId)
			}
			if resp.Header.MemberId != tt.clusterInfo.memberId {
				t.Errorf("Header.MemberId = %d, want %d", resp.Header.MemberId, tt.clusterInfo.memberId)
			}
			if resp.Header.Revision != tt.storeRevision {
				t.Errorf("Header.Revision = %d, want %d", resp.Header.Revision, tt.storeRevision)
			}
			if resp.Header.RaftTerm != tt.clusterInfo.raftTerm {
				t.Errorf("Header.RaftTerm = %d, want %d", resp.Header.RaftTerm, tt.clusterInfo.raftTerm)
			}

			// Check members
			if len(resp.Members) != tt.wantMemberCount {
				t.Errorf("len(Members) = %d, want %d", len(resp.Members), tt.wantMemberCount)
			}

			if len(resp.Members) > 0 {
				member := resp.Members[0]
				if member.ID != tt.clusterInfo.memberId {
					t.Errorf("Member.ID = %d, want %d", member.ID, tt.clusterInfo.memberId)
				}
				if member.Name != "dovetail-member" {
					t.Errorf("Member.Name = %q, want %q", member.Name, "dovetail-member")
				}
				expectedClientURL := "http://localhost:" + tt.opts.Port
				if len(member.ClientURLs) != 1 || member.ClientURLs[0] != expectedClientURL {
					t.Errorf("Member.ClientURLs = %v, want [%q]", member.ClientURLs, expectedClientURL)
				}
			}
		})
	}
}

func TestClusterHandler_MemberPromote(t *testing.T) {
	t.Parallel()

	handler := &clusterHandler{}
	resp, err := handler.MemberPromote(context.Background(), &etcdserverpb.MemberPromoteRequest{})

	if resp != nil {
		t.Errorf("MemberPromote() response = %v, want nil", resp)
	}

	if err == nil {
		t.Fatal("MemberPromote() error = nil, want error")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T", err)
	}
	if st.Code() != codes.Unimplemented {
		t.Errorf("error code = %v, want %v", st.Code(), codes.Unimplemented)
	}
}

func TestClusterHandler_MemberAdd(t *testing.T) {
	t.Parallel()

	handler := &clusterHandler{}
	resp, err := handler.MemberAdd(context.Background(), &etcdserverpb.MemberAddRequest{})

	if resp != nil {
		t.Errorf("MemberAdd() response = %v, want nil", resp)
	}

	if err == nil {
		t.Fatal("MemberAdd() error = nil, want error")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T", err)
	}
	if st.Code() != codes.Unimplemented {
		t.Errorf("error code = %v, want %v", st.Code(), codes.Unimplemented)
	}
}

func TestClusterHandler_MemberRemove(t *testing.T) {
	t.Parallel()

	handler := &clusterHandler{}
	resp, err := handler.MemberRemove(context.Background(), &etcdserverpb.MemberRemoveRequest{})

	if resp != nil {
		t.Errorf("MemberRemove() response = %v, want nil", resp)
	}

	if err == nil {
		t.Fatal("MemberRemove() error = nil, want error")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T", err)
	}
	if st.Code() != codes.Unimplemented {
		t.Errorf("error code = %v, want %v", st.Code(), codes.Unimplemented)
	}
}

func TestClusterHandler_MemberUpdate(t *testing.T) {
	t.Parallel()

	handler := &clusterHandler{}
	resp, err := handler.MemberUpdate(context.Background(), &etcdserverpb.MemberUpdateRequest{})

	if resp != nil {
		t.Errorf("MemberUpdate() response = %v, want nil", resp)
	}

	if err == nil {
		t.Fatal("MemberUpdate() error = nil, want error")
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T", err)
	}
	if st.Code() != codes.Unimplemented {
		t.Errorf("error code = %v, want %v", st.Code(), codes.Unimplemented)
	}
}
