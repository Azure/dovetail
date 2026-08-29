// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type clusterHandler struct {
	etcdserverpb.UnimplementedClusterServer

	opts        *Options
	clusterInfo clusterInfo
	store       Storer
}

func (s *clusterHandler) MemberList(_ context.Context, _ *etcdserverpb.MemberListRequest) (*etcdserverpb.MemberListResponse, error) {
	// Return a fake but valid member list for Kubernetes compatibility
	member := &etcdserverpb.Member{
		ID:         s.clusterInfo.memberID,
		Name:       "dovetail-member",
		PeerURLs:   []string{"http://localhost:2380"},
		ClientURLs: []string{"http://localhost:" + s.opts.Port},
	}

	return &etcdserverpb.MemberListResponse{
		Header:  newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
		Members: []*etcdserverpb.Member{member},
	}, nil
}

func (s *clusterHandler) MemberPromote(_ context.Context, _ *etcdserverpb.MemberPromoteRequest) (*etcdserverpb.MemberPromoteResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MemberPromote not implemented")
}

func (s *clusterHandler) MemberAdd(_ context.Context, _ *etcdserverpb.MemberAddRequest) (*etcdserverpb.MemberAddResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MemberAdd not implemented")
}

func (s *clusterHandler) MemberRemove(_ context.Context, _ *etcdserverpb.MemberRemoveRequest) (*etcdserverpb.MemberRemoveResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MemberRemove not implemented")
}

func (s *clusterHandler) MemberUpdate(_ context.Context, _ *etcdserverpb.MemberUpdateRequest) (*etcdserverpb.MemberUpdateResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MemberUpdate not implemented")
}
