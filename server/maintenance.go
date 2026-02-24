package server

import (
	"context"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/version"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type maintenanceHandler struct {
	clusterInfo clusterInfo
	store       Storer
}

func (s *maintenanceHandler) Alarm(_ context.Context, _ *etcdserverpb.AlarmRequest) (*etcdserverpb.AlarmResponse, error) {
	return &etcdserverpb.AlarmResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, s.store.Revision()),
	}, nil
}

func (s *maintenanceHandler) Status(ctx context.Context, _ *etcdserverpb.StatusRequest) (resp *etcdserverpb.StatusResponse, err error) {
	defer logRPC(ctx, "Status")(err)

	return &etcdserverpb.StatusResponse{
		Header:           newResponseHeaderRevision(s.clusterInfo, s.store.Revision()),
		Version:          version.Version,
		DbSize:           0,
		Leader:           s.clusterInfo.memberId,
		RaftIndex:        0,
		RaftTerm:         s.clusterInfo.raftTerm,
		RaftAppliedIndex: 0,
		Errors:           nil,
		DbSizeInUse:      0,
		IsLearner:        false,
	}, nil
}

func (s *maintenanceHandler) Defragment(_ context.Context, _ *etcdserverpb.DefragmentRequest) (*etcdserverpb.DefragmentResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Defragment not implemented")
}

func (s *maintenanceHandler) Hash(_ context.Context, _ *etcdserverpb.HashRequest) (*etcdserverpb.HashResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Hash not implemented")
}

func (s *maintenanceHandler) HashKV(_ context.Context, _ *etcdserverpb.HashKVRequest) (*etcdserverpb.HashKVResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method HashKV not implemented")
}

func (s *maintenanceHandler) Snapshot(_ *etcdserverpb.SnapshotRequest, _ etcdserverpb.Maintenance_SnapshotServer) error {
	return status.Errorf(codes.Unimplemented, "method Snapshot not implemented")
}

func (s *maintenanceHandler) MoveLeader(_ context.Context, _ *etcdserverpb.MoveLeaderRequest) (*etcdserverpb.MoveLeaderResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MoveLeader not implemented")
}

func (s *maintenanceHandler) Downgrade(_ context.Context, _ *etcdserverpb.DowngradeRequest) (*etcdserverpb.DowngradeResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Downgrade not implemented")
}
