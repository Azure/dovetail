// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/sha256"
	"io"
	"os"

	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/snapshot"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// snapshotChunkSize is the size of each chunk when streaming the snapshot file
const snapshotChunkSize = 64 * 1024 // 64KB

type maintenanceHandler struct {
	etcdserverpb.UnimplementedMaintenanceServer

	clusterInfo    clusterInfo
	store          Storer
	snapshotChSize int   // Snapshot streaming chunk size (0 = use package default)
	dbSizeQuota    int64 // Database size quota reported in Status (0 = use package default)
}

func (s *maintenanceHandler) Alarm(_ context.Context, _ *etcdserverpb.AlarmRequest) (*etcdserverpb.AlarmResponse, error) {
	return &etcdserverpb.AlarmResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
	}, nil
}

func (s *maintenanceHandler) Status(ctx context.Context, _ *etcdserverpb.StatusRequest) (resp *etcdserverpb.StatusResponse, err error) {
	defer logRPC(ctx, "Status")(err)

	revision := effectiveRevision(s.store)

	dbSize, err := s.store.DatabaseSize(ctx)
	if err != nil {
		// Log but don't fail — return a fallback size of 1 to avoid
		// etcdctl's divide-by-zero when DbSize is 0.
		logger.WarnContext(ctx, "Failed to get database size", "error", err)
		dbSize = 1
		err = nil
	}

	// DbSizeQuota of 8GB matches etcd's default quota.
	dbQuota := int64(8 * 1024 * 1024 * 1024)
	if s.dbSizeQuota > 0 {
		dbQuota = s.dbSizeQuota
	}

	return &etcdserverpb.StatusResponse{
		Header:           newResponseHeaderRevision(s.clusterInfo, revision),
		Version:          "3.6.12",
		DbSize:           dbSize,
		Leader:           s.clusterInfo.memberId,
		RaftIndex:        uint64(revision),
		RaftTerm:         s.clusterInfo.raftTerm,
		RaftAppliedIndex: uint64(revision),
		Errors:           nil,
		DbSizeInUse:      dbSize,
		IsLearner:        false,
		DbSizeQuota:      dbQuota,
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

// Snapshot streams an etcd-compatible bbolt snapshot to the client.
// This enables `etcdctl snapshot save` to work against dovetail.
func (s *maintenanceHandler) Snapshot(req *etcdserverpb.SnapshotRequest, stream etcdserverpb.Maintenance_SnapshotServer) error {
	ctx := stream.Context()

	logger.InfoContext(ctx, "Starting snapshot export")

	// Get a consistent backend snapshot
	snap, err := s.store.GetBackendSnapshot(ctx)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to create snapshot: %v", err)
	}
	defer snap.Close()

	// Verify the snapshot supports export
	source, ok := snap.(snapshot.SnapshotSource)
	if !ok {
		return status.Errorf(codes.Internal, "backend does not support snapshot export")
	}

	// Create temporary file for the bbolt snapshot
	tmpFile, err := os.CreateTemp("", "dovetail-snapshot-*.db")
	if err != nil {
		return status.Errorf(codes.Internal, "failed to create temp file: %v", err)
	}
	tmpPath := tmpFile.Name()
	tmpFile.Close() // Close so the writer can open it
	defer os.Remove(tmpPath)

	// Export to bbolt file
	result, err := snapshot.Export(ctx, source, tmpPath, snapshot.ExportOptions{
		MemberID: s.clusterInfo.memberId,
		RaftTerm: s.clusterInfo.raftTerm,
	})
	if err != nil {
		return status.Errorf(codes.Internal, "failed to export snapshot: %v", err)
	}

	logger.InfoContext(ctx, "Snapshot exported", "events", result.EventCount, "leases", result.LeaseCount, "minRev", result.MinRev, "maxRev", result.MaxRev)

	// Stream the snapshot file to the client
	f, err := os.Open(tmpPath)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to open snapshot file: %v", err)
	}
	defer f.Close()

	// Get file size for logging
	fi, err := f.Stat()
	if err != nil {
		return status.Errorf(codes.Internal, "failed to stat snapshot file: %v", err)
	}

	logger.InfoContext(ctx, "Streaming snapshot to client", "size", fi.Size())

	// Calculate SHA256 hash while streaming
	h := sha256.New()
	chunkSize := snapshotChunkSize
	if s.snapshotChSize > 0 {
		chunkSize = s.snapshotChSize
	}
	buf := make([]byte, chunkSize)
	var bytesSent int64

	for {
		select {
		case <-ctx.Done():
			return status.Errorf(codes.Canceled, "snapshot streaming canceled")
		default:
		}

		n, err := f.Read(buf)
		if err == io.EOF {
			break
		}
		if err != nil {
			return status.Errorf(codes.Internal, "failed to read snapshot file: %v", err)
		}

		// Update hash with this chunk
		h.Write(buf[:n])
		bytesSent += int64(n)

		// Copy the chunk so the response doesn't alias the reused buffer
		chunk := make([]byte, n)
		copy(chunk, buf[:n])

		resp := &etcdserverpb.SnapshotResponse{
			RemainingBytes: uint64(fi.Size() - bytesSent),
			Blob:           chunk,
		}

		if err := stream.Send(resp); err != nil {
			return status.Errorf(codes.Internal, "failed to send snapshot chunk: %v", err)
		}
	}

	// Send final message with SHA256 checksum
	// etcdctl expects this to validate snapshot integrity
	if err := stream.Send(&etcdserverpb.SnapshotResponse{
		RemainingBytes: 0,
		Blob:           h.Sum(nil),
	}); err != nil {
		return status.Errorf(codes.Internal, "failed to send snapshot checksum: %v", err)
	}

	logger.InfoContext(ctx, "Snapshot streaming completed", "size", fi.Size())

	return nil
}

func (s *maintenanceHandler) MoveLeader(_ context.Context, _ *etcdserverpb.MoveLeaderRequest) (*etcdserverpb.MoveLeaderResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method MoveLeader not implemented")
}

func (s *maintenanceHandler) Downgrade(_ context.Context, _ *etcdserverpb.DowngradeRequest) (*etcdserverpb.DowngradeResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "method Downgrade not implemented")
}
