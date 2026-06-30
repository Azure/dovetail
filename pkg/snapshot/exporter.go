// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"context"
	"fmt"

	"github.com/Azure/dovetail/proto/etcd/leasepb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"github.com/Azure/dovetail/proto/etcd/raftpb"

	"github.com/Azure/dovetail/backend"
)

// SnapshotSource provides the data needed to export a snapshot.
// This interface extends backend.Snapshot with revision range methods.
type SnapshotSource interface {
	backend.Snapshot
	GetMinRevision(ctx context.Context) (int64, error)
	GetMaxRevision(ctx context.Context) (int64, error)
}

// ExportOptions configures snapshot export behavior.
type ExportOptions struct {
	// MemberID is the cluster member ID used for the ConfState voter list.
	MemberID uint64

	// RaftTerm is the raft term to record in snapshot metadata.
	RaftTerm uint64
}

// ExportResult contains statistics about the export.
type ExportResult struct {
	EventCount int64
	LeaseCount int64
	MinRev     int64
	MaxRev     int64
}

// Export writes a snapshot from the given source to the specified bbolt file path.
// The caller is responsible for closing the SnapshotSource.
func Export(ctx context.Context, source SnapshotSource, path string, opts ExportOptions) (*ExportResult, error) {
	minRev, err := source.GetMinRevision(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get min revision: %w", err)
	}

	maxRev, err := source.GetMaxRevision(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get max revision: %w", err)
	}

	writer, err := NewWriter(path)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot writer: %w", err)
	}

	// Ensure cleanup on error
	committed := false
	defer func() {
		if !committed {
			writer.Close()
		}
	}()

	// Write backend metadata (required buckets for etcd compatibility)
	if err := writer.WriteBackendMeta(); err != nil {
		return nil, fmt.Errorf("failed to write backend metadata: %w", err)
	}

	// Stream events from source to bbolt
	var eventCount int64
	var writeErr error

	err = source.ForEachEventInRevisionRange(ctx, minRev, maxRev, 0, func(event *backend.Event) bool {
		kv := eventToKeyValue(event)
		isTombstone := event.EventType == backend.EventTypeDelete

		if err := writer.WriteKey(event.Revision, kv, isTombstone); err != nil {
			writeErr = err
			return false
		}

		eventCount++
		return true
	})

	if writeErr != nil {
		return nil, fmt.Errorf("failed to write event: %w", writeErr)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to iterate events: %w", err)
	}

	// Write leases
	leases, err := source.ListAllLeases(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list leases: %w", err)
	}

	for _, lease := range leases {
		pbLease := &leasepb.Lease{
			ID:  lease.LeaseID,
			TTL: int64(lease.TTLSeconds),
		}
		if err := writer.WriteLease(pbLease); err != nil {
			return nil, fmt.Errorf("failed to write lease: %w", err)
		}
	}

	// Write metadata
	compactedRev, err := source.GetCompactedRevision(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get compacted revision: %w", err)
	}

	meta := &SnapshotMetadata{
		ConsistentIndex:     uint64(maxRev),
		ScheduledCompactRev: compactedRev,
		FinishedCompactRev:  compactedRev,
		Term:                opts.RaftTerm,
	}

	if err := writer.WriteMetadata(meta); err != nil {
		return nil, fmt.Errorf("failed to write metadata: %w", err)
	}

	// Write ConfState with single voter
	confState := &raftpb.ConfState{
		Voters: []uint64{opts.MemberID},
	}
	confStateData, err := confState.MarshalVT()
	if err != nil {
		return nil, fmt.Errorf("failed to marshal confState: %w", err)
	}
	if err := writer.WriteConfState(confStateData); err != nil {
		return nil, fmt.Errorf("failed to write confState: %w", err)
	}

	// Commit and close
	if err := writer.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit snapshot: %w", err)
	}
	committed = true
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("failed to close snapshot writer: %w", err)
	}

	return &ExportResult{
		EventCount: eventCount,
		LeaseCount: int64(len(leases)),
		MinRev:     minRev,
		MaxRev:     maxRev,
	}, nil
}

// eventToKeyValue converts a backend.Event to an mvccpb.KeyValue.
func eventToKeyValue(event *backend.Event) *mvccpb.KeyValue {
	return &mvccpb.KeyValue{
		Key:            event.Key,
		Value:          event.Value,
		CreateRevision: event.CreateRevision,
		ModRevision:    event.ModRevision,
		Version:        event.Version,
		Lease:          event.LeaseID,
	}
}
