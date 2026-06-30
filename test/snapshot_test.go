// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/snapshot"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/server"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// TestSnapshotRoundTrip_DovetailToDovetail tests the full cycle:
// write data → export snapshot → clear DB → restore snapshot → verify data
func TestSnapshotRoundTrip_DovetailToDovetail(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)

	// Clear data for clean start
	require.NoError(t, pg.ClearData())

	// Create backend and server
	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)

	require.NoError(t, s.Open(ctx))

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	// Write test data: keys with different versions, tombstones, leases
	_, err = cli.Put(ctx, "/registry/configmaps/ns1/cm1", "value1")
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/registry/configmaps/ns1/cm2", "value2")
	require.NoError(t, err)
	// Overwrite to create version 2
	_, err = cli.Put(ctx, "/registry/configmaps/ns1/cm1", "value1-updated")
	require.NoError(t, err)
	// Delete to create tombstone
	_, err = cli.Delete(ctx, "/registry/configmaps/ns1/cm2")
	require.NoError(t, err)
	// Create a key after delete
	_, err = cli.Put(ctx, "/registry/secrets/ns1/s1", "secret-value")
	require.NoError(t, err)

	// Create a lease with a key
	leaseResp, err := cli.Grant(ctx, 300)
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/registry/leases/ns1/l1", "lease-value", clientv3.WithLease(leaseResp.ID))
	require.NoError(t, err)

	// Get current state for later verification
	getResp, err := cli.Get(ctx, "/registry/", clientv3.WithPrefix())
	require.NoError(t, err)
	originalKeys := make(map[string]string)
	originalMeta := make(map[string]*kvMeta)
	for _, kv := range getResp.Kvs {
		originalKeys[string(kv.Key)] = string(kv.Value)
		originalMeta[string(kv.Key)] = &kvMeta{
			CreateRevision: kv.CreateRevision,
			ModRevision:    kv.ModRevision,
			Version:        kv.Version,
			Lease:          kv.Lease,
		}
	}
	require.NotEmpty(t, originalKeys, "should have written keys")

	// Export snapshot via gRPC (etcdctl snapshot save compatible)
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")

	// Get snapshot directly from backend
	snap, err := backend.GetSnapshot(ctx)
	require.NoError(t, err)
	source := snap.(snapshot.SnapshotSource)

	result, err := snapshot.Export(ctx, source, snapshotPath, snapshot.ExportOptions{
		MemberID: 1,
		RaftTerm: 1,
	})
	require.NoError(t, err)
	snap.Close()

	t.Logf("Exported snapshot: events=%d, leases=%d, minRev=%d, maxRev=%d",
		result.EventCount, result.LeaseCount, result.MinRev, result.MaxRev)

	assert.Greater(t, result.EventCount, int64(0))
	assert.Greater(t, result.LeaseCount, int64(0))

	// Shut down server (also closes backend)
	cli.Close()
	s.Close()

	// Verify snapshot file is readable
	reader, err := snapshot.NewReader(snapshotPath)
	require.NoError(t, err)
	keyCount, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Greater(t, keyCount, int64(0))
	reader.Close()

	// Clear database and restore
	require.NoError(t, pg.ClearData())

	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: true})
	require.NoError(t, restorer.Restore(ctx, snapshotPath))

	// Start a new server and verify data
	backend2, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s2, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend2,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)

	require.NoError(t, s2.Open(ctx))
	defer s2.Close()

	cli2, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	defer cli2.Close()

	// Verify all original keys exist with correct values
	getResp2, err := cli2.Get(ctx, "/registry/", clientv3.WithPrefix())
	require.NoError(t, err)

	restoredKeys := make(map[string]string)
	for _, kv := range getResp2.Kvs {
		restoredKeys[string(kv.Key)] = string(kv.Value)
	}

	assert.Equal(t, originalKeys, restoredKeys, "restored keys should match original keys")

	// Verify metadata (create_revision, mod_revision, version) is preserved
	for _, kv := range getResp2.Kvs {
		orig, ok := originalMeta[string(kv.Key)]
		if !ok {
			continue
		}
		assert.Equal(t, orig.CreateRevision, kv.CreateRevision, "create_revision mismatch for %s", string(kv.Key))
		assert.Equal(t, orig.ModRevision, kv.ModRevision, "mod_revision mismatch for %s", string(kv.Key))
		assert.Equal(t, orig.Version, kv.Version, "version mismatch for %s", string(kv.Key))
		assert.Equal(t, orig.Lease, kv.Lease, "lease mismatch for %s", string(kv.Key))
	}

	// Verify new writes work after restore
	putResp, err := cli2.Put(ctx, "/registry/configmaps/ns1/new-key", "new-value")
	require.NoError(t, err)
	assert.Greater(t, putResp.Header.Revision, result.MaxRev, "new revision should be greater than snapshot max revision")

	// Verify the new key is readable
	getNew, err := cli2.Get(ctx, "/registry/configmaps/ns1/new-key")
	require.NoError(t, err)
	require.Len(t, getNew.Kvs, 1)
	assert.Equal(t, "new-value", string(getNew.Kvs[0].Value))
}

// TestSnapshotRestore_NonEmpty_Fails verifies restore fails without --force on non-empty DB
func TestSnapshotRestore_NonEmpty_Fails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create a simple snapshot file
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Insert some data directly
	_, err = pg.Pool().Exec(ctx, "INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision, version) VALUES (1, 'key1', 'val1', 0, 1, 1, 1)")
	require.NoError(t, err)

	// Restore without force should fail
	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: false})
	err = restorer.Restore(ctx, snapshotPath)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "existing data")
}

// TestSnapshotRestore_Force clears data and succeeds on non-empty DB
func TestSnapshotRestore_Force(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create a snapshot with some data
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())

	kv := createTestKV([]byte("/test/key1"), []byte("value1"), 1, 1, 1)
	require.NoError(t, writer.WriteKey(1, kv, false))
	require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
		ConsistentIndex: 1,
		Term:            1,
	}))
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Insert existing data
	_, err = pg.Pool().Exec(ctx, "INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision, version) VALUES (1, 'old-key', 'old-val', 0, 1, 1, 1)")
	require.NoError(t, err)

	// Restore with force should succeed
	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: true})
	err = restorer.Restore(ctx, snapshotPath)
	require.NoError(t, err)

	// Verify restored data
	var count int
	err = pg.Pool().QueryRow(ctx, "SELECT COUNT(*) FROM kv_events").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count)

	// Verify old data is gone
	var key []byte
	err = pg.Pool().QueryRow(ctx, "SELECT key FROM kv_events LIMIT 1").Scan(&key)
	require.NoError(t, err)
	assert.Equal(t, "/test/key1", string(key))
}

// TestSnapshotRestore_DenormalizedColumns verifies kv_latest has correct denormalized columns
func TestSnapshotRestore_DenormalizedColumns(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create snapshot with specific metadata values
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())

	// Key with version=3 (overwritten twice), lease, specific revisions
	kv := createTestKV([]byte("/test/key1"), []byte("final-value"), 5, 10, 3)
	kv.Lease = 12345
	require.NoError(t, writer.WriteKey(10, kv, false))

	require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
		ConsistentIndex: 10,
		Term:            1,
	}))
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Restore
	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: true})
	require.NoError(t, restorer.Restore(ctx, snapshotPath))

	// Check kv_latest has all denormalized columns
	var (
		key            []byte
		eventID        int64
		revision       int64
		modRevision    int64
		createRevision int64
		leaseID        int64
		version        int64
		eventType      int16
	)
	err = pg.Pool().QueryRow(ctx,
		"SELECT key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type FROM kv_latest WHERE key = $1",
		[]byte("/test/key1"),
	).Scan(&key, &eventID, &revision, &modRevision, &createRevision, &leaseID, &version, &eventType)
	require.NoError(t, err)

	assert.Equal(t, int64(10), revision)
	assert.Equal(t, int64(10), modRevision)
	assert.Equal(t, int64(5), createRevision)
	assert.Equal(t, int64(12345), leaseID)
	assert.Equal(t, int64(3), version)
	assert.Equal(t, int16(0), eventType) // PUT
}

// TestSnapshotRestore_WithTombstones verifies tombstones are handled correctly
func TestSnapshotRestore_WithTombstones(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create snapshot: key put at rev 5, then deleted at rev 10
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())

	// First write the PUT event
	kvPut := createTestKV([]byte("/test/deleted"), []byte("original"), 5, 5, 1)
	require.NoError(t, writer.WriteKey(5, kvPut, false))

	// Then the DELETE tombstone
	kvDel := createTestKV([]byte("/test/deleted"), nil, 5, 10, 0)
	require.NoError(t, writer.WriteKey(10, kvDel, true))

	require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
		ConsistentIndex: 10,
		Term:            1,
	}))
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Restore
	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: true})
	require.NoError(t, restorer.Restore(ctx, snapshotPath))

	// Verify kv_latest has the tombstone with correct event_type
	var eventType int16
	err = pg.Pool().QueryRow(ctx,
		"SELECT event_type FROM kv_latest WHERE key = $1",
		[]byte("/test/deleted"),
	).Scan(&eventType)
	require.NoError(t, err)
	assert.Equal(t, int16(1), eventType, "tombstone should have event_type=1 (DELETE)")
}

// TestSnapshotRestore_RevisionWatermark verifies revision_watermark is updated
func TestSnapshotRestore_RevisionWatermark(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create snapshot at revision 42
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())

	kv := createTestKV([]byte("/test/key"), []byte("value"), 42, 42, 1)
	require.NoError(t, writer.WriteKey(42, kv, false))
	require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
		ConsistentIndex: 42,
		Term:            1,
	}))
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Restore
	restorer := snapshot.NewRestorer(pg.Pool(), snapshot.RestoreOptions{Force: true})
	require.NoError(t, restorer.Restore(ctx, snapshotPath))

	// Verify revision_watermark was updated
	var visibleRevision int64
	err = pg.Pool().QueryRow(ctx, "SELECT visible_revision FROM revision_watermark WHERE id = true").Scan(&visibleRevision)
	require.NoError(t, err)
	assert.Equal(t, int64(42), visibleRevision, "revision_watermark should be set to max revision")

	// Verify revision_seq was updated
	var lastValue int64
	err = pg.Pool().QueryRow(ctx, "SELECT last_value FROM revision_seq").Scan(&lastValue)
	require.NoError(t, err)
	assert.Equal(t, int64(42), lastValue, "revision_seq should be set to max revision")
}

// TestSnapshotRestore_DryRun verifies dry-run doesn't modify the database
func TestSnapshotRestore_DryRun(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	// Create snapshot with data
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.db")
	writer, err := snapshot.NewWriter(snapshotPath)
	require.NoError(t, err)
	require.NoError(t, writer.WriteBackendMeta())

	kv := createTestKV([]byte("/test/key"), []byte("value"), 1, 1, 1)
	require.NoError(t, writer.WriteKey(1, kv, false))
	require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
		ConsistentIndex: 1,
		Term:            1,
	}))
	require.NoError(t, writer.Commit())
	require.NoError(t, writer.Close())

	// Dry-run should not modify DB
	restorer := snapshot.NewRestorer(nil, snapshot.RestoreOptions{DryRun: true})
	require.NoError(t, restorer.Restore(ctx, snapshotPath))

	// DB should still be empty
	var count int
	err = pg.Pool().QueryRow(ctx, "SELECT COUNT(*) FROM kv_events").Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 0, count, "dry-run should not insert data")
}

// TestSnapshotVerify verifies the verify command validates snapshot structure
func TestSnapshotVerify(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	t.Run("ValidSnapshot", func(t *testing.T) {
		snapshotPath := filepath.Join(t.TempDir(), "valid.db")
		writer, err := snapshot.NewWriter(snapshotPath)
		require.NoError(t, err)
		require.NoError(t, writer.WriteBackendMeta())

		kv := createTestKV([]byte("/key1"), []byte("val1"), 1, 1, 1)
		require.NoError(t, writer.WriteKey(1, kv, false))
		require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{
			ConsistentIndex: 1,
			Term:            1,
		}))
		require.NoError(t, writer.Commit())
		require.NoError(t, writer.Close())

		// Verify it can be read and iterated
		reader, err := snapshot.NewReader(snapshotPath)
		require.NoError(t, err)
		defer reader.Close()

		count, err := reader.GetKeyCount()
		require.NoError(t, err)
		assert.Equal(t, int64(1), count)

		meta, err := reader.GetMetadata()
		require.NoError(t, err)
		assert.Equal(t, uint64(1), meta.ConsistentIndex)
	})

	t.Run("EmptySnapshot", func(t *testing.T) {
		snapshotPath := filepath.Join(t.TempDir(), "empty.db")
		writer, err := snapshot.NewWriter(snapshotPath)
		require.NoError(t, err)
		require.NoError(t, writer.WriteBackendMeta())
		require.NoError(t, writer.WriteMetadata(&snapshot.SnapshotMetadata{}))
		require.NoError(t, writer.Commit())
		require.NoError(t, writer.Close())

		reader, err := snapshot.NewReader(snapshotPath)
		require.NoError(t, err)
		defer reader.Close()

		count, err := reader.GetKeyCount()
		require.NoError(t, err)
		assert.Equal(t, int64(0), count)
	})
}

// kvMeta stores metadata about a key-value entry for comparison
type kvMeta struct {
	CreateRevision int64
	ModRevision    int64
	Version        int64
	Lease          int64
}

// TestSnapshotRestore_GRPC tests the gRPC-based restore path:
// write data → export snapshot → restore via gRPC → verify data
func TestSnapshotRestore_GRPC(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)

	// Clear data for clean start
	require.NoError(t, pg.ClearData())

	// Create backend and server
	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	// Write some test data
	_, err = cli.Put(ctx, "/grpc-restore/key1", "value1")
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/grpc-restore/key2", "value2")
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/grpc-restore/key3", "value3")
	require.NoError(t, err)

	// Export snapshot
	snapshotPath := filepath.Join(t.TempDir(), "grpc-restore.db")
	snap, err := backend.GetSnapshot(ctx)
	require.NoError(t, err)
	source := snap.(snapshot.SnapshotSource)
	_, err = snapshot.Export(ctx, source, snapshotPath, snapshot.ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)
	snap.Close()

	// Write additional data that should be wiped by restore
	_, err = cli.Put(ctx, "/grpc-restore/key4", "should-disappear")
	require.NoError(t, err)

	// Restore via gRPC using the RestoreService
	conn, err := grpc.NewClient("127.0.0.1:3379",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer conn.Close()

	restoreClient := pb.NewRestoreServiceClient(conn)
	stream, err := restoreClient.Restore(ctx)
	require.NoError(t, err)

	// Send metadata
	err = stream.Send(&pb.RestoreRequest{
		Payload: &pb.RestoreRequest_Metadata{
			Metadata: &pb.RestoreMetadata{Force: true},
		},
	})
	require.NoError(t, err)

	// Stream the snapshot file
	f, err := os.Open(snapshotPath)
	require.NoError(t, err)
	buf := make([]byte, 32*1024)
	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			err = stream.Send(&pb.RestoreRequest{
				Payload: &pb.RestoreRequest_Chunk{Chunk: buf[:n]},
			})
			require.NoError(t, err)
		}
		if readErr != nil {
			break
		}
	}
	f.Close()

	resp, err := stream.CloseAndRecv()
	require.NoError(t, err)
	assert.Equal(t, int64(3), resp.KeyCount, "should have 3 keys (not 4)")
	assert.True(t, resp.MaxRevision > 0)
	t.Logf("gRPC restore: keys=%d leases=%d rev=%d-%d", resp.KeyCount, resp.LeaseCount, resp.MinRevision, resp.MaxRevision)

	// Verify the server is operational after restore
	// key4 should NOT exist (it was written after snapshot)
	getResp, err := cli.Get(ctx, "/grpc-restore/key4")
	require.NoError(t, err)
	assert.Empty(t, getResp.Kvs, "key4 should not exist after restore")

	// key1-3 should exist
	getResp, err = cli.Get(ctx, "/grpc-restore/", clientv3.WithPrefix())
	require.NoError(t, err)
	assert.Len(t, getResp.Kvs, 3)

	// Verify new writes work after restore
	_, err = cli.Put(ctx, "/grpc-restore/post-restore", "new-value")
	require.NoError(t, err)

	getResp, err = cli.Get(ctx, "/grpc-restore/post-restore")
	require.NoError(t, err)
	require.Len(t, getResp.Kvs, 1)
	assert.Equal(t, "new-value", string(getResp.Kvs[0].Value))

	cli.Close()
	s.Close()
}

// TestSnapshotRestore_GRPC_NonEmpty_Fails verifies gRPC restore fails without force on non-empty DB
func TestSnapshotRestore_GRPC_NonEmpty_Fails(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))
	defer s.Close()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	defer cli.Close()

	// Write data and export a snapshot
	_, err = cli.Put(ctx, "/grpc-noforce/key1", "value1")
	require.NoError(t, err)

	snapshotPath := filepath.Join(t.TempDir(), "grpc-noforce.db")
	snap, err := backend.GetSnapshot(ctx)
	require.NoError(t, err)
	source := snap.(snapshot.SnapshotSource)
	_, err = snapshot.Export(ctx, source, snapshotPath, snapshot.ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)
	snap.Close()

	// Try to restore without force — should fail because DB has data
	conn, err := grpc.NewClient("127.0.0.1:3379",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer conn.Close()

	err = sendGRPCRestore(ctx, conn, snapshotPath, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "existing data")
}

// TestSnapshotRestore_GRPC_WithTombstonesAndLeases verifies gRPC restore handles
// tombstones and leases correctly, including denormalized column verification.
func TestSnapshotRestore_GRPC_WithTombstonesAndLeases(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	// Create a lease
	leaseResp, err := cli.Grant(ctx, 600) // 10 min TTL
	require.NoError(t, err)

	// Write data: key with lease, key without lease, key to delete
	_, err = cli.Put(ctx, "/grpc-full/leased-key", "leased-value", clientv3.WithLease(leaseResp.ID))
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/grpc-full/normal-key", "normal-value")
	require.NoError(t, err)
	_, err = cli.Put(ctx, "/grpc-full/deleted-key", "will-be-deleted")
	require.NoError(t, err)

	// Update a key to get version > 1
	_, err = cli.Put(ctx, "/grpc-full/normal-key", "updated-value")
	require.NoError(t, err)

	// Delete a key to create a tombstone
	_, err = cli.Delete(ctx, "/grpc-full/deleted-key")
	require.NoError(t, err)

	// Export snapshot
	snapshotPath := filepath.Join(t.TempDir(), "grpc-full.db")
	snap, err := backend.GetSnapshot(ctx)
	require.NoError(t, err)
	source := snap.(snapshot.SnapshotSource)
	result, err := snapshot.Export(ctx, source, snapshotPath, snapshot.ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)
	snap.Close()
	t.Logf("Exported: events=%d leases=%d", result.EventCount, result.LeaseCount)

	// Shut down server
	cli.Close()
	s.Close()

	// Clear data
	require.NoError(t, pg.ClearData())

	// Start fresh server
	backend2, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s2, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend2,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)
	require.NoError(t, s2.Open(ctx))
	defer s2.Close()

	// Restore via gRPC
	conn, err := grpc.NewClient("127.0.0.1:3379",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer conn.Close()

	err = sendGRPCRestore(ctx, conn, snapshotPath, true)
	require.NoError(t, err)

	// Verify via etcd client
	cli2, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	defer cli2.Close()

	// normal-key should exist with updated value
	getResp, err := cli2.Get(ctx, "/grpc-full/normal-key")
	require.NoError(t, err)
	require.Len(t, getResp.Kvs, 1)
	assert.Equal(t, "updated-value", string(getResp.Kvs[0].Value))
	assert.Equal(t, int64(2), getResp.Kvs[0].Version, "version should be 2 (created + updated)")

	// leased-key should exist
	getResp, err = cli2.Get(ctx, "/grpc-full/leased-key")
	require.NoError(t, err)
	require.Len(t, getResp.Kvs, 1)
	assert.Equal(t, "leased-value", string(getResp.Kvs[0].Value))
	assert.Equal(t, int64(leaseResp.ID), getResp.Kvs[0].Lease, "lease ID should be preserved")

	// deleted-key should NOT exist (tombstone means key is deleted)
	getResp, err = cli2.Get(ctx, "/grpc-full/deleted-key")
	require.NoError(t, err)
	assert.Empty(t, getResp.Kvs, "deleted key should not be returned by Get")

	// Verify denormalized columns in kv_latest via direct DB query
	var (
		eventType int16
		version   int64
	)
	err = pg.Pool().QueryRow(ctx,
		"SELECT event_type, version FROM kv_latest WHERE key = $1",
		[]byte("/grpc-full/normal-key"),
	).Scan(&eventType, &version)
	require.NoError(t, err)
	assert.Equal(t, int16(0), eventType, "normal key should have event_type=0 (PUT)")
	assert.Equal(t, int64(2), version, "version should be 2")

	// Verify new writes work after gRPC restore
	_, err = cli2.Put(ctx, "/grpc-full/post-restore", "works")
	require.NoError(t, err)
	getResp, err = cli2.Get(ctx, "/grpc-full/post-restore")
	require.NoError(t, err)
	require.Len(t, getResp.Kvs, 1)
	assert.Equal(t, "works", string(getResp.Kvs[0].Value))
}

// TestSnapshotRestore_GRPC_NoMetadata verifies gRPC restore fails when no metadata is sent
func TestSnapshotRestore_GRPC_NoMetadata(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping snapshot test in etcd mode")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              backend,
		MaxWatchBatchSize:    1,
		CacheDir:             "",
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))
	defer s.Close()

	conn, err := grpc.NewClient("127.0.0.1:3379",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer conn.Close()

	restoreClient := pb.NewRestoreServiceClient(conn)
	stream, err := restoreClient.Restore(ctx)
	require.NoError(t, err)

	// Send a chunk directly without metadata first
	err = stream.Send(&pb.RestoreRequest{
		Payload: &pb.RestoreRequest_Chunk{Chunk: []byte("not a snapshot")},
	})
	require.NoError(t, err)

	_, err = stream.CloseAndRecv()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "metadata")
}

// sendGRPCRestore is a helper that streams a snapshot file to the gRPC restore endpoint.
func sendGRPCRestore(ctx context.Context, conn *grpc.ClientConn, snapshotPath string, force bool) error {
	restoreClient := pb.NewRestoreServiceClient(conn)
	stream, err := restoreClient.Restore(ctx)
	if err != nil {
		return fmt.Errorf("failed to create restore stream: %w", err)
	}

	// Send metadata
	if err := stream.Send(&pb.RestoreRequest{
		Payload: &pb.RestoreRequest_Metadata{
			Metadata: &pb.RestoreMetadata{Force: force},
		},
	}); err != nil {
		return fmt.Errorf("failed to send metadata: %w", err)
	}

	// Stream file
	f, err := os.Open(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to open snapshot: %w", err)
	}
	defer f.Close()

	buf := make([]byte, 32*1024)
	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			if err := stream.Send(&pb.RestoreRequest{
				Payload: &pb.RestoreRequest_Chunk{Chunk: buf[:n]},
			}); err != nil {
				return fmt.Errorf("failed to send chunk: %w", err)
			}
		}
		if readErr != nil {
			break
		}
	}

	_, err = stream.CloseAndRecv()
	return err
}

// createTestKV creates an mvccpb.KeyValue for testing
func createTestKV(key, value []byte, createRev, modRev, version int64) *mvccpb.KeyValue {
	return &mvccpb.KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: createRev,
		ModRevision:    modRev,
		Version:        version,
	}
}
