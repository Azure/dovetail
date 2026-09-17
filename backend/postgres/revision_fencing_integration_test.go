// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/server"
)

// These passing LegacyUnsafe tests reproduce bugs, not fencing guarantees.
// Convert them to safety assertions when fencing is implemented. Sequencers
// never start workers; this does not exercise actual cluster leader election.
func TestRevisionFencingLegacyUnsafe_ReinitializeReusesAllocationAndAllowsLateOverwrite(t *testing.T) {
	for _, pipelined := range []bool{false, true} {
		for _, track := range []bool{false, true} {
			t.Run(fmt.Sprintf("pipelined=%t/track_live_transitions=%t", pipelined, track), func(t *testing.T) {
				b, pool, prefix := postgres.NewRevisionFencingTestBackend(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				key := []byte(prefix + "K")
				a := server.NewRevisionSequencer(pool, "A")
				require.NoError(t, a.Initialize(ctx))
				require.Equal(t, int64(1), a.SafeRevision())
				require.Equal(t, int64(100001), a.Snapshot().UpperBound)
				seedTx := revisionFencingBegin(t, ctx, b, pipelined)
				seedReq := revisionFencingRequest(t, ctx, seedTx, a, key, "seed", track, nil, 2)
				revisionFencingCommit(t, ctx, seedTx, seedReq)
				a.MarkComplete(2)
				seed := revisionFencingLatest(t, ctx, pool, key)

				newOwner := server.NewRevisionSequencer(pool, "B")
				require.NoError(t, newOwner.Initialize(ctx))
				require.Equal(t, int64(2), newOwner.SafeRevision())
				beforeSequence := revisionFencingScalar(t, ctx, pool, `SELECT last_value FROM revision_seq`)
				require.Equal(t, int64(200001), beforeSequence)

				// Retain the preread and allocated request before CommitBatch. No
				// mutation locks are held; pipelined mode has not sent BEGIN yet.
				oldTx := revisionFencingBegin(t, ctx, b, pipelined)
				oldReq := revisionFencingRequest(t, ctx, oldTx, a, key, "old", track, &seed, 3)
				require.NoError(t, newOwner.ReInitialize(ctx))
				afterSequence := revisionFencingScalar(t, ctx, pool, `SELECT last_value FROM revision_seq`)
				require.Equal(t, int64(100002), afterSequence)
				require.Less(t, afterSequence, beforeSequence)
				require.Equal(t, int64(2), newOwner.Snapshot().NextRevision)
				require.Equal(t, int64(2), newOwner.SafeRevision())

				newTx := revisionFencingBegin(t, ctx, b, pipelined)
				newReq := revisionFencingRequest(t, ctx, newTx, newOwner, key, "new3", track, &seed, 3)
				require.Equal(t, oldReq.Events[0].Revision, newReq.Events[0].Revision, "different owners reuse revision 3")
				revisionFencingCommit(t, ctx, newTx, newReq)
				newOwner.MarkComplete(3)
				new3 := revisionFencingLatest(t, ctx, pool, key)
				newerTx := revisionFencingBegin(t, ctx, b, pipelined)
				newerReq := revisionFencingRequest(t, ctx, newerTx, newOwner, key, "new4", track, &new3, 4)
				revisionFencingCommit(t, ctx, newerTx, newerReq)
				newOwner.MarkComplete(4)
				new4 := revisionFencingLatest(t, ctx, pool, key)
				require.Equal(t, "new4", string(new4.Value))
				require.Equal(t, int64(4), new4.Revision)
				require.Equal(t, int64(3), new4.Version)
				require.Equal(t, new3.EventID, new4.PrevEventID)
				require.Equal(t, int64(4), newOwner.SafeRevision())
				require.Equal(t, int64(2), a.SafeRevision())

				result, err := oldTx.CommitBatch(ctx, oldReq)
				require.NoError(t, err, "legacy unsafe: unfenced old request still commits")
				if tx, ok := oldTx.(backend.PipelinedTxn); ok {
					defer tx.Release()
				}
				require.Equal(t, int64(3), result.MaxRevision)
				if track {
					require.Equal(t, []backend.LiveTransition{{Revision: 3, Key: key, WasLive: true, IsLive: true}}, result.LiveTransitions)
				} else {
					require.Empty(t, result.LiveTransitions)
				}
				late := revisionFencingLatest(t, ctx, pool, key)
				require.Equal(t, "old", string(late.Value))
				require.Equal(t, int64(3), late.Revision)
				require.Equal(t, int64(3), late.ModRevision)
				require.Equal(t, int64(2), late.CreateRevision)
				require.Equal(t, int64(2), late.Version)
				require.Equal(t, seed.EventID, late.PrevEventID)
				require.NotEqual(t, new3.EventID, late.EventID)
				require.Equal(t, int64(4), revisionFencingScalar(t, ctx, pool, `SELECT MAX(revision) FROM kv_events`))
				require.Equal(t, int64(4), revisionFencingScalar(t, ctx, pool, `SELECT COUNT(*) FROM kv_events`))
				require.Equal(t, int64(2), revisionFencingScalar(t, ctx, pool, `SELECT COUNT(DISTINCT event_id) FROM kv_events WHERE revision = 3`))
				require.Equal(t, int64(4), newOwner.SafeRevision())
				t.Logf("P1-01 legacy unsafe: sequence=%d->%d duplicate_revision=%d latest=%d->%d version=%d->%d safe_B=%d old_event_id=%d new_event_id=%d",
					beforeSequence, afterSequence, oldReq.Events[0].Revision, new4.Revision, late.Revision, new4.Version, late.Version, newOwner.SafeRevision(), late.EventID, new3.EventID)
				a.MarkComplete(3)
				require.Equal(t, int64(3), a.SafeRevision())
			})
		}
	}
}

func TestRevisionFencingLegacyUnsafe_FollowerInitializePublishesOutstandingRevision(t *testing.T) {
	for _, pipelined := range []bool{false, true} {
		for _, track := range []bool{false, true} {
			t.Run(fmt.Sprintf("pipelined=%t/track_live_transitions=%t", pipelined, track), func(t *testing.T) {
				b, pool, prefix := postgres.NewRevisionFencingTestBackend(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				key := []byte(prefix + "K")
				bootstrap := server.NewRevisionSequencer(pool, "bootstrap")
				require.NoError(t, bootstrap.Initialize(ctx))
				seedTx := revisionFencingBegin(t, ctx, b, pipelined)
				seedReq := revisionFencingRequest(t, ctx, seedTx, bootstrap, key, "seed", track, nil, 2)
				revisionFencingCommit(t, ctx, seedTx, seedReq)
				bootstrap.MarkComplete(2)
				seed := revisionFencingLatest(t, ctx, pool, key)
				leader := server.NewRevisionSequencer(pool, "L")
				require.NoError(t, leader.Initialize(ctx))
				require.Equal(t, int64(2), revisionFencingScalar(t, ctx, pool, `SELECT visible_revision FROM revision_watermark WHERE id = true`))
				oldTx := revisionFencingBegin(t, ctx, b, pipelined)
				oldReq := revisionFencingRequest(t, ctx, oldTx, leader, key, "old", track, &seed, 3)
				highTx := revisionFencingBegin(t, ctx, b, pipelined)
				highReq := revisionFencingRequest(t, ctx, highTx, leader, []byte(prefix+"OTHER"), "high", track, nil, 4)
				revisionFencingCommit(t, ctx, highTx, highReq)
				leader.MarkComplete(4)
				require.Equal(t, int64(2), leader.SafeRevision())
				require.Equal(t, int64(2), revisionFencingScalar(t, ctx, pool, `SELECT visible_revision FROM revision_watermark WHERE id = true`))
				require.Equal(t, int64(4), revisionFencingScalar(t, ctx, pool, `SELECT MAX(revision) FROM kv_events`))
				require.Zero(t, revisionFencingScalar(t, ctx, pool, `SELECT COUNT(*) FROM kv_events WHERE revision = 3`))
				allocation := leader.Snapshot()
				retainedEvent := oldReq.Events[0]

				// Initialize alone publishes MAX(events), even in follower mode.
				follower := server.NewRevisionSequencer(pool, "F")
				require.NoError(t, follower.Initialize(ctx))
				require.False(t, follower.IsLeader())
				require.Equal(t, int64(4), follower.SafeRevision())
				require.Equal(t, int64(4), revisionFencingScalar(t, ctx, pool, `SELECT visible_revision FROM revision_watermark WHERE id = true`))
				require.Equal(t, int64(2), leader.SafeRevision())
				require.Equal(t, allocation, leader.Snapshot())
				require.Equal(t, retainedEvent, oldReq.Events[0])
				require.NoError(t, follower.WaitForRevision(ctx, 3))
				require.Zero(t, revisionFencingScalar(t, ctx, pool, `SELECT COUNT(*) FROM kv_events WHERE revision = 3`))

				result, err := oldTx.CommitBatch(ctx, oldReq)
				require.NoError(t, err)
				if tx, ok := oldTx.(backend.PipelinedTxn); ok {
					defer tx.Release()
				}
				require.Equal(t, int64(3), result.MaxRevision)
				late := revisionFencingLatest(t, ctx, pool, key)
				require.Equal(t, "old", string(late.Value))
				require.Equal(t, int64(3), late.Revision)
				require.Equal(t, seed.EventID, late.PrevEventID)
				require.Equal(t, int64(1), revisionFencingScalar(t, ctx, pool, `SELECT COUNT(*) FROM kv_events WHERE revision = 3`))
				require.Less(t, late.Revision, follower.SafeRevision())
				require.Equal(t, int64(2), leader.SafeRevision())
				t.Logf("P1-03 legacy unsafe: outstanding=%d max_events=4 durable=2->4 safe_L=%d safe_F=%d late_event_id=%d",
					oldReq.Events[0].Revision, leader.SafeRevision(), follower.SafeRevision(), late.EventID)
				leader.MarkComplete(3)
				require.Equal(t, int64(4), leader.SafeRevision())
			})
		}
	}
}

func revisionFencingBegin(t *testing.T, ctx context.Context, b *postgres.Backend, pipelined bool) backend.Txn {
	t.Helper()
	var tx backend.Txn
	var err error
	if pipelined {
		tx, err = b.BeginPipelined(ctx)
	} else {
		tx, err = b.Begin(ctx)
	}
	if tx != nil {
		t.Cleanup(func() {
			_ = tx.Rollback()
			if pipeline, ok := tx.(backend.PipelinedTxn); ok {
				pipeline.Release()
			}
		})
	}
	require.NoError(t, err)
	return tx
}

func revisionFencingRequest(t *testing.T, ctx context.Context, tx backend.Txn, seq *server.RevisionSequencer, key []byte, value string, track bool, prior *backend.Event, wantRevision int64) *backend.CommitBatchRequest {
	t.Helper()
	latest, err := tx.BatchGetLatestEvents(ctx, [][]byte{key})
	require.NoError(t, err)
	if prior == nil {
		require.Empty(t, latest)
	} else {
		require.Equal(t, prior, latest[string(key)])
	}
	start, count, end, err := seq.AllocateRevisions(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, wantRevision, start)
	require.Equal(t, 1, count)
	require.Equal(t, start, end)
	event := backend.EventWrite{Key: key, Value: []byte(value), Revision: start, ModRevision: start, CreateRevision: start, Version: 1}
	if previous := latest[string(key)]; previous != nil {
		event.CreateRevision = previous.CreateRevision
		event.Version = previous.Version + 1
		event.PrevEventID = previous.EventID
	}
	return &backend.CommitBatchRequest{Events: []backend.EventWrite{event}, TrackLiveTransitions: track}
}

func revisionFencingCommit(t *testing.T, ctx context.Context, tx backend.Txn, req *backend.CommitBatchRequest) {
	t.Helper()
	defer tx.Rollback()
	result, err := tx.CommitBatch(ctx, req)
	require.NoError(t, err)
	if pipelined, ok := tx.(backend.PipelinedTxn); ok {
		defer pipelined.Release()
	}
	require.Equal(t, req.Events[0].Revision, result.MaxRevision)
}

func revisionFencingLatest(t *testing.T, ctx context.Context, pool *pgxpool.Pool, key []byte) backend.Event {
	t.Helper()
	var event backend.Event
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT l.event_id, l.revision, l.key, e.value, l.event_type, COALESCE(l.lease_id, 0),
		       l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
		FROM kv_latest l JOIN kv_events e ON e.event_id = l.event_id AND e.revision = l.revision
		WHERE l.key = $1`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID))
	return event
}

func revisionFencingScalar(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string) int64 {
	t.Helper()
	var value int64
	require.NoError(t, pool.QueryRow(ctx, query).Scan(&value))
	return value
}
