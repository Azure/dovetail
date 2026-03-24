package server

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	// watchFlushTickerInterval is how often the watch response loop flushes
	// accumulated events to the client, even if the batch is not full.
	watchFlushTickerInterval = 250 * time.Millisecond

	// defaultWatchSyncTimeout is the default maximum time to wait for peer instances
	// to acknowledge a new watch pattern before sending the Created response.
	// Fail-open: if peers don't ack in time, the watch proceeds with a warning.
	defaultWatchSyncTimeout = 2 * time.Second
)

// watchHeaderRevision computes the correct Header.Revision for a watch response
// containing events. It returns the maximum ModRevision across all events in the
// batch, matching etcd's synced watcher notify() behavior where the header revision
// equals the transaction revision (i.e., the highest event revision in the batch).
//
// Previously this function also accepted a safeRevision parameter and returned
// max(safeRevision, max(event.ModRevision)). That caused a race: SafeRevision()
// was sampled live at send time in stream(), but pollEvents() scanned up to a
// potentially earlier SafeRevision captured at poll start. The gap allowed the
// header to promise delivery of revisions that hadn't been polled yet — the root
// cause of kube-apiserver "cache consistency check failed" errors at scale.
//
// In multi-instance mode, events from other instances may have ModRevisions higher
// than the local SafeRevision. Since this function returns max(event.ModRevision),
// the etcd contract Header.Revision >= max(event.Kv.ModRevision) is satisfied
// naturally.
//
// This function should only be called for event-bearing responses (len(events) > 0).
// Progress notifications and control messages use SafeRevision() directly.
func watchHeaderRevision(events []*mvccpb.Event) int64 {
	var rev int64
	for _, evt := range events {
		if evt.Kv != nil && evt.Kv.ModRevision > rev {
			rev = evt.Kv.ModRevision
		}
	}
	return rev
}

// logWatchEventAudit emits a structured DEBUG-level audit log for each batch
// of events sent to a watch client.
func logWatchEventAudit(ctx context.Context, watchID int64, headerRevision int64, batch []*mvccpb.Event, safeRev int64, maxCommittedRev int64, sendSite string) {
	if len(batch) == 0 {
		return
	}

	if !logger.IsDebug() {
		return
	}

	var batchMinRev, batchMaxRev int64
	batchMinRev = batch[0].Kv.ModRevision
	batchMaxRev = batch[0].Kv.ModRevision
	for _, e := range batch[1:] {
		if e.Kv.ModRevision < batchMinRev {
			batchMinRev = e.Kv.ModRevision
		}
		if e.Kv.ModRevision > batchMaxRev {
			batchMaxRev = e.Kv.ModRevision
		}
	}

	logger.DebugContext(ctx, "watch_event_audit",
		"watchID", watchID,
		"headerRevision", headerRevision,
		"batchMinRev", batchMinRev,
		"batchMaxRev", batchMaxRev,
		"eventCount", len(batch),
		"safeRevision", safeRev,
		"maxCommittedRevision", maxCommittedRev,
		"sendSite", sendSite,
	)
}

// Watch watches for events happening or that have happened. Both input and output
// are streams; the input stream is for creating and canceling watchers and the output
// stream sends events. One watch Server can watch on multiple key ranges, streaming events
// for several watches at once. The entire event history can be watched starting from the
// last compaction revision.
func (s *Server) Watch(w etcdserverpb.Watch_WatchServer) error {
	s.activeWatchStreams.Add(1)
	defer s.activeWatchStreams.Add(-1)
	s.watch(w)
	return nil
}

// minLastDeliveredRevision returns the minimum lastDeliveredRevision across all
// active watchers on this gRPC stream. This is the safe revision for a
// ProgressRequest response (WatchID = InvalidWatchID) which broadcasts to all
// substreams in the etcd client — each watcher advances its nextRev to
// Header.Revision+1, so overshooting would cause event loss on reconnection.
//
// If there are no active watchers, returns SafeRevision() as a safe fallback
// (there are no watchers to overshoot).
func (s *Server) minLastDeliveredRevision(activeWatches map[int64]bool, mu *sync.RWMutex) int64 {
	mu.RLock()
	defer mu.RUnlock()

	var minRev int64
	first := true
	for watchID := range activeWatches {
		wi := s.broadcaster.Get(watchID)
		if wi == nil {
			continue
		}
		rev := wi.LastDeliveredRevision()
		if first || rev < minRev {
			minRev = rev
			first = false
		}
	}
	if first {
		// No active watchers — use SafeRevision as fallback.
		return s.store.SafeRevision()
	}
	return minRev
}

func (s *Server) watch(w etcdserverpb.Watch_WatchServer) {
	// Track all active watches on this stream
	activeWatches := make(map[int64]bool)
	var activeWatchesMu sync.RWMutex

	for {

		req, err := w.Recv()

		if err != nil {
			if status.Code(err) == codes.Canceled {
				// Clean up all active watches on stream close
				activeWatchesMu.RLock()
				watchIDs := make([]int64, 0, len(activeWatches))
				for watchID := range activeWatches {
					watchIDs = append(watchIDs, watchID)
				}
				activeWatchesMu.RUnlock()
				for _, watchID := range watchIDs {
					s.broadcaster.Unregister(watchID)
				}
				return
			}

			logger.ErrorContext(w.Context(), "Failed to recv watch request", "error", err.Error())
			// Clean up all active watches on error
			activeWatchesMu.RLock()
			watchIDs := make([]int64, 0, len(activeWatches))
			for watchID := range activeWatches {
				watchIDs = append(watchIDs, watchID)
			}
			activeWatchesMu.RUnlock()
			for _, watchID := range watchIDs {
				s.broadcaster.Unregister(watchID)
			}
			return
		}

		var watchID int64
		switch t := req.RequestUnion.(type) {
		case *etcdserverpb.WatchRequest_CreateRequest:
			if t.CreateRequest.WatchId != clientv3.AutoWatchID {
				return
			}

			// Register the watch pattern in the registry for write-time indexing.
			// This enables efficient watch scanning by writing matching events to dedicated indexes.
			// version > 0 means a new pattern was created; version == 0 means refcount increment.
			var patternVersion int64
			if len(t.CreateRequest.RangeEnd) == 0 {
				// Single key watch (exact match)
				patternVersion = s.store.RegisterExactWatch(t.CreateRequest.Key)
			} else {
				// Check if this is a prefix watch (rangeEnd = key + 1 in last byte)
				isPrefix := len(t.CreateRequest.Key) > 0 &&
					len(t.CreateRequest.RangeEnd) == len(t.CreateRequest.Key) &&
					bytes.Equal(t.CreateRequest.RangeEnd[:len(t.CreateRequest.RangeEnd)-1], t.CreateRequest.Key[:len(t.CreateRequest.Key)-1]) &&
					t.CreateRequest.RangeEnd[len(t.CreateRequest.RangeEnd)-1] == t.CreateRequest.Key[len(t.CreateRequest.Key)-1]+1

				if isPrefix {
					// This is a prefix watch
					patternVersion = s.store.RegisterPrefixWatch(t.CreateRequest.Key)
				} else {
					// This is a range watch [start, end)
					patternVersion = s.store.RegisterRangeWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
				}
			}

			// Wait for peer instances to acknowledge the new pattern before
			// sending the Created response. This prevents a race where an event
			// arrives at a peer that hasn't yet loaded the new watch pattern.
			// Skipped when patternVersion == 0 (refcount increment — peers already know).
			if patternVersion > 0 {
				syncTimeout := s.opts.WatchSyncTimeout
				if syncTimeout <= 0 {
					syncTimeout = defaultWatchSyncTimeout
				}
				wr := s.store.(*Store).watchRegistry
				wr.WaitForPeerAck(w.Context(), patternVersion, syncTimeout)
			}

			// Convert etcd filters to mvccpb filters.
			filters := parseWatchFilters(t.CreateRequest.Filters)

			startRev := t.CreateRequest.StartRevision
			if startRev == 0 {
				// Use SafeRevision so the watcher's lastDeliveredRevision doesn't
				// start ahead of the watermark, which would block pollEvents until
				// the watermark catches up to MaxCommittedRevision under load.
				startRev = s.store.SafeRevision() + 1
			}

			watchID = s.broadcaster.RegisterWithFilter(
				startRev,
				t.CreateRequest.Key,
				t.CreateRequest.RangeEnd,
				t.CreateRequest.PrevKv,
				t.CreateRequest.ProgressNotify,
				filters,
			)

			// Attach the gRPC client address to the watcher for health stats.
			if p, ok := peer.FromContext(w.Context()); ok {
				if wi := s.broadcaster.Get(watchID); wi != nil {
					wi.SetClientAddr(p.Addr.String())
				}
			}

			logger.InfoContext(w.Context(), "New watch created",
				"watchID", watchID,
				"key", string(t.CreateRequest.Key),
				"end", string(t.CreateRequest.RangeEnd),
				"prevKv", t.CreateRequest.PrevKv,
				"startRevision", t.CreateRequest.StartRevision,
				"resolvedStartRev", startRev,
				"safeRevision", s.store.SafeRevision(),
				"maxCommittedRevision", s.store.Revision(),
				"progressNotify", t.CreateRequest.ProgressNotify,
				"fragment", t.CreateRequest.Fragment,
				"filters", len(t.CreateRequest.Filters),
				"instanceID", s.store.(*Store).watchRegistry.GetInstanceID())

			response := &etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: s.store.SafeRevision(),
				},
				WatchId: watchID,
				Created: true,
			}
			s.setCommonHeaders(response.Header)
			if err := w.Send(response); err != nil {
				logger.ErrorContext(w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
				s.broadcaster.Unregister(watchID)
				s.unregisterWatchPattern(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
				return
			}

			if t.CreateRequest.StartRevision != 0 {
				if t.CreateRequest.StartRevision > 0 && t.CreateRequest.StartRevision < s.store.CompactedRevision() {
					response := etcdserverpb.WatchResponse{
						Header:          &etcdserverpb.ResponseHeader{},
						WatchId:         watchID,
						CompactRevision: s.store.CompactedRevision(),
						Canceled:        true,
						CancelReason:    rpctypes.ErrGRPCCompacted.Error(),
					}
					s.setCommonHeaders(response.Header)
					if err := w.Send(&response); err != nil {
						logger.ErrorContext(w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
					}

					// Clean up the watch registration since we're not starting stream()
					s.broadcaster.Unregister(watchID)
					s.unregisterWatchPattern(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
					return
				}

				// Note: Historical events will be delivered by the broadcaster
				// based on the startRev filter we passed to RegisterWithFilter
				// This prevents duplicate event delivery
			}

			activeWatchesMu.Lock()
			activeWatches[watchID] = true
			activeWatchesMu.Unlock()
			go s.stream(w.Context(), watchID, w, t, activeWatches, &activeWatchesMu)

		case *etcdserverpb.WatchRequest_CancelRequest:
			if logger.IsDebug() {
				logger.DebugContext(w.Context(), "Watch cancel request", "watchID", t.CancelRequest.WatchId)
			}
			if err := w.Send(&etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: s.store.SafeRevision(),
				},
				Canceled:     true,
				CancelReason: rpctypes.ErrGRPCWatchCanceled.Error(),
				WatchId:      t.CancelRequest.WatchId,
			}); err != nil && !clientv3.IsConnCanceled(err) {
				logger.ErrorContext(w.Context(), "Failed watch cancel", "watchID", t.CancelRequest.WatchId, "error", err)
			}

			s.broadcaster.Unregister(t.CancelRequest.WatchId)
			activeWatchesMu.Lock()
			delete(activeWatches, t.CancelRequest.WatchId)
			activeWatchesMu.Unlock()
		case *etcdserverpb.WatchRequest_ProgressRequest:
			// Use the minimum lastDeliveredRevision across all active watchers
			// on this gRPC stream. This mirrors etcd's progressIfSync() which
			// only sends a progress notification when ALL watchers are synced
			// through the store's current revision. Using SafeRevision() here
			// would race: pollEvents() may not have scanned up to SafeRevision
			// yet, so the progress header would promise delivery of revisions
			// that haven't been polled — causing kube-apiserver watchCache to
			// advance its resourceVersion past events it hasn't received.
			progressRev := s.minLastDeliveredRevision(activeWatches, &activeWatchesMu)
			if err := w.Send(&etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: progressRev,
				},
				WatchId: int64(clientv3.InvalidWatchID),
			}); err != nil && !clientv3.IsConnCanceled(err) {
				logger.ErrorContext(w.Context(), "Failed watch progress", "watchID", watchID, "error", err)
				return
			}
		}
	}
}

func (s *Server) stream(ctx context.Context, watchID int64, w etcdserverpb.Watch_WatchServer, t *etcdserverpb.WatchRequest_CreateRequest, activeWatches map[int64]bool, activeWatchesMu *sync.RWMutex) {
	// Unregister from broadcaster when done
	defer s.broadcaster.Unregister(watchID)

	// Remove watch from active watches map when this stream ends
	defer func() {
		if activeWatches != nil && activeWatchesMu != nil {
			activeWatchesMu.Lock()
			delete(activeWatches, watchID)
			activeWatchesMu.Unlock()
		}
	}()

	// Unregister watch pattern from registry when done
	defer s.unregisterWatchPattern(t.CreateRequest.Key, t.CreateRequest.RangeEnd)

	var (
		batch      []*mvccpb.Event
		maxRev     int64
		keyLastRev = make(map[string]int64) // per-key highest modRevision delivered to this watcher
	)
	flushInterval := watchFlushTickerInterval
	if s.opts.WatchFlushInterval > 0 {
		flushInterval = s.opts.WatchFlushInterval
	}
	flushTicker := time.NewTicker(flushInterval)
	defer flushTicker.Stop()

	watcherInfo := s.broadcaster.Get(watchID)
	if watcherInfo == nil {
		return
	}

	for {
		select {
		case <-ctx.Done():
			// Flush any pending events before returning
			if len(batch) > 0 {
				response := etcdserverpb.WatchResponse{
					Header: &etcdserverpb.ResponseHeader{
						Revision: watchHeaderRevision(batch),
					},
					WatchId: watchID,
					Events:  batch,
				}
				s.setCommonHeaders(response.Header)
				logWatchEventAudit(ctx, watchID, response.Header.Revision, batch, s.store.SafeRevision(), s.store.Revision(), "ctxDone")
				if err := w.Send(&response); err != nil && !clientv3.IsConnCanceled(err) {
					logger.ErrorContext(ctx, "Failed to flush final batch on context cancel", "watchID", watchID, "error", err)
				}
			}
			return
		case <-flushTicker.C:
			if logger.IsDebug() {
				for _, event := range batch {
					logger.DebugContext(ctx, "Sending event", "watchID", watchID, "key", string(event.Kv.Key), "modRev", event.Kv.ModRevision, "type", event.Type, "maxRev", maxRev)
				}
			}

			for len(batch) > s.opts.MaxWatchBatchSize && s.opts.MaxWatchBatchSize > 0 {
				response := etcdserverpb.WatchResponse{
					Header: &etcdserverpb.ResponseHeader{
						Revision: watchHeaderRevision(batch[:s.opts.MaxWatchBatchSize]),
					},
					WatchId: watchID,
					Events:  batch[:s.opts.MaxWatchBatchSize],
				}
				s.setCommonHeaders(response.Header)
				logWatchEventAudit(ctx, watchID, response.Header.Revision, batch[:s.opts.MaxWatchBatchSize], s.store.SafeRevision(), s.store.Revision(), "batchSplit")
				sendStart := time.Now()
				if err := w.Send(&response); err != nil {
					logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
					watcherInfo.IncrDeliveryErrors()
					return
				}
				watcherInfo.RecordSend(time.Since(sendStart), int64(s.opts.MaxWatchBatchSize))
				batch = batch[s.opts.MaxWatchBatchSize:]
			}

			if len(batch) == 0 {
				continue
			}

			response := &etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: watchHeaderRevision(batch),
				},
				WatchId: watchID,
				Events:  batch,
			}
			s.setCommonHeaders(response.Header)
			logWatchEventAudit(ctx, watchID, response.Header.Revision, batch, s.store.SafeRevision(), s.store.Revision(), "flushTicker")
			sendStart := time.Now()
			if err := w.Send(response); err != nil {
				logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
				watcherInfo.IncrDeliveryErrors()
				return
			}
			watcherInfo.RecordSend(time.Since(sendStart), int64(len(batch)))

			batch = batch[:0]

		case msg := <-watcherInfo.ch:
			// Record that the stream goroutine successfully drained an event.
			watcherInfo.RecordDrain()

			// Handle progress notification events (marked by nil Kv)
			if msg.Kv == nil {
				// Use lastDeliveredRevision instead of SafeRevision() to avoid
				// overshooting. pollEvents() updates lastDeliveredRevision after
				// scanning through events — it represents the highest revision
				// this watcher has been verified through, mirroring etcd's
				// "synced" invariant. SafeRevision() can race ahead of what
				// pollEvents() has actually scanned.
				response := &etcdserverpb.WatchResponse{
					Header: &etcdserverpb.ResponseHeader{
						Revision: watcherInfo.LastDeliveredRevision(),
					},
					WatchId: watchID,
				}
				s.setCommonHeaders(response.Header)
				sendStart := time.Now()
				if err := w.Send(response); err != nil && !clientv3.IsConnCanceled(err) {
					logger.ErrorContext(ctx, "Failed watch progress notify", "watchID", watchID, "error", err)
					return
				}
				watcherInfo.RecordSend(time.Since(sendStart), 0)
				continue
			}

			// Process the first event
			if evt := s.processWatchEvent(ctx, &msg, watchID, watcherInfo, t.CreateRequest.PrevKv, keyLastRev, &maxRev); evt != nil {
				batch = append(batch, evt)
			}

			// Non-blocking drain: collect all additionally-ready events from the
			// channel up to MaxWatchBatchSize. This enables natural batching under
			// load while preserving low-latency single-event delivery when events
			// arrive slowly (the drain loop exits immediately via default when
			// the channel is empty).
		drainLoop:
			for len(batch) < s.opts.MaxWatchBatchSize {
				select {
				case nextMsg, ok := <-watcherInfo.ch:
					if !ok {
						break drainLoop
					}
					watcherInfo.RecordDrain()

					// Progress notification in drain: flush current batch first,
					// then send the progress notification.
					if nextMsg.Kv == nil {
						// Send accumulated real events first
						if len(batch) > 0 {
							response := &etcdserverpb.WatchResponse{
								Header: &etcdserverpb.ResponseHeader{
									Revision: watchHeaderRevision(batch),
								},
								WatchId: watchID,
								Events:  batch,
							}
							s.setCommonHeaders(response.Header)
							logWatchEventAudit(ctx, watchID, response.Header.Revision, batch, s.store.SafeRevision(), s.store.Revision(), "drainProgress")
							sendStart := time.Now()
							if err := w.Send(response); err != nil {
								logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
								watcherInfo.IncrDeliveryErrors()
								return
							}
							watcherInfo.RecordSend(time.Since(sendStart), int64(len(batch)))
							batch = batch[:0]
						}

						// Send progress notification (see site 2 comment above for rationale)
						response := &etcdserverpb.WatchResponse{
							Header: &etcdserverpb.ResponseHeader{
								Revision: watcherInfo.LastDeliveredRevision(),
							},
							WatchId: watchID,
						}
						s.setCommonHeaders(response.Header)
						sendStart := time.Now()
						if err := w.Send(response); err != nil && !clientv3.IsConnCanceled(err) {
							logger.ErrorContext(ctx, "Failed watch progress notify", "watchID", watchID, "error", err)
							return
						}
						watcherInfo.RecordSend(time.Since(sendStart), 0)
						break drainLoop
					}

					if evt := s.processWatchEvent(ctx, &nextMsg, watchID, watcherInfo, t.CreateRequest.PrevKv, keyLastRev, &maxRev); evt != nil {
						batch = append(batch, evt)
					}
				default:
					// No more events ready — stop draining
					break drainLoop
				}
			}

			// Flush the accumulated batch
			if len(batch) > 0 {
				// Respect MaxWatchBatchSize: split into multiple sends if needed
				for len(batch) > 0 {
					end := len(batch)
					if s.opts.MaxWatchBatchSize > 0 && end > s.opts.MaxWatchBatchSize {
						end = s.opts.MaxWatchBatchSize
					}

					if logger.IsDebug() {
						logger.DebugContext(ctx, "Sending batch", "watchID", watchID, "batchSize", end, "firstKey", string(batch[0].Kv.Key))
					}

					response := &etcdserverpb.WatchResponse{
						Header: &etcdserverpb.ResponseHeader{
							Revision: watchHeaderRevision(batch[:end]),
						},
						WatchId: watchID,
						Events:  batch[:end],
					}
					s.setCommonHeaders(response.Header)
					logWatchEventAudit(ctx, watchID, response.Header.Revision, batch[:end], s.store.SafeRevision(), s.store.Revision(), "drainFlush")
					sendStart := time.Now()
					if err := w.Send(response); err != nil {
						logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
						watcherInfo.IncrDeliveryErrors()
						return
					}
					watcherInfo.RecordSend(time.Since(sendStart), int64(end))
					batch = batch[end:]
				}
				batch = batch[:0]
			}

		case reason := <-watcherInfo.cancelCh:
			// Flush any pending events before sending cancellation
			if len(batch) > 0 {
				response := etcdserverpb.WatchResponse{
					Header: &etcdserverpb.ResponseHeader{
						Revision: watchHeaderRevision(batch),
					},
					WatchId: watchID,
					Events:  batch,
				}
				s.setCommonHeaders(response.Header)
				logWatchEventAudit(ctx, watchID, response.Header.Revision, batch, s.store.SafeRevision(), s.store.Revision(), "cancel")
				if err := w.Send(&response); err != nil && !clientv3.IsConnCanceled(err) {
					logger.ErrorContext(w.Context(), "Failed to flush final batch before cancel", "watchID", watchID, "error", err)
				}
			}

			// When the cancel reason is ErrGRPCCompacted, include CompactRevision
			// in the response so the client knows to re-list from the compacted
			// revision. This matches the pattern used at watch creation time.
			cancelResponse := &etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: s.store.SafeRevision(),
				},
				WatchId:      watchID,
				Canceled:     true,
				CancelReason: reason.Error(),
			}
			if errors.Is(reason, rpctypes.ErrGRPCCompacted) {
				cancelResponse.CompactRevision = s.store.CompactedRevision()
			}
			s.setCommonHeaders(cancelResponse.Header)

			if err := w.Send(cancelResponse); err != nil {
				logger.ErrorContext(w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
			}

			return
		case <-w.Context().Done():
			if logger.IsDebug() {
				logger.DebugContext(ctx, "Watch cancel request", "watchID", watchID)
			}

			// Flush any pending events before sending cancellation
			if len(batch) > 0 {
				response := etcdserverpb.WatchResponse{
					Header: &etcdserverpb.ResponseHeader{
						Revision: watchHeaderRevision(batch),
					},
					WatchId: watchID,
					Events:  batch,
				}
				s.setCommonHeaders(response.Header)
				logWatchEventAudit(ctx, watchID, response.Header.Revision, batch, s.store.SafeRevision(), s.store.Revision(), "watcherCancel")
				if err := w.Send(&response); err != nil && !clientv3.IsConnCanceled(err) {
					logger.ErrorContext(ctx, "Failed to flush final batch before watcher cancel", "watchID", watchID, "error", err)
				}
			}

			if err := w.Send(&etcdserverpb.WatchResponse{
				Header: &etcdserverpb.ResponseHeader{
					Revision: s.store.SafeRevision(),
				},
				Canceled:     true,
				CancelReason: "cancelled",
				WatchId:      watchID,
			}); err != nil && !clientv3.IsConnCanceled(err) {
				logger.ErrorContext(ctx, "Failed watch cancel", "watchID", watchID, "error", err)
				return
			}

			return
		}
	}
}

// processWatchEvent validates, deduplicates, and deep-copies a raw event from
// the watcher channel. It returns the processed event copy ready for batching,
// or nil if the event should be skipped (filtered, progress notification, etc.).
//
// Side effects:
//   - Calls watcherInfo.IncrEventsDropped() for filtered events
//   - Updates maxRev and keyLastRev tracking state
//   - Logs warnings for out-of-order or per-key regression events
func (s *Server) processWatchEvent(
	ctx context.Context,
	msg *mvccpb.Event,
	watchID int64,
	watcherInfo *WatcherInfo,
	prevKv bool,
	keyLastRev map[string]int64,
	maxRev *int64,
) *mvccpb.Event {
	if !s.eventMatchesWatcher(msg, watcherInfo) {
		watcherInfo.IncrEventsDropped()
		if msg.Kv.ModRevision > *maxRev {
			*maxRev = msg.Kv.ModRevision
		}
		return nil
	}

	// Detect global out-of-order delivery across all keys.
	if *maxRev > 0 && msg.Kv.ModRevision < *maxRev {
		logger.WarnContext(ctx, "watch stream: out-of-order event detected",
			"watchID", watchID,
			"key", string(msg.Kv.Key),
			"modRev", msg.Kv.ModRevision,
			"maxDeliveredRev", *maxRev,
			"startRev", watcherInfo.StartRevision(),
			"lastDeliveredRev", watcherInfo.LastDeliveredRevision(),
			"eventType", msg.Type,
			"createRev", msg.Kv.CreateRevision,
		)
	}

	// Detect per-key duplicate or stale delivery.
	keyStr := string(msg.Kv.Key)
	if prev, seen := keyLastRev[keyStr]; seen && msg.Kv.ModRevision <= prev {
		logger.WarnContext(ctx, "watch stream: per-key revision regression detected",
			"watchID", watchID,
			"key", keyStr,
			"modRev", msg.Kv.ModRevision,
			"prevModRevForKey", prev,
			"maxDeliveredRev", *maxRev,
			"startRev", watcherInfo.StartRevision(),
			"lastDeliveredRev", watcherInfo.LastDeliveredRevision(),
			"eventType", msg.Type,
		)
	}

	// Update tracking variables.
	if msg.Kv.ModRevision > *maxRev {
		*maxRev = msg.Kv.ModRevision
	}
	keyLastRev[keyStr] = msg.Kv.ModRevision

	if logger.IsDebug() {
		logger.DebugContext(ctx, "Received event", "watchID", watchID, "key", string(msg.Kv.Key), "modRev", msg.Kv.ModRevision, "type", msg.Type, "maxRev", *maxRev)
	}

	// Create a proper deep copy of the event to avoid modifying the original.
	// Combine Key and Value into a single allocation to reduce GC pressure.
	keyLen := len(msg.Kv.Key)
	valueLen := len(msg.Kv.Value)
	combined := make([]byte, keyLen+valueLen)
	copy(combined[:keyLen], msg.Kv.Key)
	copy(combined[keyLen:], msg.Kv.Value)

	eventCopy := mvccpb.Event{
		Type: msg.Type,
		Kv: &mvccpb.KeyValue{
			Key:            combined[:keyLen],
			CreateRevision: msg.Kv.CreateRevision,
			ModRevision:    msg.Kv.ModRevision,
			Version:        msg.Kv.Version,
			Value:          combined[keyLen:],
			Lease:          msg.Kv.Lease,
		},
	}

	// Handle PrevKv properly - only include if requested and present
	if prevKv && msg.PrevKv != nil {
		eventCopy.PrevKv = msg.PrevKv
	}

	// For delete events, ensure the value is nil but preserve the key and metadata
	if eventCopy.Type == mvccpb.DELETE {
		eventCopy.Kv.Value = nil
		eventCopy.Kv.CreateRevision = 0
		eventCopy.Kv.Version = 0
	}

	return &eventCopy
}

// unregisterWatchPattern removes the watch pattern registration from the store.
// This must be called when a watcher is torn down to avoid leaking pattern entries.
func (s *Server) unregisterWatchPattern(key, rangeEnd []byte) {
	if len(rangeEnd) == 0 {
		s.store.UnregisterExactWatch(key)
	} else {
		isPrefix := len(key) > 0 &&
			len(rangeEnd) == len(key) &&
			bytes.Equal(rangeEnd[:len(rangeEnd)-1], key[:len(key)-1]) &&
			rangeEnd[len(rangeEnd)-1] == key[len(key)-1]+1
		if isPrefix {
			s.store.UnregisterPrefixWatch(key)
		} else {
			s.store.UnregisterRangeWatch(key, rangeEnd)
		}
	}
}

func (s *Server) eventMatchesWatcher(evt *mvccpb.Event, watcher *WatcherInfo) bool {
	// Check revision - send events from startRev onwards (inclusive when startRev > 0)
	if watcher.startRev > 0 && evt.Kv.ModRevision < watcher.startRev {
		return false
	}

	// Check key matching
	if len(watcher.key) > 0 {
		if len(watcher.rangeEnd) == 0 {
			// Single key watch
			if !bytes.Equal(watcher.key, evt.Kv.Key) {
				return false
			}
		} else {
			// Range watch: [key, rangeEnd)
			// Key must be >= watcher.key AND < watcher.rangeEnd
			if bytes.Compare(evt.Kv.Key, watcher.key) < 0 {
				return false
			}
			if bytes.Compare(evt.Kv.Key, watcher.rangeEnd) >= 0 {
				return false
			}
		}
	}

	// Check event type filters
	if len(watcher.filters) > 0 {
		matched := false
		for _, filter := range watcher.filters {
			if evt.Type == filter {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	return true
}

// parseWatchFilters converts etcd WatchCreateRequest filter types to the
// mvccpb event type allow-list used by eventMatchesWatcher.
//
//   - No filters specified → allow PUT and DELETE (all events)
//   - NOPUT → allow DELETE only
//   - NODELETE → allow PUT only
//   - Both NOPUT and NODELETE → allow nothing (empty slice)
func parseWatchFilters(fs []etcdserverpb.WatchCreateRequest_FilterType) []mvccpb.Event_EventType {
	putWanted, deleteWanted := true, true
	for _, f := range fs {
		switch f {
		case etcdserverpb.WatchCreateRequest_NOPUT:
			putWanted = false
		case etcdserverpb.WatchCreateRequest_NODELETE:
			deleteWanted = false
		}
	}
	var filters []mvccpb.Event_EventType
	if putWanted {
		filters = append(filters, mvccpb.PUT)
	}
	if deleteWanted {
		filters = append(filters, mvccpb.DELETE)
	}
	return filters
}
