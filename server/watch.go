// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/pkg/etcdutil"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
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

	// sendTimeout is the maximum time to wait for a gRPC Send to complete.
	// When HTTP/2 flow control backpressure blocks Send (via writeQuota.get()),
	// the entire watch pipeline stalls. This timeout breaks the deadlock by
	// returning an error that tears down and recreates the watcher.
	sendTimeout = 5 * time.Second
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

// Pools for reducing per-send allocations on the watch hot path.
// WatchResponse and ResponseHeader are acquired from the pool at each send
// site, and returned by sendLoop after w.Send() completes (which marshals the
// proto to the wire, after which the struct is no longer needed).
var (
	watchResponsePool  = sync.Pool{New: func() any { return &etcdserverpb.WatchResponse{} }}
	responseHeaderPool = sync.Pool{New: func() any { return &etcdserverpb.ResponseHeader{} }}
	resultChPool       = sync.Pool{New: func() any { return make(chan error, 1) }}
)

// acquireWatchResponse returns a zeroed WatchResponse with a zeroed ResponseHeader
// from the pools. The caller must populate the fields before use.
func acquireWatchResponse() (*etcdserverpb.WatchResponse, *etcdserverpb.ResponseHeader) {
	resp := watchResponsePool.Get().(*etcdserverpb.WatchResponse)
	hdr := responseHeaderPool.Get().(*etcdserverpb.ResponseHeader)
	*resp = etcdserverpb.WatchResponse{Header: hdr}
	*hdr = etcdserverpb.ResponseHeader{}
	return resp, hdr
}

// releaseWatchResponse returns a WatchResponse and its Header to the pools.
// The Events slice reference is nil'd to avoid retaining event pointers.
func releaseWatchResponse(resp *etcdserverpb.WatchResponse) {
	if resp == nil {
		return
	}
	hdr := resp.Header
	resp.Reset()
	watchResponsePool.Put(resp)
	if hdr != nil {
		hdr.Reset()
		responseHeaderPool.Put(hdr)
	}
}

// acquireResultCh returns a buffered error channel from the pool.
// The caller must drain any stale value before use.
func acquireResultCh() chan error {
	ch := resultChPool.Get().(chan error)
	// Drain any stale value from prior use.
	select {
	case <-ch:
	default:
	}
	return ch
}

// releaseResultCh returns a result channel to the pool after draining it.
func releaseResultCh(ch chan error) {
	select {
	case <-ch:
	default:
	}
	resultChPool.Put(ch)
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
	// Create a cancellable context derived from the gRPC stream context.
	// When sendLoop detects a send timeout (stuck writeQuota.get()), it calls
	// streamCancel to tear down the entire gRPC stream. This unblocks:
	// (1) w.Recv() in this loop, causing watch() to exit and clean up all watchers
	// (2) the orphaned w.Send() goroutine stuck in writeQuota.get()
	streamCtx, streamCancel := context.WithCancel(w.Context())

	// sendWG tracks the per-send w.SendMsg goroutines spawned by sendLoop. On
	// stream teardown we must cancel first (to unblock any send stuck in the
	// HTTP/2 writeQuota) and only then Wait, so no orphaned send goroutine
	// outlives the stream or references a (future-pooled) wire buffer after it
	// is released. The cancel-then-Wait ordering is load-bearing: a plain
	// `defer sendWG.Wait()` would run before streamCancel (LIFO) and deadlock
	// on a stuck send.
	var sendWG sync.WaitGroup
	defer func() {
		streamCancel()
		sendWG.Wait()
	}()

	// Single sendLoop goroutine serializes all w.Send() calls on this stream.
	// gRPC's ServerStream.Send() is not safe for concurrent use; all stream()
	// goroutines and this watch() goroutine funnel sends through sendCh.
	sendCh := make(chan sendRequest, sendChBufSize)
	go sendLoop(streamCtx, w, sendCh, streamCancel, &sendWG)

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
			if t.CreateRequest.WatchId != etcdutil.AutoWatchID {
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

			response, hdr := acquireWatchResponse()
			hdr.Revision = s.store.SafeRevision()
			response.WatchId = watchID
			response.Created = true
			s.setCommonHeaders(response.Header)
			if err := sendVia(streamCtx, sendCh, response); err != nil {
				logger.ErrorContext(w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
				s.broadcaster.Unregister(watchID)
				s.unregisterWatchPattern(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
				return
			}

			if t.CreateRequest.StartRevision != 0 {
				if t.CreateRequest.StartRevision > 0 && t.CreateRequest.StartRevision < s.store.CompactedRevision() {
					response, _ := acquireWatchResponse()
					response.WatchId = watchID
					response.CompactRevision = s.store.CompactedRevision()
					response.Canceled = true
					response.CancelReason = etcderrors.ErrGRPCCompacted.Error()
					s.setCommonHeaders(response.Header)
					if err := sendVia(streamCtx, sendCh, response); err != nil {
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
			go s.stream(streamCtx, streamCancel, watchID, sendCh, t, activeWatches, &activeWatchesMu)

		case *etcdserverpb.WatchRequest_CancelRequest:
			if logger.IsDebug() {
				logger.DebugContext(w.Context(), "Watch cancel request", "watchID", t.CancelRequest.WatchId)
			}
			cancelResp, cancelHdr := acquireWatchResponse()
			cancelHdr.Revision = s.store.SafeRevision()
			cancelResp.Canceled = true
			cancelResp.CancelReason = etcderrors.ErrGRPCWatchCanceled.Error()
			cancelResp.WatchId = t.CancelRequest.WatchId
			s.setCommonHeaders(cancelResp.Header)
			trySendVia(streamCtx, sendCh, cancelResp)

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
			progResp, progHdr := acquireWatchResponse()
			progHdr.Revision = progressRev
			progResp.WatchId = int64(etcdutil.InvalidWatchID)
			if err := sendVia(streamCtx, sendCh, progResp); err != nil && !etcdutil.IsConnCanceled(err) {
				logger.ErrorContext(w.Context(), "Failed watch progress", "watchID", watchID, "error", err)
				return
			}
		}
	}
}

// errSendTimeout is returned when a gRPC Send exceeds sendTimeout.
var errSendTimeout = errors.New("watch send timeout exceeded")

// sendChBufSize is the buffer size for the sendCh channel used by sendLoop.
// Large enough to absorb bursts from multiple stream() goroutines without
// blocking, but bounded to limit memory usage per gRPC stream.
const sendChBufSize = 128

// sendRequest is a message from stream()/watch() to the single sendLoop
// goroutine that serializes all w.Send() calls on a gRPC Watch stream.
//
// msg is the value handed to gRPC's ServerStream.SendMsg. It is either a
// *etcdserverpb.WatchResponse (the per-watcher marshal/fallback path) or a
// *preEncodedMessage carrying pre-marshalled wire bytes (the shared-bytes fast
// path). The registered passthrough codec handles both.
//
// pooled is non-nil only when msg is a pooled *etcdserverpb.WatchResponse that
// must be returned to the response pool after the send completes. It is nil for
// *preEncodedMessage sends (their backing event bytes are shared and reclaimed
// by GC, never pooled).
type sendRequest struct {
	msg      any
	pooled   *etcdserverpb.WatchResponse
	watchID  int64        // for diagnostics on send timeout
	resultCh chan<- error // nil for fire-and-forget sends
}

// isStreamClosedErr reports whether err is a benign watch-stream-close
// cancellation rather than a real send failure. When a Watch stream is torn
// down (client disconnect, or streamCancel() after a send timeout), every
// watcher sharing that stream observes context.Canceled from sendVia. Logging
// each of these at ERROR produces a burst (one line per watcher on the stream)
// that floods the journal and overruns the async log buffer. Callers use this
// to stay quiet on stream close while still reporting genuine errors.
//
// Mirrors the cancellation handling in watch() (recv side) and the unary
// interceptor in server.go. The string check is a defensive fallback for
// cancellations wrapped by intermediate layers that defeat errors.Is.
func isStreamClosedErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) ||
		status.Code(err) == codes.Canceled ||
		strings.Contains(err.Error(), "context canceled")
}

// sendLoop is the single goroutine per gRPC Watch stream that serializes all
// w.Send() calls. gRPC's ServerStream.Send() is not safe for concurrent use;
// this goroutine ensures only one Send is in-flight at a time.
//
// A single persistent "sender" goroutine owns the blocking w.SendMsg call and is
// reused across every send, so we do NOT spawn a goroutine per send (which, under
// high watch fan-out, is a large source of goroutine-churn scheduler pressure).
// sendLoop hands each message to the sender and waits for completion or a
// sendTimeout. On timeout (HTTP/2 writeQuota.get() backpressure), sendLoop calls
// streamCancel to tear down the stream — which unblocks the sender's w.SendMsg —
// drains remaining sendCh messages to unblock blocked senders, and exits.
//
// Shutdown paths:
//   - ctx.Done(): stream context cancelled (normal teardown or timeout)
//   - sendCh becomes unreachable: all senders exited, GC collects channel
func sendLoop(ctx context.Context, w etcdserverpb.Watch_WatchServer, sendCh <-chan sendRequest, streamCancel context.CancelFunc, sendWG *sync.WaitGroup) {
	// Persistent sender goroutine: owns the blocking w.SendMsg and is reused for
	// every send. msgCh delivers the next message; doneCh (buffered) returns its
	// result. On a send timeout, streamCancel unblocks the in-flight SendMsg; the
	// sender then observes ctx.Done and exits.
	msgCh := make(chan any)
	doneCh := make(chan error, 1)
	sendWG.Add(1)
	go func() {
		defer sendWG.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				doneCh <- w.SendMsg(msg)
			}
		}
	}()

	timer := time.NewTimer(sendTimeout)
	timer.Stop() // start stopped; Reset is called per-send
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case req, ok := <-sendCh:
			if !ok {
				return
			}

			// Hand the message to the persistent sender.
			select {
			case msgCh <- req.msg:
			case <-ctx.Done():
				return
			}

			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(sendTimeout)

			var err error
			select {
			case err = <-doneCh:
				// Send completed (success or error). The response has been
				// marshaled to the wire; return any pooled response to the pool.
				// (nil for pre-encoded sends, whose bytes are GC-reclaimed.)
				releaseWatchResponse(req.pooled)
			case <-timer.C:
				err = fmt.Errorf("%w: blocked for %s on watchID %d", errSendTimeout, sendTimeout, req.watchID)
				// Tear down the stream. This unblocks:
				// (1) w.Recv() in watch(), causing cleanup of all watchers
				// (2) the persistent sender stuck in w.SendMsg (writeQuota.get());
				//     it then observes ctx.Done and exits.
				// NOTE: req.pooled is NOT released here — the sender still
				// references it until streamCancel propagates.
				streamCancel()
				// Report error to this caller, then drain remaining senders
				if req.resultCh != nil {
					req.resultCh <- err
				}
				// Drain remaining messages to unblock any senders waiting on sendCh
				for {
					select {
					case pending := <-sendCh:
						releaseWatchResponse(pending.pooled)
						if pending.resultCh != nil {
							pending.resultCh <- err
						}
					default:
						return
					}
				}
			}

			if req.resultCh != nil {
				req.resultCh <- err
			}
		}
	}
}

// sendVia enqueues a pooled WatchResponse to the sendLoop and waits for the
// result. The response is returned to the pool by sendLoop after the send.
// Returns the Send error (nil on success), or ctx.Err() if the context is
// cancelled before the send could be enqueued or completed.
func sendVia(ctx context.Context, sendCh chan<- sendRequest, resp *etcdserverpb.WatchResponse) error {
	resultCh := acquireResultCh()
	defer releaseResultCh(resultCh)
	req := sendRequest{msg: resp, pooled: resp, watchID: resp.WatchId, resultCh: resultCh}

	// Enqueue — must select on ctx.Done to avoid blocking if sendLoop exited.
	select {
	case sendCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	}

	// Wait for result — must select on ctx.Done in case sendLoop exits
	// between enqueue and result delivery.
	select {
	case err := <-resultCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sendPreEncodedVia enqueues a pre-marshalled WatchResponse to the sendLoop and
// waits for the result. The pre-encoded bytes are not pooled (their backing
// event frames are shared and GC-reclaimed), so nothing is released after send.
// watchID is carried for send-timeout diagnostics only.
func sendPreEncodedVia(ctx context.Context, sendCh chan<- sendRequest, pre *preEncodedMessage, watchID int64) error {
	resultCh := acquireResultCh()
	defer releaseResultCh(resultCh)
	req := sendRequest{msg: pre, watchID: watchID, resultCh: resultCh}

	select {
	case sendCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case err := <-resultCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// trySendVia enqueues a fire-and-forget pooled WatchResponse to the sendLoop.
// It does not wait for the send result. If the sendCh is full or the context
// is cancelled, the message is silently dropped. Used for cleanup/cancel
// sends where the caller is about to exit anyway.
func trySendVia(ctx context.Context, sendCh chan<- sendRequest, resp *etcdserverpb.WatchResponse) {
	req := sendRequest{msg: resp, pooled: resp, watchID: resp.WatchId, resultCh: nil}
	select {
	case sendCh <- req:
	case <-ctx.Done():
	default:
	}
}

// trySendPreEncodedVia enqueues a fire-and-forget pre-marshalled WatchResponse
// to the sendLoop. Like trySendVia, it drops the message if sendCh is full or
// the context is cancelled. The pre-encoded bytes are not pooled.
func trySendPreEncodedVia(ctx context.Context, sendCh chan<- sendRequest, pre *preEncodedMessage, watchID int64) {
	req := sendRequest{msg: pre, watchID: watchID, resultCh: nil}
	select {
	case sendCh <- req:
	case <-ctx.Done():
	default:
	}
}

// allFramed reports whether every event in framed has non-nil pre-marshalled
// wire bytes, i.e. the whole batch can be sent via the shared-bytes fast path.
// An empty slice is not eligible (nothing to share).
func allFramed(framed [][]byte) bool {
	if len(framed) == 0 {
		return false
	}
	for _, f := range framed {
		if f == nil {
			return false
		}
	}
	return true
}

// buildPreEncodedBatch assembles a *preEncodedMessage for an event batch using
// the shared per-event frames, with header revision hdrRev. The caller must
// have verified allFramed(framed). On any assembly error it returns nil so the
// caller can fall back to the pooled marshal path.
func (s *Server) buildPreEncodedBatch(watchID, hdrRev int64, framed [][]byte) *preEncodedMessage {
	hdr := &etcdserverpb.ResponseHeader{Revision: hdrRev}
	s.setCommonHeaders(hdr)

	data, err := assembleWatchResponseBytesFromFrames(hdr, watchID, framed)
	if err != nil {
		return nil
	}
	return &preEncodedMessage{data: data}
}

// sendEventBatch synchronously sends one WatchResponse carrying events with the
// given header revision. framed holds the per-event pre-marshalled frames
// aligned 1:1 with events; when every frame is present the response is assembled
// from shared bytes (no per-watcher proto marshal), otherwise it falls back to
// the pooled WatchResponse marshal path — byte-identical either way. Returns the
// send error (nil on success).
func (s *Server) sendEventBatch(ctx context.Context, sendCh chan<- sendRequest, watchID, hdrRev int64, events []*mvccpb.Event, framed [][]byte) error {
	if allFramed(framed) {
		if pre := s.buildPreEncodedBatch(watchID, hdrRev, framed); pre != nil {
			return sendPreEncodedVia(ctx, sendCh, pre, watchID)
		}
	}
	response, hdr := acquireWatchResponse()
	hdr.Revision = hdrRev
	response.WatchId = watchID
	response.Events = events
	s.setCommonHeaders(response.Header)
	return sendVia(ctx, sendCh, response)
}

// trySendEventBatch is the fire-and-forget counterpart of sendEventBatch, used
// on teardown/cancel paths where the result is not awaited.
func (s *Server) trySendEventBatch(ctx context.Context, sendCh chan<- sendRequest, watchID, hdrRev int64, events []*mvccpb.Event, framed [][]byte) {
	if allFramed(framed) {
		if pre := s.buildPreEncodedBatch(watchID, hdrRev, framed); pre != nil {
			trySendPreEncodedVia(ctx, sendCh, pre, watchID)
			return
		}
	}
	response, hdr := acquireWatchResponse()
	hdr.Revision = hdrRev
	response.WatchId = watchID
	response.Events = events
	s.setCommonHeaders(response.Header)
	trySendVia(ctx, sendCh, response)
}

func (s *Server) stream(ctx context.Context, streamCancel context.CancelFunc, watchID int64, sendCh chan<- sendRequest, t *etcdserverpb.WatchRequest_CreateRequest, activeWatches map[int64]bool, activeWatchesMu *sync.RWMutex) {
	// Cancel the shared stream context when this goroutine exits. This is shared
	// with sendLoop and other stream() goroutines; context.CancelFunc is idempotent.
	// If we're exiting due to a send failure (sendVia returned error from sendLoop),
	// this ensures the whole stream tears down. For normal exits, this is a no-op.
	defer streamCancel()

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
		batch []*mvccpb.Event
		// framedBatch holds the pre-marshalled wire frame for each event in
		// batch, aligned 1:1 (framedBatch[i] corresponds to batch[i]). A nil
		// entry means that event was not pre-marshalled (replay/fallback), which
		// forces the whole containing send to use the per-watcher marshal path.
		framedBatch [][]byte
		maxRev      int64
	)
	flushInterval := watchFlushTickerInterval
	if s.opts.WatchFlushInterval > 0 {
		flushInterval = s.opts.WatchFlushInterval
	}
	// Per-watcher flush timer, used only as a backstop. The event path below
	// flushes its batch immediately, so the batch is normally empty between
	// events; arming a periodic ticker here would wake every idle watcher every
	// flushInterval (e.g. 10k watchers × 250ms ≈ 40k needless wakeups/s of
	// scheduler churn, which starves the KV write goroutines and inflates their
	// commit latency). Start it stopped and arm it only if a batch is ever left
	// pending after processing; an idle watcher then blocks purely on its event
	// channel / ctx with zero periodic wakeups.
	flushTimer := time.NewTimer(flushInterval)
	stopTimer(flushTimer)
	defer flushTimer.Stop()

	watcherInfo := s.broadcaster.Get(watchID)
	if watcherInfo == nil {
		return
	}

	for {
		select {
		case <-ctx.Done():
			// Flush any pending events before returning (fire-and-forget: context is done)
			if len(batch) > 0 {
				s.trySendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch), batch, framedBatch)
			}
			return
		case <-flushTimer.C:
			// Backstop flush for any batch left pending (normally none, since the
			// event path flushes immediately). Leave the timer stopped afterward
			// so an idle watcher does not keep waking.
			if logger.IsDebug() {
				for _, event := range batch {
					logger.DebugContext(ctx, "Sending event", "watchID", watchID, "key", string(event.Kv.Key), "modRev", event.Kv.ModRevision, "type", event.Type, "maxRev", maxRev)
				}
			}

			for len(batch) > s.opts.MaxWatchBatchSize && s.opts.MaxWatchBatchSize > 0 {
				sendStart := time.Now()
				if err := s.sendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch[:s.opts.MaxWatchBatchSize]), batch[:s.opts.MaxWatchBatchSize], framedBatch[:s.opts.MaxWatchBatchSize]); err != nil {
					if isStreamClosedErr(err) {
						logger.DebugContext(ctx, "watch stream closed during send", "watchID", watchID, "error", err)
						return
					}
					logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
					watcherInfo.IncrDeliveryErrors()
					return
				}
				watcherInfo.RecordSend(time.Since(sendStart), int64(s.opts.MaxWatchBatchSize))
				batch = batch[s.opts.MaxWatchBatchSize:]
				framedBatch = framedBatch[s.opts.MaxWatchBatchSize:]
			}

			if len(batch) == 0 {
				continue
			}

			sendStart := time.Now()
			if err := s.sendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch), batch, framedBatch); err != nil {
				if isStreamClosedErr(err) {
					logger.DebugContext(ctx, "watch stream closed during send", "watchID", watchID, "error", err)
					return
				}
				logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
				watcherInfo.IncrDeliveryErrors()
				return
			}
			watcherInfo.RecordSend(time.Since(sendStart), int64(len(batch)))

			batch = batch[:0]
			framedBatch = framedBatch[:0]

		case msg := <-watcherInfo.ch:
			// Record that the stream goroutine successfully drained an event.
			watcherInfo.RecordDrain()

			// Handle progress notification events (marked by nil Kv)
			if msg.event.Kv == nil {
				// Use lastDeliveredRevision instead of SafeRevision() to avoid
				// overshooting. pollEvents() updates lastDeliveredRevision after
				// scanning through events — it represents the highest revision
				// this watcher has been verified through, mirroring etcd's
				// "synced" invariant. SafeRevision() can race ahead of what
				// pollEvents() has actually scanned.
				response, hdr := acquireWatchResponse()
				hdr.Revision = watcherInfo.LastDeliveredRevision()
				response.WatchId = watchID
				s.setCommonHeaders(response.Header)
				sendStart := time.Now()
				if err := sendVia(ctx, sendCh, response); err != nil {
					if isStreamClosedErr(err) {
						logger.DebugContext(ctx, "watch stream closed during progress notify", "watchID", watchID, "error", err)
						return
					}
					logger.ErrorContext(ctx, "Failed watch progress notify", "watchID", watchID, "error", err)
					return
				}
				watcherInfo.RecordSend(time.Since(sendStart), 0)
				continue
			}

			// Process the first event
			if evt := s.processWatchEvent(ctx, msg.event, watchID, watcherInfo, t.CreateRequest.PrevKv, &maxRev); evt != nil {
				batch = append(batch, evt)
				framedBatch = append(framedBatch, msg.framed)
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
					if nextMsg.event.Kv == nil {
						// Send accumulated real events first
						if len(batch) > 0 {
							sendStart := time.Now()
							if err := s.sendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch), batch, framedBatch); err != nil {
								if isStreamClosedErr(err) {
									logger.DebugContext(ctx, "watch stream closed during send", "watchID", watchID, "error", err)
									return
								}
								logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
								watcherInfo.IncrDeliveryErrors()
								return
							}
							watcherInfo.RecordSend(time.Since(sendStart), int64(len(batch)))
							batch = batch[:0]
							framedBatch = framedBatch[:0]
						}

						// Send progress notification (see site 2 comment above for rationale)
						response, hdr := acquireWatchResponse()
						hdr.Revision = watcherInfo.LastDeliveredRevision()
						response.WatchId = watchID
						s.setCommonHeaders(response.Header)
						sendStart := time.Now()
						if err := sendVia(ctx, sendCh, response); err != nil {
							if isStreamClosedErr(err) {
								logger.DebugContext(ctx, "watch stream closed during progress notify", "watchID", watchID, "error", err)
								return
							}
							logger.ErrorContext(ctx, "Failed watch progress notify", "watchID", watchID, "error", err)
							return
						}
						watcherInfo.RecordSend(time.Since(sendStart), 0)
						break drainLoop
					}

					if evt := s.processWatchEvent(ctx, nextMsg.event, watchID, watcherInfo, t.CreateRequest.PrevKv, &maxRev); evt != nil {
						batch = append(batch, evt)
						framedBatch = append(framedBatch, nextMsg.framed)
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

					sendStart := time.Now()
					if err := s.sendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch[:end]), batch[:end], framedBatch[:end]); err != nil {
						if isStreamClosedErr(err) {
							logger.DebugContext(ctx, "watch stream closed during send", "watchID", watchID, "error", err)
							return
						}
						logger.ErrorContext(ctx, "Failed watch send", "watchID", watchID, "error", err)
						watcherInfo.IncrDeliveryErrors()
						return
					}
					watcherInfo.RecordSend(time.Since(sendStart), int64(end))
					batch = batch[end:]
					framedBatch = framedBatch[end:]
				}
				batch = batch[:0]
				framedBatch = framedBatch[:0]
			}

			// Defensive backstop: the block above flushes everything, so the batch
			// is normally empty here. If any events remain, arm the timer so they
			// still get flushed even if no further events arrive.
			if len(batch) > 0 {
				resetTimer(flushTimer, flushInterval)
			}

		case reason := <-watcherInfo.cancelCh:
			// Flush any pending events before sending cancellation (fire-and-forget)
			if len(batch) > 0 {
				s.trySendEventBatch(ctx, sendCh, watchID, watchHeaderRevision(batch), batch, framedBatch)
			}

			// When the cancel reason is ErrGRPCCompacted, include CompactRevision
			// in the response so the client knows to re-list from the compacted
			// revision. This matches the pattern used at watch creation time.
			cancelResponse, cancelHdr := acquireWatchResponse()
			cancelHdr.Revision = s.store.SafeRevision()
			cancelResponse.WatchId = watchID
			cancelResponse.Canceled = true
			cancelResponse.CancelReason = reason.Error()
			if errors.Is(reason, etcderrors.ErrGRPCCompacted) {
				cancelResponse.CompactRevision = s.store.CompactedRevision()
			}
			s.setCommonHeaders(cancelResponse.Header)

			// Use sendVia (synchronous) so the cancel response is delivered
			// before stream() returns and the deferred streamCancel() fires.
			// The cancel response is critical: the client needs it to know
			// the watch was cancelled (and for compaction, the CompactRevision).
			// Ignore error — we're about to return regardless.
			_ = sendVia(ctx, sendCh, cancelResponse)

			return
		}
	}
}

// processWatchEvent validates and prepares a raw event from the watcher channel.
// It returns the event (mutated in-place) ready for batching, or nil if the
// event should be skipped (filtered, progress notification, etc.).
//
// The caller must pass a per-watcher value copy (e.g. &msg where msg came from
// <-watcherInfo.ch). This function mutates the event in-place for DELETE
// field zeroing and PrevKv stripping — safe because each watcher owns its copy.
//
// Side effects:
//   - Calls watcherInfo.IncrEventsDropped() for filtered events
//   - Updates maxRev tracking state
//   - Logs warnings for out-of-order events
func (s *Server) processWatchEvent(
	ctx context.Context,
	msg *mvccpb.Event,
	watchID int64,
	watcherInfo *WatcherInfo,
	prevKv bool,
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

	// Update tracking variables.
	if msg.Kv.ModRevision > *maxRev {
		*maxRev = msg.Kv.ModRevision
	}

	if logger.IsDebug() {
		logger.DebugContext(ctx, "Received event", "watchID", watchID, "key", string(msg.Kv.Key), "modRev", msg.Kv.ModRevision, "type", msg.Type, "maxRev", *maxRev)
	}

	// The event pointer may be shared across multiple watcher goroutines
	// (all prevKv watchers on the same pattern share the same *Event from
	// the broadcaster). We must not mutate it — use CloneVT for an
	// efficient deep copy when field stripping is needed.
	needStrip := (!prevKv && msg.PrevKv != nil) || (msg.Type == mvccpb.DELETE && msg.Kv != nil)
	if !needStrip {
		return msg
	}

	// Deep-clone via vtprotobuf's generated code (avoids reflection,
	// reuses the same allocation patterns as MarshalVT).
	out := msg.CloneVT()
	if !prevKv {
		out.PrevKv = nil
	}
	if msg.Type == mvccpb.DELETE && out.Kv != nil {
		out.Kv.Value = nil
		out.Kv.CreateRevision = 0
		out.Kv.Version = 0
	}

	return out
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
