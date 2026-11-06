// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/pkg/etcdutil"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

const (
	// defaultWatchSyncTimeout is the default maximum time to wait for peer instances
	// to acknowledge a new watch pattern before sending the Created response.
	// Fail-open: if peers don't ack in time, the watch proceeds with a warning.
	defaultWatchSyncTimeout = 2 * time.Second

	// sendTimeout is the maximum time to wait for a gRPC Send to complete.
	// When HTTP/2 flow control backpressure blocks Send (via writeQuota.get()),
	// the entire watch pipeline stalls. This timeout breaks the deadlock by
	// returning an error that tears down and recreates the watcher.
	sendTimeout          = 5 * time.Second
	fragmentLeaseTimeout = 30 * time.Second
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
// Progress uses delivery certificates; control messages have separate semantics.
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
// site, and returned by the streamSender after w.SendMsg completes (which
// marshals the proto to the wire, after which the struct is no longer needed).
var (
	watchResponsePool  = sync.Pool{New: func() any { return &etcdserverpb.WatchResponse{} }}
	responseHeaderPool = sync.Pool{New: func() any { return &etcdserverpb.ResponseHeader{} }}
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

// Watch watches for events happening or that have happened. Both input and output
// are streams; the input stream is for creating and canceling watchers and the output
// stream sends events. One watch Server can watch on multiple key ranges, streaming events
// for several watches at once. The entire event history can be watched starting from the
// last compaction revision.
func (s *Server) Watch(w etcdserverpb.Watch_WatchServer) error {
	s.activeWatchStreams.Add(1)
	defer s.activeWatchStreams.Add(-1)
	return s.watch(w)
}

type watchCloseRequest struct {
	reason     error
	sendCancel bool
}

// activeWatch is owned and finalized by watchSession. Delivery goroutines only
// read its atomic gates and may request closure; they never unregister it.
type activeWatch struct {
	id       int64
	key      []byte
	rangeEnd []byte
	watcher  *WatcherInfo
	session  *watchSession

	created        atomic.Bool
	delivering     atomic.Bool
	finalized      atomic.Bool
	streamDone     chan struct{}
	cancelDone     chan struct{}
	streamStarted  atomic.Bool
	streamDoneOnce sync.Once
	cancelReady    chan struct{}
	cancelBarrier  chan chan struct{}

	closeMu sync.Mutex
	close   *watchCloseRequest
	// Owned exclusively by the sender pump; Created/cancel headers do not count.
	sentFloor int64
}

func (aw *activeWatch) requestClose(reason error, sendCancel bool) {
	aw.closeMu.Lock()
	if aw.close == nil && !aw.finalized.Load() {
		aw.delivering.Store(false)
		aw.close = &watchCloseRequest{reason: reason, sendCancel: sendCancel}
	}
	aw.closeMu.Unlock()
	// A true fragment without a final false one cannot be safely canceled on
	// this stream. Tear down the RPC so clientv3 reconnects every watch.
	if aw.session != nil && aw.session.sender != nil && aw.session.sender.fragmentOwner.Load() == aw.id {
		aw.session.sender.fail(status.Error(codes.Unavailable, "fragmented watch canceled before revision completed"), watchStreamFailureSendError)
	}
	select {
	case aw.session.closeWake <- struct{}{}:
	default:
	}
}

func (aw *activeWatch) closeRequest() *watchCloseRequest {
	aw.closeMu.Lock()
	defer aw.closeMu.Unlock()
	return aw.close
}

func (aw *activeWatch) enableDelivery() bool {
	aw.closeMu.Lock()
	defer aw.closeMu.Unlock()
	if aw.close != nil || aw.finalized.Load() {
		return false
	}
	aw.delivering.Store(true)
	return true
}

func (aw *activeWatch) finishStream() {
	if aw.streamDone != nil {
		aw.streamDoneOnce.Do(func() { close(aw.streamDone) })
	}
}

type watchRecvResult struct {
	req *etcdserverpb.WatchRequest
	err error
}

// watchSession is the sole owner of active watch membership and cleanup. Its
// receive pump allows transport/send failures and watch-local closes to be
// supervised even while the underlying Recv is blocked.
type watchSession struct {
	server *Server
	w      etcdserverpb.Watch_WatchServer
	ctx    context.Context
	sender *streamSender

	recvCh    chan watchRecvResult
	recvDone  chan struct{}
	closeWake chan struct{}
	active    map[int64]*activeWatch
}

// minLastDeliveredRevision retains the legacy enqueue-cursor diagnostic. It is
// not used for progress admission, which requires sender-ordered certificates.
func (s *Server) minLastDeliveredRevision(activeWatches map[int64]*activeWatch) int64 {
	var minRev int64
	first := true
	for _, aw := range activeWatches {
		wi := aw.watcher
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

func (s *Server) watch(w etcdserverpb.Watch_WatchServer) (err error) {
	ctx, cancel := context.WithCancel(w.Context())
	ws := &watchSession{
		server: s,
		w:      w,
		ctx:    ctx,
		// Bounded read-ahead lets the receive pump observe owner cancellation
		// even while the session awaits a control response behind fragments.
		recvCh:    make(chan watchRecvResult, 32),
		recvDone:  make(chan struct{}),
		closeWake: make(chan struct{}, 1),
		active:    make(map[int64]*activeWatch),
	}
	ws.sender = s.newStreamSender(ctx, w)
	defer func() {
		// Recv/context completion can win the select after fail stored its cause.
		// Preserve that cause rather than reporting a silent successful close.
		ws.sender.failMu.RLock()
		if ws.sender.failErr != nil {
			err = ws.sender.failErr
		}
		ws.sender.failMu.RUnlock()
		// The supervisor alone performs final cleanup. Returning from Watch then
		// cancels the real gRPC transport, which releases blocked Recv/SendMsg calls.
		cancel()
		for _, aw := range ws.active {
			ws.finalize(aw)
		}
		ws.sender.closeSender()
	}()

	go ws.receivePump()
	for {
		select {
		case result := <-ws.recvCh:
			if result.err != nil {
				if status.Code(result.err) != codes.Canceled && !errors.Is(result.err, context.Canceled) {
					logger.ErrorContext(w.Context(), "Failed to recv watch request", "error", result.err)
				}
				return nil
			}
			if err := ws.handleRequest(result.req); err != nil {
				return err
			}
		case <-ws.closeWake:
			if err := ws.processCloses(); err != nil {
				return err
			}
		case err := <-ws.sender.fatal:
			return err
		case <-ctx.Done():
			return nil
		}
	}
}

// receivePump is the only Recv caller. It may remain blocked briefly after the
// supervisor decides to return; handler return cancels the actual transport and
// is its shutdown path.
func (ws *watchSession) receivePump() {
	defer close(ws.recvDone)
	for {
		req, err := ws.w.Recv()
		// The session may be waiting for a control response deferred behind a
		// fragment lease. It must still notice cancellation of that lease's
		// owner: a partial fragment cannot be followed by a watch-local cancel.
		if err == nil && req != nil {
			if cancelReq := req.GetCancelRequest(); cancelReq != nil && ws.sender.fragmentOwner.Load() == cancelReq.WatchId {
				ws.sender.fail(status.Error(codes.Unavailable, "fragmented watch canceled before revision completed"), watchStreamFailureSendError)
				return
			}
		}
		result := watchRecvResult{req: req, err: err}
	admit:
		for {
			if ws.sender.fragmentOwner.Load() != 0 {
				select {
				case ws.recvCh <- result:
					break admit
				case <-ws.ctx.Done():
					return
				default:
					ws.sender.fail(status.Error(codes.ResourceExhausted, "watch request backlog during fragmented revision"), watchStreamFailureSendError)
					return
				}
			}
			select {
			case ws.recvCh <- result:
				break admit
			case <-ws.sender.fragmentStart:
				// The owner opened a fragment sequence while admission was
				// blocked. Recheck the bounded read-ahead policy.
			case <-ws.ctx.Done():
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (ws *watchSession) handleRequest(req *etcdserverpb.WatchRequest) error {
	if req == nil {
		return errors.New("received nil watch request")
	}
	s := ws.server
	switch t := req.RequestUnion.(type) {
	case *etcdserverpb.WatchRequest_CreateRequest:
		if t.CreateRequest.WatchId != etcdutil.AutoWatchID {
			return nil
		}

		// With index polling, register the watch pattern in the registry for
		// write-time indexing: every writer then records matching events in
		// kv_watch_index. version > 0 means a new pattern was created;
		// version == 0 means refcount increment. The tailer reads kv_events,
		// so it needs no registration.
		var patternVersion int64
		var registrationErr error
		if s.watchIndexPolling() {
			switch {
			case len(t.CreateRequest.RangeEnd) == 0:
				patternVersion, registrationErr = s.store.RegisterExactWatch(t.CreateRequest.Key)
			case isPrefixWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd):
				patternVersion, registrationErr = s.store.RegisterPrefixWatch(t.CreateRequest.Key)
			default: // range watch [start, end)
				patternVersion, registrationErr = s.store.RegisterRangeWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
			}
		}

		if registrationErr != nil {
			return status.Error(codes.Unavailable, "watch pattern registration failed")
		}

		// Wait for peer instances to acknowledge the new pattern before
		// sending the Created response. This prevents a race where an event
		// arrives at a peer that hasn't yet loaded the new watch pattern.
		// Skipped when patternVersion == 0 (refcount increment — peers already know).
		var fence int64
		if patternVersion > 0 {
			syncTimeout := s.opts.WatchSyncTimeout
			if syncTimeout <= 0 {
				syncTimeout = defaultWatchSyncTimeout
			}
			store := s.store.(*Store)
			wr := store.watchRegistry
			err := wr.WaitForPeerAck(ws.w.Context(), patternVersion, syncTimeout)
			if err == nil {
				// Writes that matched patterns before every instance installed
				// this one have no index row for it; all are allocated below
				// the fence, so the watcher reads history through it.
				fence, err = s.allocateRevisionFence()
			}
			if err != nil {
				if len(t.CreateRequest.RangeEnd) == 0 {
					s.store.UnregisterExactWatch(t.CreateRequest.Key)
				} else if isPrefixWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd) {
					s.store.UnregisterPrefixWatch(t.CreateRequest.Key)
				} else {
					s.store.UnregisterRangeWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd)
				}
				return status.Error(codes.Unavailable, "watch pattern synchronization failed")
			}
		} else if !s.watchIndexPolling() && t.CreateRequest.StartRevision == 0 {
			// A default watch starts at the current revision. This instance's
			// safe revision can trail writes another instance has already
			// acknowledged; the fence orders after all of them, so the watch
			// starts past it.
			var err error
			if fence, err = s.allocateRevisionFence(); err != nil {
				return status.Error(codes.Unavailable, "watch start revision allocation failed")
			}
		}

		// Convert etcd filters to mvccpb filters.
		filters := parseWatchFilters(t.CreateRequest.Filters)

		startRev := t.CreateRequest.StartRevision

		var watchID int64
		if fenced, ok := s.broadcaster.(fencedWatchRegistrar); ok {
			watchID = fenced.RegisterWithFilterFenced(startRev, fence,
				t.CreateRequest.Key, t.CreateRequest.RangeEnd, t.CreateRequest.PrevKv, t.CreateRequest.ProgressNotify, filters)
		} else {
			watchID = s.broadcaster.RegisterWithFilter(startRev,
				t.CreateRequest.Key, t.CreateRequest.RangeEnd, t.CreateRequest.PrevKv, t.CreateRequest.ProgressNotify, filters)
		}
		wi := s.broadcaster.Get(watchID)
		wi.fragment = t.CreateRequest.Fragment
		aw := &activeWatch{
			id: watchID, key: append([]byte(nil), t.CreateRequest.Key...),
			rangeEnd: append([]byte(nil), t.CreateRequest.RangeEnd...),
			watcher:  wi, session: ws, streamDone: make(chan struct{}), cancelDone: make(chan struct{}),
			cancelReady: make(chan struct{}), cancelBarrier: make(chan chan struct{}),
		}
		ws.active[watchID] = aw
		ws.sender.watches.Store(watchID, aw)
		// Install the sole broadcaster-cancel receiver before sending Created.
		// It only requests closure; the session remains the cleanup owner.
		go ws.watchCancelPump(aw)
		<-aw.cancelReady

		// Attach the gRPC client address to the watcher for health stats.
		if p, ok := peer.FromContext(ws.w.Context()); ok {
			if wi := s.broadcaster.Get(watchID); wi != nil {
				wi.SetClientAddr(p.Addr.String())
			}
		}

		instanceID := ""
		if store, ok := s.store.(*Store); ok && store.watchRegistry != nil {
			instanceID = store.watchRegistry.GetInstanceID()
		}
		logger.InfoContext(ws.w.Context(), "New watch created",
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
			"instanceID", instanceID)

		response, hdr := acquireWatchResponse()
		hdr.Revision = wi.createdRevision
		response.WatchId = watchID
		response.Created = true
		s.setCommonHeaders(response.Header)
		if err := ws.sender.sendWatch(aw, watchSendCreated, response, response); err != nil {
			logger.ErrorContext(ws.w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
			ws.finalize(aw)
			return err
		}
		aw.created.Store(true)
		// Drain every cancellation observed before this barrier. Created is sent
		// first, and delivery cannot be enabled until the sole cancel receiver
		// confirms no earlier cancellation is pending.
		barrierDone := make(chan struct{})
		if err := ws.awaitCancelBarrier(aw, barrierDone); err != nil {
			return err
		}
		if !aw.enableDelivery() {
			return ws.processCloses()
		}

		if t.CreateRequest.StartRevision != 0 {
			if t.CreateRequest.StartRevision > 0 && t.CreateRequest.StartRevision < s.store.CompactedRevision() {
				response, _ := acquireWatchResponse()
				response.WatchId = watchID
				response.CompactRevision = s.store.CompactedRevision()
				response.Canceled = true
				response.CancelReason = etcderrors.ErrGRPCCompacted.Error()
				s.setCommonHeaders(response.Header)
				if err := ws.sender.sendWatch(aw, watchSendCancel, response, response); err != nil {
					logger.ErrorContext(ws.w.Context(), "Failed watch setup", "watchID", watchID, "error", err)
					ws.finalize(aw)
					return err
				}
				ws.finalize(aw)
				return nil
			}

			// Note: Historical events will be delivered by the broadcaster
			// based on the startRev filter we passed to RegisterWithFilter
			// This prevents duplicate event delivery
		}

		// When the shared send-worker pool is enabled, wire the watcher's
		// sender so pool workers can deliver its events, then enqueue once to
		// pick up any events fanned out during the registration window (before
		// snd was set, the send hook skips the watcher). The per-watch
		// stream() goroutine then handles only lifecycle (ctx / cancel).
		poolMode := len(s.watchSendShards) > 0
		wi.snd.Store(ws.sender)
		if poolMode {
			s.enqueueWatchSend(wi)
		}
		aw.streamStarted.Store(true)
		go s.stream(ws.ctx, aw, ws.sender, poolMode)

	case *etcdserverpb.WatchRequest_CancelRequest:
		if logger.IsDebug() {
			logger.DebugContext(ws.w.Context(), "Watch cancel request", "watchID", t.CancelRequest.WatchId)
		}
		if aw := ws.active[t.CancelRequest.WatchId]; aw != nil {
			aw.requestClose(etcderrors.ErrGRPCWatchCanceled, true)
			return ws.processCloses()
		}
	case *etcdserverpb.WatchRequest_ProgressRequest:
		// Freeze membership here; sample certificates and floors only when the
		// sole sender admits this request, after completing its previous send.
		targets := make([]*activeWatch, 0, len(ws.active))
		for _, aw := range ws.active {
			if !aw.finalized.Load() {
				targets = append(targets, aw)
			}
		}
		if _, err := s.sendWatchProgress(ws.sender, nil, targets, 0); err != nil {
			logger.ErrorContext(ws.w.Context(), "Failed watch progress", "error", err)
			return err
		}
	}
	return nil
}

func (ws *watchSession) awaitCancelBarrier(aw *activeWatch, barrierDone chan struct{}) error {
	select {
	case aw.cancelBarrier <- barrierDone:
	case <-aw.cancelDone:
		if ws.sender.ctx.Err() != nil {
			return ws.sender.failure()
		}
		aw.requestClose(etcderrors.ErrGRPCWatchCanceled, false)
		return ws.processCloses()
	case <-ws.sender.ctx.Done():
		return ws.sender.failure()
	case <-ws.ctx.Done():
		return ws.ctx.Err()
	}
	select {
	case <-barrierDone:
		return nil
	case <-aw.cancelDone:
		if ws.sender.ctx.Err() != nil {
			return ws.sender.failure()
		}
		aw.requestClose(etcderrors.ErrGRPCWatchCanceled, false)
		return ws.processCloses()
	case <-ws.sender.ctx.Done():
		return ws.sender.failure()
	case <-ws.ctx.Done():
		return ws.ctx.Err()
	}
}

// handleWatchCancel keeps compaction/replay failures local, but a live delivery
// stall must fail the RPC so clients reconnect every watch sharing the stream.
func (ws *watchSession) handleWatchCancel(aw *activeWatch, reason error) bool {
	if errors.Is(reason, ErrWatchDeliveryStalled) {
		aw.delivering.Store(false)
		ws.sender.fail(status.Error(codes.Unavailable, ErrWatchDeliveryStalled.Error()), watchStreamFailureDeliveryStall)
		return true
	}
	aw.requestClose(reason, true)
	return false
}

func (ws *watchSession) watchCancelPump(aw *activeWatch) {
	defer close(aw.cancelDone)
	close(aw.cancelReady)
	for {
		// Prioritize cancellation over a creation barrier when both are ready.
		select {
		case reason := <-aw.watcher.cancelCh:
			if ws.handleWatchCancel(aw, reason) {
				return
			}
		default:
		}
		select {
		case reason := <-aw.watcher.cancelCh:
			if ws.handleWatchCancel(aw, reason) {
				return
			}
		case barrierDone := <-aw.cancelBarrier:
			select {
			case reason := <-aw.watcher.cancelCh:
				if ws.handleWatchCancel(aw, reason) {
					return // cancelDone releases the creation barrier.
				}
			default:
			}
			close(barrierDone)
			if aw.closeRequest() != nil {
				return
			}
		case <-aw.watcher.ctx.Done():
			return
		case <-ws.ctx.Done():
			return
		}
	}
}

func (ws *watchSession) processCloses() error {
	for _, aw := range ws.active {
		closeReq := aw.closeRequest()
		if closeReq == nil {
			continue
		}
		if closeReq.sendCancel {
			resp, hdr := acquireWatchResponse()
			hdr.Revision = ws.server.store.SafeRevision()
			resp.WatchId = aw.id
			resp.Canceled = true
			resp.CancelReason = closeReq.reason.Error()
			if errors.Is(closeReq.reason, etcderrors.ErrGRPCCompacted) {
				resp.CompactRevision = ws.server.store.CompactedRevision()
			}
			ws.server.setCommonHeaders(resp.Header)
			if err := ws.sender.sendWatch(aw, watchSendCancel, resp, resp); err != nil {
				ws.finalize(aw)
				return err
			}
		}
		ws.finalize(aw)
	}
	return nil
}

func (ws *watchSession) finalize(aw *activeWatch) {
	if aw == nil || !aw.finalized.CompareAndSwap(false, true) {
		return
	}
	aw.delivering.Store(false)
	if aw.watcher != nil {
		aw.watcher.snd.Store(nil)
	}
	ws.sender.watches.Delete(aw.id)
	ws.server.broadcaster.Unregister(aw.id)
	ws.server.unregisterWatchPattern(aw.key, aw.rangeEnd)
	delete(ws.active, aw.id)
	if !aw.streamStarted.Load() {
		aw.finishStream()
	}
}

// sendWatchdogScanInterval is how often the global send watchdog scans for
// stream sends that have exceeded sendTimeout.
const sendWatchdogScanInterval = time.Second

type watchSendKind uint8

const (
	watchSendGeneral watchSendKind = iota
	watchSendCreated
	watchSendDelivery
	watchSendCancel
)

var errStaleWatchDelivery = errors.New("stale watch delivery")
var errWatchFragmentBusy = errors.New("another watch owns the fragment sequence")

type watchStreamFailureReason uint8

const (
	watchStreamFailureSendError watchStreamFailureReason = iota
	watchStreamFailureDeliveryStall
	watchStreamFailureSendTimeout
)

// watchStreamFailureStats counts winning terminal causes over the Server lifetime.
// SendErrors includes any SendMsg error, including transport cancellation, but
// never a losing error during cleanup after a stall or watchdog timeout.
type watchStreamFailureStats struct {
	DeliveryStalls int64
	SendTimeouts   int64
	SendErrors     int64
}

func (s *Server) watchStreamFailureStats() watchStreamFailureStats {
	return watchStreamFailureStats{
		DeliveryStalls: s.watchStreamDeliveryStalls.Load(),
		SendTimeouts:   s.watchStreamSendTimeouts.Load(),
		SendErrors:     s.watchStreamSendErrors.Load(),
	}
}

type watchSendRequest struct {
	watch *activeWatch
	kind  watchSendKind
	msg   any
	// fragments are one logical response, sent contiguously by the sole stream
	// sender so clientv3 never merges another watch between its pieces.
	fragments        []*etcdserverpb.WatchResponse
	partialFragment  bool
	pooled           *etcdserverpb.WatchResponse
	done             chan error
	storageRevisions []int64
	headerRevision   int64
	progress         bool
	progressTargets  []*activeWatch
	frozenComplete   int64
	progressSafe     func() int64
}

// streamSender owns one unbuffered sender pump per Watch RPC. The pump is the
// sole SendMsg caller. A successful handoff transfers pooled-message ownership
// to the pump; a failed handoff leaves release responsibility with send().
type streamSender struct {
	server   *Server // Immutable owner; nil for standalone test senders.
	w        etcdserverpb.Watch_WatchServer
	ctx      context.Context
	cancel   context.CancelFunc
	requests chan watchSendRequest
	fatal    chan error
	done     chan struct{}
	deadline atomic.Int64
	watches  sync.Map // watchID -> *activeWatch; delivery gate lookup for pool/spill workers
	// The sender pump is the sole writer. The atomic mirror lets delivery owners
	// park instead of blocking shard workers while another watch is fragmented.
	fragmentOwner atomic.Int64
	fragmentSince atomic.Int64
	fragmentStart chan struct{}
	parked        map[int64]*WatcherInfo // sender-pump owned
	failOnce      sync.Once
	failMu        sync.RWMutex
	failErr       error
}

func (s *Server) newStreamSender(ctx context.Context, w etcdserverpb.Watch_WatchServer) *streamSender {
	pumpCtx, cancel := context.WithCancel(ctx)
	snd := &streamSender{
		server: s,
		w:      w, ctx: pumpCtx, cancel: cancel,
		requests: make(chan watchSendRequest), fatal: make(chan error, 1), done: make(chan struct{}),
		fragmentStart: make(chan struct{}, 1),
	}
	globalSendWatchdog.add(snd)
	go snd.run()
	return snd
}

func (snd *streamSender) closeSender() {
	globalSendWatchdog.remove(snd)
	snd.cancel()
}

// run exits on session cancellation. If SendMsg is blocked, handler return
// cancels the actual gRPC transport; the watchdog never creates another sender.
func (snd *streamSender) run() {
	defer close(snd.done)
	var deferred []watchSendRequest
	defer func() {
		for _, req := range deferred {
			releaseWatchResponse(req.pooled)
			req.done <- snd.failure()
		}
	}()
	for {
		var req watchSendRequest
		if snd.fragmentOwner.Load() == 0 && len(deferred) > 0 {
			req = deferred[0]
			deferred[0] = watchSendRequest{}
			deferred = deferred[1:]
		} else {
			select {
			case <-snd.ctx.Done():
				return
			case req = <-snd.requests:
			}
		}
		if owner := snd.fragmentOwner.Load(); owner != 0 &&
			(req.watch == nil || req.watch.id != owner || req.kind != watchSendDelivery || req.progress) {
			if req.kind == watchSendDelivery && req.watch != nil {
				req.watch.watcher.fragmentParked.Store(true)
				if snd.parked == nil {
					snd.parked = make(map[int64]*WatcherInfo)
				}
				snd.parked[req.watch.id] = req.watch.watcher
				releaseWatchResponse(req.pooled)
				req.done <- errWatchFragmentBusy
				continue
			}
			// Preserve control ordering while the owner continues to send
			// fragments. The session is released when the sequence ends.
			deferred = append(deferred, req)
			continue
		}
		if req.watch != nil {
			valid := !req.watch.finalized.Load()
			switch req.kind {
			case watchSendCreated:
				valid = valid && !req.watch.created.Load()
			case watchSendDelivery:
				valid = valid && req.watch.created.Load() && req.watch.delivering.Load()
			case watchSendCancel:
				valid = valid && req.watch.created.Load()
			}
			if !valid {
				releaseWatchResponse(req.pooled)
				req.done <- errStaleWatchDelivery
				continue
			}
		}
		if req.progress {
			safe := req.progressSafe()
			candidate := max(0, safe)
			if req.watch != nil {
				candidate = min(candidate, req.frozenComplete)
			}
			for _, target := range req.progressTargets {
				candidate = min(candidate, target.watcher.DeliveryCertificate(safe))
			}
			suppress := false
			for _, target := range req.progressTargets {
				if candidate < target.sentFloor {
					suppress = true
				}
			}
			if suppress {
				releaseWatchResponse(req.pooled)
				req.done <- errWatchProgressSuppressed
				continue
			}
			req.headerRevision = candidate
			req.pooled.Header.Revision = candidate
		}
		if req.partialFragment {
			opening := snd.fragmentOwner.Load() == 0
			if opening {
				snd.fragmentSince.Store(time.Now().UnixNano())
			}
			snd.fragmentOwner.Store(req.watch.id)
			if opening {
				if snd.fragmentStart != nil {
					select {
					case snd.fragmentStart <- struct{}{}:
					default:
					}
				}
			}
		}
		sendStart := time.Now()
		send := func(msg any) error {
			snd.deadline.Store(time.Now().Add(sendTimeout).UnixNano())
			err := snd.w.SendMsg(msg)
			snd.deadline.Store(0)
			return err
		}
		var err error
		if len(req.fragments) == 0 {
			err = send(req.msg)
		} else {
			for _, fragment := range req.fragments {
				if err = snd.ctx.Err(); err != nil {
					break
				}
				if err = send(fragment); err != nil {
					break
				}
			}
		}
		if err == nil {
			if !req.partialFragment && req.watch != nil && snd.fragmentOwner.Load() == req.watch.id && req.kind == watchSendDelivery && !req.progress {
				snd.fragmentOwner.Store(0)
				snd.fragmentSince.Store(0)
				snd.wakeParked()
			}
			if req.watch != nil && req.kind == watchSendDelivery && !req.progress && !req.partialFragment {
				if len(req.storageRevisions) > 0 {
					req.watch.watcher.completeDelivery(req.storageRevisions)
				}
				req.watch.sentFloor = max(req.watch.sentFloor, req.headerRevision)
			}
			if req.progress {
				for _, target := range req.progressTargets {
					target.sentFloor = max(target.sentFloor, req.headerRevision)
				}
				if req.watch != nil {
					req.watch.watcher.RecordSend(time.Since(sendStart), 0)
				}
			}
		}
		releaseWatchResponse(req.pooled)
		if err != nil {
			snd.fail(err, watchStreamFailureSendError)
			req.done <- snd.failure()
			return
		}
		req.done <- nil
	}
}

func (snd *streamSender) wakeParked() {
	for id, w := range snd.parked {
		delete(snd.parked, id)
		w.fragmentParked.Store(false)
		w.signalEventReady()
		if w.owner != nil && w.owner.sendReadyHook != nil {
			w.owner.sendReadyHook(w)
		} else if snd.server != nil {
			snd.server.enqueueWatchSend(w)
		}
	}
}

func (snd *streamSender) fail(err error, reason watchStreamFailureReason) {
	snd.failOnce.Do(func() {
		snd.failMu.Lock()
		if snd.server != nil {
			switch reason {
			case watchStreamFailureDeliveryStall:
				snd.server.watchStreamDeliveryStalls.Add(1)
			case watchStreamFailureSendTimeout:
				snd.server.watchStreamSendTimeouts.Add(1)
			case watchStreamFailureSendError:
				snd.server.watchStreamSendErrors.Add(1)
			}
		}
		snd.failErr = err
		snd.failMu.Unlock()
		if !isStreamClosedErr(err) {
			logger.Warn("Watch stream failed", "reason", "terminal_failure",
				"grpc_code", status.Code(err), "error", err)
		}
		select {
		case snd.fatal <- err:
		default:
		}
		// This wakes callers waiting for either pump admission or completion.
		// A pump blocked inside SendMsg exits later when handler return cancels
		// the actual transport context.
		snd.cancel()
	})
}

func (snd *streamSender) failure() error {
	snd.failMu.RLock()
	defer snd.failMu.RUnlock()
	if snd.failErr != nil {
		return snd.failErr
	}
	return snd.ctx.Err()
}

// send serializes and performs one w.SendMsg with sendTimeout protection.
// pooled (if non-nil) is returned to the response pool after the send. Returns
// the send error (nil on success).
func (snd *streamSender) send(msg any, pooled *etcdserverpb.WatchResponse) error {
	return snd.sendWatch(nil, watchSendGeneral, msg, pooled)
}

func (snd *streamSender) sendWatch(watch *activeWatch, kind watchSendKind, msg any, pooled *etcdserverpb.WatchResponse) error {
	req := watchSendRequest{watch: watch, kind: kind, msg: msg, pooled: pooled, done: make(chan error, 1)}
	if response, ok := msg.(*etcdserverpb.WatchResponse); ok && len(response.Events) > 0 {
		req.headerRevision = response.GetHeader().GetRevision()
	}
	return snd.sendRequest(req)
}

func (snd *streamSender) sendRequest(req watchSendRequest) error {
	select {
	case snd.requests <- req:
		// Ownership has transferred to the sender pump.
	case <-snd.ctx.Done():
		releaseWatchResponse(req.pooled)
		return snd.failure()
	}
	select {
	case err := <-req.done:
		return err
	case <-snd.ctx.Done():
		return snd.failure()
	}
}

func (snd *streamSender) watch(watchID int64) *activeWatch {
	v, ok := snd.watches.Load(watchID)
	if !ok {
		return nil
	}
	return v.(*activeWatch)
}

// sendWatchdog is a single process-wide goroutine that bounds every stream
// send by sendTimeout without a per-send or per-stream timer goroutine. It scans
// registered senders every sendWatchdogScanInterval and cancels the stream of
// any send that has been in flight past its deadline (unblocking a SendMsg stuck
// on HTTP/2 flow control).
type sendWatchdog struct {
	mu      sync.Mutex
	senders map[*streamSender]struct{}
	started bool
}

var globalSendWatchdog = &sendWatchdog{senders: make(map[*streamSender]struct{})}

func (wd *sendWatchdog) add(snd *streamSender) {
	wd.mu.Lock()
	wd.senders[snd] = struct{}{}
	if !wd.started {
		wd.started = true
		go wd.run()
	}
	wd.mu.Unlock()
}

func (wd *sendWatchdog) remove(snd *streamSender) {
	wd.mu.Lock()
	delete(wd.senders, snd)
	wd.mu.Unlock()
}

func (wd *sendWatchdog) run() {
	ticker := time.NewTicker(sendWatchdogScanInterval)
	defer ticker.Stop()
	for range ticker.C {
		wd.scanOnce(time.Now().UnixNano())
	}
}

// scanOnce cancels the stream of any registered sender whose in-flight send has
// exceeded its deadline. Split out from run() for testability.
func (wd *sendWatchdog) scanOnce(nowNanos int64) {
	var expired []*streamSender
	var fragmentExpired []*streamSender
	wd.mu.Lock()
	for snd := range wd.senders {
		if d := snd.deadline.Load(); d != 0 && nowNanos > d {
			expired = append(expired, snd)
		} else if since := snd.fragmentSince.Load(); snd.fragmentOwner.Load() != 0 && since != 0 && nowNanos-since > int64(fragmentLeaseTimeout) {
			fragmentExpired = append(fragmentExpired, snd)
		}
	}
	wd.mu.Unlock()
	// Report outside the lock so the supervisor can remove this sender.
	for _, snd := range expired {
		snd.fail(status.Error(codes.DeadlineExceeded, "watch send timeout"), watchStreamFailureSendTimeout)
	}
	for _, snd := range fragmentExpired {
		snd.fail(status.Error(codes.DeadlineExceeded, "watch fragment completion timeout"), watchStreamFailureSendTimeout)
	}
}

// isStreamClosedErr reports whether err is a benign watch-stream-close
// cancellation rather than a real send failure. When a Watch stream is torn
// down (client disconnect, or handler return after a send timeout), every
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

// isWatchDeliveryClosedErr reports errors caused by expected watch or stream
// teardown. A stale delivery means the session already disabled or finalized
// that watch; it is not a transport failure and must not produce error logs or
// inflate delivery-error metrics.
func isWatchDeliveryClosedErr(err error) bool {
	return isStreamClosedErr(err) || errors.Is(err, errStaleWatchDelivery)
}

// sendVia sends a pooled WatchResponse directly on the stream (serialized by the
// streamSender) and returns the pooled response to the pool afterward. Returns
// the Send error (nil on success).
func sendVia(snd *streamSender, resp *etcdserverpb.WatchResponse) error {
	return snd.send(resp, resp)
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

// maxWatchMultiBufferFrames caps how many shared event frames are emitted as
// individual zero-copy buffers in one WatchResponse. Above this the batch falls
// back to a single-buffer copy to avoid handing gRPC an unreasonably large
// scatter/gather buffer list (writev IOV limits).
const (
	maxWatchMultiBufferFrames        = 1024
	defaultWatchFragmentRequestBytes = 1572864   // etcd's default max-request-bytes
	watchFragmentOverheadBytes       = 512 << 10 // etcd's gRPC overhead allowance
)

func (s *Server) watchResponseByteLimit() int64 {
	limit := s.opts.MaxRequestBytes
	if limit <= 0 {
		limit = defaultWatchFragmentRequestBytes
	}
	if limit > math.MaxInt64-watchFragmentOverheadBytes {
		return math.MaxInt64
	}
	return limit + watchFragmentOverheadBytes
}

// Account conservatively for the enclosing length-delimited protobuf field.
// This enforces a memory bound without repeatedly measuring a growing batch.
func watchEventBytes(event *mvccpb.Event) int64 {
	return int64(event.SizeVT()) + 11
}

func watchEventWireBytes(event *mvccpb.Event) int64 {
	size := uint64(event.SizeVT())
	lengthBytes := int64(1)
	for n := size; n >= 0x80; n >>= 7 {
		lengthBytes++
	}
	return int64(size) + 1 + lengthBytes // field tag + varint length + event
}

func (s *Server) watchRevisionTooLarge(w *WatcherInfo, size int64) bool {
	if w.fragment || size <= s.watchResponseByteLimit() {
		return false
	}
	if snd := w.snd.Load(); snd != nil {
		if aw := snd.watch(w.watchID); aw != nil {
			aw.requestClose(status.Error(codes.ResourceExhausted, "watch revision exceeds maximum unfragmented response size; recreate with fragment enabled"), true)
		}
	}
	return true
}

// buildPreEncodedBatch assembles a pre-encoded WatchResponse for an event batch
// using the shared per-event frames, with header revision hdrRev. The caller
// must have verified allFramed(framed). For typical batch sizes it returns a
// zero-copy *multiBufferWatchMessage (pooled envelope prefix + shared frames
// referenced without copying); for very large batches it falls back to a
// single-buffer *preEncodedMessage. On any assembly error it returns nil so the
// caller can fall back to the pooled marshal path. The returned message is
// wire-identical regardless of representation.
func (s *Server) buildPreEncodedBatch(watchID, hdrRev int64, framed [][]byte) any {
	hdr := &etcdserverpb.ResponseHeader{Revision: hdrRev}
	s.setCommonHeaders(hdr)

	if len(framed) <= maxWatchMultiBufferFrames {
		envelope, err := appendWatchResponseEnvelopeFromHeader(nil, hdr, watchID)
		if err != nil {
			return nil
		}
		return &multiBufferWatchMessage{prefix: envelope, frames: framed}
	}

	data, err := assembleWatchResponseBytesFromFrames(hdr, watchID, framed)
	if err != nil {
		return nil
	}
	return &preEncodedMessage{data: data}
}

// fragmentWatchBatch follows etcd's opt-in, serialized-size boundary. It
// returns nil when no fragmentation is needed; an individual oversized event
// remains a single fragment, as in etcd. The stream sender sends the resulting
// response group without admitting another watch between its pieces.
func (s *Server) fragmentWatchBatch(watchID, hdrRev int64, events []*mvccpb.Event) []*etcdserverpb.WatchResponse {
	if len(events) < 2 {
		return nil
	}
	limit := s.watchResponseByteLimit()
	hdr := &etcdserverpb.ResponseHeader{Revision: hdrRev}
	s.setCommonHeaders(hdr)
	full := &etcdserverpb.WatchResponse{Header: hdr, WatchId: watchID, Events: events}
	if int64(full.SizeVT()) < limit {
		return nil
	}
	newFragment := func() *etcdserverpb.WatchResponse {
		return &etcdserverpb.WatchResponse{Header: hdr, WatchId: watchID, Fragment: true}
	}
	var fragments []*etcdserverpb.WatchResponse
	current := newFragment()
	currentSize := int64(current.SizeVT())
	for _, event := range events {
		eventSize := watchEventWireBytes(event)
		current.Events = append(current.Events, event)
		currentSize += eventSize
		if len(current.Events) > 1 && currentSize >= limit {
			current.Events = current.Events[:len(current.Events)-1]
			fragments = append(fragments, current)
			current = newFragment()
			current.Events = append(current.Events, event)
			currentSize = int64(current.SizeVT())
		}
	}
	current.Fragment = false
	return append(fragments, current)
}

// sendEventBatch synchronously sends one WatchResponse carrying events with the
// given header revision. framed holds the per-event pre-marshalled frames
// aligned 1:1 with events; when every frame is present the response is assembled
// from shared bytes (no per-watcher proto marshal), otherwise it falls back to
// the pooled WatchResponse marshal path — byte-identical either way. Returns the
// send error (nil on success).
func (s *Server) sendEventBatch(snd *streamSender, watchID, hdrRev int64, events []*mvccpb.Event, framed [][]byte, storage []int64) error {
	aw := snd.watch(watchID)
	if aw == nil {
		return errStaleWatchDelivery
	}
	req := watchSendRequest{watch: aw, kind: watchSendDelivery, headerRevision: hdrRev, done: make(chan error, 1)}
	// The caller can return on cancellation and reuse its batch. The pump
	// owns independent metadata, even after the pooled response is reset.
	req.storageRevisions = append([]int64(nil), storage...)
	if aw.watcher.fragment {
		if fragments := s.fragmentWatchBatch(watchID, hdrRev, events); len(fragments) > 0 {
			req.fragments = fragments
			return snd.sendRequest(req)
		}
	}
	if allFramed(framed) {
		if pre := s.buildPreEncodedBatch(watchID, hdrRev, framed); pre != nil {
			req.msg = pre
			return snd.sendRequest(req)
		}
	}
	response, hdr := acquireWatchResponse()
	hdr.Revision = hdrRev
	response.WatchId = watchID
	response.Events = events
	s.setCommonHeaders(response.Header)
	req.msg, req.pooled = response, response
	return snd.sendRequest(req)
}

func (s *Server) sendPartialWatchFragment(snd *streamSender, watchID, hdrRev int64, events []*mvccpb.Event) error {
	aw := snd.watch(watchID)
	if aw == nil {
		return errStaleWatchDelivery
	}
	response := &etcdserverpb.WatchResponse{
		Header:  &etcdserverpb.ResponseHeader{Revision: hdrRev},
		WatchId: watchID, Events: events, Fragment: true,
	}
	s.setCommonHeaders(response.Header)
	return snd.sendRequest(watchSendRequest{
		watch: aw, kind: watchSendDelivery, msg: response, partialFragment: true,
		done: make(chan error, 1), headerRevision: hdrRev,
	})
}

func (s *Server) stream(ctx context.Context, aw *activeWatch, snd *streamSender, poolMode bool) {
	defer aw.finishStream()
	w := s.broadcaster.Get(aw.id)
	if w == nil {
		return
	}
	if !poolMode {
		w.snd.Store(snd)
		s.streamLegacyDelivery(ctx, aw, w)
		return
	}
	// In pool mode the shard/spill owner delivers events; the per-watch stream
	// goroutine owns only lifecycle and signals session cleanup on cancellation.
	select {
	case <-ctx.Done():
	case <-w.ctx.Done():
		aw.requestClose(etcderrors.ErrGRPCWatchCanceled, false)
	}
}

// Legacy mode owns the same bounded revision state as the pool, but waits in
// the per-watch stream goroutine instead of scheduling a shard worker.
func (s *Server) streamLegacyDelivery(ctx context.Context, aw *activeWatch, w *WatcherInfo) {
	for {
		var ready <-chan struct{} = w.eventReadyCh
		if !w.fragmentParked.Load() {
			ready = w.eventReady()
		}
		select {
		case <-ctx.Done():
			return
		case <-w.ctx.Done():
			aw.requestClose(etcderrors.ErrGRPCWatchCanceled, false)
			return
		case <-ready:
			if w.fragmentParked.Load() {
				continue
			}
			ok, _ := s.deliverWatchBatch(w)
			if !ok {
				return
			}
			if !w.fragmentParked.Load() && (len(w.ch) > 0 || w.readyPendingRevision() || w.pendingProgress != nil && !w.hasPendingRevision.Load()) {
				w.signalEventReady()
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Shared watch send-worker pool (default; disable with WatchSendWorkers < 0).
//
// Instead of one stream() send-goroutine per watch waking on every fan-out, a
// fixed pool of workers drains watchers' event channels. Watchers are statically
// sharded to workers by watchID, so a watcher is only ever pumped by one worker
// (per-watch ordering preserved, no per-watch send lock). This bounds delivery
// wakeups to the worker count rather than the watcher count. In this mode the
// per-watch stream() goroutine handles only lifecycle (ctx/cancel), not event
// delivery.
//
// Slow-client isolation: static sharding means a slow client's blocking gRPC
// send would otherwise stall its shard-mates. When a send exceeds
// spilloverSendThreshold, the watcher is "spilled" onto a dedicated goroutine so
// the shared worker is freed; it returns to the pool once it catches up and its
// sends are fast again. In the worst case (all clients slow) this degrades to
// one goroutine per watch — no worse than the legacy path — while the common
// case stays bounded to the worker count.
// ---------------------------------------------------------------------------

const (
	// spilloverSendThreshold is the per-send duration above which a watcher is
	// moved off its shared shard worker onto a dedicated goroutine (see above).
	// Healthy clients send in well under a millisecond; this only triggers on
	// genuine HTTP/2 flow-control backpressure from a slow/stuck consumer.
	spilloverSendThreshold = 50 * time.Millisecond
)

// watchSendShard is a FIFO with coalesced readiness. Dedup bounds its depth by
// watcher count, not a fixed capacity that could block a worker requeueing itself.
type watchSendShard struct {
	mu    sync.Mutex
	queue []*WatcherInfo
	head  int
	wake  chan struct{}
}

func (q *watchSendShard) push(w *WatcherInfo) {
	q.mu.Lock()
	q.queue = append(q.queue, w)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

func (q *watchSendShard) pop() *WatcherInfo {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head == len(q.queue) {
		return nil
	}
	w := q.queue[q.head]
	q.queue[q.head] = nil
	q.head++
	if q.head == len(q.queue) {
		q.queue = q.queue[:0]
		q.head = 0
	} else if q.head >= 1024 && q.head >= len(q.queue)/2 {
		n := copy(q.queue, q.queue[q.head:])
		clear(q.queue[n:])
		q.queue = q.queue[:n]
		q.head = 0
	}
	return w
}

// resolveWatchSendWorkers maps the configured Options.WatchSendWorkers to the
// actual worker count: a negative value disables the pool (legacy per-watch
// delivery), zero auto-sizes from GOMAXPROCS, and a positive value is used
// verbatim. Auto-sizing favours a small pool because the pool's benefit is
// bounding delivery wakeups — too many workers reintroduce the scheduler churn
// it exists to remove (measured: 8 workers beat 20 and 40 at 100 watchers on 20
// cores). Half of GOMAXPROCS clamped to [4, 16] tracks that sweet spot.
func resolveWatchSendWorkers(cfg int) int {
	if cfg < 0 {
		return 0 // explicitly disabled → legacy per-watch delivery
	}
	if cfg > 0 {
		return cfg
	}
	n := min(max(runtime.GOMAXPROCS(0)/2, 4), 16)
	return n
}

// startWatchSendPool starts the shared send-worker pool with the given number of
// workers. Called once at server open, before any watcher registers.
func (s *Server) startWatchSendPool(ctx context.Context, workers int) {
	s.watchSendShards = make([]*watchSendShard, workers)
	for i := range workers {
		q := &watchSendShard{wake: make(chan struct{}, 1)}
		s.watchSendShards[i] = q
		s.wg.Go(func() {
			s.runWatchSendShard(ctx, q)
		})
	}
	logger.InfoContext(ctx, "watch send-worker pool started", "workers", workers)
}

// runWatchSendShard exits on server cancellation, even with a perpetually ready FIFO.
func (s *Server) runWatchSendShard(ctx context.Context, q *watchSendShard) {
	for {
		if ctx.Err() != nil {
			return
		}
		w := q.pop()
		if w == nil {
			select {
			case <-ctx.Done():
				return
			case <-q.wake:
			}
			continue
		}
		// Clear before the turn so concurrent producers cannot lose readiness.
		w.sendQueued.Store(false)
		if w.ctx.Err() != nil || w.spilled.Load() {
			continue
		}
		s.poolPumpWatch(w)
	}
}

// enqueueWatchSend schedules a watcher with pending events onto its owning
// worker's shard queue. Deduplicated: a watcher is enqueued at most once until
// its worker drains it. Safe for concurrent producers (fan-out poller, replay,
// progress). Wired as the broadcaster's sendReadyHook when the pool is enabled.
func (s *Server) enqueueWatchSend(w *WatcherInfo) {
	if len(s.watchSendShards) == 0 || w.snd.Load() == nil {
		return
	}
	if w.fragmentParked.Load() {
		return // The sender will wake it once the sibling's fragment lease ends.
	}
	// A spilled watcher's dedicated goroutine waits on eventReadyCh; the
	// broadcaster already signaled it after enqueue, so no shard work is needed.
	if w.spilled.Load() {
		return
	}
	if !w.sendQueued.CompareAndSwap(false, true) {
		return // already queued for delivery
	}
	// Once the CAS succeeds, always publish, even if cancellation or spillover
	// races us. The worker discards stale entries and clears their dedup flag.
	s.watchSendShards[uint64(w.watchID)%uint64(len(s.watchSendShards))].push(w)
}

// deliverWatchBatch examines a bounded number of messages and sends at most one
// event response. Filtered messages also consume the turn budget. The delivery
// owner retains an incomplete revision across turns until the producer has
// certified it and every event in that revision has left the channel.
//
// Returns ok=false on cancellation/send failure, and sawSlow=true if the send
// exceeded spilloverSendThreshold. Suppressed progress is a successful no-op.
func (s *Server) deliverWatchBatch(w *WatcherInfo) (ok bool, sawSlow bool) {
	snd := w.snd.Load()
	if snd == nil {
		return true, false
	}
	watchID := w.watchID
	prevKv := w.prevKv
	ctx := w.ctx
	maxBatch := s.opts.MaxWatchBatchSize
	if maxBatch <= 0 {
		// No configured response cap must not mean an unbounded worker turn.
		maxBatch = 100
	}

	maxRev := w.maxDeliveredModRev.Load()
	defer func() { w.maxDeliveredModRev.Store(maxRev) }()

	readyPrefix := func() int {
		complete := w.producerCompleteRevision()
		var end int
		for i, rev := range w.pendingStorage {
			if rev > complete {
				break
			}
			if i > 0 && rev != w.pendingStorage[0] {
				break
			}
			// A later buffered revision or an empty channel plus source
			// completion proves no same-revision events remain unread.
			if i+1 < len(w.pendingStorage) && w.pendingStorage[i+1] == rev {
				continue
			}
			if rev == 0 || i+1 < len(w.pendingStorage) || len(w.ch) == 0 {
				end = i + 1
			}
		}
		return end
	}
	flush := func(end int) bool {
		if end == 0 {
			return true
		}
		sendStart := time.Now()
		if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(w.pendingEvents[:end]),
			w.pendingEvents[:end], w.pendingFrames[:end], w.pendingStorage[:end]); err != nil {
			if errors.Is(err, errWatchFragmentBusy) {
				return true
			}
			if !isWatchDeliveryClosedErr(err) {
				logger.ErrorContext(ctx, "Failed watch send (pool)", "watchID", watchID, "error", err)
				w.IncrDeliveryErrors()
			}
			return false
		}
		if w.fragmentSentEvents > 0 {
			w.completeFragmentDelivery(w.pendingStorage[0], w.fragmentSentEvents)
			w.fragmentSentEvents = 0
		}
		d := time.Since(sendStart)
		if d > spilloverSendThreshold {
			sawSlow = true
		}
		w.RecordSend(d, int64(end))
		clear(w.pendingEvents[:end])
		clear(w.pendingFrames[:end])
		clear(w.pendingStorage[:end])
		w.pendingEvents = w.pendingEvents[end:]
		w.pendingFrames = w.pendingFrames[end:]
		w.pendingStorage = w.pendingStorage[end:]
		if len(w.pendingEvents) == 0 {
			w.pendingEvents, w.pendingFrames, w.pendingStorage = nil, nil, nil
			w.pendingBytes = 0
		}
		w.hasPendingRevision.Store(len(w.pendingEvents) > 0)
		return true
	}
	flushPartial := func() bool {
		if !w.fragment || w.pendingBytes <= s.watchResponseByteLimit() || len(w.pendingEvents) < 2 {
			return true
		}
		// A later storage revision is producer evidence that the earlier one
		// ended. Finish that revision first, then split only the current one;
		// otherwise a multi-revision batch could become one enormous fragment.
		for w.pendingStorage[0] != w.pendingStorage[len(w.pendingStorage)-1] {
			prefix := readyPrefix()
			if prefix == 0 {
				if aw := snd.watch(watchID); aw != nil {
					aw.requestClose(status.Error(codes.Unavailable, "watch revision boundary unproven at fragment limit"), true)
				}
				return false
			}
			if !flush(prefix) {
				return false
			}
			if w.fragmentParked.Load() {
				return true
			}
			if w.pendingBytes <= s.watchResponseByteLimit() || len(w.pendingEvents) < 2 {
				return true
			}
		}
		end := len(w.pendingEvents) - 1
		start := time.Now()
		err := s.sendPartialWatchFragment(snd, watchID, watchHeaderRevision(w.pendingEvents[:end]), w.pendingEvents[:end])
		if errors.Is(err, errWatchFragmentBusy) {
			return true
		}
		if err != nil {
			if !isWatchDeliveryClosedErr(err) {
				logger.ErrorContext(ctx, "Failed watch fragment send (pool)", "watchID", watchID, "error", err)
				w.IncrDeliveryErrors()
			}
			return false
		}
		w.fragmentSentEvents += end
		w.RecordSend(time.Since(start), int64(end))
		clear(w.pendingEvents[:end])
		clear(w.pendingFrames[:end])
		clear(w.pendingStorage[:end])
		w.pendingEvents = w.pendingEvents[end:]
		w.pendingFrames = w.pendingFrames[end:]
		w.pendingStorage = w.pendingStorage[end:]
		w.pendingBytes = watchEventBytes(w.pendingEvents[0])
		return true
	}

	sendProgress := func(marker watchEvent) bool {
		aw := snd.watch(watchID)
		if aw == nil {
			return false
		}
		sendStart := time.Now()
		sent, err := s.sendWatchProgress(snd, aw, nil, marker.progressComplete)
		if err != nil {
			if errors.Is(err, errWatchFragmentBusy) {
				w.pendingProgress = &marker
				return true
			}
			if !isWatchDeliveryClosedErr(err) {
				logger.ErrorContext(ctx, "Failed watch progress notify (pool)", "watchID", watchID, "error", err)
			}
			return false
		}
		if !sent {
			return true
		}
		d := time.Since(sendStart)
		if d > spilloverSendThreshold {
			sawSlow = true
		}
		return true
	}

	if ctx.Err() != nil || snd.ctx.Err() != nil {
		return false, false
	}
	if w.fragmentParked.Load() {
		return true, false
	}
	if !flushPartial() {
		return false, false
	}
	if w.fragmentParked.Load() {
		return true, false
	}
	if w.pendingProgress != nil {
		if end := readyPrefix(); end > 0 {
			return flush(end), sawSlow
		}
		if snd.fragmentOwner.Load() != watchID {
			marker := *w.pendingProgress
			w.pendingProgress = nil
			sent := sendProgress(marker)
			return sent, sawSlow
		}
		if len(w.ch) == 0 {
			return true, false
		}
	}

	for range maxBatch {
		msg, ok := w.tryReceive()
		if !ok {
			break
		}
		if msg.event.Kv == nil {
			if len(w.pendingEvents) > 0 {
				if w.pendingProgress == nil {
					w.pendingProgress = &msg
				}
				break
			}
			if snd.fragmentOwner.Load() == watchID {
				if w.pendingProgress == nil {
					w.pendingProgress = &msg
				}
				break
			}
			sent := sendProgress(msg)
			return sent, sawSlow
		}
		if evt := s.processWatchEvent(ctx, msg.event, watchID, w, prevKv, &maxRev); evt != nil {
			if len(w.pendingStorage) == 0 || w.pendingStorage[len(w.pendingStorage)-1] != msg.storageRevision {
				w.pendingBytes = 0
			}
			w.pendingBytes += watchEventBytes(evt)
			if s.watchRevisionTooLarge(w, w.pendingBytes) {
				return false, false
			}
			w.pendingEvents = append(w.pendingEvents, evt)
			w.pendingFrames = append(w.pendingFrames, msg.framed)
			w.pendingStorage = append(w.pendingStorage, msg.storageRevision)
			w.hasPendingRevision.Store(true)
			if !flushPartial() {
				return false, sawSlow
			}
			if w.fragmentParked.Load() {
				return true, sawSlow
			}
		} else {
			w.completeDelivery([]int64{msg.storageRevision})
		}
	}
	if end := readyPrefix(); end > 0 {
		return flush(end), sawSlow
	}
	return true, false
}

// Only the delivery owner reads pendingStorage. Source completion plus an empty
// channel makes the next retained revision eligible even without another event.
func (w *WatcherInfo) readyPendingRevision() bool {
	return len(w.pendingStorage) > 0 && len(w.ch) == 0 && w.producerCompleteRevision() >= w.pendingStorage[0]
}

// poolPumpWatch delivers a watcher's currently-ready events on the shard worker.
// One worker owns a given watcher at a time (static sharding), so no per-watch
// locking is needed. On a fatal send error / stream close it cancels the stream
// context (unblocking the watcher's lifecycle stream() goroutine to tear it
// down). If a send was slow, the watcher is spilled onto a dedicated goroutine
// so it can't stall its shard-mates.
func (s *Server) poolPumpWatch(w *WatcherInfo) {
	if w.fragmentParked.Load() {
		return
	}
	ok, sawSlow := s.deliverWatchBatch(w)
	if !ok {
		return
	}
	if sawSlow {
		s.spillWatch(w)
		return // Spillover now owns pendingProgress and all delivery state.
	}
	if !w.fragmentParked.Load() && (len(w.ch) > 0 || w.readyPendingRevision() || w.pendingProgress != nil && !w.hasPendingRevision.Load()) {
		s.enqueueWatchSend(w)
	}
}

// spillWatch moves a slow watcher off its shared shard worker onto a dedicated
// goroutine. Idempotent via the spilled CAS.
func (s *Server) spillWatch(w *WatcherInfo) {
	if !w.spilled.CompareAndSwap(false, true) {
		return
	}
	s.wg.Go(func() {
		s.spilledSendLoop(w)
	})
}

// spilledSendLoop is the dedicated delivery goroutine for a slow watcher. It
// waits for event readiness and delivers events, isolating slow gRPC
// sends from the shared pool. It returns the watcher to the pool once it has
// caught up and its sends are fast again (or on ctx cancel / send failure). The
// per-watch lifecycle stream() goroutine still handles teardown.
func (s *Server) spilledSendLoop(w *WatcherInfo) {
	for {
		if w.ctx.Err() != nil {
			return
		}
		readyRevision := w.readyPendingRevision()
		if w.fragmentParked.Load() || len(w.ch) == 0 && !readyRevision && (w.pendingProgress == nil || w.hasPendingRevision.Load()) {
			var ready <-chan struct{} = w.eventReadyCh
			if !w.fragmentParked.Load() {
				ready = w.eventReady()
			}
			select {
			case <-w.ctx.Done():
				return
			case <-ready:
			}
			continue
		}
		ok, sawSlow := s.deliverWatchBatch(w)
		if !ok {
			return
		}
		if !sawSlow && w.pendingProgress == nil && len(w.ch) == 0 && !w.hasPendingRevision.Load() {
			// Complete all owner-state access before release. A stale queued entry
			// may immediately let the pool take ownership after this store.
			w.spilled.Store(false)
			s.enqueueWatchSend(w) // Unconditional: cover producers racing handback.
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

// watchIndexPolling reports whether live watch delivery polls the
// per-pattern watch index, which needs patterns registered with every writer.
func (s *Server) watchIndexPolling() bool {
	return s.opts != nil && s.opts.WatchIndexPolling
}

// unregisterWatchPattern removes the watch pattern registration from the store.
// This must be called when a watcher is torn down to avoid leaking pattern entries.
func (s *Server) unregisterWatchPattern(key, rangeEnd []byte) {
	if !s.watchIndexPolling() {
		return // the tailer registers no pattern
	}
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

	return eventMatchesKeyAndFilters(evt, watcher.key, watcher.rangeEnd, watcher.filters)
}

// eventMatchesKeyAndFilters checks whether an event's key and type match a
// watcher's key range and type filter configuration. This is the shared core
// logic used by both (*Server).eventMatchesWatcher and
// (*DefaultBroadcaster).eventMatchesWatcher.
//
// Key matching:
//   - If key is empty: matches all keys
//   - If rangeEnd is empty: exact key match
//   - If rangeEnd is non-empty: range match [key, rangeEnd)
//
// Type matching:
//   - If filters is empty: matches all types
//   - If filters is non-empty: event type must be in the list
func eventMatchesKeyAndFilters(evt *mvccpb.Event, key, rangeEnd []byte, filters []mvccpb.Event_EventType) bool {
	// Check key matching
	if len(key) > 0 {
		if len(rangeEnd) == 0 {
			// Single key watch
			if !bytes.Equal(key, evt.Kv.Key) {
				return false
			}
		} else {
			// Range watch: [key, rangeEnd)
			// Key must be >= key AND < rangeEnd
			if bytes.Compare(evt.Kv.Key, key) < 0 {
				return false
			}
			if bytes.Compare(evt.Kv.Key, rangeEnd) >= 0 {
				return false
			}
		}
	}

	// Check event type filters
	if len(filters) > 0 {
		matched := slices.Contains(filters, evt.Type)
		if !matched {
			return false
		}
	}

	return true
}

// isPrefixWatch reports whether the key/rangeEnd pair represents a prefix watch.
// A prefix watch has rangeEnd equal to key with the last byte incremented by one.
func isPrefixWatch(key, rangeEnd []byte) bool {
	if len(key) == 0 || len(rangeEnd) != len(key) {
		return false
	}
	if !bytes.Equal(rangeEnd[:len(rangeEnd)-1], key[:len(key)-1]) {
		return false
	}
	return rangeEnd[len(rangeEnd)-1] == key[len(key)-1]+1
}

// parseWatchFilters converts etcd watch filter types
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
