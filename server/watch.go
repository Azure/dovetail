// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"runtime"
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
}

func (aw *activeWatch) requestClose(reason error, sendCancel bool) {
	aw.closeMu.Lock()
	if aw.close == nil && !aw.finalized.Load() {
		aw.delivering.Store(false)
		aw.close = &watchCloseRequest{reason: reason, sendCancel: sendCancel}
	}
	aw.closeMu.Unlock()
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

// minLastDeliveredRevision returns the minimum lastDeliveredRevision across all
// active watchers on this gRPC stream. This is the safe revision for a
// ProgressRequest response (WatchID = InvalidWatchID) which broadcasts to all
// substreams in the etcd client — each watcher advances its nextRev to
// Header.Revision+1, so overshooting would cause event loss on reconnection.
//
// If there are no active watchers, returns SafeRevision() as a safe fallback
// (there are no watchers to overshoot).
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
		server:    s,
		w:         w,
		ctx:       ctx,
		recvCh:    make(chan watchRecvResult),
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
		select {
		case ws.recvCh <- watchRecvResult{req: req, err: err}:
		case <-ws.ctx.Done():
			return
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

		// Register the watch pattern in the registry for write-time indexing.
		// This enables efficient watch scanning by writing matching events to dedicated indexes.
		// version > 0 means a new pattern was created; version == 0 means refcount increment.
		var patternVersion int64
		if len(t.CreateRequest.RangeEnd) == 0 {
			// Single key watch (exact match)
			patternVersion = s.store.RegisterExactWatch(t.CreateRequest.Key)
		} else {
			if isPrefixWatch(t.CreateRequest.Key, t.CreateRequest.RangeEnd) {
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
			wr.WaitForPeerAck(ws.w.Context(), patternVersion, syncTimeout)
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

		watchID := s.broadcaster.RegisterWithFilter(
			startRev,
			t.CreateRequest.Key,
			t.CreateRequest.RangeEnd,
			t.CreateRequest.PrevKv,
			t.CreateRequest.ProgressNotify,
			filters,
		)
		wi := s.broadcaster.Get(watchID)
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
		hdr.Revision = s.store.SafeRevision()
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
		if poolMode {
			if wi != nil {
				wi.snd.Store(ws.sender)
				s.enqueueWatchSend(wi)
			}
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
		// Use the minimum lastDeliveredRevision across all active watchers
		// on this gRPC stream. This mirrors etcd's progressIfSync() which
		// only sends a progress notification when ALL watchers are synced
		// through the store's current revision. Using SafeRevision() here
		// would race: pollEvents() may not have scanned up to SafeRevision
		// yet, so the progress header would promise delivery of revisions
		// that haven't been polled — causing kube-apiserver watchCache to
		// advance its resourceVersion past events it hasn't received.
		progressRev := s.minLastDeliveredRevision(ws.active)
		progResp, progHdr := acquireWatchResponse()
		progHdr.Revision = progressRev
		progResp.WatchId = int64(etcdutil.InvalidWatchID)
		if err := sendVia(ws.sender, progResp); err != nil {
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
	watch  *activeWatch
	kind   watchSendKind
	msg    any
	pooled *etcdserverpb.WatchResponse
	done   chan error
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
	failOnce sync.Once
	failMu   sync.RWMutex
	failErr  error
}

func (s *Server) newStreamSender(ctx context.Context, w etcdserverpb.Watch_WatchServer) *streamSender {
	pumpCtx, cancel := context.WithCancel(ctx)
	snd := &streamSender{
		server: s,
		w:      w, ctx: pumpCtx, cancel: cancel,
		requests: make(chan watchSendRequest), fatal: make(chan error, 1), done: make(chan struct{}),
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
	for {
		select {
		case <-snd.ctx.Done():
			return
		case req := <-snd.requests:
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
			snd.deadline.Store(time.Now().Add(sendTimeout).UnixNano())
			err := snd.w.SendMsg(req.msg)
			snd.deadline.Store(0)
			releaseWatchResponse(req.pooled)
			if err != nil {
				snd.fail(err, watchStreamFailureSendError)
				req.done <- snd.failure()
				return
			}
			req.done <- nil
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
	select {
	case snd.requests <- req:
		// Ownership has transferred to the sender pump.
	case <-snd.ctx.Done():
		releaseWatchResponse(pooled)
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
	wd.mu.Lock()
	for snd := range wd.senders {
		if d := snd.deadline.Load(); d != 0 && nowNanos > d {
			expired = append(expired, snd)
		}
	}
	wd.mu.Unlock()
	// Report outside the lock so the supervisor can remove this sender.
	for _, snd := range expired {
		snd.fail(status.Error(codes.DeadlineExceeded, "watch send timeout"), watchStreamFailureSendTimeout)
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
const maxWatchMultiBufferFrames = 1024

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

// sendEventBatch synchronously sends one WatchResponse carrying events with the
// given header revision. framed holds the per-event pre-marshalled frames
// aligned 1:1 with events; when every frame is present the response is assembled
// from shared bytes (no per-watcher proto marshal), otherwise it falls back to
// the pooled WatchResponse marshal path — byte-identical either way. Returns the
// send error (nil on success).
func (s *Server) sendEventBatch(snd *streamSender, watchID, hdrRev int64, events []*mvccpb.Event, framed [][]byte) error {
	aw := snd.watch(watchID)
	if aw == nil {
		return errStaleWatchDelivery
	}
	if allFramed(framed) {
		if pre := s.buildPreEncodedBatch(watchID, hdrRev, framed); pre != nil {
			return snd.sendWatch(aw, watchSendDelivery, pre, nil)
		}
	}
	response, hdr := acquireWatchResponse()
	hdr.Revision = hdrRev
	response.WatchId = watchID
	response.Events = events
	s.setCommonHeaders(response.Header)
	return snd.sendWatch(aw, watchSendDelivery, response, response)
}

func (s *Server) stream(ctx context.Context, aw *activeWatch, snd *streamSender, poolMode bool) {
	defer aw.finishStream()
	watchID := aw.id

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
	// readiness notification / ctx with zero periodic wakeups.
	flushTimer := time.NewTimer(flushInterval)
	stopTimer(flushTimer)
	defer flushTimer.Stop()

	watcherInfo := s.broadcaster.Get(watchID)
	if watcherInfo == nil {
		return
	}

	// In pool mode the shared send-worker pool drains watcherInfo.ch and delivers
	// events; this goroutine handles only lifecycle (ctx cancel / compaction
	// cancel). Only legacy delivery waits for event readiness here.

	for {
		var eventReady <-chan struct{}
		if !poolMode {
			eventReady = watcherInfo.eventReady()
		}
		select {
		case <-ctx.Done():
			return
		case <-watcherInfo.ctx.Done():
			// Unregister may originate outside this session. Do not emit another
			// cancel response, but hand final pattern/map cleanup to the owner.
			aw.requestClose(etcderrors.ErrGRPCWatchCanceled, false)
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
				if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(batch[:s.opts.MaxWatchBatchSize]), batch[:s.opts.MaxWatchBatchSize], framedBatch[:s.opts.MaxWatchBatchSize]); err != nil {
					if isWatchDeliveryClosedErr(err) {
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
			if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(batch), batch, framedBatch); err != nil {
				if isWatchDeliveryClosedErr(err) {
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

		case <-eventReady:
			msg, ok := watcherInfo.tryReceive()
			if !ok {
				continue
			}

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
				if err := snd.sendWatch(aw, watchSendDelivery, response, response); err != nil {
					if isWatchDeliveryClosedErr(err) {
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
			if evt := s.processWatchEvent(ctx, msg.event, watchID, watcherInfo, watcherInfo.prevKv, &maxRev); evt != nil {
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
				nextMsg, ok := watcherInfo.tryReceive()
				if !ok {
					break drainLoop
				}

				// Progress notification in drain: flush current batch first,
				// then send the progress notification.
				if nextMsg.event.Kv == nil {
					// Send accumulated real events first
					if len(batch) > 0 {
						sendStart := time.Now()
						if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(batch), batch, framedBatch); err != nil {
							if isWatchDeliveryClosedErr(err) {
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
					if err := snd.sendWatch(aw, watchSendDelivery, response, response); err != nil {
						if isWatchDeliveryClosedErr(err) {
							logger.DebugContext(ctx, "watch stream closed during progress notify", "watchID", watchID, "error", err)
							return
						}
						logger.ErrorContext(ctx, "Failed watch progress notify", "watchID", watchID, "error", err)
						return
					}
					watcherInfo.RecordSend(time.Since(sendStart), 0)
					break drainLoop
				}

				if evt := s.processWatchEvent(ctx, nextMsg.event, watchID, watcherInfo, watcherInfo.prevKv, &maxRev); evt != nil {
					batch = append(batch, evt)
					framedBatch = append(framedBatch, nextMsg.framed)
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
					if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(batch[:end]), batch[:end], framedBatch[:end]); err != nil {
						if isWatchDeliveryClosedErr(err) {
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
	// watchSendShardQueueCap bounds each send-worker shard queue. Because a
	// watcher is enqueued at most once at a time (deduped via
	// WatcherInfo.sendQueued), a shard's depth never exceeds the watchers hashed
	// to it, so this generous cap makes enqueue effectively non-blocking at
	// realistic watcher counts.
	watchSendShardQueueCap = 1 << 16

	// spilloverSendThreshold is the per-send duration above which a watcher is
	// moved off its shared shard worker onto a dedicated goroutine (see above).
	// Healthy clients send in well under a millisecond; this only triggers on
	// genuine HTTP/2 flow-control backpressure from a slow/stuck consumer.
	spilloverSendThreshold = 50 * time.Millisecond
)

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
	n := runtime.GOMAXPROCS(0) / 2
	if n < 4 {
		n = 4
	}
	if n > 16 {
		n = 16
	}
	return n
}

// startWatchSendPool starts the shared send-worker pool with the given number of
// workers. Called once at server open, before any watcher registers.
func (s *Server) startWatchSendPool(ctx context.Context, workers int) {
	s.watchSendShards = make([]chan *WatcherInfo, workers)
	for i := 0; i < workers; i++ {
		q := make(chan *WatcherInfo, watchSendShardQueueCap)
		s.watchSendShards[i] = q
		s.wg.Add(1)
		go func(q chan *WatcherInfo) {
			defer s.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case w := <-q:
					// Clear the dedup flag BEFORE draining so any event queued
					// after this point re-enqueues the watcher (no lost wakeup).
					w.sendQueued.Store(false)
					if w.ctx.Err() != nil {
						continue
					}
					// A spilled watcher is owned by its dedicated goroutine.
					if w.spilled.Load() {
						continue
					}
					s.poolPumpWatch(w)
				}
			}
		}(q)
	}
	logger.InfoContext(ctx, "watch send-worker pool started", "workers", workers)
}

// enqueueWatchSend schedules a watcher with pending events onto its owning
// worker's shard queue. Deduplicated: a watcher is enqueued at most once until
// its worker drains it. Safe for concurrent producers (fan-out poller, replay,
// progress). Wired as the broadcaster's sendReadyHook when the pool is enabled.
func (s *Server) enqueueWatchSend(w *WatcherInfo) {
	if len(s.watchSendShards) == 0 || w.snd.Load() == nil {
		return
	}
	// A spilled watcher's dedicated goroutine waits on eventReadyCh; the
	// broadcaster already signaled it after enqueue, so no shard work is needed.
	if w.spilled.Load() {
		return
	}
	if !w.sendQueued.CompareAndSwap(false, true) {
		return // already queued for delivery
	}
	// Depth is bounded by watchers-per-shard (dedup), so this generously-buffered
	// send effectively never blocks; if it ever did it would only backpressure
	// the producer (workers never depend on producers, so no deadlock).
	s.watchSendShards[uint64(w.watchID)%uint64(len(s.watchSendShards))] <- w
}

// deliverWatchBatch processes an optional first event dequeued by tryReceive, then
// non-blocking-drains the rest of the watcher's channel, delivering batched
// WatchResponses to the gRPC stream (respecting MaxWatchBatchSize, handling
// progress notifications, out-of-order detection, and health accounting —
// behaviour-identical to the legacy stream() event path). It is the shared
// delivery core used by both the shard worker (poolPumpWatch) and the spillover
// goroutine (spilledSendLoop).
//
// Returns ok=false if the stream must be torn down (send failure / channel
// closed), and sawSlow=true if any send exceeded spilloverSendThreshold.
func (s *Server) deliverWatchBatch(w *WatcherInfo, first *watchEvent) (ok bool, sawSlow bool) {
	snd := w.snd.Load()
	if snd == nil {
		return true, false
	}
	watchID := w.watchID
	prevKv := w.prevKv
	ctx := w.ctx
	maxBatch := s.opts.MaxWatchBatchSize

	var batch []*mvccpb.Event
	var framedBatch [][]byte
	maxRev := w.maxDeliveredModRev.Load()

	flush := func() bool {
		for len(batch) > 0 {
			end := len(batch)
			if maxBatch > 0 && end > maxBatch {
				end = maxBatch
			}
			sendStart := time.Now()
			if err := s.sendEventBatch(snd, watchID, watchHeaderRevision(batch[:end]), batch[:end], framedBatch[:end]); err != nil {
				if !isWatchDeliveryClosedErr(err) {
					logger.ErrorContext(ctx, "Failed watch send (pool)", "watchID", watchID, "error", err)
					w.IncrDeliveryErrors()
				}
				return false
			}
			d := time.Since(sendStart)
			if d > spilloverSendThreshold {
				sawSlow = true
			}
			w.RecordSend(d, int64(end))
			batch = batch[end:]
			framedBatch = framedBatch[end:]
		}
		batch = batch[:0]
		framedBatch = framedBatch[:0]
		return true
	}

	sendProgress := func() bool {
		aw := snd.watch(watchID)
		if aw == nil {
			return false
		}
		response, hdr := acquireWatchResponse()
		hdr.Revision = w.LastDeliveredRevision()
		response.WatchId = watchID
		s.setCommonHeaders(response.Header)
		sendStart := time.Now()
		if err := snd.sendWatch(aw, watchSendDelivery, response, response); err != nil {
			if !isWatchDeliveryClosedErr(err) {
				logger.ErrorContext(ctx, "Failed watch progress notify (pool)", "watchID", watchID, "error", err)
			}
			return false
		}
		d := time.Since(sendStart)
		if d > spilloverSendThreshold {
			sawSlow = true
		}
		w.RecordSend(d, 0)
		return true
	}

	// handle processes one drained message: a progress notification (nil Kv)
	// flushes then sends the progress; a real event is appended and flushed when
	// the batch cap is reached. Returns false if the stream must tear down.
	handle := func(msg watchEvent) bool {
		if msg.event.Kv == nil {
			return flush() && sendProgress()
		}
		if evt := s.processWatchEvent(ctx, msg.event, watchID, w, prevKv, &maxRev); evt != nil {
			batch = append(batch, evt)
			framedBatch = append(framedBatch, msg.framed)
		}
		if maxBatch > 0 && len(batch) >= maxBatch {
			return flush()
		}
		return true
	}

	if first != nil {
		if !handle(*first) {
			w.maxDeliveredModRev.Store(maxRev)
			return false, sawSlow
		}
	}

	for {
		msg, ok := w.tryReceive()
		if !ok {
			flushed := flush()
			w.maxDeliveredModRev.Store(maxRev)
			return flushed, sawSlow
		}
		if !handle(msg) {
			w.maxDeliveredModRev.Store(maxRev)
			return false, sawSlow
		}
	}
}

// poolPumpWatch delivers a watcher's currently-ready events on the shard worker.
// One worker owns a given watcher at a time (static sharding), so no per-watch
// locking is needed. On a fatal send error / stream close it cancels the stream
// context (unblocking the watcher's lifecycle stream() goroutine to tear it
// down). If a send was slow, the watcher is spilled onto a dedicated goroutine
// so it can't stall its shard-mates.
func (s *Server) poolPumpWatch(w *WatcherInfo) {
	ok, sawSlow := s.deliverWatchBatch(w, nil)
	if !ok {
		return
	}
	if sawSlow {
		s.spillWatch(w)
	}
}

// spillWatch moves a slow watcher off its shared shard worker onto a dedicated
// goroutine. Idempotent via the spilled CAS.
func (s *Server) spillWatch(w *WatcherInfo) {
	if !w.spilled.CompareAndSwap(false, true) {
		return
	}
	s.wg.Add(1)
	go s.spilledSendLoop(w)
}

// spilledSendLoop is the dedicated delivery goroutine for a slow watcher. It
// waits for event readiness and delivers events, isolating slow gRPC
// sends from the shared pool. It returns the watcher to the pool once it has
// caught up and its sends are fast again (or on ctx cancel / send failure). The
// per-watch lifecycle stream() goroutine still handles teardown.
func (s *Server) spilledSendLoop(w *WatcherInfo) {
	defer s.wg.Done()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.eventReady():
			first, ok := w.tryReceive()
			if !ok {
				continue
			}
			ok, sawSlow := s.deliverWatchBatch(w, &first)
			if !ok {
				return
			}
			// Caught up and fast again → return to the shared pool. Clearing
			// spilled first then re-checking the channel (with sendQueued dedup
			// in enqueueWatchSend) ensures any event racing in is not stranded.
			if !sawSlow && len(w.ch) == 0 {
				w.spilled.Store(false)
				if len(w.ch) > 0 {
					s.enqueueWatchSend(w)
				}
				return
			}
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
		matched := false
		for _, filter := range filters {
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
