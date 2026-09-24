// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"container/heap"
	"context"
	"errors"
	"time"

	"github.com/Azure/dovetail/pkg/etcdutil"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Entries exist only while a storage revision has outstanding deliveries.
// Indexed removal avoids retaining completed revisions behind a blocked minimum.
type outstandingRevision struct {
	revision int64
	count    int
	index    int
}

type revisionHeap []*outstandingRevision

func (h revisionHeap) Len() int           { return len(h) }
func (h revisionHeap) Less(i, j int) bool { return h[i].revision < h[j].revision }
func (h revisionHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *revisionHeap) Push(v any) {
	n := v.(*outstandingRevision)
	n.index = len(*h)
	*h = append(*h, n)
}
func (h *revisionHeap) Pop() any {
	last := len(*h) - 1
	n := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return n
}

// DeliveryCertificate is the inclusive locally completed storage revision,
// capped by the caller's store safe revision. It is not a client ACK or a
// reconnect retention lease. Source completeness and selection are assumed.
func (w *WatcherInfo) DeliveryCertificate(safe int64) int64 {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	return w.deliveryCertificateLocked(safe)
}

func (w *WatcherInfo) deliveryCertificateLocked(safe int64) int64 {
	bound := min(safe, w.producerComplete)
	if len(w.outstandingHeap) > 0 {
		bound = min(bound, w.outstandingHeap[0].revision-1)
	}
	return max(0, bound)
}

func (w *WatcherInfo) advanceProducerComplete(revision int64) {
	w.deliveryMu.Lock()
	advanced := revision > w.producerComplete
	w.producerComplete = max(w.producerComplete, revision)
	w.deliveryMu.Unlock()
	if advanced && w.hasPendingRevision.Load() {
		w.signalEventReady()
		if w.owner != nil && w.owner.sendReadyHook != nil {
			w.owner.sendReadyHook(w)
		}
	}
}

func (w *WatcherInfo) producerCompleteRevision() int64 {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	return w.producerComplete
}

// tryPublish counts and publishes atomically with tryReceive. Hooks and capacity
// waits must run outside deliveryMu. Markers freeze C, not a later cursor read.
func (w *WatcherInfo) tryPublish(msg watchEvent) bool {
	w.deliveryMu.Lock()
	if w.ctx.Err() != nil || w.cancelSignaled {
		w.deliveryMu.Unlock()
		return false
	}
	if msg.event.Kv == nil {
		msg.progressComplete = w.producerComplete
	}
	select {
	case w.ch <- msg:
		advanced := false
		if msg.storageRevision > 0 {
			if w.lastPublishedStorageRevision > 0 && msg.storageRevision > w.lastPublishedStorageRevision && msg.storageRevision-1 > w.producerComplete {
				w.producerComplete = msg.storageRevision - 1
				advanced = true
			}
			w.lastPublishedStorageRevision = max(w.lastPublishedStorageRevision, msg.storageRevision)
			if w.outstanding == nil {
				w.outstanding = make(map[int64]*outstandingRevision)
			}
			n := w.outstanding[msg.storageRevision]
			if n == nil {
				n = &outstandingRevision{revision: msg.storageRevision}
				w.outstanding[msg.storageRevision] = n
				heap.Push(&w.outstandingHeap, n)
			}
			n.count++
		}
		w.deliveryMu.Unlock()
		if advanced && w.hasPendingRevision.Load() {
			w.signalEventReady()
			if w.owner != nil && w.owner.sendReadyHook != nil {
				w.owner.sendReadyHook(w)
			}
		}
		return true
	default:
		w.deliveryMu.Unlock()
		return false
	}
}

func (w *WatcherInfo) completeDelivery(revisions []int64) {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	for _, rev := range revisions {
		if n := w.outstanding[rev]; n != nil {
			n.count--
			if n.count == 0 {
				heap.Remove(&w.outstandingHeap, n.index)
				delete(w.outstanding, rev)
			}
		}
	}
}

func (w *WatcherInfo) completeFragmentDelivery(revision int64, count int) {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	if n := w.outstanding[revision]; n != nil {
		n.count -= count
		if n.count == 0 {
			heap.Remove(&w.outstandingHeap, n.index)
			delete(w.outstanding, revision)
		}
	}
}

// waitReplayCapacity runs before admission, subscription and snapshot acquisition.
// Even an empty exhaustion probe needs capacity: a full final page can therefore
// time out here without certifying exhaustion if the consumer never drains.
func (b *DefaultBroadcaster) waitReplayCapacity(ctx context.Context, w *WatcherInfo) error {
	if err := replayContextError(ctx, w.ctx); err != nil {
		return err
	}
	if len(w.ch) < cap(w.ch) {
		return nil
	}
	deadline := time.Now().Add(b.replayDeliveryTimeoutDuration)
	timer := time.NewTimer(b.replayDeliveryTimeoutDuration)
	defer timer.Stop()
	for {
		if err := replayContextError(ctx, w.ctx); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return errReplayDeliveryTimeout
		}
		if len(w.ch) < cap(w.ch) {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-w.ctx.Done():
		case <-timer.C:
		case <-w.capacityReadyCh:
		}
	}
}

func (b *DefaultBroadcaster) publishReplay(ctx context.Context, w *WatcherInfo, msg watchEvent) error {
	timer := time.NewTimer(b.replayDeliveryTimeoutDuration)
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.ctx.Err(); err != nil {
			return err
		}
		if w.tryPublish(msg) {
			w.signalEventReady()
			if b.sendReadyHook != nil {
				b.sendReadyHook(w)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.ctx.Done():
			return w.ctx.Err()
		case <-timer.C:
			return errReplayDeliveryTimeout
		case <-w.capacityReadyCh:
		}
	}
}

// MinActiveCompactionBound returns the inclusive minimum delivery certificate
// across every registered watch, including waiting and replaying watches.
// present distinguishes an active bound of zero from no registered watches.
func (b *DefaultBroadcaster) MinActiveCompactionBound() (bound int64, present bool) {
	safe := b.store.SafeRevision()
	b.watchers.Range(func(_, value any) bool {
		certificate := value.(*WatcherInfo).DeliveryCertificate(safe)
		if !present || certificate < bound {
			bound = certificate
		}
		present = true
		return true
	})
	return bound, present
}

// Sequence zero denotes a completed revision, after every partial cursor at r.
func cursorBefore(rev, seq, otherRev, otherSeq int64) bool {
	return rev < otherRev || (rev == otherRev && seq != 0 && (otherSeq == 0 || seq < otherSeq))
}

func progressEvent() watchEvent {
	return watchEvent{event: &mvccpb.Event{Type: mvccpb.PUT}}
}

var errWatchProgressSuppressed = errors.New("watch progress suppressed below sent floor")

// sent=false, err=nil means intentional suppression, not stale/terminal delivery.
// targets is an immutable membership snapshot; only the pump samples certificates
// and floors at admission, after completing the preceding send.
func (s *Server) sendWatchProgress(snd *streamSender, aw *activeWatch, targets []*activeWatch, frozen int64) (sent bool, err error) {
	response, _ := acquireWatchResponse()
	response.WatchId = int64(etcdutil.InvalidWatchID)
	kind := watchSendGeneral
	if aw != nil {
		response.WatchId = aw.id
		kind = watchSendDelivery
		targets = []*activeWatch{aw}
	}
	s.setCommonHeaders(response.Header)
	err = snd.sendRequest(watchSendRequest{
		watch: aw, kind: kind, msg: response, pooled: response,
		done: make(chan error, 1), progress: true,
		progressTargets: targets, frozenComplete: frozen, progressSafe: s.store.SafeRevision,
	})
	if errors.Is(err, errWatchProgressSuppressed) {
		return false, nil
	}
	return err == nil, err
}
