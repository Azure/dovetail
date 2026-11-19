// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"sync"
	"time"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// watchTailer delivers live watch events from kv_events. One goroutine per
// broadcaster reads every event after its position through the safe revision
// once, in (revision, event_id) order, and fans each one out in memory to the
// member watchers it matches. Writers record nothing per watch, so a write
// is delivered whether or not its writer knew about the watch.
//
// Members are synced: each has every matching event at or below the tailer's
// position. A watcher joins once it has caught up from history; a member
// whose channel fills leaves and catches up from history on its own, so one
// slow watcher never holds back the others or re-reads for them.
//
// Thread safety: mu protects members and joins. pos is owned by the run
// goroutine.
type watchTailer struct {
	b      *DefaultBroadcaster
	wakeCh chan struct{}

	mu      sync.Mutex
	members map[*WatcherInfo]struct{}
	joins   []*WatcherInfo

	// pos is the last processed (revision, event_id); event_id zero means
	// the revision is complete.
	posRev, posEID int64
}

func newWatchTailer(b *DefaultBroadcaster) *watchTailer {
	return &watchTailer{
		b:       b,
		wakeCh:  make(chan struct{}, 1),
		members: make(map[*WatcherInfo]struct{}),
	}
}

func (t *watchTailer) wake() {
	select {
	case t.wakeCh <- struct{}{}:
	default:
	}
}

// join hands w to the tailer. Its cursor must cover every matching event it
// has been sent; the tailer sends the rest.
func (t *watchTailer) join(w *WatcherInfo) {
	t.mu.Lock()
	t.joins = append(t.joins, w)
	t.mu.Unlock()
	t.wake()
}

func (t *watchTailer) remove(w *WatcherInfo) {
	t.mu.Lock()
	delete(t.members, w)
	t.mu.Unlock()
}

// run is the tailer loop. It exits when ctx is cancelled (broadcaster
// shutdown).
func (t *watchTailer) run(ctx context.Context) {
	ticker := time.NewTicker(t.b.watcherPollDuration)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.wakeCh:
		case <-ticker.C:
		}
		for ctx.Err() == nil {
			t.admitJoins(ctx)
			more, err := t.step(ctx)
			if err != nil {
				if ctx.Err() == nil {
					logger.WarnContext(ctx, "Watch tailer read failed", "error", err)
				}
				break
			}
			if !more {
				break
			}
		}
	}
}

// cursorOf returns w's delivered cursor, clamped to its start.
func cursorOf(w *WatcherInfo) (int64, int64) {
	rev, eid := w.LastDeliveredCursor()
	if rev < w.startRev-1 {
		return w.startRev - 1, 0
	}
	return rev, eid
}

// admitJoins makes pending joiners members. A joiner behind the tailer's
// position first reads its gap from history; one that cannot fit the gap in
// its channel catches up on its own and joins again.
func (t *watchTailer) admitJoins(ctx context.Context) {
	t.mu.Lock()
	joins := t.joins
	t.joins = nil
	idle := len(t.members) == 0
	t.mu.Unlock()
	if len(joins) == 0 {
		return
	}
	if idle {
		// Nothing below the earliest joiner is owed to anyone, so start
		// there instead of reading what no member needs.
		rev, eid := int64(-1), int64(0)
		for _, w := range joins {
			r, e := cursorOf(w)
			if rev < 0 || cursorBefore(r, e, rev, eid) {
				rev, eid = r, e
			}
		}
		t.posRev, t.posEID = rev, eid
	}
	for _, w := range joins {
		if w.ctx.Err() != nil {
			continue
		}
		rev, eid := cursorOf(w)
		if cursorBefore(rev, eid, t.posRev, t.posEID) {
			// The gap ends at the tailer's revision; events of a partially
			// processed revision past its position are skipped by cursor.
			done, err := t.b.deliverHistory(ctx, w, t.posRev)
			if errors.Is(err, errWatcherCompacted) {
				continue
			}
			if err != nil || !done {
				if err != nil && ctx.Err() == nil && w.ctx.Err() == nil {
					logger.WarnContext(ctx, "Watch join history read failed", "watchID", w.WatchID(), "error", err)
				}
				t.b.startCatchUp(w)
				continue
			}
		}
		t.mu.Lock()
		if w.ctx.Err() == nil {
			t.members[w] = struct{}{}
			w.setReplaying(false)
		}
		t.mu.Unlock()
	}
}

// errWatcherCompacted reports that a watcher's cursor fell below the
// compacted revision; it has been cancelled with ErrGRPCCompacted.
var errWatcherCompacted = errors.New("watcher cursor is below the compacted revision")

// tailedEvent is one event of a tailer page with the frames shared by every
// member that receives it in the same shape.
type tailedEvent struct {
	event        *mvccpb.Event
	revision     int64
	eventID      int64
	framedNoPrev []byte
	framedPrev   []byte
}

// step reads one page after the tailer's position and fans it out. It
// reports whether the page was full, so more may follow immediately.
func (t *watchTailer) step(ctx context.Context) (more bool, err error) {
	b := t.b
	t.mu.Lock()
	members := make([]*WatcherInfo, 0, len(t.members))
	for w := range t.members {
		if w.ctx.Err() != nil {
			delete(t.members, w)
			continue
		}
		members = append(members, w)
	}
	t.mu.Unlock()
	safeRev := b.store.SafeRevision()
	if len(members) == 0 {
		t.posRev, t.posEID = max(t.posRev, safeRev), 0
		return false, nil
	}
	if compacted := b.store.CompactedRevision(); compacted > 0 && cursorBefore(t.posRev, t.posEID, compacted-1, 0) {
		// Members hold the compaction bound, so this needs an external
		// compaction past a member's certificate.
		for _, w := range members {
			if rev, eid := cursorOf(w); cursorBefore(rev, eid, compacted-1, 0) {
				w.signalCancel(etcderrors.ErrGRPCCompacted)
				t.remove(w)
			}
		}
		t.posRev, t.posEID = compacted-1, 0
		return true, nil
	}
	for _, w := range members {
		w.advanceProducerComplete(min(safeRev, w.startRev-1))
	}
	if !cursorBefore(t.posRev, t.posEID, safeRev, 0) {
		return false, nil
	}
	needPrevKv := false
	for _, w := range members {
		needPrevKv = needPrevKv || w.prevKv
	}

	snapCtx, cancel := context.WithTimeout(ctx, pollEventsSnapshotTimeout)
	snap, err := b.store.WatchSnapshot(snapCtx)
	cancel()
	if err != nil {
		return false, err
	}
	fromRev, afterEID := t.posRev, t.posEID
	if afterEID == 0 {
		fromRev++
	}
	limit := b.watchIndexScanLimit
	arena := newByteArena(65536)
	var events []tailedEvent
	var lastRev, lastEID int64
	pageCtx, pageCancel := context.WithTimeout(ctx, historicalEventsPageTimeout)
	scanErr := snap.RevisionsFilteredAfter(pageCtx, fromRev, safeRev, afterEID, limit, nil, nil, func(_ []byte, entry PackedRevisionEntry) (bool, error) {
		lastRev, lastEID = entry.Revision(), entry.EventID()
		events = append(events, tailedEvent{event: eventFromPackedEntry(arena, entry, needPrevKv), revision: lastRev, eventID: lastEID})
		return len(events) < limit, nil
	})
	pageCancel()
	snap.Close()
	if scanErr != nil {
		return false, fmt.Errorf("failed to read events after revision %d: %w", t.posRev, scanErr)
	}
	full := len(events) >= limit

	var blocked []*WatcherInfo
	for _, w := range members {
		if !b.fanOutTailed(w, events) {
			blocked = append(blocked, w)
		}
	}
	for _, w := range blocked {
		t.remove(w)
		b.startCatchUp(w)
	}
	if full {
		t.posRev, t.posEID = lastRev, lastEID
	} else {
		t.posRev, t.posEID = safeRev, 0
	}
	for _, w := range members {
		if w.ctx.Err() != nil || containsWatcher(blocked, w) {
			continue
		}
		if full {
			w.SetLastDeliveredCursor(lastRev, lastEID)
			w.advanceProducerComplete(lastRev - 1)
		} else {
			w.SetLastDeliveredCursor(safeRev, 0)
			w.advanceProducerComplete(safeRev)
		}
	}
	return full, nil
}

func containsWatcher(ws []*WatcherInfo, w *WatcherInfo) bool {
	for _, x := range ws {
		if x == w {
			return true
		}
	}
	return false
}

// fanOutTailed sends w the page events it matches past its cursor, sharing
// pre-marshalled frames across members. It returns false if w's channel
// filled; w's cursor then covers exactly what it was sent.
func (b *DefaultBroadcaster) fanOutTailed(w *WatcherInfo, events []tailedEvent) bool {
	if w.ctx.Err() != nil {
		return true
	}
	lastRev, lastEID := cursorOf(w)
	delivered := 0
	ok := true
	for i := range events {
		te := &events[i]
		if !cursorBefore(lastRev, lastEID, te.revision, te.eventID) {
			continue
		}
		if !b.eventMatchesWatcher(te.event, w) {
			continue
		}
		send := te.event
		var framed []byte
		if w.prevKv {
			if te.framedPrev == nil {
				te.framedPrev = buildFramedEventVariant(te.event, true)
			}
			framed = te.framedPrev
		} else {
			if send.PrevKv != nil {
				send = &mvccpb.Event{Type: send.Type, Kv: send.Kv}
			}
			if te.framedNoPrev == nil {
				te.framedNoPrev = buildFramedEventVariant(te.event, false)
			}
			framed = te.framedNoPrev
		}
		generation := w.drainGeneration.Load()
		if !w.tryPublish(watchEvent{event: send, framed: framed, storageRevision: te.revision}) {
			w.markChannelFull(generation)
			ok = false
			break
		}
		w.SetLastDeliveredCursor(te.revision, te.eventID)
		delivered++
	}
	if delivered > 0 {
		w.signalEventReady()
		if b.sendReadyHook != nil {
			b.sendReadyHook(w)
		}
	}
	return ok
}

// eventFromPackedEntry builds a watch event from a storage entry, copying its
// bytes into arena. PrevKv is set only when includePrevKv is.
func eventFromPackedEntry(arena *byteArena, entry PackedRevisionEntry, includePrevKv bool) *mvccpb.Event {
	var value []byte
	if entry.EventType() != mvccpb.DELETE {
		value = entry.Value()
	}
	event := &mvccpb.Event{
		Type: entry.EventType(),
		Kv: &mvccpb.KeyValue{
			Key:            arena.Copy(entry.Key()),
			Value:          arena.Copy(value),
			CreateRevision: entry.CreateRevision(),
			ModRevision:    entry.ModRevision(),
			Version:        entry.Version(),
			Lease:          entry.Lease(),
		},
	}
	if !includePrevKv {
		return event
	}
	if entry.HasPrevKv() {
		event.PrevKv = &mvccpb.KeyValue{
			Key:            event.Kv.Key,
			Value:          arena.Copy(entry.PrevKvValue()),
			CreateRevision: entry.PrevKvCreateRevision(),
			ModRevision:    entry.PrevKvModRevision(),
			Version:        entry.PrevKvVersion(),
			Lease:          entry.PrevKvLease(),
		}
	} else if entry.EventType() == mvccpb.DELETE && len(entry.Value()) > 0 {
		event.PrevKv = &mvccpb.KeyValue{
			Key:            event.Kv.Key,
			Value:          arena.Copy(entry.Value()),
			CreateRevision: entry.CreateRevision(),
			ModRevision:    entry.CreateRevision(),
			Version:        entry.Version(),
			Lease:          entry.Lease(),
		}
	}
	return event
}

// deliverHistory sends w its matching events after its cursor through
// throughRev, at most its free channel capacity in one read. It reports
// whether w is complete through throughRev. Otherwise its cursor covers what
// was sent and, after a full page, the rows read: all of them with cursor
// scans, but only the revisions before the page's last with the legacy
// fallback, which restarts at the cursor's revision. A legacy page within one
// revision that sends nothing therefore leaves the cursor in place, and is
// reread until a page reaches past that revision.
func (b *DefaultBroadcaster) deliverHistory(ctx context.Context, w *WatcherInfo, throughRev int64) (done bool, err error) {
	rev, eid := cursorOf(w)
	if !cursorBefore(rev, eid, throughRev, 0) {
		return true, nil
	}
	if compacted := b.store.CompactedRevision(); compacted > 0 && cursorBefore(rev, eid, compacted-1, 0) {
		w.signalCancel(etcderrors.ErrGRPCCompacted)
		return false, errWatcherCompacted
	}
	limit := min(b.watchIndexScanLimit, cap(w.ch)-len(w.ch))
	if limit <= 0 {
		return false, nil
	}
	fromRev, afterEID := rev, eid
	if afterEID == 0 {
		fromRev++
	}
	snapCtx, cancel := context.WithTimeout(ctx, b.historicalEventsTimeoutDuration)
	snap, err := b.store.WatchSnapshot(snapCtx)
	cancel()
	if err != nil {
		return false, err
	}
	queryLimit := snap.historyQueryLimit(b.watchIndexScanLimit, limit)
	cursorScans := snap.cursorScans()
	arena := newByteArena(65536)
	var events []tailedEvent
	scanned := 0
	pageCtx, pageCancel := context.WithTimeout(ctx, historicalEventsPageTimeout)
	scanErr := snap.RevisionsFilteredAfter(pageCtx, fromRev, throughRev, afterEID, queryLimit, w.Key(), w.RangeEnd(), func(_ []byte, entry PackedRevisionEntry) (bool, error) {
		scanned++
		events = append(events, tailedEvent{event: eventFromPackedEntry(arena, entry, w.prevKv), revision: entry.Revision(), eventID: entry.EventID()})
		return scanned < limit, nil
	})
	pageCancel()
	snap.Close()
	if scanErr != nil {
		return false, fmt.Errorf("failed to read history from revision %d through %d: %w", fromRev, throughRev, scanErr)
	}
	if !b.fanOutTailed(w, events) {
		return false, nil
	}
	if scanned >= limit {
		// fanOutTailed moves the cursor only past events it sends. Every
		// matching event of this full page was sent, so move it past the
		// rows w's filters excluded too: otherwise a page of excluded rows
		// is reread forever. A legacy scan restarts at the cursor's
		// revision, so there it moves only past whole revisions, keeping the
		// next scan's skipped rows no more than before. Revisions before the
		// page's last are complete either way, as the tailer marks its pages.
		last := events[len(events)-1]
		if cursorScans {
			w.SetLastDeliveredCursor(last.revision, last.eventID)
		} else {
			w.SetLastDeliveredCursor(last.revision-1, 0)
		}
		w.advanceProducerComplete(last.revision - 1)
		return false, nil
	}
	w.SetLastDeliveredCursor(throughRev, 0)
	w.advanceProducerComplete(throughRev)
	return true, nil
}

// startCatchUp brings a watcher that fell behind the tailer up to date from
// history and hands it back. While its channel is full it waits without a
// deadline, so stall detection applies as it does to a live watcher.
func (b *DefaultBroadcaster) startCatchUp(w *WatcherInfo) {
	if w.ctx.Err() != nil || b.ctx.Err() != nil {
		return
	}
	w.setReplaying(false)
	b.wg.Go(func() {
		ctx := b.ctx
		for ctx.Err() == nil && w.ctx.Err() == nil {
			for len(w.ch) >= cap(w.ch) {
				select {
				case <-ctx.Done():
					return
				case <-w.ctx.Done():
					return
				case <-w.capacityReadyCh:
				case <-time.After(b.watcherPollDuration):
				}
			}
			lease, err := b.replayAdmission.acquire(ctx, w.ctx)
			if err != nil {
				return
			}
			done, err := b.deliverHistory(ctx, w, b.store.SafeRevision())
			lease.release()
			if err != nil {
				if ctx.Err() != nil || w.ctx.Err() != nil || errors.Is(err, errWatcherCompacted) {
					return
				}
				logger.WarnContext(ctx, "Watch catch-up read failed", "watchID", w.WatchID(), "error", err)
				select {
				case <-ctx.Done():
					return
				case <-w.ctx.Done():
					return
				case <-time.After(b.watcherPollDuration):
				}
				continue
			}
			if done {
				b.tailer.join(w)
				return
			}
		}
	})
}

// watchQueryLimit is the SQL LIMIT of a cursor scan for a history page of
// page rows, at most scanLimit: page rounded up to 2^k or 3*2^(k-1), capped
// by scanLimit. Each distinct LIMIT is its own cached prepared statement, so
// a LIMIT of the raw page size, the free channel capacity (1..cap), churned
// the statement cache. The scan still stops after page rows, so pages, and
// the queries needed to read a backlog, are those of the raw page size; the
// rounding reads less than page/2 rows more, discarded unscanned.
func watchQueryLimit(scanLimit, page int) int {
	if page <= 4 || page >= scanLimit {
		return page
	}
	p := 1 << (bits.Len(uint(page)) - 1)
	if p == page {
		return page
	}
	if page <= p+p/2 {
		return min(p+p/2, scanLimit)
	}
	if p > scanLimit/2 {
		return scanLimit
	}
	return 2 * p
}
