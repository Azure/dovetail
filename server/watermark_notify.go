// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"time"

	"github.com/Azure/dovetail/pkg/logger"
)

// watermarkAdvanceChannel carries payload-free hints that the fenced leader
// published a higher visible revision. Followers otherwise discover an advance
// only on their next observer poll.
const watermarkAdvanceChannel = "revision_watermark"

const watermarkBroadcastTimeout = time.Second

// startWatermarkNotify wires cross-instance watermark hints when the notifier
// performs real I/O. Hints only request an observer refresh; the observer
// still validates durable metadata, so a lost, duplicated or forged hint
// changes latency, never what is accepted.
func (s *Store) startWatermarkNotify(ctx context.Context) {
	if s.revisionObserver == nil || !s.ensureNotifier() {
		return
	}
	s.notifierMu.Lock()
	n := s.notifier
	s.notifierMu.Unlock()
	if !n.SupportsNotify() {
		return // Poll-only backends: observer polling is already the fallback.
	}
	obs, owner := s.revisionObserver, s.instanceID
	// Both workers stop on ctx cancellation (Store close) and are joined by s.wg.
	s.wg.Go(func() {
		if err := n.Listen(ctx, watermarkAdvanceChannel, watermarkWake(obs, owner)); err != nil {
			logger.Warn("Watermark listener exited with error", "error", err)
		}
	})
	s.wg.Go(func() { broadcastWatermarkAdvances(ctx, obs, owner, n) })
}

// watermarkWake requests an early refresh on followers. The leader skips its
// own hints because its writers already refresh while waiting.
func watermarkWake(obs *RevisionObserver, owner string) func(string) {
	return func(string) {
		if isRevisionLeader(obs, owner) {
			return
		}
		obs.RequestRefresh()
	}
}

// broadcastWatermarkAdvances sends one hint per observed advance while this
// instance leads. Broadcast is synchronous, so advances observed while a
// hint is in flight coalesce in the size-1 subscription channel.
func broadcastWatermarkAdvances(ctx context.Context, obs *RevisionObserver, owner string, n Notifier) {
	ch := obs.Subscribe()
	defer obs.Unsubscribe(ch)
	var sent int64
	var failing bool
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
		}
		d, err := obs.Discovery(ctx)
		if err != nil || !d.State.Ready || d.State.Token.Owner != owner || d.State.VisibleRevision <= sent {
			continue
		}
		sent = d.State.VisibleRevision
		bctx, cancel := context.WithTimeout(ctx, watermarkBroadcastTimeout)
		err = n.Broadcast(bctx, watermarkAdvanceChannel, "")
		cancel()
		switch {
		case err != nil && ctx.Err() == nil && !failing:
			failing = true
			logger.Warn("Watermark broadcast failed; followers fall back to polling", "error", err)
		case err == nil && failing:
			failing = false
			logger.Info("Watermark broadcast recovered")
		}
	}
}

func isRevisionLeader(obs *RevisionObserver, owner string) bool {
	d, err := obs.Discovery(context.Background())
	return err == nil && d.State.Ready && d.State.Token.Owner == owner
}
