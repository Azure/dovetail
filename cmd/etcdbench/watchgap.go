// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// WatchGapConfig drives --mode watchgap: each round writes concurrently to a
// new prefix, creates a watch on it from the round's first write while the
// writes continue, and requires the watch to deliver every acknowledged write
// at or after its start revision. A new prefix per round makes every watch
// register a new pattern, exercising writes in flight across registration.
type WatchGapConfig struct {
	Prefix      string
	Rounds      int
	Writers     int
	WriteFor    time.Duration
	WatchAfter  time.Duration
	DrainWithin time.Duration
}

func runWatchGap(ctx context.Context, clients, watchClients []*clientv3.Client, gc WatchGapConfig) error {
	if gc.Rounds <= 0 || gc.Writers <= 0 || gc.WriteFor <= gc.WatchAfter {
		return errors.New("watchgap needs rounds and writers > 0 and write-for > watch-after")
	}
	var totalMissing, totalAcked int
	for round := range gc.Rounds {
		missing, acked, err := watchGapRound(ctx, clients, watchClients[round%len(watchClients)], gc, round)
		if err != nil {
			return fmt.Errorf("round %d: %w", round, err)
		}
		totalMissing += missing
		totalAcked += acked
		if missing > 0 {
			fmt.Printf("watchgap: round %d MISSED %d of %d acknowledged writes\n", round, missing, acked)
		}
	}
	fmt.Printf("watchgap: rounds=%d acked_after_start=%d missed=%d\n", gc.Rounds, totalAcked, totalMissing)
	if totalMissing > 0 {
		return errors.New("watch missed acknowledged writes")
	}
	return nil
}

func watchGapRound(ctx context.Context, clients []*clientv3.Client, watchClient *clientv3.Client, gc WatchGapConfig, round int) (missing, ackedAfterStart int, err error) {
	prefix := fmt.Sprintf("%s%d-%d/", gc.Prefix, time.Now().UnixNano(), round)
	writeCtx, stopWrites := context.WithTimeout(ctx, gc.WriteFor)
	defer stopWrites()
	var mu sync.Mutex
	acked := map[int64]string{} // revision -> key
	var firstRevision atomic.Int64
	var wg sync.WaitGroup
	for w := range gc.Writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := clients[w%len(clients)]
			for i := 0; writeCtx.Err() == nil; i++ {
				key := fmt.Sprintf("%sw%02d-%06d", prefix, w, i)
				resp, err := cli.Put(writeCtx, key, "v")
				if err != nil {
					continue
				}
				firstRevision.CompareAndSwap(0, resp.Header.Revision)
				mu.Lock()
				acked[resp.Header.Revision] = key
				mu.Unlock()
			}
		}()
	}
	// Start the watch partway through, from the round's first write, so it
	// must replay history while writes keep landing across registration.
	select {
	case <-time.After(gc.WatchAfter):
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	// A write stall (a Postgres checkpoint's first full-page writes) can
	// outlast the delay; wait for the first acknowledgment rather than
	// abandoning the round.
	start := firstRevision.Load()
	for start == 0 && writeCtx.Err() == nil {
		time.Sleep(time.Millisecond)
		start = firstRevision.Load()
	}
	if start == 0 {
		wg.Wait()
		return 0, 0, errors.New("no write was acknowledged during the round")
	}
	watchCtx, cancelWatch := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancelWatch()
	ch := watchClient.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(start))
	seen := map[int64]bool{}
	var watchErr error
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		for resp := range ch {
			if err := resp.Err(); err != nil {
				watchErr = err
				return
			}
			for _, ev := range resp.Events {
				seen[ev.Kv.ModRevision] = true
			}
		}
	}()
	wg.Wait()
	// Give the watch time to deliver everything acknowledged.
	select {
	case <-time.After(gc.DrainWithin):
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	cancelWatch()
	<-watchDone
	if watchErr != nil {
		return 0, 0, fmt.Errorf("watch failed: %w", watchErr)
	}
	for revision, key := range acked {
		if revision < start {
			continue
		}
		ackedAfterStart++
		if !seen[revision] {
			missing++
			if missing <= 5 {
				fmt.Printf("watchgap: round %d missing revision %d key %s (watch start %d)\n", round, revision, key, start)
			}
		}
	}
	return missing, ackedAfterStart, nil
}
