// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// CrashConfig drives --mode crash-write and crash-verify, a durability check
// across a database crash: the writer logs every write the server
// acknowledged, and the verifier later requires each one to be present at
// its acknowledged revision. Writes that failed have an unknown outcome and
// may be present or absent.
type CrashConfig struct {
	Log      string
	Prefix   string
	Workers  int
	Duration time.Duration
}

type crashRecord struct {
	Key      string `json:"k"`
	Value    string `json:"v"`
	Revision int64  `json:"r,omitempty"`
	Acked    bool   `json:"a"`
}

func runCrashWrite(ctx context.Context, clients []*clientv3.Client, cc CrashConfig) error {
	if cc.Log == "" || cc.Workers <= 0 || cc.Duration <= 0 {
		return errors.New("crash-write needs --crash-log, --crash-workers and --crash-duration")
	}
	ctx, cancel := context.WithTimeout(ctx, cc.Duration)
	defer cancel()
	var mu sync.Mutex
	var records []crashRecord
	var acked, failed atomic.Int64
	var wg sync.WaitGroup
	for w := range cc.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := clients[w%len(clients)]
			for i := 0; ctx.Err() == nil; i++ {
				key := fmt.Sprintf("%s%03d/%08d", cc.Prefix, w, i)
				value := fmt.Sprintf("w%d-%d-%d", w, i, time.Now().UnixNano())
				opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
				resp, err := cli.Txn(opCtx).
					If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
					Then(clientv3.OpPut(key, value)).
					Commit()
				opCancel()
				rec := crashRecord{Key: key, Value: value}
				if err == nil && resp.Succeeded {
					rec.Acked, rec.Revision = true, resp.Header.Revision
					acked.Add(1)
				} else {
					failed.Add(1)
				}
				mu.Lock()
				records = append(records, rec)
				mu.Unlock()
				if !rec.Acked {
					select {
					case <-ctx.Done():
					case <-time.After(50 * time.Millisecond):
					}
				}
			}
		}()
	}
	wg.Wait()
	f, err := os.Create(cc.Log)
	if err != nil {
		return err
	}
	bw := bufio.NewWriter(f)
	enc := json.NewEncoder(bw)
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	fmt.Printf("crash-write: acked=%d unknown=%d log=%s\n", acked.Load(), failed.Load(), cc.Log)
	return f.Close()
}

func runCrashVerify(ctx context.Context, clients []*clientv3.Client, cc CrashConfig) error {
	f, err := os.Open(cc.Log)
	if err != nil {
		return err
	}
	defer f.Close()
	var records []crashRecord
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var rec crashRecord
		if err := dec.Decode(&rec); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("read crash log: %w", err)
		}
		records = append(records, rec)
	}
	var verified, lost, mismatched, unknownPresent, unknownAbsent int
	var maxAcked int64
	for i, rec := range records {
		cli := clients[i%len(clients)]
		opCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := cli.Get(opCtx, rec.Key)
		cancel()
		if err != nil {
			return fmt.Errorf("verify %s: %w", rec.Key, err)
		}
		switch {
		case !rec.Acked && len(resp.Kvs) == 0:
			unknownAbsent++
		case !rec.Acked:
			unknownPresent++
		case len(resp.Kvs) == 0:
			lost++
			fmt.Printf("LOST acked write key=%s revision=%d\n", rec.Key, rec.Revision)
		case string(resp.Kvs[0].Value) != rec.Value || resp.Kvs[0].ModRevision != rec.Revision:
			mismatched++
			fmt.Printf("MISMATCH key=%s acked=(%q, %d) got=(%q, %d)\n", rec.Key, rec.Value, rec.Revision, resp.Kvs[0].Value, resp.Kvs[0].ModRevision)
		default:
			verified++
		}
		if rec.Acked {
			maxAcked = max(maxAcked, rec.Revision)
		}
	}
	fmt.Printf("crash-verify: acked_verified=%d acked_lost=%d acked_mismatched=%d unknown_present=%d unknown_absent=%d max_acked_revision=%d\n",
		verified, lost, mismatched, unknownPresent, unknownAbsent, maxAcked)
	if lost != 0 || mismatched != 0 {
		return errors.New("acknowledged writes did not survive the crash")
	}
	return nil
}
