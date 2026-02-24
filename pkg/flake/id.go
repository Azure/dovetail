package flake

import (
	"sync/atomic"
	"time"

	"github.com/davidnarayan/go-flake"
)

const (
	sequenceBits = 12
	nodeBits     = 10
	sequenceMax  = (1 << sequenceBits) - 1
	customEpoch  = 1700000000000 // ms
)

type Flake struct {
	currentTime uint64 // cached timestamp (ms since custom epoch)
	sequence    uint64 // atomic sequence
	node        uint64 // node ID encoded in bits
	tickMillis  uint64
}

func NewFlake(nodeID uint16, tickMillis uint64) *Flake {
	if nodeID >= (1 << nodeBits) {
		panic("node ID too large")
	}
	f := &Flake{
		node:       uint64(nodeID) << sequenceBits,
		tickMillis: tickMillis,
	}
	go f.startTicker()
	return f
}

func (f *Flake) startTicker() {
	ticker := time.NewTicker(time.Duration(f.tickMillis) * time.Millisecond)
	for range ticker.C {
		now := uint64(time.Now().UnixMilli() - customEpoch)
		atomic.StoreUint64(&f.currentTime, now)
		atomic.StoreUint64(&f.sequence, 0)
	}
}

func (f *Flake) Next() uint64 {
	for {
		// Load timestamp BEFORE incrementing sequence
		ts := atomic.LoadUint64(&f.currentTime)

		seq := atomic.AddUint64(&f.sequence, 1) - 1
		if seq > sequenceMax {
			// sequence exhausted, wait for next tick
			time.Sleep(time.Duration(f.tickMillis) * time.Millisecond)
			continue
		}

		// Verify timestamp hasn't changed (ticker didn't fire between our reads)
		// If it changed, the sequence was reset and our seq value is stale
		if atomic.LoadUint64(&f.currentTime) != ts {
			continue // Retry with fresh timestamp
		}

		id := (ts << (nodeBits + sequenceBits)) | f.node | seq
		return id
	}
}

func ParseFlakeID(num uint64) (time.Time, error) {
	seq := num & 0xFFFF

	num = num >> (flake.HostBits + flake.SequenceBits)
	createdAt := flake.Epoch.Add(time.Duration(num) * time.Millisecond).Add(time.Duration(seq) * time.Nanosecond)

	return createdAt, nil
}
