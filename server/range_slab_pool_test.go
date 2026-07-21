// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// TestAcquireDirectRangeSlab verifies pooled slabs are 1 MiB capacity, empty length.
func TestAcquireDirectRangeSlab(t *testing.T) {
	t.Parallel()

	slab := acquireDirectRangeSlab()
	require.Equal(t, 0, len(slab))
	require.Equal(t, directRangeChunkSize, cap(slab))
}

// TestRecycleDirectRangeSlabGuardsCapacity verifies only 1 MiB slabs are pooled;
// wrong-capacity or nil buffers are silently ignored and never panic.
func TestRecycleDirectRangeSlabGuardsCapacity(t *testing.T) {
	t.Parallel()

	require.NotPanics(t, func() {
		recycleDirectRangeSlab(nil)
		recycleDirectRangeSlab(make([]byte, 0, directRangeInitialChunkSize)) // 4 KiB initial chunk
		recycleDirectRangeSlab(make([]byte, 10, 64))                         // arbitrary small
		recycleDirectRangeSlab(make([]byte, 0, directRangeChunkSize))        // valid 1 MiB
	})

	// A pooled slab is always resized to len 0 on retrieval.
	slab := acquireDirectRangeSlab()
	require.Equal(t, 0, len(slab))
	require.Equal(t, directRangeChunkSize, cap(slab))
}

// TestAppendBytesChunkCapacities confirms the writer uses a 4 KiB initial chunk
// followed by pooled 1 MiB slabs, so slab identity is preserved for recycling.
func TestAppendBytesChunkCapacities(t *testing.T) {
	t.Parallel()

	w := &directRangeChunkWriter{}
	// Append enough to span the 4 KiB initial chunk plus two 1 MiB slabs.
	payload := bytes.Repeat([]byte{0x7e}, directRangeInitialChunkSize+directRangeChunkSize+16)
	require.NoError(t, w.appendBytes(payload))

	require.GreaterOrEqual(t, len(w.chunks), 2)
	require.Equal(t, directRangeInitialChunkSize, cap(w.chunks[0]), "first chunk must stay 4 KiB")
	for i := 1; i < len(w.chunks); i++ {
		require.Equal(t, directRangeChunkSize, cap(w.chunks[i]), "subsequent chunks must be pooled 1 MiB slabs")
	}

	// Logical byte count equals total appended.
	require.Equal(t, len(payload), w.logical)
}

// TestDirectRangeChunkWriterRecycle verifies recycle() clears writer state.
func TestDirectRangeChunkWriterRecycle(t *testing.T) {
	t.Parallel()

	w := &directRangeChunkWriter{}
	require.NoError(t, w.appendBytes(bytes.Repeat([]byte{0x11}, directRangeChunkSize+8)))
	require.NotEmpty(t, w.chunks)

	w.recycle()
	require.Nil(t, w.chunks)
	require.Equal(t, 0, w.logical)
}

// TestCompleteHandsOffChunksOnSuccess verifies the success path transfers chunk
// ownership (writer no longer references them, so the deferred recycle is skipped).
func TestCompleteHandsOffChunksOnSuccess(t *testing.T) {
	t.Parallel()

	value := bytes.Repeat([]byte{0x5a}, 2<<20)
	carrier := &directRangeCarrier{maximum: 3 << 20}
	carrier.start(&etcdserverpb.ResponseHeader{})
	require.NoError(t, carrier.AppendDirectRangeKeyValue([]byte("key"), value, 1, 2, 3, 4))
	require.NotEmpty(t, carrier.writer.chunks)

	resp := &etcdserverpb.RangeResponse{More: true, Count: 1}
	chunks, _, chunked, err := carrier.complete(resp)
	require.NoError(t, err)
	require.True(t, chunked)
	require.NotEmpty(t, chunks)
	// Ownership handed off: carrier must not still alias the chunks.
	require.Nil(t, carrier.writer.chunks)

	// Round-trip equivalence: reassembled chunks decode to the same response.
	var got []byte
	for _, c := range chunks {
		got = append(got, c...)
	}
	var decoded etcdserverpb.RangeResponse
	require.NoError(t, decoded.UnmarshalVT(got))
	require.Len(t, decoded.Kvs, 1)
	require.Equal(t, value, decoded.Kvs[0].Value)
}

// TestCompleteRecyclesOnTooLarge verifies an error return recycles the writer's
// pooled slabs (chunks cleared) rather than leaking them.
func TestCompleteRecyclesOnTooLarge(t *testing.T) {
	t.Parallel()

	value := bytes.Repeat([]byte{0x5a}, 2<<20)

	// Probe: measure the exact chunked byte count for this single KV.
	probe := &directRangeCarrier{maximum: 8 << 20}
	probe.start(&etcdserverpb.ResponseHeader{})
	require.NoError(t, probe.AppendDirectRangeKeyValue([]byte("key"), value, 1, 2, 3, 4))
	kvBytes := probe.writer.logical
	probe.discard()

	// maximum == exact KV byte count: the append succeeds, but the trailing
	// More/Count fields appended during complete() overflow and error.
	carrier := &directRangeCarrier{maximum: kvBytes}
	carrier.start(&etcdserverpb.ResponseHeader{})
	require.NoError(t, carrier.AppendDirectRangeKeyValue([]byte("key"), value, 1, 2, 3, 4))
	require.NotEmpty(t, carrier.writer.chunks)

	resp := &etcdserverpb.RangeResponse{More: true, Count: 1}
	_, _, _, err := carrier.complete(resp)
	require.Error(t, err)
	// Deferred recycle must have cleared the writer's chunks on the error path.
	require.Nil(t, carrier.writer.chunks)
}

// TestCarrierDiscardRecycles verifies discard() clears chunk and staged state.
func TestCarrierDiscardRecycles(t *testing.T) {
	t.Parallel()

	value := bytes.Repeat([]byte{0x33}, 2<<20)
	carrier := &directRangeCarrier{maximum: 3 << 20}
	carrier.start(&etcdserverpb.ResponseHeader{})
	require.NoError(t, carrier.AppendDirectRangeKeyValue([]byte("key"), value, 1, 2, 3, 4))
	require.NotEmpty(t, carrier.writer.chunks)

	carrier.discard()
	require.Nil(t, carrier.writer.chunks)
	require.Nil(t, carrier.staged)
}

// TestReleaseBufferPoolPutRecyclesAndFiresOnce verifies the codec release path
// recycles a 1 MiB slab and fires its release callback exactly once, and tolerates
// non-pooled buffers.
func TestReleaseBufferPoolPutRecyclesAndFiresOnce(t *testing.T) {
	t.Parallel()

	var releases int
	pool := &releaseBufferPool{release: func() { releases++ }}

	slab := acquireDirectRangeSlab()[:directRangeChunkSize]
	pool.Put(&slab)
	require.Equal(t, 1, releases, "release must fire on first Put")

	// Second Put must not fire release again (sync.Once).
	other := acquireDirectRangeSlab()[:directRangeChunkSize]
	pool.Put(&other)
	require.Equal(t, 1, releases, "release must fire only once")

	// A non-pooled buffer and nil must not panic.
	require.NotPanics(t, func() {
		p2 := &releaseBufferPool{release: func() {}}
		small := make([]byte, 0, directRangeInitialChunkSize)
		p2.Put(&small)
		p2.Put(nil)
	})
}

// TestManagedMessageConcurrentFreeReleasesOnce exercises the codec fan-out with
// multiple pooled 1 MiB chunks and concurrent Free calls, asserting the aggregate
// byteRelease fires exactly once (race/double-free guard).
func TestManagedMessageConcurrentFreeReleasesOnce(t *testing.T) {
	t.Parallel()

	const chunkCount = 4
	chunks := make([][]byte, chunkCount)
	for i := range chunks {
		s := acquireDirectRangeSlab()[:directRangeChunkSize]
		chunks[i] = s
	}

	var byteReleases, lifecycleReleases int
	var releaseMu sync.Mutex
	message := &managedPreEncodedMessage{
		response: &etcdserverpb.RangeResponse{Header: &etcdserverpb.ResponseHeader{}, Kvs: []*mvccpb.KeyValue{{Key: []byte("k")}}},
		chunks:   chunks,
		byteRelease: func() {
			releaseMu.Lock()
			byteReleases++
			releaseMu.Unlock()
		},
		lifecycleRelease: func() {
			releaseMu.Lock()
			lifecycleReleases++
			releaseMu.Unlock()
		},
	}

	buffers, err := (&passthroughCodecV2{}).Marshal(message)
	require.NoError(t, err)
	require.Equal(t, 1, lifecycleReleases)
	require.Zero(t, byteReleases)

	// Concurrently Ref/Free every buffer; byteRelease must fire exactly once
	// after the last outstanding reference is freed.
	var wg sync.WaitGroup
	for range chunkCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buffers.Ref()
			buffers.Free()
		}()
	}
	wg.Wait()
	buffers.Free()

	require.Equal(t, 1, byteReleases, "aggregate byteRelease must fire exactly once")
}

// TestCodecMarshalFreeRecyclesSlabsToPool is the end-to-end (Low-2) assertion
// that success-path 1 MiB slabs handed to the codec are returned to
// directRangeSlabPool exactly once after the transport frees them. It tags the
// backing-array pointers of the pooled chunks, runs the full codec Marshal+Free
// recycle cycle, then re-acquires slabs and asserts a tagged backing array is
// handed back (recycle happened) with no double-Put.
func TestCodecMarshalFreeRecyclesSlabsToPool(t *testing.T) {
	// Not parallel: asserts sync.Pool Put/Get identity, which shares process
	// state with other pool users.

	const chunkCount = 3
	chunks := make([][]byte, chunkCount)
	tagged := make(map[uintptr]bool, chunkCount)
	for i := range chunks {
		s := acquireDirectRangeSlab()[:directRangeChunkSize]
		chunks[i] = s
		tagged[uintptr(unsafe.Pointer(unsafe.SliceData(s)))] = true
	}

	var byteReleases int
	message := &managedPreEncodedMessage{
		response:         &etcdserverpb.RangeResponse{Header: &etcdserverpb.ResponseHeader{}, Kvs: []*mvccpb.KeyValue{{Key: []byte("k")}}},
		chunks:           chunks,
		byteRelease:      func() { byteReleases++ },
		lifecycleRelease: func() {},
	}

	buffers, err := (&passthroughCodecV2{}).Marshal(message)
	require.NoError(t, err)

	// Transport finishes writing and frees every buffer. Each chunk's
	// releaseBufferPool.Put recycles its 1 MiB slab back into the pool.
	buffers.Free()
	require.Equal(t, 1, byteReleases, "aggregate byteRelease must fire exactly once")

	// Re-acquire slabs; at least one must be a recycled (tagged) backing array,
	// proving the codec Free path returned pooled slabs. Keep references alive so
	// GC cannot reclaim them mid-check.
	seenRecycled := false
	reacquired := make([][]byte, 0, chunkCount)
	for range chunkCount * 4 {
		s := acquireDirectRangeSlab()
		require.Equal(t, directRangeChunkSize, cap(s), "recycled slabs retain 1 MiB capacity")
		reacquired = append(reacquired, s)
		if tagged[uintptr(unsafe.Pointer(unsafe.SliceData(s[:1])))] {
			seenRecycled = true
			break
		}
	}
	require.True(t, seenRecycled, "codec Free must recycle a pooled 1 MiB slab back to the pool")
	runtime.KeepAlive(reacquired)
}
