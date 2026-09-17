// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

const (
	directRangeInitialChunkSize = 4 << 10
	directRangeChunkSize        = 1 << 20
)

var errDirectRangeResponseTooLarge = errors.New("direct Range response exceeds configured maximum")

// directRangeSlabPool recycles the 1 MiB payload slabs that back
// directRangeChunkWriter.chunks. Large LIST responses previously allocated a
// fresh 1 MiB slab per megabyte of payload on every request and dropped them
// after a single send, which dominated allocation churn under range-heavy
// workloads. Slabs are handed to gRPC zero-copy and returned to this pool from
// releaseBufferPool.Put once the transport has finished writing them, so the
// steady state reuses a small working set instead of allocating per request.
// Only full-size (1 MiB) slabs are pooled; the smaller initial chunk is left to
// the garbage collector because it is a single small allocation per request and
// mixing capacities in one pool would defeat reuse.
var directRangeSlabPool = sync.Pool{
	New: func() any {
		return new(make([]byte, 0, directRangeChunkSize))
	},
}

// acquireDirectRangeSlab returns an empty slab with capacity directRangeChunkSize.
func acquireDirectRangeSlab() []byte {
	p := directRangeSlabPool.Get().(*[]byte)
	return (*p)[:0]
}

// recycleDirectRangeSlab returns a full-size slab to the pool. Slabs of any
// other capacity (for example the smaller initial chunk) are ignored so the
// pool only ever hands out directRangeChunkSize buffers. The caller must hold
// the sole reference to the slab; slabs handed to gRPC are only recycled after
// the transport releases them.
func recycleDirectRangeSlab(b []byte) {
	if cap(b) != directRangeChunkSize {
		return
	}
	directRangeSlabPool.Put(new(b[:0]))
}

type rangeEncodingMetrics struct {
	lifecycleActive  atomic.Int64
	lifecycleWaiters atomic.Int64
	reservedBytes    atomic.Int64
	publishedBytes   atomic.Int64
	encodedWaiters   atomic.Int64
	attempts         atomic.Uint64
	successes        atomic.Uint64
	fallbacks        atomic.Uint64
	cancellations    atomic.Uint64
	encodingFailures atomic.Uint64
	logicalBytes     atomic.Uint64
	finalReleases    atomic.Uint64
}

type directRangeCarrierContextKey struct{}

type directRangeCarrier struct {
	mu         sync.Mutex
	header     *etcdserverpb.ResponseHeader
	maximum    int
	writer     directRangeChunkWriter
	staged     []*mvccpb.KeyValue
	stagedSize int
	failed     bool
}

func directRangeCarrierFromContext(ctx context.Context) *directRangeCarrier {
	carrier, _ := ctx.Value(directRangeCarrierContextKey{}).(*directRangeCarrier)
	return carrier
}

func (c *directRangeCarrier) start(header *etcdserverpb.ResponseHeader) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if header == nil {
		header = &etcdserverpb.ResponseHeader{}
	}
	c.header = header
}

func (c *directRangeCarrier) AppendDirectRangeKeyValue(key, value []byte, createRevision, modRevision, version, lease int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed || c.header == nil {
		return errors.New("direct Range carrier is not writable")
	}

	kv := mvccpb.KeyValue{
		Key:            key,
		CreateRevision: createRevision,
		ModRevision:    modRevision,
		Version:        version,
		Value:          value,
		Lease:          lease,
	}
	if len(c.writer.chunks) == 0 {
		rowSize := 1 + protowire.SizeBytes(kv.SizeVT())
		metadata := etcdserverpb.RangeResponse{Header: c.header}
		if mem.IsBelowBufferPoolingThreshold(metadata.SizeVT() + c.stagedSize + rowSize) {
			c.staged = append(c.staged, cloneDirectRangeKeyValue(&kv))
			c.stagedSize += rowSize
			return nil
		}
		if err := c.startChunkingLocked(); err != nil {
			c.failed = true
			return err
		}
		if err := c.writer.appendKeyValue(&kv); err != nil {
			c.failed = true
			return err
		}
		return nil
	}
	if err := c.writer.appendKeyValue(&kv); err != nil {
		c.failed = true
		return err
	}
	return nil
}

func (c *directRangeCarrier) complete(resp *etcdserverpb.RangeResponse) ([][]byte, int, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Recycle any pooled slabs still owned by the writer unless they are handed
	// off to the codec on the success path below.
	handedOff := false
	defer func() {
		if !handedOff {
			c.writer.recycle()
		}
	}()
	if c.failed || c.header == nil {
		return nil, 0, false, errors.New("direct Range carrier did not complete")
	}
	resp.Header = c.header
	if len(c.staged) > 0 {
		resp.Kvs = c.staged
	} else {
		resp.Kvs = nil
	}
	responseSize := resp.SizeVT()
	if responseSize > c.maximum {
		return nil, 0, false, errDirectRangeResponseTooLarge
	}
	if len(c.writer.chunks) == 0 && mem.IsBelowBufferPoolingThreshold(responseSize) {
		return nil, responseSize, false, nil
	}
	if len(c.writer.chunks) == 0 {
		if err := c.startChunkingLocked(); err != nil {
			return nil, 0, false, err
		}
	}
	if resp.More {
		if err := c.writer.appendBytes([]byte{0x18, 0x01}); err != nil {
			return nil, 0, false, err
		}
	}
	if resp.Count != 0 {
		if err := c.writer.appendByte(0x20); err != nil {
			return nil, 0, false, err
		}
		if err := c.writer.appendVarint(uint64(resp.Count)); err != nil {
			return nil, 0, false, err
		}
	}
	resp.Kvs = nil
	chunks := c.writer.chunks
	logical := c.writer.logical
	c.writer.chunks = nil
	c.staged = nil
	c.stagedSize = 0
	handedOff = true
	return chunks, logical, true, nil
}

// discard releases any pooled slabs the carrier still owns. It is used by the
// interceptor when the handler fails before the chunks are handed to the codec.
func (c *directRangeCarrier) discard() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writer.recycle()
	c.staged = nil
	c.stagedSize = 0
}

func (c *directRangeCarrier) startChunkingLocked() error {
	headerSize := c.header.SizeVT()
	headerBytes := make([]byte, headerSize)
	n, err := c.header.MarshalToVT(headerBytes)
	if err != nil {
		return err
	}
	if n != headerSize {
		return fmt.Errorf("Range header encoded size mismatch: got %d, want %d", n, headerSize)
	}
	c.writer.maximum = c.maximum
	if err := c.writer.appendDelimitedField(0x0a, headerBytes); err != nil {
		return err
	}
	for i := range c.staged {
		if err := c.writer.appendKeyValue(c.staged[i]); err != nil {
			return err
		}
	}
	c.staged = nil
	c.stagedSize = 0
	return nil
}

func cloneDirectRangeKeyValue(kv *mvccpb.KeyValue) *mvccpb.KeyValue {
	result := &mvccpb.KeyValue{
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Lease:          kv.Lease,
		Value:          bytes.Clone(kv.Value),
	}
	if len(kv.Key) > 0 {
		result.Key = bytes.Clone(kv.Key)
	}
	return result
}

type directRangeChunkWriter struct {
	chunks  [][]byte
	logical int
	maximum int
}

func (w *directRangeChunkWriter) appendByte(value byte) error {
	var data [1]byte
	data[0] = value
	return w.appendBytes(data[:])
}

func (w *directRangeChunkWriter) appendVarint(value uint64) error {
	var data [10]byte
	i := 0
	for value >= 0x80 {
		data[i] = byte(value) | 0x80
		value >>= 7
		i++
	}
	data[i] = byte(value)
	return w.appendBytes(data[:i+1])
}

func (w *directRangeChunkWriter) appendBytes(value []byte) error {
	if w.maximum > 0 && len(value) > w.maximum-w.logical {
		return errDirectRangeResponseTooLarge
	}
	for len(value) > 0 {
		if len(w.chunks) == 0 || len(w.chunks[len(w.chunks)-1]) == cap(w.chunks[len(w.chunks)-1]) {
			if len(w.chunks) == 0 {
				w.chunks = append(w.chunks, make([]byte, 0, directRangeInitialChunkSize))
			} else {
				w.chunks = append(w.chunks, acquireDirectRangeSlab())
			}
		}
		last := len(w.chunks) - 1
		count := min(len(value), cap(w.chunks[last])-len(w.chunks[last]))
		w.chunks[last] = append(w.chunks[last], value[:count]...)
		w.logical += count
		value = value[count:]
	}
	return nil
}

func (w *directRangeChunkWriter) appendDelimitedField(tag byte, value []byte) error {
	if err := w.appendByte(tag); err != nil {
		return err
	}
	if err := w.appendVarint(uint64(len(value))); err != nil {
		return err
	}
	return w.appendBytes(value)
}

func (w *directRangeChunkWriter) appendKeyValue(kv *mvccpb.KeyValue) error {
	if err := w.appendByte(0x12); err != nil {
		return err
	}
	if err := w.appendVarint(uint64(kv.SizeVT())); err != nil {
		return err
	}
	if len(kv.Key) > 0 {
		if err := w.appendDelimitedField(0x0a, kv.Key); err != nil {
			return err
		}
	}
	for _, field := range []struct {
		tag   byte
		value int64
	}{{0x10, kv.CreateRevision}, {0x18, kv.ModRevision}, {0x20, kv.Version}} {
		if field.value != 0 {
			if err := w.appendByte(field.tag); err != nil {
				return err
			}
			if err := w.appendVarint(uint64(field.value)); err != nil {
				return err
			}
		}
	}
	if len(kv.Value) > 0 {
		if err := w.appendDelimitedField(0x2a, kv.Value); err != nil {
			return err
		}
	}
	if kv.Lease != 0 {
		if err := w.appendByte(0x30); err != nil {
			return err
		}
		if err := w.appendVarint(uint64(kv.Lease)); err != nil {
			return err
		}
	}
	return nil
}

// recycle returns any pooled slabs the writer still owns and clears its chunk
// list. It is only safe to call while the writer is the sole owner of the
// chunks: once complete() hands the chunks to the codec it nils w.chunks, so
// recycle never races with the transport's own release.
func (w *directRangeChunkWriter) recycle() {
	for _, chunk := range w.chunks {
		recycleDirectRangeSlab(chunk)
	}
	w.chunks = nil
	w.logical = 0
}

func (s *Server) rangeEncodingUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	request, eligible := s.latestDirectRangeEncodingRequest(info.FullMethod, req)
	if !eligible {
		if info.FullMethod == etcdserverpb.KV_Range_FullMethodName {
			s.rangeEncodingMetrics.fallbacks.Add(1)
		}
		return handler(ctx, req)
	}
	s.rangeEncodingMetrics.attempts.Add(1)

	s.rangeEncodingMetrics.lifecycleWaiters.Add(1)
	lifecycleRelease, err := acquireAdmission(ctx, s.rangeLifecycleSem)
	s.rangeEncodingMetrics.lifecycleWaiters.Add(-1)
	if err != nil {
		s.rangeEncodingMetrics.cancellations.Add(1)
		return nil, err
	}
	s.rangeEncodingMetrics.lifecycleActive.Add(1)
	lifecycleOwned := true
	releaseLifecycle := func() {
		s.rangeEncodingMetrics.lifecycleActive.Add(-1)
		lifecycleRelease()
	}
	defer func() {
		if lifecycleOwned {
			releaseLifecycle()
		}
	}()

	reservation, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
	if err != nil {
		return nil, err
	}
	s.rangeEncodingMetrics.encodedWaiters.Add(1)
	if err := s.rangeEncodedSem.Acquire(ctx, reservation); err != nil {
		s.rangeEncodingMetrics.encodedWaiters.Add(-1)
		s.rangeEncodingMetrics.cancellations.Add(1)
		return nil, err
	}
	s.rangeEncodingMetrics.encodedWaiters.Add(-1)
	s.rangeEncodingMetrics.reservedBytes.Add(reservation)
	reservedOwned := true
	releaseReservation := func(weight int64) {
		s.rangeEncodingMetrics.reservedBytes.Add(-weight)
		s.rangeEncodedSem.Release(weight)
	}
	defer func() {
		if reservedOwned {
			releaseReservation(reservation)
		}
	}()

	if err := s.setRangeIdentityCompressor(ctx); err != nil {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("failed to disable Range response compression: %w", err)
	}
	carrier := &directRangeCarrier{maximum: int(s.opts.MaxRangeResponseBytes)}
	ctx = context.WithValue(ctx, directRangeCarrierContextKey{}, carrier)
	result, err := handler(ctx, request)
	if err != nil {
		carrier.discard()
		if errors.Is(err, errDirectRangeResponseTooLarge) {
			return nil, status.Errorf(codes.ResourceExhausted, "etcdserver: range response exceeds maximum size of %d bytes", s.opts.MaxRangeResponseBytes)
		}
		return nil, err
	}
	resp, ok := result.(*etcdserverpb.RangeResponse)
	if !ok {
		carrier.discard()
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("range encoding interceptor received %T, want *etcdserverpb.RangeResponse", result)
	}
	chunks, logical, chunked, err := carrier.complete(resp)
	if err != nil {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		if errors.Is(err, errDirectRangeResponseTooLarge) {
			return nil, status.Errorf(codes.ResourceExhausted, "etcdserver: range response exceeds maximum size of %d bytes", s.opts.MaxRangeResponseBytes)
		}
		return nil, err
	}
	if !chunked {
		s.rangeEncodingMetrics.fallbacks.Add(1)
		return resp, nil
	}

	capacity := directRangeChunksCapacity(chunks)
	if capacity > reservation {
		for _, chunk := range chunks {
			recycleDirectRangeSlab(chunk)
		}
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("direct Range chunk capacity %d exceeds reservation %d", capacity, reservation)
	}
	unused := reservation - capacity
	if unused > 0 {
		releaseReservation(unused)
	}
	s.rangeEncodingMetrics.publishedBytes.Add(capacity)
	s.rangeEncodingMetrics.logicalBytes.Add(uint64(logical))
	s.rangeEncodingMetrics.successes.Add(1)
	reservedOwned = false
	wrapper := &managedPreEncodedMessage{
		response: resp,
		chunks:   chunks,
		byteRelease: func() {
			s.rangeEncodingMetrics.publishedBytes.Add(-capacity)
			s.rangeEncodingMetrics.reservedBytes.Add(-capacity)
			s.rangeEncodingMetrics.finalReleases.Add(1)
			s.rangeEncodedSem.Release(capacity)
		},
		lifecycleRelease: releaseLifecycle,
	}
	lifecycleOwned = false
	return wrapper, nil
}

func directRangeChunksCapacity(chunks [][]byte) int64 {
	var result int64
	for _, chunk := range chunks {
		result += int64(cap(chunk))
	}
	return result
}

func directRangeEncodedReservation(maximum int64) (int64, error) {
	if maximum <= 0 || maximum > math.MaxInt32 {
		return 0, fmt.Errorf("invalid direct Range response maximum %d", maximum)
	}
	if maximum <= directRangeInitialChunkSize {
		return directRangeInitialChunkSize, nil
	}
	remainder := maximum - directRangeInitialChunkSize
	chunks := (remainder + directRangeChunkSize - 1) / directRangeChunkSize
	if chunks > (math.MaxInt64-directRangeInitialChunkSize)/directRangeChunkSize {
		return 0, errors.New("direct Range encoded reservation overflows int64")
	}
	return directRangeInitialChunkSize + chunks*directRangeChunkSize, nil
}

func (s *Server) setRangeIdentityCompressor(ctx context.Context) error {
	if s.rangeSetIdentityCompressor != nil {
		return s.rangeSetIdentityCompressor(ctx)
	}
	return grpc.SetSendCompressor(ctx, encoding.Identity)
}

func (s *Server) latestDirectRangeEncodingRequest(method string, req any) (*etcdserverpb.RangeRequest, bool) {
	if s.rangeLifecycleSem == nil || s.rangeEncodedSem == nil || s.rangeBinaryLoggingEnabled || method != etcdserverpb.KV_Range_FullMethodName {
		return nil, false
	}
	request, ok := req.(*etcdserverpb.RangeRequest)
	if !ok || request.Revision != 0 || len(request.RangeEnd) == 0 || request.CountOnly {
		return nil, false
	}
	store, ok := s.store.(*Store)
	if !ok {
		return nil, false
	}
	if _, ok := store.backend.(*postgres.Backend); !ok {
		return nil, false
	}
	return request, true
}

func acquireAdmission(ctx context.Context, sem chan struct{}) (func(), error) {
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func validateRangeEncodingOptions(opts *Options) error {
	lifecycleEnabled := opts.LatestDirectRangeMaxInflight > 0
	budgetEnabled := opts.LatestDirectRangeEncodedBudgetBytes > 0
	if lifecycleEnabled != budgetEnabled {
		return errors.New("latest direct Range lifecycle and encoded-byte limits must be enabled together")
	}
	if !lifecycleEnabled {
		if opts.LatestDirectRangeMaxInflight < 0 || opts.LatestDirectRangeEncodedBudgetBytes < 0 {
			return errors.New("latest direct Range lifecycle and encoded-byte limits cannot be negative")
		}
		return nil
	}
	if opts.MaxRangeResponseBytes <= 0 {
		return errors.New("latest direct Range encoding requires MaxRangeResponseBytes to be positive")
	}
	if opts.MaxRangeResponseBytes > math.MaxInt32 {
		return fmt.Errorf("latest direct Range encoding requires MaxRangeResponseBytes to be at most %d", math.MaxInt32)
	}
	reservation, err := directRangeEncodedReservation(opts.MaxRangeResponseBytes)
	if err != nil {
		return err
	}
	if opts.RangeMaxInflight <= 0 {
		return errors.New("latest direct Range encoding requires RangeMaxInflight to be positive")
	}
	if opts.LatestDirectRangeMaxInflight < opts.RangeMaxInflight {
		return fmt.Errorf("latest direct Range lifecycle limit (%d) must be at least RangeMaxInflight (%d)", opts.LatestDirectRangeMaxInflight, opts.RangeMaxInflight)
	}
	if opts.LatestDirectRangeEncodedBudgetBytes < reservation {
		return fmt.Errorf("latest direct Range encoded-byte budget (%d) must be at least rounded reservation (%d)", opts.LatestDirectRangeEncodedBudgetBytes, reservation)
	}
	return nil
}

func binaryLoggingConfigured(opts *Options) bool {
	return opts.BinaryLoggingEnabled || os.Getenv("GRPC_BINARY_LOG_FILTER") != ""
}
