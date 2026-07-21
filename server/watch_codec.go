// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// preEncodedMessage carries bytes that have already been marshalled into the
// protobuf wire format. It lets the watch send path hand gRPC a fully-framed
// WatchResponse without paying for a per-watcher proto marshal (see
// assembleWatchResponseBytes). It is send-only: the server never receives a
// message of this type, so the codec only needs to handle it in Marshal.
type preEncodedMessage struct {
	data []byte
}

// multiBufferWatchMessage is a send-only WatchResponse composed of a small
// per-watcher envelope prefix (the per-watcher-differing Header+WatchId bytes)
// followed by the shared, immutable event frames referenced zero-copy. It lets
// every watcher in a fan-out share one copy of the event bytes instead of each
// re-marshalling and copying the full payload (see
// assembleWatchResponseBytesFromFrames). The codec emits it as a BufferSlice of
// [prefix][frame0][frame1]..., which is byte-identical on the wire to the
// single-buffer assembly. The frames are owned by the broadcaster's indexed
// events and remain valid and unmutated for the synchronous send.
//
// The envelope prefix is only a few dozen bytes, which is below grpc-go's buffer
// pooling threshold; grpc-go therefore wraps it as a non-pooled read-only
// SliceBuffer regardless of any pool we supply. We accordingly allocate a small
// fresh prefix per send rather than maintaining a pool that grpc would never
// return buffers to. This still eliminates the dominant fan-out allocation: the
// per-send cost drops from a full-payload buffer (header + every event copied)
// to a tens-of-bytes envelope, with the event bytes shared zero-copy.
type multiBufferWatchMessage struct {
	mu     sync.Mutex
	prefix []byte
	frames [][]byte
}

// managedPreEncodedMessage exposes response metadata to grpc-go stats while
// handing immutable Range wire chunks to the codec once. Direct encoding is
// disabled when binary logging is configured because the metadata response does
// not materialize KVs.
type managedPreEncodedMessage struct {
	mu               sync.Mutex
	response         *etcdserverpb.RangeResponse
	chunks           [][]byte
	byteRelease      func()
	lifecycleRelease func()
}

func (m *managedPreEncodedMessage) ProtoReflect() protoreflect.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.response == nil {
		return (&etcdserverpb.RangeResponse{}).ProtoReflect()
	}
	return m.response.ProtoReflect()
}

// passthroughCodecV2 is a drop-in replacement for gRPC's default proto codec.
// It behaves identically to the stock codec for every message type except
// *preEncodedMessage, whose bytes are forwarded verbatim. Registering it under
// the name "proto" (last-registration-wins) transparently replaces the default
// codec for all RPCs in this process; every other message marshals exactly as
// before because the fallback path is a verbatim copy of the upstream codec.
type passthroughCodecV2 struct{}

func init() {
	encoding.RegisterCodecV2(&passthroughCodecV2{})
}

func (c *passthroughCodecV2) Marshal(v any) (data mem.BufferSlice, err error) {
	if pe, ok := v.(*managedPreEncodedMessage); ok {
		pe.mu.Lock()
		chunks := pe.chunks
		byteRelease := pe.byteRelease
		lifecycleRelease := pe.lifecycleRelease
		pe.chunks = nil
		pe.byteRelease = nil
		pe.lifecycleRelease = nil
		pe.mu.Unlock()

		if chunks == nil {
			return nil, errors.New("managed pre-encoded message has already been marshaled")
		}
		if len(chunks) == 0 {
			if byteRelease != nil {
				byteRelease()
			}
			if lifecycleRelease != nil {
				lifecycleRelease()
			}
			return nil, errors.New("managed pre-encoded message has no chunks")
		}

		owner := &aggregateRelease{release: byteRelease}
		owner.remaining.Store(int64(len(chunks)))
		for i := range chunks {
			if mem.IsBelowBufferPoolingThreshold(cap(chunks[i])) {
				for _, buffer := range data {
					buffer.Free()
				}
				// Already-wrapped buffers are recycled via their Free above.
				// The not-yet-wrapped tail is still owned here, so recycle
				// those slabs directly before releasing their accounting.
				for _, chunk := range chunks[i:] {
					recycleDirectRangeSlab(chunk)
					owner.done()
				}
				if lifecycleRelease != nil {
					lifecycleRelease()
				}
				return nil, errors.New("managed pre-encoded chunk is below the gRPC buffer pooling threshold")
			}
			chunk := chunks[i]
			data = append(data, mem.NewBuffer(&chunk, &releaseBufferPool{release: owner.done}))
		}
		if lifecycleRelease != nil {
			lifecycleRelease()
		}
		return data, nil
	}

	if pe, ok := v.(*multiBufferWatchMessage); ok {
		pe.mu.Lock()
		prefix := pe.prefix
		frames := pe.frames
		pe.prefix = nil
		pe.frames = nil
		pe.mu.Unlock()

		if prefix == nil {
			return nil, errors.New("multi-buffer watch message has already been marshaled")
		}
		// Per-watcher envelope prefix (Header + optional WatchId) referenced
		// zero-copy; it is a fresh small allocation, immutable for the send.
		data = append(data, mem.SliceBuffer(prefix))
		// Shared, immutable event frames referenced zero-copy. mem.SliceBuffer's
		// Ref/Free are no-ops, so gRPC never pools, frees, or mutates the shared
		// bytes; concurrent watchers can each reference the same frame safely.
		for i := range frames {
			data = append(data, mem.SliceBuffer(frames[i]))
		}
		return data, nil
	}

	if pe, ok := v.(*preEncodedMessage); ok {
		// The bytes are already framed and immutable for the lifetime of the
		// send. mem.SliceBuffer is a zero-copy, read-only view whose Ref/Free
		// are no-ops, so gRPC never pools, frees, or mutates the shared bytes.
		return append(data, mem.SliceBuffer(pe.data)), nil
	}

	// Fallback: identical to google.golang.org/grpc/encoding/proto.
	vv := messageV2Of(v)
	if vv == nil {
		return nil, fmt.Errorf("proto: failed to marshal, message is %T, want proto.Message", v)
	}

	size := proto.Size(vv)
	marshalOptions := proto.MarshalOptions{UseCachedSize: true}

	if mem.IsBelowBufferPoolingThreshold(size) {
		buf, err := marshalOptions.Marshal(vv)
		if err != nil {
			return nil, err
		}
		data = append(data, mem.SliceBuffer(buf))
	} else {
		pool := mem.DefaultBufferPool()
		buf := pool.Get(size)
		if _, err := marshalOptions.MarshalAppend((*buf)[:0], vv); err != nil {
			pool.Put(buf)
			return nil, err
		}
		data = append(data, mem.NewBuffer(buf, pool))
	}

	return data, nil
}

// releaseBufferPool turns grpc-go's final buffer reference release into a
// nonblocking ownership callback. Managed pre-encoded Range chunks are
// allocated from directRangeSlabPool, so on release the full-size slab is
// returned to that pool for reuse; the release callback fires exactly once.
type releaseBufferPool struct {
	once    sync.Once
	release func()
}

type aggregateRelease struct {
	remaining atomic.Int64
	once      sync.Once
	release   func()
}

func (r *aggregateRelease) done() {
	if r.remaining.Add(-1) == 0 && r.release != nil {
		r.once.Do(r.release)
	}
}

func (p *releaseBufferPool) Get(length int) *[]byte {
	buf := make([]byte, length)
	return &buf
}

func (p *releaseBufferPool) Put(buf *[]byte) {
	if buf != nil {
		recycleDirectRangeSlab(*buf)
		*buf = nil
	}
	if p.release != nil {
		p.once.Do(p.release)
	}
}

func (c *passthroughCodecV2) Unmarshal(data mem.BufferSlice, v any) (err error) {
	// Identical to google.golang.org/grpc/encoding/proto. *preEncodedMessage is
	// send-only, so it never reaches Unmarshal.
	vv := messageV2Of(v)
	if vv == nil {
		return fmt.Errorf("failed to unmarshal, message is %T, want proto.Message", v)
	}

	buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer buf.Free()
	return proto.Unmarshal(buf.ReadOnlyData(), vv)
}

func (c *passthroughCodecV2) Name() string {
	// Must match the default proto codec name so this replaces it for all RPCs.
	return "proto"
}

func messageV2Of(v any) proto.Message {
	switch v := v.(type) {
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v)
	case protoadapt.MessageV2:
		return v
	}

	return nil
}
