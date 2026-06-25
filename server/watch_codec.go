// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// preEncodedMessage carries bytes that have already been marshalled into the
// protobuf wire format. It lets the watch send path hand gRPC a fully-framed
// WatchResponse without paying for a per-watcher proto marshal (see
// assembleWatchResponseBytes). It is send-only: the server never receives a
// message of this type, so the codec only needs to handle it in Marshal.
type preEncodedMessage struct {
	data []byte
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
