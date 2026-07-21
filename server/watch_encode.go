// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Wire-format helpers for pre-marshalling watch events once and sharing the
// bytes across every watcher that observes the same event shape. The output is
// byte-identical to etcdserverpb.(*WatchResponse).Marshal for event-bearing
// responses (only Header, WatchId, and Events set): both compose the same
// generated sub-marshalers (header.Marshal, event.Marshal) behind the same
// top-level protobuf field framing.
//
// Field tags (protobuf wire format, ascending field number as emitted by the
// generated MarshalToSizedBuffer):
//
//	WatchResponse.Header  field 1  -> tag 0x0a (length-delimited)
//	WatchResponse.WatchId field 2  -> tag 0x10 (varint, omitted when 0)
//	WatchResponse.Events  field 11 -> tag 0x5a (length-delimited, repeated)
const (
	watchResponseHeaderTag  = 0x0a
	watchResponseWatchIDTag = 0x10
	watchResponseEventsTag  = 0x5a
)

// appendUvarint appends v to dst as a base-128 varint, matching the encoding
// produced by the generated encodeVarintRpc / encodeVarintKv helpers.
func appendUvarint(dst []byte, v uint64) []byte {
	for v >= 0x80 {
		dst = append(dst, byte(v)|0x80)
		v >>= 7
	}
	return append(dst, byte(v))
}

// appendEventFrame appends one fully-framed repeated-Events entry to dst:
// tag 0x5a, the varint length of the marshalled Event, then the Event payload.
// The caller is responsible for having resolved the event into its final
// per-watcher shape (PrevKv stripped / DELETE-zeroed) before framing, because
// the resulting bytes are shared across all watchers with that shape.
func appendEventFrame(dst []byte, ev *mvccpb.Event) ([]byte, error) {
	payload, err := ev.MarshalVT()
	if err != nil {
		return nil, err
	}
	dst = append(dst, watchResponseEventsTag)
	dst = appendUvarint(dst, uint64(len(payload)))
	dst = append(dst, payload...)
	return dst, nil
}

// assembleWatchResponseBytes builds the full WatchResponse wire bytes for an
// event-bearing response from a per-send header, the per-watcher WatchId, and
// the pre-framed Events section (a concatenation of appendEventFrame outputs).
//
// The header is marshalled per send because its Revision is computed from the
// actual events being delivered; only the Events frames are shared. The result
// is byte-identical to building an etcdserverpb.WatchResponse{Header, WatchId,
// Events} and calling Marshal.
func assembleWatchResponseBytes(hdr *etcdserverpb.ResponseHeader, watchID int64, eventsBytes []byte) ([]byte, error) {
	hdrBytes, err := hdr.MarshalVT()
	if err != nil {
		return nil, err
	}

	out := make([]byte, 0, 2+len(hdrBytes)+10+len(eventsBytes))
	out = appendWatchResponseEnvelope(out, hdrBytes, watchID)
	out = append(out, eventsBytes...)
	return out, nil
}

// appendWatchResponseEnvelope appends the WatchResponse Header (field 1) and
// optional WatchId (field 2) framing to dst, given the already-marshalled
// header bytes. The Events section is appended by the caller. Factored out so
// both assembleWatchResponseBytes and assembleWatchResponseBytesFromFrames emit
// an identical envelope.
func appendWatchResponseEnvelope(dst, hdrBytes []byte, watchID int64) []byte {
	dst = append(dst, watchResponseHeaderTag)
	dst = appendUvarint(dst, uint64(len(hdrBytes)))
	dst = append(dst, hdrBytes...)
	if watchID != 0 {
		dst = append(dst, watchResponseWatchIDTag)
		dst = appendUvarint(dst, uint64(watchID))
	}
	return dst
}

// appendWatchResponseEnvelopeFromHeader appends only the WatchResponse envelope
// (Header field 1 + optional WatchId field 2) to dst, marshalling the header
// per send because its Revision is per-watcher. The Events frames are NOT
// appended: this produces exactly the prefix that precedes the shared event
// frames in assembleWatchResponseBytesFromFrames, so [envelope][frame0][frame1]
// concatenated on the wire is byte-identical to the single-buffer assembly.
func appendWatchResponseEnvelopeFromHeader(dst []byte, hdr *etcdserverpb.ResponseHeader, watchID int64) ([]byte, error) {
	hdrBytes, err := hdr.MarshalVT()
	if err != nil {
		return nil, err
	}
	return appendWatchResponseEnvelope(dst, hdrBytes, watchID), nil
}

// assembleWatchResponseBytesFromFrames builds the full WatchResponse wire bytes
// directly from the per-event frames, without first concatenating them into an
// intermediate Events buffer. It allocates the single final buffer at exact
// capacity and appends the envelope followed by each frame, halving the
// per-send allocations and byte copies relative to assembleWatchResponseBytes
// (which takes a pre-concatenated Events section). The result is byte-identical
// because the envelope is identical and the frames are appended in order.
func assembleWatchResponseBytesFromFrames(hdr *etcdserverpb.ResponseHeader, watchID int64, frames [][]byte) ([]byte, error) {
	hdrBytes, err := hdr.MarshalVT()
	if err != nil {
		return nil, err
	}

	eventsLen := 0
	for _, f := range frames {
		eventsLen += len(f)
	}

	out := make([]byte, 0, 2+len(hdrBytes)+10+eventsLen)
	out = appendWatchResponseEnvelope(out, hdrBytes, watchID)
	for _, f := range frames {
		out = append(out, f...)
	}
	return out, nil
}
