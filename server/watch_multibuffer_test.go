// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// reassembleMultiBuffer concatenates the wire bytes a multiBufferWatchMessage
// represents: the envelope prefix followed by every shared event frame. This is
// exactly what the codec streams on the wire.
func reassembleMultiBuffer(m *multiBufferWatchMessage) []byte {
	var wire []byte
	wire = append(wire, m.prefix...)
	for _, f := range m.frames {
		wire = append(wire, f...)
	}
	return wire
}

// TestMultiBufferWatchMessage_GoldenParity proves the zero-copy multi-buffer
// fan-out message is byte-identical on the wire to both the single-buffer
// assembler and the generated WatchResponse marshaler, across watchID present/
// absent and single/multi/empty event batches.
func TestMultiBufferWatchMessage_GoldenParity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		header  *etcdserverpb.ResponseHeader
		watchID int64
		events  []*mvccpb.Event
	}{
		{
			name:    "put_no_prevkv",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 9, RaftTerm: 3},
			watchID: 42,
			events:  []*mvccpb.Event{putEvent(false)},
		},
		{
			name:    "put_with_prevkv",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 9, RaftTerm: 3},
			watchID: 42,
			events:  []*mvccpb.Event{putEvent(true)},
		},
		{
			name:    "watchid_zero_omitted",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 9, RaftTerm: 3},
			watchID: 0,
			events:  []*mvccpb.Event{putEvent(false)},
		},
		{
			name:    "multi_event_mixed_batch",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 12, RaftTerm: 3},
			watchID: 99,
			events: []*mvccpb.Event{
				putEvent(false),
				deleteEvent(true),
				putEvent(true),
				deleteEvent(false),
			},
		},
		{
			name:    "large_watchid_multibyte_varint",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 9, RaftTerm: 3},
			watchID: 1 << 40,
			events:  []*mvccpb.Event{putEvent(false)},
		},
		{
			name:    "empty_header_fields",
			header:  &etcdserverpb.ResponseHeader{},
			watchID: 1,
			events:  []*mvccpb.Event{putEvent(false)},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, err := (&etcdserverpb.WatchResponse{
				Header:  tt.header,
				WatchId: tt.watchID,
				Events:  tt.events,
			}).MarshalVT()
			require.NoError(t, err)

			frames := frameEventsSlice(t, tt.events)

			// Envelope prefix built from the header, mirroring the production
			// buildPreEncodedBatch fast path.
			envelope, err := appendWatchResponseEnvelopeFromHeader(nil, tt.header, tt.watchID)
			require.NoError(t, err)
			msg := &multiBufferWatchMessage{prefix: envelope, frames: frames}

			require.Equal(t, want, reassembleMultiBuffer(msg),
				"prefix++frames must be byte-identical to WatchResponse.Marshal")

			// The single-buffer assembler must agree too (defensive cross-check).
			single, err := assembleWatchResponseBytesFromFrames(tt.header, tt.watchID, frames)
			require.NoError(t, err)
			require.Equal(t, single, reassembleMultiBuffer(msg),
				"multi-buffer wire bytes must equal single-buffer assembly")
		})
	}
}

// TestPassthroughCodec_MultiBufferMarshalMatchesGolden verifies the codec emits
// a BufferSlice whose materialized bytes equal the generated marshaler, and that
// a second Marshal of the same (already-consumed) message fails cleanly.
func TestPassthroughCodec_MultiBufferMarshalMatchesGolden(t *testing.T) {
	t.Parallel()

	header := &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 12, RaftTerm: 3}
	watchID := int64(99)
	events := []*mvccpb.Event{putEvent(false), deleteEvent(true), putEvent(true)}

	want, err := (&etcdserverpb.WatchResponse{Header: header, WatchId: watchID, Events: events}).MarshalVT()
	require.NoError(t, err)

	envelope, err := appendWatchResponseEnvelopeFromHeader(nil, header, watchID)
	require.NoError(t, err)
	msg := &multiBufferWatchMessage{prefix: envelope, frames: frameEventsSlice(t, events)}

	codec := &passthroughCodecV2{}
	slice, err := codec.Marshal(msg)
	require.NoError(t, err)
	t.Cleanup(slice.Free)

	buf := slice.MaterializeToBuffer(mem.DefaultBufferPool())
	defer buf.Free()
	require.Equal(t, want, buf.ReadOnlyData(), "codec BufferSlice must match WatchResponse.Marshal")

	// Message is single-use: prefix/frames were stolen under the mutex.
	_, err = codec.Marshal(msg)
	require.Error(t, err, "second Marshal of a consumed message must fail")
}

// TestBuildPreEncodedBatch_LargeBatchFallsBackToSingleBuffer proves that a batch
// exceeding maxWatchMultiBufferFrames uses the single-buffer *preEncodedMessage
// path (bounding per-message buffer count / IOV pressure), while a normal batch
// uses the zero-copy *multiBufferWatchMessage path.
func TestBuildPreEncodedBatch_LargeBatchFallsBackToSingleBuffer(t *testing.T) {
	t.Parallel()

	s := &Server{}

	small := frameEventsSlice(t, []*mvccpb.Event{putEvent(false), putEvent(true)})
	got := s.buildPreEncodedBatch(7, 9, small)
	_, ok := got.(*multiBufferWatchMessage)
	require.True(t, ok, "small batch must use the zero-copy multi-buffer path")

	// Build a frame slice larger than the fallback threshold.
	big := make([][]byte, 0, maxWatchMultiBufferFrames+1)
	frame, err := appendEventFrame(nil, putEvent(false))
	require.NoError(t, err)
	for i := 0; i < maxWatchMultiBufferFrames+1; i++ {
		big = append(big, frame)
	}
	gotBig := s.buildPreEncodedBatch(7, 9, big)
	_, ok = gotBig.(*preEncodedMessage)
	require.True(t, ok, "batch over maxWatchMultiBufferFrames must fall back to single-buffer")
}
