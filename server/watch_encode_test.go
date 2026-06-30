// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// frameEvents pre-frames a batch of events the way the broadcaster/stream send
// path does, producing the shared Events section bytes.
func frameEvents(t *testing.T, events []*mvccpb.Event) []byte {
	t.Helper()
	var buf []byte
	for _, ev := range events {
		var err error
		buf, err = appendEventFrame(buf, ev)
		require.NoError(t, err)
	}
	return buf
}

// frameEventsSlice pre-frames each event into its own frame, mirroring the
// per-event frames carried on the watch channel and concatenated by the
// single-buffer assembler assembleWatchResponseBytesFromFrames.
func frameEventsSlice(t *testing.T, events []*mvccpb.Event) [][]byte {
	t.Helper()
	frames := make([][]byte, 0, len(events))
	for _, ev := range events {
		frame, err := appendEventFrame(nil, ev)
		require.NoError(t, err)
		frames = append(frames, frame)
	}
	return frames
}

func kv(key, value string, create, mod, version, lease int64) *mvccpb.KeyValue {
	return &mvccpb.KeyValue{
		Key:            []byte(key),
		Value:          []byte(value),
		CreateRevision: create,
		ModRevision:    mod,
		Version:        version,
		Lease:          lease,
	}
}

func putEvent(prevKv bool) *mvccpb.Event {
	ev := &mvccpb.Event{
		Type: mvccpb.PUT,
		Kv:   kv("/registry/leases/kube-system/foo", "value-data", 5, 9, 3, 7),
	}
	if prevKv {
		ev.PrevKv = kv("/registry/leases/kube-system/foo", "old-value", 5, 8, 2, 7)
	}
	return ev
}

// deleteEvent mirrors the DELETE-zeroing that processWatchEvent / the broadcaster
// variant builder applies: Value/CreateRevision/Version are zeroed on Kv.
func deleteEvent(prevKv bool) *mvccpb.Event {
	ev := &mvccpb.Event{
		Type: mvccpb.DELETE,
		Kv: &mvccpb.KeyValue{
			Key:         []byte("/registry/leases/kube-system/bar"),
			ModRevision: 12,
			// Value, CreateRevision, Version zeroed for DELETE.
		},
	}
	if prevKv {
		ev.PrevKv = kv("/registry/leases/kube-system/bar", "gone", 4, 11, 6, 0)
	}
	return ev
}

func TestAssembleWatchResponseBytes_GoldenParity(t *testing.T) {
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
			name:    "delete_no_prevkv",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 12, RaftTerm: 3},
			watchID: 7,
			events:  []*mvccpb.Event{deleteEvent(false)},
		},
		{
			name:    "delete_with_prevkv",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 12, RaftTerm: 3},
			watchID: 7,
			events:  []*mvccpb.Event{deleteEvent(true)},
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
			name:    "large_batch_crossing_max_batch_size",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 500, RaftTerm: 3},
			watchID: 1234,
			events:  largeBatch(600),
		},
		{
			name:    "empty_header_fields",
			header:  &etcdserverpb.ResponseHeader{},
			watchID: 1,
			events:  []*mvccpb.Event{putEvent(false)},
		},
		{
			name:    "large_watchid_multibyte_varint",
			header:  &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 9, RaftTerm: 3},
			watchID: 1 << 40,
			events:  []*mvccpb.Event{putEvent(false)},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Golden: the real generated marshaler.
			want, err := (&etcdserverpb.WatchResponse{
				Header:  tt.header,
				WatchId: tt.watchID,
				Events:  tt.events,
			}).MarshalVT()
			require.NoError(t, err)

			// Under test: pre-frame events, then assemble.
			eventsBytes := frameEvents(t, tt.events)
			got, err := assembleWatchResponseBytes(tt.header, tt.watchID, eventsBytes)
			require.NoError(t, err)

			require.Equal(t, want, got, "assembled bytes must be byte-identical to WatchResponse.Marshal")

			// Under test: the production single-buffer assembler that builds the
			// final wire bytes directly from per-event frames.
			gotFromFrames, err := assembleWatchResponseBytesFromFrames(tt.header, tt.watchID, frameEventsSlice(t, tt.events))
			require.NoError(t, err)

			require.Equal(t, want, gotFromFrames, "single-buffer assembled bytes must be byte-identical to WatchResponse.Marshal")
		})
	}
}

func largeBatch(n int) []*mvccpb.Event {
	events := make([]*mvccpb.Event, 0, n)
	for i := 0; i < n; i++ {
		if i%2 == 0 {
			events = append(events, putEvent(i%4 == 0))
		} else {
			events = append(events, deleteEvent(i%4 == 1))
		}
	}
	return events
}

// TestAppendUvarint_MatchesProtoWire verifies our varint encoder matches the
// generated encoder by round-tripping through a single-field WatchId response.
func TestAppendUvarint_MatchesProtoWire(t *testing.T) {
	t.Parallel()

	values := []int64{0, 1, 127, 128, 300, 16383, 16384, 1 << 21, 1 << 35, 1 << 62}
	for _, v := range values {
		v := v
		t.Run("", func(t *testing.T) {
			t.Parallel()
			// WatchId-only response isolates the varint encoding of v.
			want, err := (&etcdserverpb.WatchResponse{WatchId: v}).MarshalVT()
			require.NoError(t, err)

			var got []byte
			if v != 0 {
				got = append(got, watchResponseWatchIDTag)
				got = appendUvarint(got, uint64(v))
			}
			// bytes.Equal treats nil and empty as equal, which is the correct
			// definition of wire compatibility for the v==0 (omitted) case.
			require.True(t, bytes.Equal(want, got), "want %x got %x", want, got)
		})
	}
}
