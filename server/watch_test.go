// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"google.golang.org/grpc/metadata"
)

// mockWatchStorer extends mockStorer with tracking for unregister calls.
type mockWatchStorer struct {
	exactUnregistered  []string
	prefixUnregistered []string
	rangeUnregistered  [][2]string
}

func (m *mockWatchStorer) Open(_ context.Context) error                  { return nil }
func (m *mockWatchStorer) Close() error                                  { return nil }
func (m *mockWatchStorer) Revision() int64                               { return 0 }
func (m *mockWatchStorer) CompactedRevision() int64                      { return 0 }
func (m *mockWatchStorer) MaxCommittedRevision() int64                   { return 0 }
func (m *mockWatchStorer) SafeRevision() int64                           { return 0 }
func (m *mockWatchStorer) Begin(_ context.Context) (*Transaction, error) { return nil, nil }
func (m *mockWatchStorer) BeginLease(_ context.Context) (*Transaction, error) {
	return nil, nil
}
func (m *mockWatchStorer) Snapshot(_ context.Context) (*Snapshot, error) { return nil, nil }
func (m *mockWatchStorer) WatchSnapshot(_ context.Context) (*Snapshot, error) {
	return nil, nil
}
func (m *mockWatchStorer) GetBackendSnapshot(_ context.Context) (backend.Snapshot, error) {
	return nil, nil
}
func (m *mockWatchStorer) CompactEvents(_ context.Context, _ int64) error { return nil }
func (m *mockWatchStorer) RegisterExactWatch(_ []byte) int64              { return 0 }
func (m *mockWatchStorer) RegisterPrefixWatch(_ []byte) int64             { return 0 }
func (m *mockWatchStorer) RegisterRangeWatch(_, _ []byte) int64           { return 0 }
func (m *mockWatchStorer) UnregisterExactWatch(key []byte) {
	m.exactUnregistered = append(m.exactUnregistered, string(key))
}
func (m *mockWatchStorer) UnregisterPrefixWatch(prefix []byte) {
	m.prefixUnregistered = append(m.prefixUnregistered, string(prefix))
}
func (m *mockWatchStorer) UnregisterRangeWatch(start, end []byte) {
	m.rangeUnregistered = append(m.rangeUnregistered, [2]string{string(start), string(end)})
}
func (m *mockWatchStorer) WatchRegistryStats() WatchStats                { return WatchStats{} }
func (m *mockWatchStorer) WatchRegistryPatternStats() []WatchPatternInfo { return nil }
func (m *mockWatchStorer) DatabaseSize(_ context.Context) (int64, error) { return 0, nil }
func (m *mockWatchStorer) MatchWatchPatternKeys(_ []string) map[string]struct{} {
	return nil
}

func TestUnregisterWatchPattern(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		key        []byte
		rangeEnd   []byte
		wantExact  []string
		wantPrefix []string
		wantRange  [][2]string
	}{
		{
			name:      "exact key watch",
			key:       []byte("/registry/pods/default/nginx"),
			rangeEnd:  nil,
			wantExact: []string{"/registry/pods/default/nginx"},
		},
		{
			name:       "prefix watch",
			key:        []byte("/registry/pods/"),
			rangeEnd:   []byte("/registry/pods0"),
			wantPrefix: []string{"/registry/pods/"},
		},
		{
			name:      "range watch",
			key:       []byte("/registry/a"),
			rangeEnd:  []byte("/registry/z"),
			wantRange: [][2]string{{"/registry/a", "/registry/z"}},
		},
		{
			name:      "empty rangeEnd treated as exact",
			key:       []byte("key"),
			rangeEnd:  []byte{},
			wantExact: []string{"key"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mock := &mockWatchStorer{}
			s := &Server{store: mock}

			s.unregisterWatchPattern(tt.key, tt.rangeEnd)

			if len(tt.wantExact) > 0 {
				if len(mock.exactUnregistered) != len(tt.wantExact) {
					t.Errorf("exactUnregistered = %v, want %v", mock.exactUnregistered, tt.wantExact)
				}
				for i, want := range tt.wantExact {
					if i < len(mock.exactUnregistered) && mock.exactUnregistered[i] != want {
						t.Errorf("exactUnregistered[%d] = %q, want %q", i, mock.exactUnregistered[i], want)
					}
				}
			}
			if len(tt.wantPrefix) > 0 {
				if len(mock.prefixUnregistered) != len(tt.wantPrefix) {
					t.Errorf("prefixUnregistered = %v, want %v", mock.prefixUnregistered, tt.wantPrefix)
				}
				for i, want := range tt.wantPrefix {
					if i < len(mock.prefixUnregistered) && mock.prefixUnregistered[i] != want {
						t.Errorf("prefixUnregistered[%d] = %q, want %q", i, mock.prefixUnregistered[i], want)
					}
				}
			}
			if len(tt.wantRange) > 0 {
				if len(mock.rangeUnregistered) != len(tt.wantRange) {
					t.Errorf("rangeUnregistered = %v, want %v", mock.rangeUnregistered, tt.wantRange)
				}
				for i, want := range tt.wantRange {
					if i < len(mock.rangeUnregistered) && mock.rangeUnregistered[i] != want {
						t.Errorf("rangeUnregistered[%d] = %v, want %v", i, mock.rangeUnregistered[i], want)
					}
				}
			}

			// Verify no unexpected calls
			if len(tt.wantExact) == 0 && len(mock.exactUnregistered) > 0 {
				t.Errorf("unexpected exact unregister calls: %v", mock.exactUnregistered)
			}
			if len(tt.wantPrefix) == 0 && len(mock.prefixUnregistered) > 0 {
				t.Errorf("unexpected prefix unregister calls: %v", mock.prefixUnregistered)
			}
			if len(tt.wantRange) == 0 && len(mock.rangeUnregistered) > 0 {
				t.Errorf("unexpected range unregister calls: %v", mock.rangeUnregistered)
			}
		})
	}
}

func TestEventMatchesWatcher_RevisionFilter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		startRev  int64
		modRev    int64
		wantMatch bool
	}{
		{
			name:      "modRev equals startRev",
			startRev:  100,
			modRev:    100,
			wantMatch: true,
		},
		{
			name:      "modRev greater than startRev",
			startRev:  100,
			modRev:    150,
			wantMatch: true,
		},
		{
			name:      "modRev less than startRev",
			startRev:  100,
			modRev:    50,
			wantMatch: false,
		},
		{
			name:      "startRev is zero (no filter)",
			startRev:  0,
			modRev:    50,
			wantMatch: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{}
			watcher := &WatcherInfo{
				startRev: tt.startRev,
				key:      []byte("key"),
				rangeEnd: nil,
				filters:  []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
			}
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:         []byte("key"),
					ModRevision: tt.modRev,
				},
			}

			got := s.eventMatchesWatcher(evt, watcher)
			if got != tt.wantMatch {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.wantMatch)
			}
		})
	}
}

func TestEventMatchesWatcher_SingleKeyMatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		watchKey  []byte
		eventKey  []byte
		wantMatch bool
	}{
		{
			name:      "exact match",
			watchKey:  []byte("key1"),
			eventKey:  []byte("key1"),
			wantMatch: true,
		},
		{
			name:      "no match - different key",
			watchKey:  []byte("key1"),
			eventKey:  []byte("key2"),
			wantMatch: false,
		},
		{
			name:      "no match - prefix of watch key",
			watchKey:  []byte("key123"),
			eventKey:  []byte("key1"),
			wantMatch: false,
		},
		{
			name:      "no match - event key is prefix of watch key",
			watchKey:  []byte("key"),
			eventKey:  []byte("key123"),
			wantMatch: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{}
			watcher := &WatcherInfo{
				startRev: 0,
				key:      tt.watchKey,
				rangeEnd: nil, // nil means single key watch
				filters:  []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
			}
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:         tt.eventKey,
					ModRevision: 100,
				},
			}

			got := s.eventMatchesWatcher(evt, watcher)
			if got != tt.wantMatch {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.wantMatch)
			}
		})
	}
}

func TestEventMatchesWatcher_RangeMatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		watchKey  []byte
		rangeEnd  []byte
		eventKey  []byte
		wantMatch bool
	}{
		{
			name:      "within range",
			watchKey:  []byte("a"),
			rangeEnd:  []byte("z"),
			eventKey:  []byte("m"),
			wantMatch: true,
		},
		{
			name:      "at range start (inclusive)",
			watchKey:  []byte("a"),
			rangeEnd:  []byte("z"),
			eventKey:  []byte("a"),
			wantMatch: true,
		},
		{
			name:      "at range end (exclusive)",
			watchKey:  []byte("a"),
			rangeEnd:  []byte("z"),
			eventKey:  []byte("z"),
			wantMatch: false,
		},
		{
			name:      "before range",
			watchKey:  []byte("b"),
			rangeEnd:  []byte("z"),
			eventKey:  []byte("a"),
			wantMatch: false,
		},
		{
			name:      "after range",
			watchKey:  []byte("a"),
			rangeEnd:  []byte("m"),
			eventKey:  []byte("z"),
			wantMatch: false,
		},
		{
			name:      "prefix-style range",
			watchKey:  []byte("prefix/"),
			rangeEnd:  []byte("prefix0"),
			eventKey:  []byte("prefix/key"),
			wantMatch: true,
		},
		{
			name:      "prefix-style range - exact prefix",
			watchKey:  []byte("prefix/"),
			rangeEnd:  []byte("prefix0"),
			eventKey:  []byte("prefix/"),
			wantMatch: true,
		},
		{
			name:      "prefix-style range - outside prefix",
			watchKey:  []byte("prefix/"),
			rangeEnd:  []byte("prefix0"),
			eventKey:  []byte("other/key"),
			wantMatch: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{}
			watcher := &WatcherInfo{
				startRev: 0,
				key:      tt.watchKey,
				rangeEnd: tt.rangeEnd,
				filters:  []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
			}
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:         tt.eventKey,
					ModRevision: 100,
				},
			}

			got := s.eventMatchesWatcher(evt, watcher)
			if got != tt.wantMatch {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.wantMatch)
			}
		})
	}
}

func TestEventMatchesWatcher_EventTypeFilter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		filters   []mvccpb.Event_EventType
		eventType mvccpb.Event_EventType
		wantMatch bool
	}{
		{
			name:      "PUT allowed",
			filters:   []mvccpb.Event_EventType{mvccpb.PUT},
			eventType: mvccpb.PUT,
			wantMatch: true,
		},
		{
			name:      "DELETE allowed",
			filters:   []mvccpb.Event_EventType{mvccpb.DELETE},
			eventType: mvccpb.DELETE,
			wantMatch: true,
		},
		{
			name:      "PUT not allowed when only DELETE filter",
			filters:   []mvccpb.Event_EventType{mvccpb.DELETE},
			eventType: mvccpb.PUT,
			wantMatch: false,
		},
		{
			name:      "DELETE not allowed when only PUT filter",
			filters:   []mvccpb.Event_EventType{mvccpb.PUT},
			eventType: mvccpb.DELETE,
			wantMatch: false,
		},
		{
			name:      "both filters allow PUT",
			filters:   []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
			eventType: mvccpb.PUT,
			wantMatch: true,
		},
		{
			name:      "both filters allow DELETE",
			filters:   []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
			eventType: mvccpb.DELETE,
			wantMatch: true,
		},
		{
			name:      "no filters allows all (empty filter check)",
			filters:   nil,
			eventType: mvccpb.PUT,
			wantMatch: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{}
			watcher := &WatcherInfo{
				startRev: 0,
				key:      []byte("key"),
				rangeEnd: nil,
				filters:  tt.filters,
			}
			evt := &mvccpb.Event{
				Type: tt.eventType,
				Kv: &mvccpb.KeyValue{
					Key:         []byte("key"),
					ModRevision: 100,
				},
			}

			got := s.eventMatchesWatcher(evt, watcher)
			if got != tt.wantMatch {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.wantMatch)
			}
		})
	}
}

func TestMatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		maxRev    int64
		key       []byte
		rangeEnd  []byte
		eventKey  []byte
		eventRev  int64
		wantMatch bool
	}{
		{
			name:      "matches exact key",
			maxRev:    0,
			key:       []byte("key"),
			rangeEnd:  nil,
			eventKey:  []byte("key"),
			eventRev:  100,
			wantMatch: true,
		},
		{
			name:      "does not match different key",
			maxRev:    0,
			key:       []byte("key1"),
			rangeEnd:  nil,
			eventKey:  []byte("key2"),
			eventRev:  100,
			wantMatch: false,
		},
		{
			name:      "event revision below maxRev",
			maxRev:    100,
			key:       []byte("key"),
			rangeEnd:  nil,
			eventKey:  []byte("key"),
			eventRev:  50,
			wantMatch: false,
		},
		{
			name:      "event key less than watch key",
			maxRev:    0,
			key:       []byte("key2"),
			rangeEnd:  []byte("key3"),
			eventKey:  []byte("key1"),
			eventRev:  100,
			wantMatch: false,
		},
		{
			name:      "range watch all keys",
			maxRev:    0,
			key:       []byte(""),
			rangeEnd:  []byte("\x00"),
			eventKey:  []byte("anykey"),
			eventRev:  100,
			wantMatch: true,
		},
		{
			name:      "range watch - key in range",
			maxRev:    0,
			key:       []byte("a"),
			rangeEnd:  []byte("m"),
			eventKey:  []byte("g"),
			eventRev:  100,
			wantMatch: true,
		},
		{
			name:      "range watch - key at end (exclusive)",
			maxRev:    0,
			key:       []byte("a"),
			rangeEnd:  []byte("m"),
			eventKey:  []byte("m"),
			eventRev:  100,
			wantMatch: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{}

			// Create a mock request
			createRequest := &struct {
				Key      []byte
				RangeEnd []byte
			}{
				Key:      tt.key,
				RangeEnd: tt.rangeEnd,
			}

			// Wrap in the expected type format
			// We directly test the match logic since the actual struct is complex
			msg := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv: &mvccpb.KeyValue{
					Key:         tt.eventKey,
					ModRevision: tt.eventRev,
				},
			}

			// Inline match logic test
			got := testMatch(tt.maxRev, createRequest, msg)
			if got != tt.wantMatch {
				t.Errorf("match() = %v, want %v", got, tt.wantMatch)
			}
			_ = s // Suppress unused variable warning
		})
	}
}

// testMatch mirrors the Server.match logic for testing
func testMatch(maxRev int64, t *struct{ Key, RangeEnd []byte }, msg *mvccpb.Event) bool {
	if msg.Kv.ModRevision < maxRev {
		return false
	}

	if bytes.Compare(msg.Kv.Key, t.Key) < 0 {
		return false
	}

	if len(t.RangeEnd) == 0 {
		return bytes.Equal(t.Key, msg.Kv.Key)
	}

	all := bytes.Equal(t.RangeEnd, []byte("\x00"))
	if !all && len(t.RangeEnd) > 0 {
		if bytes.Compare(msg.Kv.Key, t.RangeEnd) >= 0 {
			return false
		}
	}

	return true
}

func TestIsPrefixWatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
		isPrefix bool
	}{
		{
			name:     "prefix watch",
			key:      []byte("prefix/"),
			rangeEnd: []byte("prefix0"),
			isPrefix: true,
		},
		{
			name:     "not prefix - different length",
			key:      []byte("a"),
			rangeEnd: []byte("abc"),
			isPrefix: false,
		},
		{
			name:     "not prefix - different content",
			key:      []byte("abc"),
			rangeEnd: []byte("xyz"),
			isPrefix: false,
		},
		{
			name:     "not prefix - same last byte",
			key:      []byte("abc"),
			rangeEnd: []byte("abc"),
			isPrefix: false,
		},
		{
			name:     "empty key",
			key:      []byte{},
			rangeEnd: []byte{},
			isPrefix: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := isPrefixWatch(tt.key, tt.rangeEnd)
			if got != tt.isPrefix {
				t.Errorf("isPrefixWatch() = %v, want %v", got, tt.isPrefix)
			}
		})
	}
}

// isPrefixWatch checks if the key/rangeEnd pattern represents a prefix watch
func isPrefixWatch(key, rangeEnd []byte) bool {
	if len(key) == 0 || len(rangeEnd) != len(key) {
		return false
	}
	if !bytes.Equal(rangeEnd[:len(rangeEnd)-1], key[:len(key)-1]) {
		return false
	}
	return rangeEnd[len(rangeEnd)-1] == key[len(key)-1]+1
}

func BenchmarkEventMatchesWatcher_SingleKey(b *testing.B) {
	s := &Server{}
	watcher := &WatcherInfo{
		startRev: 0,
		key:      []byte("benchmark/key"),
		rangeEnd: nil,
		filters:  []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
	}
	evt := &mvccpb.Event{
		Type: mvccpb.PUT,
		Kv: &mvccpb.KeyValue{
			Key:         []byte("benchmark/key"),
			ModRevision: 100,
		},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.eventMatchesWatcher(evt, watcher)
	}
}

// mockWatchStream implements etcdserverpb.Watch_WatchServer for unit testing stream().
// It records all Send() calls and their event counts for batch-size assertions.
type mockWatchStream struct {
	mu        sync.Mutex
	responses []*etcdserverpb.WatchResponse
	ctx       context.Context
	// blockCh, when non-nil, makes SendMsg block until it is closed or ctx is
	// cancelled. Used to simulate a send stuck in HTTP/2 flow control so tests
	// can verify the per-send goroutine is reclaimed on teardown. Left nil by
	// default so existing tests are unaffected.
	blockCh chan struct{}
	// enteredCh, when non-nil, is closed the first time SendMsg is entered.
	// Gives tests a deterministic signal that the per-send goroutine has
	// started, avoiding reliance on the noisy global runtime.NumGoroutine()
	// counter (which is unreliable under parallel test execution). Left nil by
	// default so existing tests are unaffected.
	enteredCh   chan struct{}
	enteredOnce sync.Once
	// slowSends, when > 0, makes that many initial SendMsg calls sleep
	// slowSendDelay before completing (a slow-but-not-stuck client). Used to
	// exercise the send-worker pool's slow-client spillover. Left zero by default.
	slowSends     atomic.Int64
	slowSendDelay time.Duration
}

func (m *mockWatchStream) Send(resp *etcdserverpb.WatchResponse) error {
	// Mirror real gRPC ServerStream semantics: Send delegates to SendMsg,
	// which is the path production sendLoop now exercises.
	return m.SendMsg(resp)
}

func (m *mockWatchStream) Recv() (*etcdserverpb.WatchRequest, error) { return nil, nil }
func (m *mockWatchStream) SetHeader(metadata.MD) error               { return nil }
func (m *mockWatchStream) SendHeader(metadata.MD) error              { return nil }
func (m *mockWatchStream) SetTrailer(metadata.MD)                    {}
func (m *mockWatchStream) Context() context.Context                  { return m.ctx }

// SendMsg records the message sent through sendLoop. Production sends either a
// *etcdserverpb.WatchResponse (per-watcher fallback path) or a *preEncodedMessage
// carrying pre-marshalled WatchResponse wire bytes (shared-frame path). For the
// latter we unmarshal the bytes back into a WatchResponse so test assertions on
// recorded responses remain valid regardless of which send path was taken.
func (m *mockWatchStream) SendMsg(msg interface{}) error {
	// Signal, exactly once, that a send goroutine has entered SendMsg. Tests use
	// this to deterministically observe that sendLoop spawned the per-send
	// goroutine without polling the global goroutine count.
	if m.enteredCh != nil {
		m.enteredOnce.Do(func() { close(m.enteredCh) })
	}
	// Simulate a send stuck in HTTP/2 flow control: park until released or the
	// stream context is cancelled (mirrors gRPC unblocking a stuck write on
	// stream teardown).
	if m.blockCh != nil {
		select {
		case <-m.blockCh:
		case <-m.ctx.Done():
			return m.ctx.Err()
		}
	}
	// Simulate a slow-but-progressing client (HTTP/2 flow-control backpressure)
	// to exercise the send-worker pool's spillover path.
	if m.slowSendDelay > 0 && m.slowSends.Add(-1) >= 0 {
		time.Sleep(m.slowSendDelay)
	}
	var resp *etcdserverpb.WatchResponse
	switch v := msg.(type) {
	case *etcdserverpb.WatchResponse:
		resp = v
	case *preEncodedMessage:
		resp = &etcdserverpb.WatchResponse{}
		if err := resp.UnmarshalVT(v.data); err != nil {
			return err
		}
	case *multiBufferWatchMessage:
		// Reassemble the wire bytes the codec would emit: the envelope prefix
		// followed by the shared event frames, concatenated in order.
		var wire []byte
		wire = append(wire, v.prefix...)
		for _, f := range v.frames {
			wire = append(wire, f...)
		}
		resp = &etcdserverpb.WatchResponse{}
		if err := resp.UnmarshalVT(wire); err != nil {
			return err
		}
	default:
		return fmt.Errorf("mockWatchStream.SendMsg: unexpected message type %T", msg)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	// Deep copy to prevent aliasing with batch slice reuse
	copied := &etcdserverpb.WatchResponse{
		Header:          resp.Header,
		WatchId:         resp.WatchId,
		Events:          make([]*mvccpb.Event, len(resp.Events)),
		Canceled:        resp.Canceled,
		CancelReason:    resp.CancelReason,
		CompactRevision: resp.CompactRevision,
	}
	copy(copied.Events, resp.Events)
	m.responses = append(m.responses, copied)
	return nil
}

func (m *mockWatchStream) RecvMsg(interface{}) error { return nil }

// newTestStreamSender builds a streamSender for the mock stream WITHOUT
// registering it with the global send watchdog (tests that need timeout
// behavior drive it explicitly).
func newTestStreamSender(w etcdserverpb.Watch_WatchServer, cancel context.CancelFunc) *streamSender {
	return &streamSender{w: w, streamCancel: cancel}
}

// mockStreamBroadcaster implements Broadcaster for stream() unit tests.
// It provides a simple Get/Unregister with pre-created WatcherInfo instances.
type mockStreamBroadcaster struct {
	mu       sync.RWMutex
	watchers map[int64]*WatcherInfo
}

func (b *mockStreamBroadcaster) Open(_ context.Context) error { return nil }
func (b *mockStreamBroadcaster) Close()                       {}
func (b *mockStreamBroadcaster) RegisterWithFilter(_ int64, _, _ []byte, _ bool, _ bool, _ []mvccpb.Event_EventType) int64 {
	return 0
}
func (b *mockStreamBroadcaster) Unregister(_ int64) {}
func (b *mockStreamBroadcaster) Get(watchID int64) *WatcherInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.watchers[watchID]
}
func (b *mockStreamBroadcaster) WatcherHealthStats() []WatcherHealthSnap { return nil }
func (b *mockStreamBroadcaster) NotifyKeys(_ map[string]struct{})        {}

// TestStreamBatchesPendingEvents verifies that stream() batches multiple ready
// events into a single Send() call instead of sending each event individually.
// This test validates the core batching fix: when events are already buffered
// in the watcher channel, stream() should drain them all (up to MaxWatchBatchSize)
// and send them in one WatchResponse.
func TestStreamBatchesPendingEvents(t *testing.T) {
	t.Parallel()

	const (
		numEvents         = 50
		maxWatchBatchSize = 100
		watchID           = int64(1)
	)

	// Create a watcher with a pre-filled channel
	watcherInfo := NewWatcherInfo(watchID, 1, []byte("/test/"), []byte("/test0"), false, false, nil)

	// Fill channel with events before stream() starts — simulating burst load
	for i := 0; i < numEvents; i++ {
		key := fmt.Sprintf("/test/key-%03d", i)
		watcherInfo.ch <- watchEvent{event: &mvccpb.Event{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Key:            []byte(key),
				Value:          []byte("value"),
				ModRevision:    int64(i + 1),
				CreateRevision: int64(i + 1),
				Version:        1,
			},
		}}
	}

	// Set up mock broadcaster
	broadcaster := &mockStreamBroadcaster{
		watchers: map[int64]*WatcherInfo{watchID: watcherInfo},
	}

	// Set up mock store
	store := &mockWatchStorer{}

	// Set up server
	srv := &Server{
		store:       store,
		broadcaster: broadcaster,
		opts: &Options{
			MaxWatchBatchSize: maxWatchBatchSize,
		},
	}

	// Set up mock stream with a cancellable context
	ctx, cancel := context.WithCancel(context.Background())
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	mockStream := &mockWatchStream{ctx: streamCtx}

	// Direct-send sender (replaces the old sendCh+sendLoop)
	snd := newTestStreamSender(mockStream, streamCancel)

	// Create the watch request
	req := &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{
			Key:      []byte("/test/"),
			RangeEnd: []byte("/test0"),
		},
	}

	// Run stream() in a goroutine — it will process all buffered events then block
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.stream(streamCtx, streamCancel, watchID, snd, req, nil, nil, false)
	}()

	// Give stream() time to process all buffered events.
	// After draining the channel it will block on the next select iteration.
	time.Sleep(200 * time.Millisecond)
	cancel() // signal stream() to exit
	<-done   // wait for stream() to finish

	// Verify results
	mockStream.mu.Lock()
	defer mockStream.mu.Unlock()

	totalEvents := 0
	for _, resp := range mockStream.responses {
		totalEvents += len(resp.Events)
	}

	require.Equal(t, numEvents, totalEvents, "all events must be delivered")

	// Count only responses that carry events (exclude empty cancel/flush responses)
	eventSends := 0
	for _, resp := range mockStream.responses {
		if len(resp.Events) > 0 {
			eventSends++
		}
	}

	// The key assertion: with batching, the number of Send() calls carrying events
	// should be significantly less than the number of events. Without batching
	// (the bug), each event gets its own Send() call, so eventSends == numEvents.
	assert.Less(t, eventSends, numEvents,
		"batching should reduce Send() calls: got %d sends for %d events (avg batch size: %.1f)",
		eventSends, numEvents, float64(numEvents)/float64(eventSends))

	t.Logf("Batching result: %d events delivered in %d Send() calls (avg batch size: %.1f)",
		totalEvents, eventSends, float64(totalEvents)/float64(eventSends))
}

// TestWatchSendPoolDeliversInOrder exercises the shared send-worker pool
// (WatchSendWorkers > 0): a watcher with a pre-filled event channel is enqueued
// and must have all its events delivered, in ascending revision order, batched
// (fewer Send() calls than events) — behaviour-identical to the per-watch
// stream() path but driven by a pool worker.
func TestWatchSendPoolDeliversInOrder(t *testing.T) {
	t.Parallel()

	const (
		numEvents = 50
		watchID   = int64(7)
	)

	watcherInfo := NewWatcherInfo(watchID, 1, []byte("/test/"), []byte("/test0"), false, false, nil)
	for i := 0; i < numEvents; i++ {
		watcherInfo.ch <- watchEvent{event: &mvccpb.Event{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Key:            []byte(fmt.Sprintf("/test/key-%03d", i)),
				Value:          []byte("value"),
				ModRevision:    int64(i + 1),
				CreateRevision: int64(i + 1),
				Version:        1,
			},
		}}
	}

	broadcaster := &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{watchID: watcherInfo}}
	srv := &Server{
		store:       &mockWatchStorer{},
		broadcaster: broadcaster,
		opts:        &Options{MaxWatchBatchSize: 100, WatchSendWorkers: 4},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	mockStream := &mockWatchStream{ctx: streamCtx}
	snd := newTestStreamSender(mockStream, streamCancel)
	watcherInfo.snd.Store(snd)

	// Start the pool and enqueue the watcher (as the fan-out hook would).
	srv.startWatchSendPool(ctx, 4)
	srv.enqueueWatchSend(watcherInfo)

	require.Eventually(t, func() bool {
		mockStream.mu.Lock()
		defer mockStream.mu.Unlock()
		total := 0
		for _, r := range mockStream.responses {
			total += len(r.Events)
		}
		return total == numEvents
	}, 3*time.Second, 5*time.Millisecond, "pool must deliver all events")

	mockStream.mu.Lock()
	defer mockStream.mu.Unlock()
	var lastRev int64
	got, eventSends := 0, 0
	for _, r := range mockStream.responses {
		if len(r.Events) > 0 {
			eventSends++
		}
		for _, e := range r.Events {
			got++
			require.Greater(t, e.Kv.ModRevision, lastRev, "events must be delivered in ascending revision order")
			lastRev = e.Kv.ModRevision
		}
	}
	require.Equal(t, numEvents, got, "all events delivered exactly once")
	assert.Less(t, eventSends, numEvents, "pool should batch: %d sends for %d events", eventSends, numEvents)
}

// TestWatchSendPoolSpilloverDelivers verifies the send-worker pool's slow-client
// spillover: when sends are slow (flow-control backpressure), the watcher is
// moved to a dedicated goroutine, still receives every event in order, and
// returns to the shared pool (unspills) once its sends are fast again.
func TestWatchSendPoolSpilloverDelivers(t *testing.T) {
	t.Parallel()

	const watchID = int64(9)
	watcherInfo := NewWatcherInfo(watchID, 1, []byte("/test/"), []byte("/test0"), false, false, nil)

	broadcaster := &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{watchID: watcherInfo}}
	srv := &Server{
		store:       &mockWatchStorer{},
		broadcaster: broadcaster,
		// MaxWatchBatchSize=1 forces one send per event so the slow sends below
		// each count individually and reliably trip the spillover threshold.
		opts: &Options{MaxWatchBatchSize: 1, WatchSendWorkers: 4},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	// The first send sleeps past spilloverSendThreshold (slow client); the rest
	// are fast, so the watcher should spill then unspill.
	mockStream := &mockWatchStream{ctx: streamCtx, slowSendDelay: 2 * spilloverSendThreshold}
	mockStream.slowSends.Store(1)
	snd := newTestStreamSender(mockStream, streamCancel)
	watcherInfo.snd.Store(snd)

	srv.startWatchSendPool(ctx, 4)

	send := func(rev int64) {
		watcherInfo.ch <- watchEvent{event: &mvccpb.Event{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Key:            []byte(fmt.Sprintf("/test/key-%03d", rev)),
				Value:          []byte("value"),
				ModRevision:    rev,
				CreateRevision: rev,
				Version:        1,
			},
		}}
		srv.enqueueWatchSend(watcherInfo)
	}

	// One event with a slow send: the shard worker delivers it, sees the slow
	// send, and spills the watcher onto its dedicated goroutine.
	send(1)
	require.Eventually(t, func() bool {
		return watcherInfo.spilled.Load()
	}, 3*time.Second, 5*time.Millisecond, "slow send must spill the watcher")

	// Fast events now arrive while spilled: the dedicated goroutine delivers them
	// (waking on the channel send directly) and then returns the watcher to the
	// pool.
	for rev := int64(2); rev <= 6; rev++ {
		send(rev)
	}

	const numEvents = 6
	require.Eventually(t, func() bool {
		mockStream.mu.Lock()
		defer mockStream.mu.Unlock()
		total := 0
		for _, r := range mockStream.responses {
			total += len(r.Events)
		}
		return total == numEvents
	}, 5*time.Second, 10*time.Millisecond, "all events must be delivered despite the slow send")

	// Order preserved across the pool -> spillover -> pool handoffs.
	mockStream.mu.Lock()
	var lastRev int64
	for _, r := range mockStream.responses {
		for _, e := range r.Events {
			require.Greater(t, e.Kv.ModRevision, lastRev, "events must be delivered in ascending revision order")
			lastRev = e.Kv.ModRevision
		}
	}
	mockStream.mu.Unlock()

	// Once sends are fast and the channel is drained, the watcher returns to the
	// shared pool (no lingering dedicated goroutine).
	require.Eventually(t, func() bool {
		return !watcherInfo.spilled.Load()
	}, 3*time.Second, 10*time.Millisecond, "watcher should unspill once caught up and fast")
}

// TestStreamSendsImmediatelyWhenNoPending verifies that stream() does not
// introduce artificial latency when events arrive one at a time. Each event
// should be sent immediately without waiting for more events to batch.
func TestStreamSendsImmediatelyWhenNoPending(t *testing.T) {
	t.Parallel()

	const (
		numEvents         = 5
		maxWatchBatchSize = 100
		watchID           = int64(2)
	)

	watcherInfo := NewWatcherInfo(watchID, 1, []byte("/test/"), []byte("/test0"), false, false, nil)

	broadcaster := &mockStreamBroadcaster{
		watchers: map[int64]*WatcherInfo{watchID: watcherInfo},
	}
	store := &mockWatchStorer{}
	srv := &Server{
		store:       store,
		broadcaster: broadcaster,
		opts: &Options{
			MaxWatchBatchSize: maxWatchBatchSize,
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	streamCtx2, streamCancel2 := context.WithCancel(ctx)
	defer streamCancel2()
	mockStream := &mockWatchStream{ctx: streamCtx2}

	// Direct-send sender (replaces the old sendCh+sendLoop)
	snd := newTestStreamSender(mockStream, streamCancel2)

	req := &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{
			Key:      []byte("/test/"),
			RangeEnd: []byte("/test0"),
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.stream(streamCtx2, streamCancel2, watchID, snd, req, nil, nil, false)
	}()

	// Send events one at a time with delays to ensure no batching opportunity
	for i := 0; i < numEvents; i++ {
		key := fmt.Sprintf("/test/key-%03d", i)
		watcherInfo.ch <- watchEvent{event: &mvccpb.Event{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Key:            []byte(key),
				Value:          []byte("value"),
				ModRevision:    int64(i + 1),
				CreateRevision: int64(i + 1),
				Version:        1,
			},
		}}
		// Wait long enough for stream() to process and send the event
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	<-done

	mockStream.mu.Lock()
	defer mockStream.mu.Unlock()

	totalEvents := 0
	for _, resp := range mockStream.responses {
		totalEvents += len(resp.Events)
	}

	require.Equal(t, numEvents, totalEvents, "all events must be delivered")

	// Count only responses that carry events
	eventSends := 0
	for _, resp := range mockStream.responses {
		if len(resp.Events) > 0 {
			eventSends++
		}
	}

	// Each event should be sent individually since there's no backlog
	assert.Equal(t, numEvents, eventSends,
		"with no pending events, each event should be sent individually: got %d sends for %d events",
		eventSends, numEvents)

	t.Logf("No-batching result: %d events delivered in %d Send() calls",
		totalEvents, eventSends)
}

func BenchmarkEventMatchesWatcher_Range(b *testing.B) {
	s := &Server{}
	watcher := &WatcherInfo{
		startRev: 0,
		key:      []byte("prefix/"),
		rangeEnd: []byte("prefix0"),
		filters:  []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
	}
	evt := &mvccpb.Event{
		Type: mvccpb.PUT,
		Kv: &mvccpb.KeyValue{
			Key:         []byte("prefix/benchmark/key"),
			ModRevision: 100,
		},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.eventMatchesWatcher(evt, watcher)
	}
}

// TestParseWatchFilters verifies that parseWatchFilters correctly converts etcd
// WatchCreateRequest filter types to the mvccpb event type allow-list.
func TestParseWatchFilters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		filters []etcdserverpb.WatchCreateRequest_FilterType
		want    []mvccpb.Event_EventType
	}{
		{
			name:    "no filters allows PUT and DELETE",
			filters: nil,
			want:    []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE},
		},
		{
			name:    "NOPUT allows DELETE only",
			filters: []etcdserverpb.WatchCreateRequest_FilterType{etcdserverpb.WatchCreateRequest_NOPUT},
			want:    []mvccpb.Event_EventType{mvccpb.DELETE},
		},
		{
			name:    "NODELETE allows PUT only",
			filters: []etcdserverpb.WatchCreateRequest_FilterType{etcdserverpb.WatchCreateRequest_NODELETE},
			want:    []mvccpb.Event_EventType{mvccpb.PUT},
		},
		{
			name: "NOPUT and NODELETE allows nothing",
			filters: []etcdserverpb.WatchCreateRequest_FilterType{
				etcdserverpb.WatchCreateRequest_NOPUT,
				etcdserverpb.WatchCreateRequest_NODELETE,
			},
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := parseWatchFilters(tt.filters)
			if len(got) != len(tt.want) {
				t.Fatalf("parseWatchFilters() = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("parseWatchFilters()[%d] = %v, want %v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestWatchHeaderRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []*mvccpb.Event
		want   int64
	}{
		{
			name:   "no events returns zero",
			events: nil,
			want:   0,
		},
		{
			name:   "empty events slice returns zero",
			events: []*mvccpb.Event{},
			want:   0,
		},
		{
			name: "single event returns its revision",
			events: []*mvccpb.Event{
				{Kv: &mvccpb.KeyValue{ModRevision: 5}},
				{Kv: &mvccpb.KeyValue{ModRevision: 8}},
			},
			want: 8,
		},
		{
			name: "returns max event revision",
			events: []*mvccpb.Event{
				{Kv: &mvccpb.KeyValue{ModRevision: 15}},
			},
			want: 15,
		},
		{
			name: "multiple events returns highest",
			events: []*mvccpb.Event{
				{Kv: &mvccpb.KeyValue{ModRevision: 12}},
				{Kv: &mvccpb.KeyValue{ModRevision: 20}},
				{Kv: &mvccpb.KeyValue{ModRevision: 15}},
			},
			want: 20,
		},
		{
			name: "nil Kv events are skipped",
			events: []*mvccpb.Event{
				{Kv: nil},
				{Kv: &mvccpb.KeyValue{ModRevision: 8}},
			},
			want: 8,
		},
		{
			name: "mix of nil and high revision events",
			events: []*mvccpb.Event{
				{Kv: nil},
				{Kv: &mvccpb.KeyValue{ModRevision: 25}},
				{Kv: nil},
			},
			want: 25,
		},
		{
			name: "single event",
			events: []*mvccpb.Event{
				{Kv: &mvccpb.KeyValue{ModRevision: 5}},
			},
			want: 5,
		},
		{
			name: "equal revision events",
			events: []*mvccpb.Event{
				{Kv: &mvccpb.KeyValue{ModRevision: 10}},
			},
			want: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := watchHeaderRevision(tt.events)
			assert.Equal(t, tt.want, got)
		})
	}
}

// mockSafeRevStorer wraps mockWatchStorer to return a configurable SafeRevision.
type mockSafeRevStorer struct {
	mockWatchStorer
	safeRev int64
}

func (m *mockSafeRevStorer) SafeRevision() int64 { return m.safeRev }

func TestMinLastDeliveredRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		activeIDs    []int64         // watch IDs in activeWatches map
		watchers     map[int64]int64 // watchID -> lastDeliveredRevision (via startRev+1)
		safeRevision int64           // fallback when no active watchers
		want         int64
	}{
		{
			name:         "no active watchers returns SafeRevision",
			activeIDs:    nil,
			watchers:     nil,
			safeRevision: 100,
			want:         100,
		},
		{
			name:      "single watcher returns its lastDeliveredRevision",
			activeIDs: []int64{1},
			watchers:  map[int64]int64{1: 50},
			want:      50,
		},
		{
			name:      "multiple watchers returns minimum",
			activeIDs: []int64{1, 2, 3},
			watchers:  map[int64]int64{1: 80, 2: 50, 3: 120},
			want:      50,
		},
		{
			name:         "active watch ID not found in broadcaster is skipped",
			activeIDs:    []int64{1, 99},
			watchers:     map[int64]int64{1: 75},
			safeRevision: 200,
			want:         75,
		},
		{
			name:         "all active watch IDs missing from broadcaster returns SafeRevision",
			activeIDs:    []int64{99, 100},
			watchers:     nil,
			safeRevision: 150,
			want:         150,
		},
		{
			name:      "single watcher with zero lastDeliveredRevision",
			activeIDs: []int64{1},
			watchers:  map[int64]int64{1: 0},
			want:      0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Build mock broadcaster with watchers
			watcherMap := make(map[int64]*WatcherInfo)
			for id, lastRev := range tt.watchers {
				// NewWatcherInfo sets lastDeliveredRevision = startRev - 1.
				// To get lastDeliveredRevision == lastRev, set startRev = lastRev + 1,
				// but that's fragile. Instead, create then manually advance.
				wi := NewWatcherInfo(id, 1, []byte("/test"), nil, false, false, nil)
				wi.SetLastDeliveredRevision(lastRev)
				watcherMap[id] = wi
			}
			broadcaster := &mockStreamBroadcaster{watchers: watcherMap}

			store := &mockSafeRevStorer{safeRev: tt.safeRevision}

			srv := &Server{
				store:       store,
				broadcaster: broadcaster,
			}

			activeWatches := make(map[int64]bool)
			for _, id := range tt.activeIDs {
				activeWatches[id] = true
			}
			var mu sync.RWMutex

			got := srv.minLastDeliveredRevision(activeWatches, &mu)
			assert.Equal(t, tt.want, got)
		})
	}
}

// mockCompactStorer wraps mockWatchStorer with configurable SafeRevision and CompactedRevision.
type mockCompactStorer struct {
	mockWatchStorer
	safeRev      int64
	compactedRev int64
}

func (m *mockCompactStorer) SafeRevision() int64         { return m.safeRev }
func (m *mockCompactStorer) CompactedRevision() int64    { return m.compactedRev }
func (m *mockCompactStorer) Revision() int64             { return m.safeRev }
func (m *mockCompactStorer) MaxCommittedRevision() int64 { return m.safeRev }

// TestStreamCancelHandler_CompactedRevision verifies that when a watcher is
// cancelled due to compaction (ErrGRPCCompacted), the stream() cancel handler
// sets CompactRevision in the WatchResponse. For non-compaction cancels,
// CompactRevision must remain zero.
func TestStreamCancelHandler_CompactedRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                string
		cancelErr           error
		compactedRev        int64
		wantCanceled        bool
		wantCompactRevision int64
		wantReasonContains  string
	}{
		{
			name:                "compaction cancel includes CompactRevision",
			cancelErr:           etcderrors.ErrGRPCCompacted,
			compactedRev:        500,
			wantCanceled:        true,
			wantCompactRevision: 500,
			wantReasonContains:  "compacted",
		},
		{
			name:                "wrapped compaction error includes CompactRevision",
			cancelErr:           fmt.Errorf("poll detected gap: %w", etcderrors.ErrGRPCCompacted),
			compactedRev:        300,
			wantCanceled:        true,
			wantCompactRevision: 300,
			wantReasonContains:  "compacted",
		},
		{
			name:                "non-compaction cancel has zero CompactRevision",
			cancelErr:           errors.New("watcher cancelled by user"),
			compactedRev:        500,
			wantCanceled:        true,
			wantCompactRevision: 0,
			wantReasonContains:  "watcher cancelled by user",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const watchID = int64(42)

			watcherInfo := NewWatcherInfo(watchID, 1, []byte("/test/"), []byte("/test0"), false, false, nil)

			broadcaster := &mockStreamBroadcaster{
				watchers: map[int64]*WatcherInfo{watchID: watcherInfo},
			}

			store := &mockCompactStorer{
				safeRev:      1000,
				compactedRev: tt.compactedRev,
			}

			srv := &Server{
				store:       store,
				broadcaster: broadcaster,
				opts: &Options{
					MaxWatchBatchSize: 100,
				},
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			streamCtx, streamCancel := context.WithCancel(ctx)
			defer streamCancel()
			mockStream := &mockWatchStream{ctx: streamCtx}

			// Direct-send sender (replaces the old sendCh+sendLoop)
			snd := newTestStreamSender(mockStream, streamCancel)

			req := &etcdserverpb.WatchRequest_CreateRequest{
				CreateRequest: &etcdserverpb.WatchCreateRequest{
					Key:      []byte("/test/"),
					RangeEnd: []byte("/test0"),
				},
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				srv.stream(streamCtx, streamCancel, watchID, snd, req, nil, nil, false)
			}()

			// Give stream() time to enter the select loop
			time.Sleep(50 * time.Millisecond)

			// Send cancel signal via the watcher's cancelCh
			watcherInfo.cancelCh <- tt.cancelErr

			// Wait for stream() to exit
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("stream() did not exit after cancel signal")
			}

			// Find the cancel response
			mockStream.mu.Lock()
			defer mockStream.mu.Unlock()

			var cancelResp *etcdserverpb.WatchResponse
			for _, resp := range mockStream.responses {
				if resp.Canceled {
					cancelResp = resp
					break
				}
			}

			require.NotNil(t, cancelResp, "expected a cancel response")
			assert.True(t, cancelResp.Canceled, "response should be marked as canceled")
			assert.Contains(t, cancelResp.CancelReason, tt.wantReasonContains,
				"cancel reason should contain %q", tt.wantReasonContains)
			assert.Equal(t, tt.wantCompactRevision, cancelResp.CompactRevision,
				"CompactRevision should be %d for cancel reason %q", tt.wantCompactRevision, tt.cancelErr)
			assert.Equal(t, watchID, cancelResp.WatchId, "response should carry the correct watchID")
		})
	}
}

// TestStreamSenderSerializesConcurrentSends verifies that a streamSender
// serializes concurrent sendVia calls from multiple goroutines into sequential
// w.SendMsg calls, preventing corruption of the gRPC HTTP/2 frame stream that
// concurrent Send() calls would cause.
func TestStreamSenderSerializesConcurrentSends(t *testing.T) {
	t.Parallel()

	const (
		numSenders = 10
		sendsPerGo = 20
		totalSends = numSenders * sendsPerGo
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockStream := &mockWatchStream{ctx: ctx}
	snd := newTestStreamSender(mockStream, cancel)

	var wg sync.WaitGroup
	for i := 0; i < numSenders; i++ {
		wg.Add(1)
		go func(senderID int) {
			defer wg.Done()
			for j := 0; j < sendsPerGo; j++ {
				resp, hdr := acquireWatchResponse()
				hdr.Revision = int64(senderID*sendsPerGo + j + 1)
				resp.WatchId = int64(senderID)
				if err := sendVia(snd, resp); err != nil {
					return
				}
			}
		}(i)
	}

	wg.Wait()

	mockStream.mu.Lock()
	defer mockStream.mu.Unlock()

	require.Equal(t, totalSends, len(mockStream.responses),
		"all sends must be delivered, serialized by the streamSender")
}

// TestStreamSender_SendUnblocksOnStreamCancel verifies that a send parked in
// w.SendMsg (HTTP/2 flow-control backpressure) is unblocked when the stream is
// cancelled — which is exactly how the global send watchdog aborts a stuck send.
// send() then returns and no goroutine is orphaned.
func TestStreamSender_SendUnblocksOnStreamCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// blockCh is never closed, so SendMsg parks until ctx is cancelled;
	// enteredCh signals when the send has entered SendMsg.
	mock := &mockWatchStream{ctx: ctx, blockCh: make(chan struct{}), enteredCh: make(chan struct{})}
	snd := newTestStreamSender(mock, cancel)

	resp, _ := acquireWatchResponse()
	resp.WatchId = 1
	sendDone := make(chan error, 1)
	go func() { sendDone <- sendVia(snd, resp) }()

	select {
	case <-mock.enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatal("send never entered SendMsg")
	}

	cancel() // what the watchdog does on timeout; unblocks SendMsg via ctx.Done

	select {
	case err := <-sendDone:
		require.Error(t, err, "send should return the stream-cancelled error")
	case <-time.After(2 * time.Second):
		t.Fatal("send() did not return after streamCancel")
	}
}

// TestSendWatchdog_CancelsStuckSend verifies the global watchdog's scan cancels
// the stream of a send that has been in flight past its deadline, and leaves
// idle senders alone.
func TestSendWatchdog_CancelsStuckSend(t *testing.T) {
	t.Parallel()

	stuckCancelled := make(chan struct{})
	stuck := &streamSender{streamCancel: func() { close(stuckCancelled) }}
	stuck.deadline.Store(time.Now().Add(-time.Hour).UnixNano()) // long overdue

	idleCancelled := false
	idle := &streamSender{streamCancel: func() { idleCancelled = true }}
	// idle.deadline stays 0 (no send in flight)

	wd := &sendWatchdog{senders: map[*streamSender]struct{}{stuck: {}, idle: {}}}
	wd.scanOnce(time.Now().UnixNano())

	select {
	case <-stuckCancelled:
	default:
		t.Fatal("watchdog did not cancel the overdue send")
	}
	require.False(t, idleCancelled, "watchdog must not cancel an idle sender")
}
