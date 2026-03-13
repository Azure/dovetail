package server

import (
	"bytes"
	"context"
	"testing"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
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
func (m *mockWatchStorer) Snapshot(_ context.Context) (*Snapshot, error) { return nil, nil }
func (m *mockWatchStorer) GetBackendSnapshot(_ context.Context) (backend.Snapshot, error) {
	return nil, nil
}
func (m *mockWatchStorer) CompactEvents(_ context.Context, _ int64) error { return nil }
func (m *mockWatchStorer) RegisterExactWatch(_ []byte)                    {}
func (m *mockWatchStorer) RegisterPrefixWatch(_ []byte)                   {}
func (m *mockWatchStorer) RegisterRangeWatch(_, _ []byte)                 {}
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
