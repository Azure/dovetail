package server

import (
	"errors"
	"os"
	"testing"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func TestGetCommandQueueNumExecutors(t *testing.T) {
	// Save original env and restore after test
	origVal := os.Getenv("DOVETAIL_WRITE_EXECUTORS")
	defer os.Setenv("DOVETAIL_WRITE_EXECUTORS", origVal)

	tests := []struct {
		name    string
		envVal  string
		want    int
		wantEnv bool // whether to set env var
	}{
		{
			name:    "default when not set",
			wantEnv: false,
			want:    8,
		},
		{
			name:    "custom value",
			envVal:  "4",
			wantEnv: true,
			want:    4,
		},
		{
			name:    "minimum value 1",
			envVal:  "1",
			wantEnv: true,
			want:    1,
		},
		{
			name:    "invalid (zero) falls back to default",
			envVal:  "0",
			wantEnv: true,
			want:    8,
		},
		{
			name:    "invalid (negative) falls back to default",
			envVal:  "-5",
			wantEnv: true,
			want:    8,
		},
		{
			name:    "invalid (non-numeric) falls back to default",
			envVal:  "abc",
			wantEnv: true,
			want:    8,
		},
		{
			name:    "empty string falls back to default",
			envVal:  "",
			wantEnv: true,
			want:    8,
		},
		{
			name:    "large value",
			envVal:  "100",
			wantEnv: true,
			want:    100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.wantEnv {
				os.Setenv("DOVETAIL_WRITE_EXECUTORS", tt.envVal)
			} else {
				os.Unsetenv("DOVETAIL_WRITE_EXECUTORS")
			}

			got := getCommandQueueNumExecutors()
			if got != tt.want {
				t.Errorf("getCommandQueueNumExecutors() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestClearStringMap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		m    map[string]struct{}
	}{
		{
			name: "empty map",
			m:    make(map[string]struct{}),
		},
		{
			name: "map with one entry",
			m:    map[string]struct{}{"a": {}},
		},
		{
			name: "map with multiple entries",
			m: map[string]struct{}{
				"a": {},
				"b": {},
				"c": {},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clearStringMap(tt.m)
			if len(tt.m) != 0 {
				t.Errorf("clearStringMap() left %d entries, want 0", len(tt.m))
			}
		})
	}
}

func TestSerializeDeserializeEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		event *backend.Event
	}{
		{
			name: "simple event",
			event: &backend.Event{
				EventID:        100,
				Revision:       200,
				EventType:      backend.EventTypePut,
				LeaseID:        0,
				CreateRevision: 150,
				ModRevision:    200,
				Version:        1,
				Key:            []byte("test-key"),
				Value:          []byte("test-value"),
			},
		},
		{
			name: "delete event",
			event: &backend.Event{
				EventID:        101,
				Revision:       201,
				EventType:      backend.EventTypeDelete,
				LeaseID:        0,
				CreateRevision: 100,
				ModRevision:    201,
				Version:        5,
				Key:            []byte("deleted-key"),
				Value:          nil,
			},
		},
		{
			name: "event with lease",
			event: &backend.Event{
				EventID:        102,
				Revision:       202,
				EventType:      backend.EventTypePut,
				LeaseID:        12345,
				CreateRevision: 202,
				ModRevision:    202,
				Version:        1,
				Key:            []byte("leased-key"),
				Value:          []byte("leased-value"),
			},
		},
		{
			name: "event with empty key and value",
			event: &backend.Event{
				EventID:        103,
				Revision:       203,
				EventType:      backend.EventTypePut,
				LeaseID:        0,
				CreateRevision: 203,
				ModRevision:    203,
				Version:        1,
				Key:            []byte{},
				Value:          []byte{},
			},
		},
		{
			name: "event with large value",
			event: &backend.Event{
				EventID:        104,
				Revision:       204,
				EventType:      backend.EventTypePut,
				LeaseID:        0,
				CreateRevision: 204,
				ModRevision:    204,
				Version:        1,
				Key:            []byte("large-key"),
				Value:          make([]byte, 10000), // 10KB value
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Serialize
			data := serializeEvent(tt.event)
			if data == nil {
				t.Fatal("serializeEvent() returned nil")
			}

			// Deserialize
			result := deserializeEvent(data)
			if result == nil {
				t.Fatal("deserializeEvent() returned nil")
			}
			defer returnBackendEvent(result)

			// Verify all fields match
			if result.EventID != tt.event.EventID {
				t.Errorf("EventID = %d, want %d", result.EventID, tt.event.EventID)
			}
			if result.Revision != tt.event.Revision {
				t.Errorf("Revision = %d, want %d", result.Revision, tt.event.Revision)
			}
			if result.EventType != tt.event.EventType {
				t.Errorf("EventType = %d, want %d", result.EventType, tt.event.EventType)
			}
			if result.LeaseID != tt.event.LeaseID {
				t.Errorf("LeaseID = %d, want %d", result.LeaseID, tt.event.LeaseID)
			}
			if result.CreateRevision != tt.event.CreateRevision {
				t.Errorf("CreateRevision = %d, want %d", result.CreateRevision, tt.event.CreateRevision)
			}
			if result.ModRevision != tt.event.ModRevision {
				t.Errorf("ModRevision = %d, want %d", result.ModRevision, tt.event.ModRevision)
			}
			if result.Version != tt.event.Version {
				t.Errorf("Version = %d, want %d", result.Version, tt.event.Version)
			}
			if string(result.Key) != string(tt.event.Key) {
				t.Errorf("Key = %q, want %q", result.Key, tt.event.Key)
			}
			if string(result.Value) != string(tt.event.Value) {
				t.Errorf("Value length = %d, want %d", len(result.Value), len(tt.event.Value))
			}

			// Return the serialization buffer to the pool
			returnSerializeBuffer(data)
		})
	}
}

func TestDeserializeEvent_Invalid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		data []byte
	}{
		{
			name: "nil data",
			data: nil,
		},
		{
			name: "empty data",
			data: []byte{},
		},
		{
			name: "too short for header",
			data: make([]byte, 50), // Header needs 54 bytes
		},
		{
			name: "header only - no key data",
			data: make([]byte, 54),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := deserializeEvent(tt.data)
			if result != nil {
				t.Errorf("deserializeEvent() = %v, want nil for invalid data", result)
				returnBackendEvent(result)
			}
		})
	}
}

func TestSummarizeInts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		vals []int
		want string
	}{
		{
			name: "empty slice",
			vals: []int{},
			want: "[]",
		},
		{
			name: "single value",
			vals: []int{1},
			want: "[1]",
		},
		{
			name: "small slice (8 or fewer)",
			vals: []int{1, 2, 3, 4, 5},
			want: "[1,2,3,4,5]",
		},
		{
			name: "exactly 8 values",
			vals: []int{1, 2, 3, 4, 5, 6, 7, 8},
			want: "[1,2,3,4,5,6,7,8]",
		},
		{
			name: "large slice (more than 8)",
			vals: []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
			want: "[1,2,3,4,...,9,10,11,12]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := summarizeInts(tt.vals)
			if got != tt.want {
				t.Errorf("summarizeInts() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestKeysOverlap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		keys1 [][]byte
		keys2 [][]byte
		want  bool
	}{
		{
			name:  "both empty",
			keys1: [][]byte{},
			keys2: [][]byte{},
			want:  false,
		},
		{
			name:  "first empty",
			keys1: [][]byte{},
			keys2: [][]byte{[]byte("a")},
			want:  false,
		},
		{
			name:  "second empty",
			keys1: [][]byte{[]byte("a")},
			keys2: [][]byte{},
			want:  false,
		},
		{
			name:  "no overlap",
			keys1: [][]byte{[]byte("a"), []byte("b")},
			keys2: [][]byte{[]byte("c"), []byte("d")},
			want:  false,
		},
		{
			name:  "single overlap",
			keys1: [][]byte{[]byte("a"), []byte("b")},
			keys2: [][]byte{[]byte("b"), []byte("c")},
			want:  true,
		},
		{
			name:  "all overlap",
			keys1: [][]byte{[]byte("a"), []byte("b")},
			keys2: [][]byte{[]byte("a"), []byte("b")},
			want:  true,
		},
		{
			name:  "same key in first",
			keys1: [][]byte{[]byte("a"), []byte("a")},
			keys2: [][]byte{[]byte("a")},
			want:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := keysOverlap(tt.keys1, tt.keys2)
			if got != tt.want {
				t.Errorf("keysOverlap() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPutCommand(t *testing.T) {
	t.Parallel()

	request := &etcdserverpb.PutRequest{
		Key:    []byte("test-key"),
		Value:  []byte("test-value"),
		PrevKv: true,
	}

	cmd := &PutCommand{
		server:  &Server{},
		request: request,
	}

	// Test Keys()
	keys := cmd.Keys()
	if len(keys) != 1 {
		t.Errorf("Keys() returned %d keys, want 1", len(keys))
	}
	if string(keys[0]) != "test-key" {
		t.Errorf("Keys()[0] = %q, want %q", keys[0], "test-key")
	}

	// Test Type()
	if cmd.Type() != "Put" {
		t.Errorf("Type() = %q, want %q", cmd.Type(), "Put")
	}

	// Test NeedsPrevKv()
	if !cmd.NeedsPrevKv() {
		t.Error("NeedsPrevKv() = false, want true")
	}

	// Test with PrevKv=false
	request.PrevKv = false
	if cmd.NeedsPrevKv() {
		t.Error("NeedsPrevKv() = true, want false")
	}
}

func TestDeleteRangeCommand(t *testing.T) {
	t.Parallel()

	t.Run("single key delete", func(t *testing.T) {
		t.Parallel()

		request := &etcdserverpb.DeleteRangeRequest{
			Key:    []byte("key"),
			PrevKv: false,
		}

		cmd := &DeleteRangeCommand{
			server:  &Server{},
			request: request,
		}

		keys := cmd.Keys()
		if len(keys) != 1 {
			t.Errorf("Keys() returned %d keys, want 1", len(keys))
		}

		if cmd.Type() != "DeleteRange" {
			t.Errorf("Type() = %q, want %q", cmd.Type(), "DeleteRange")
		}

		if cmd.NeedsPrevKv() {
			t.Error("NeedsPrevKv() = true, want false")
		}
	})

	t.Run("range delete", func(t *testing.T) {
		t.Parallel()

		request := &etcdserverpb.DeleteRangeRequest{
			Key:      []byte("start"),
			RangeEnd: []byte("end"),
			PrevKv:   true,
		}

		cmd := &DeleteRangeCommand{
			server:  &Server{},
			request: request,
		}

		keys := cmd.Keys()
		if len(keys) != 2 {
			t.Errorf("Keys() returned %d keys, want 2", len(keys))
		}

		if !cmd.NeedsPrevKv() {
			t.Error("NeedsPrevKv() = false, want true")
		}
	})
}

func TestTxnCommand_Keys(t *testing.T) {
	t.Parallel()

	request := &etcdserverpb.TxnRequest{
		Success: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestPut{
					RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1")},
				},
			},
			{
				Request: &etcdserverpb.RequestOp_RequestDeleteRange{
					RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("key2")},
				},
			},
		},
		Failure: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestPut{
					RequestPut: &etcdserverpb.PutRequest{Key: []byte("key3")},
				},
			},
		},
	}

	cmd := &TxnCommand{
		server:  &Server{},
		request: request,
	}

	keys := cmd.Keys()
	// Should have key1, key2, key3 (deduplicated)
	if len(keys) != 3 {
		t.Errorf("Keys() returned %d keys, want 3", len(keys))
	}

	if cmd.Type() != "Txn" {
		t.Errorf("Type() = %q, want %q", cmd.Type(), "Txn")
	}
}

func TestTxnCommand_NeedsPrevKv(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		request *etcdserverpb.TxnRequest
		want    bool
	}{
		{
			name: "no prevKv needed",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestPut{
							RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: false},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "put needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestPut{
							RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: true},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "delete needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Failure: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestDeleteRange{
							RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("key1"), PrevKv: true},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "nested txn needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestTxn{
							RequestTxn: &etcdserverpb.TxnRequest{
								Success: []*etcdserverpb.RequestOp{
									{
										Request: &etcdserverpb.RequestOp_RequestPut{
											RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: true},
										},
									},
								},
							},
						},
					},
				},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd := &TxnCommand{
				server:  &Server{},
				request: tt.request,
			}

			if got := cmd.NeedsPrevKv(); got != tt.want {
				t.Errorf("NeedsPrevKv() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBroadcastError(t *testing.T) {
	t.Parallel()

	batch := &BatchGroup{
		commands: []*QueuedCommand{
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
		},
	}

	testErr := errors.New("test error")
	broadcastError(batch, testErr)

	// Check all commands received the error
	for i, qc := range batch.commands {
		select {
		case result := <-qc.ResultCh:
			if result.Error != testErr {
				t.Errorf("command %d: error = %v, want %v", i, result.Error, testErr)
			}
		default:
			t.Errorf("command %d: no result received", i)
		}
	}
}

func TestBroadcastResults(t *testing.T) {
	t.Parallel()

	batch := &BatchGroup{
		commands: []*QueuedCommand{
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
		},
	}

	results := []CommandResult{
		{Result: "result1"},
		{Result: "result2"},
		{Result: "result3"},
	}

	broadcastResults(batch, results)

	// Check all commands received their results
	for i, qc := range batch.commands {
		select {
		case result := <-qc.ResultCh:
			if result.Result != results[i].Result {
				t.Errorf("command %d: result = %v, want %v", i, result.Result, results[i].Result)
			}
		default:
			t.Errorf("command %d: no result received", i)
		}
	}
}

func BenchmarkSerializeEvent(b *testing.B) {
	event := &backend.Event{
		EventID:        100,
		Revision:       200,
		EventType:      backend.EventTypePut,
		LeaseID:        12345,
		CreateRevision: 150,
		ModRevision:    200,
		Version:        1,
		Key:            []byte("test-key-for-benchmark"),
		Value:          make([]byte, 1024), // 1KB value
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data := serializeEvent(event)
		returnSerializeBuffer(data)
	}
}

func BenchmarkDeserializeEvent(b *testing.B) {
	event := &backend.Event{
		EventID:        100,
		Revision:       200,
		EventType:      backend.EventTypePut,
		LeaseID:        12345,
		CreateRevision: 150,
		ModRevision:    200,
		Version:        1,
		Key:            []byte("test-key-for-benchmark"),
		Value:          make([]byte, 1024),
	}

	data := serializeEvent(event)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := deserializeEvent(data)
		returnBackendEvent(e)
	}
}
