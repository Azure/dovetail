// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"context"
	"testing"
)

func TestWithRequestID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		ctx       context.Context
		requestID string
	}{
		{
			name:      "nil context",
			ctx:       nil,
			requestID: "req-123",
		},
		{
			name:      "background context",
			ctx:       context.Background(),
			requestID: "req-456",
		},
		{
			name:      "todo context",
			ctx:       context.TODO(),
			requestID: "req-789",
		},
		{
			name:      "empty request ID",
			ctx:       context.Background(),
			requestID: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := WithRequestID(tt.ctx, tt.requestID)

			if result == nil {
				t.Fatal("WithRequestID returned nil context")
			}

			// Verify the value is stored
			ctxValues, ok := result.Value(loggerContextKey).(map[string]any)
			if !ok {
				t.Fatal("logger context values not found")
			}

			storedID, ok := ctxValues[RequestIDKeyName]
			if !ok {
				t.Fatal("request ID not found in context")
			}

			if storedID != tt.requestID {
				t.Errorf("request ID = %q, want %q", storedID, tt.requestID)
			}
		})
	}
}

func TestWithRequestID_PreservesExistingValues(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = WithLoggerValue(ctx, "key1", "value1")
	ctx = WithRequestID(ctx, "req-123")

	ctxValues, ok := ctx.Value(loggerContextKey).(map[string]any)
	if !ok {
		t.Fatal("logger context values not found")
	}

	// Check request ID
	if ctxValues[RequestIDKeyName] != "req-123" {
		t.Errorf("request ID = %q, want %q", ctxValues[RequestIDKeyName], "req-123")
	}

	// Check existing value preserved
	if ctxValues["key1"] != "value1" {
		t.Errorf("key1 = %q, want %q", ctxValues["key1"], "value1")
	}
}

func TestWithLoggerValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		ctx   context.Context
		key   string
		value any
	}{
		{
			name:  "nil context",
			ctx:   nil,
			key:   "key",
			value: "value",
		},
		{
			name:  "background context",
			ctx:   context.Background(),
			key:   "test-key",
			value: "test-value",
		},
		{
			name:  "integer value",
			ctx:   context.Background(),
			key:   "count",
			value: 42,
		},
		{
			name:  "boolean value",
			ctx:   context.Background(),
			key:   "enabled",
			value: true,
		},
		{
			name:  "nil value",
			ctx:   context.Background(),
			key:   "nilKey",
			value: nil,
		},
		{
			name:  "empty key",
			ctx:   context.Background(),
			key:   "",
			value: "value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := WithLoggerValue(tt.ctx, tt.key, tt.value)

			if result == nil {
				t.Fatal("WithLoggerValue returned nil context")
			}

			ctxValues, ok := result.Value(loggerContextKey).(map[string]any)
			if !ok {
				t.Fatal("logger context values not found")
			}

			storedValue, ok := ctxValues[tt.key]
			if !ok {
				t.Fatalf("key %q not found in context", tt.key)
			}

			if storedValue != tt.value {
				t.Errorf("value = %v, want %v", storedValue, tt.value)
			}
		})
	}
}

func TestWithLoggerValue_MultipleValues(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = WithLoggerValue(ctx, "key1", "value1")
	ctx = WithLoggerValue(ctx, "key2", "value2")
	ctx = WithLoggerValue(ctx, "key3", 123)

	ctxValues, ok := ctx.Value(loggerContextKey).(map[string]any)
	if !ok {
		t.Fatal("logger context values not found")
	}

	expected := map[string]any{
		"key1": "value1",
		"key2": "value2",
		"key3": 123,
	}

	for k, want := range expected {
		got, ok := ctxValues[k]
		if !ok {
			t.Errorf("key %q not found", k)
			continue
		}
		if got != want {
			t.Errorf("ctxValues[%q] = %v, want %v", k, got, want)
		}
	}
}

func TestWithLoggerValue_OverwriteExisting(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ctx = WithLoggerValue(ctx, "key", "original")
	ctx = WithLoggerValue(ctx, "key", "updated")

	ctxValues, ok := ctx.Value(loggerContextKey).(map[string]any)
	if !ok {
		t.Fatal("logger context values not found")
	}

	if ctxValues["key"] != "updated" {
		t.Errorf("key = %q, want %q", ctxValues["key"], "updated")
	}
}

func TestWithLoggerValue_DoesNotMutateOriginal(t *testing.T) {
	t.Parallel()

	ctx1 := context.Background()
	ctx1 = WithLoggerValue(ctx1, "key1", "value1")

	// Create a new context from ctx1
	ctx2 := WithLoggerValue(ctx1, "key2", "value2")

	// Verify ctx1 was not modified
	ctxValues1, ok := ctx1.Value(loggerContextKey).(map[string]any)
	if !ok {
		t.Fatal("logger context values not found in ctx1")
	}

	if _, exists := ctxValues1["key2"]; exists {
		t.Error("ctx1 should not contain key2")
	}

	// Verify ctx2 has both values
	ctxValues2, ok := ctx2.Value(loggerContextKey).(map[string]any)
	if !ok {
		t.Fatal("logger context values not found in ctx2")
	}

	if ctxValues2["key1"] != "value1" {
		t.Errorf("ctx2[key1] = %q, want %q", ctxValues2["key1"], "value1")
	}
	if ctxValues2["key2"] != "value2" {
		t.Errorf("ctx2[key2] = %q, want %q", ctxValues2["key2"], "value2")
	}
}

func BenchmarkWithRequestID(b *testing.B) {
	ctx := context.Background()
	requestID := "req-benchmark-123"

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		WithRequestID(ctx, requestID)
	}
}

func BenchmarkWithLoggerValue(b *testing.B) {
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		WithLoggerValue(ctx, "key", "value")
	}
}

func BenchmarkWithLoggerValue_MultipleValues(b *testing.B) {
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := WithLoggerValue(ctx, "key1", "value1")
		c = WithLoggerValue(c, "key2", "value2")
		c = WithLoggerValue(c, "key3", "value3")
		_ = c
	}
}
