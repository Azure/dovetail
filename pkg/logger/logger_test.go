// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLogger_Levels(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelDebug,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	// Test all log levels
	logger.Debug("debug message", "key", "value")
	logger.Info("info message", "key", "value")
	logger.Warn("warn message", "key", "value")
	logger.Error("error message", "key", "value")

	output := buf.String()

	// Check that all levels are present
	assert.Contains(t, output, "DBG")
	assert.Contains(t, output, "INF")
	assert.Contains(t, output, "WRN")
	assert.Contains(t, output, "ERR")

	// Check that messages are present
	assert.Contains(t, output, "debug message")
	assert.Contains(t, output, "info message")
	assert.Contains(t, output, "warn message")
	assert.Contains(t, output, "error message")

	// Check that key-value pairs are present (handle both text and colored formats)
	lines := strings.Split(strings.TrimSpace(output), "\n")
	assert.Len(t, lines, 4)
	for _, line := range lines {
		// Accept both key=value and key="value" formats
		assert.True(t, strings.Contains(line, "key=value") || strings.Contains(line, "key=\"value\""))
	}
}

func TestLogger_LevelFiltering(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelWarn,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	// Only warn and error should appear
	logger.Debug("debug message")
	logger.Info("info message")
	logger.Warn("warn message")
	logger.Error("error message")

	output := buf.String()

	// Check that only warn and error levels are present
	assert.NotContains(t, output, "DBG")
	assert.NotContains(t, output, "INF")
	assert.Contains(t, output, "WRN")
	assert.Contains(t, output, "ERR")

	// Check that only warn and error messages are present
	assert.NotContains(t, output, "debug message")
	assert.NotContains(t, output, "info message")
	assert.Contains(t, output, "warn message")
	assert.Contains(t, output, "error message")
}

func TestLogger_WithContext(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	// Add context values
	ctx := context.Background()
	ctx = AddToContext(ctx, "request_id", "123")
	ctx = AddToContext(ctx, "user_id", "456")

	logger.InfoContext(ctx, "test message")

	output := buf.String()
	assert.Contains(t, output, "request_id=123")
	assert.Contains(t, output, "user_id=456")
	assert.Contains(t, output, "test message")
}

func TestLogger_AddMultipleToContext(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	// Add multiple context values at once
	ctx := context.Background()
	ctx = AddMultipleToContext(ctx, "request_id", "123", "user_id", "456", "session_id", "789")

	logger.InfoContext(ctx, "test message")

	output := buf.String()
	assert.Contains(t, output, "request_id=123")
	assert.Contains(t, output, "user_id=456")
	assert.Contains(t, output, "session_id=789")
	assert.Contains(t, output, "test message")
}

func TestLogger_WithGroup(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config).WithGroup("database")

	logger.Info("connection established", "host", "localhost", "port", 5432)

	output := buf.String()
	assert.Contains(t, output, "database.host=localhost")
	assert.Contains(t, output, "database.port=5432")
}

func TestLogger_With(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config).With("component", "server", "version", "1.0.0")

	logger.Info("test message", "action", "start")

	output := buf.String()
	assert.Contains(t, output, "component=server")
	assert.Contains(t, output, "version=1.0.0")
	assert.Contains(t, output, "action=start")
	assert.Contains(t, output, "test message")
}

func TestLogger_TimeFormat(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "2006-01-02T15:04:05.000Z07:00",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)
	logger.Info("test message")

	output := buf.String()

	// Check that timestamp is in the expected format (contains milliseconds)
	assert.Regexp(t, `\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}`, output)
}

func TestLogger_DefaultLogger(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Test that default logger functions work
	var buf bytes.Buffer

	originalDefault := GetDefault()
	defer SetDefault(originalDefault)

	config := &Config{
		Level:        LevelDebug,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	SetDefault(New(config))

	// Test package-level functions
	Debug("debug message")
	Info("info message")
	Warn("warn message")
	Error("error message")

	output := buf.String()
	assert.Contains(t, output, "DBG")
	assert.Contains(t, output, "INF")
	assert.Contains(t, output, "WRN")
	assert.Contains(t, output, "ERR")
}

func TestLogger_ContextFunctions(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	originalDefault := GetDefault()
	defer SetDefault(originalDefault)

	config := &Config{
		Level:        LevelDebug,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	SetDefault(New(config))

	ctx := context.Background()
	ctx = AddToContext(ctx, "request_id", "test-123")

	// Test package-level context functions
	DebugContext(ctx, "debug message")
	InfoContext(ctx, "info message")
	WarnContext(ctx, "warn message")
	ErrorContext(ctx, "error message")

	output := buf.String()
	lines := strings.Split(strings.TrimSpace(output), "\n")
	assert.Len(t, lines, 4)

	for _, line := range lines {
		// Handle both key=value and key="value" formats
		assert.True(t, strings.Contains(line, "request_id=test-123") || strings.Contains(line, "request_id=\"test-123\""))
	}
}

func TestLogger_DataTypes(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	// Test various data types
	logger.Info("test message",
		"string", "test",
		"int", 42,
		"float", 3.14,
		"bool", true,
		"time", time.Now(),
		"duration", time.Second*5,
		"nil", nil,
	)

	output := buf.String()
	assert.Contains(t, output, "string=test")
	assert.Contains(t, output, "int=42")
	assert.Contains(t, output, "float=3.14")
	assert.Contains(t, output, "bool=true")
	assert.Contains(t, output, "duration=5s")
}

func TestDefaultConfig(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	config := DefaultConfig()

	assert.Equal(t, LevelInfo, config.Level)
	assert.NotNil(t, config.Output)
	assert.False(t, config.AddSource)                                 // Changed from True to False to match current default
	assert.Equal(t, "2006-01-02T15:04:05.000000Z", config.TimeFormat) // Updated to match current default
}

func BenchmarkLogger_Info(b *testing.B) {
	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Info("test message", "key", "value", "count", i)
	}
}

func BenchmarkLogger_InfoContext(b *testing.B) {
	var buf bytes.Buffer

	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		AddSource:    false,
		TimeFormat:   "15:04:05.000",
		NoColor:      true,
		DisableAsync: true,
	}

	logger := New(config)
	ctx := AddMultipleToContext(context.Background(), "request_id", "123", "user_id", "456")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.InfoContext(ctx, "test message", "key", "value", "count", i)
	}
}

func TestLogger_LevelChecking(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	tests := []struct {
		name          string
		configLevel   Level
		expectedDebug bool
		expectedInfo  bool
		expectedWarn  bool
		expectedError bool
	}{
		{
			name:          "Debug level enables debug and above",
			configLevel:   LevelDebug,
			expectedDebug: true,
			expectedInfo:  true,
			expectedWarn:  true,
			expectedError: true,
		},
		{
			name:          "Info level enables info and above",
			configLevel:   LevelInfo,
			expectedDebug: false,
			expectedInfo:  true,
			expectedWarn:  true,
			expectedError: true,
		},
		{
			name:          "Warn level enables warn and above",
			configLevel:   LevelWarn,
			expectedDebug: false,
			expectedInfo:  false,
			expectedWarn:  true,
			expectedError: true,
		},
		{
			name:          "Error level enables only error",
			configLevel:   LevelError,
			expectedDebug: false,
			expectedInfo:  false,
			expectedWarn:  false,
			expectedError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			config := &Config{
				Level:        tt.configLevel,
				Output:       &buf,
				NoColor:      true,
				DisableAsync: true,
			}
			logger := New(config)

			// Test instance methods
			assert.Equal(t, tt.expectedDebug, logger.IsDebug(), "IsDebug() mismatch")
			assert.Equal(t, tt.expectedInfo, logger.IsInfo(), "IsInfo() mismatch")
			assert.Equal(t, tt.expectedWarn, logger.IsWarn(), "IsWarn() mismatch")
			assert.Equal(t, tt.expectedError, logger.IsError(), "IsError() mismatch")
		})
	}
}

func TestPackageLevelChecking(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Save original default logger
	originalLogger := GetDefault()
	defer SetDefault(originalLogger)

	tests := []struct {
		name          string
		configLevel   Level
		expectedDebug bool
		expectedInfo  bool
		expectedWarn  bool
		expectedError bool
	}{
		{
			name:          "Package level with Debug",
			configLevel:   LevelDebug,
			expectedDebug: true,
			expectedInfo:  true,
			expectedWarn:  true,
			expectedError: true,
		},
		{
			name:          "Package level with Info",
			configLevel:   LevelInfo,
			expectedDebug: false,
			expectedInfo:  true,
			expectedWarn:  true,
			expectedError: true,
		},
		{
			name:          "Package level with Error",
			configLevel:   LevelError,
			expectedDebug: false,
			expectedInfo:  false,
			expectedWarn:  false,
			expectedError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			config := &Config{
				Level:        tt.configLevel,
				Output:       &buf,
				NoColor:      true,
				DisableAsync: true,
			}
			logger := New(config)
			SetDefault(logger)

			// Test package-level functions
			assert.Equal(t, tt.expectedDebug, IsDebug(), "IsDebug() mismatch")
			assert.Equal(t, tt.expectedInfo, IsInfo(), "IsInfo() mismatch")
			assert.Equal(t, tt.expectedWarn, IsWarn(), "IsWarn() mismatch")
			assert.Equal(t, tt.expectedError, IsError(), "IsError() mismatch")
		})
	}
}

func TestLevelCheckingPerformance(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer
	config := &Config{
		Level:        LevelError, // High threshold to disable most logging
		Output:       &buf,
		NoColor:      true,
		DisableAsync: true,
	}
	logger := New(config)

	// Simulate expensive operation that should be avoided
	expensiveOperation := func() string {
		time.Sleep(1 * time.Microsecond) // Simulate work
		return "expensive result"
	}

	// Test that expensive operations are avoided when level is disabled
	start := time.Now()

	// This should be fast because IsDebug() returns false
	for i := 0; i < 1000; i++ {
		if logger.IsDebug() {
			logger.Debug("Debug message", "result", expensiveOperation())
		}
	}

	elapsed := time.Since(start)

	// Should be very fast since expensive operation is never called
	assert.Less(t, elapsed, 10*time.Millisecond, "Level checking should avoid expensive operations")

	// Verify no debug messages were logged
	output := buf.String()
	assert.NotContains(t, output, "Debug message", "No debug messages should be logged at ERROR level")
}

func BenchmarkLevelChecking(b *testing.B) {
	var buf bytes.Buffer
	config := &Config{
		Level:        LevelError,
		Output:       &buf,
		NoColor:      true,
		DisableAsync: true,
	}
	logger := New(config)

	b.Run("IsDebug", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			logger.IsDebug()
		}
	})

	b.Run("IsInfo", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			logger.IsInfo()
		}
	})

	b.Run("PackageIsDebug", func(b *testing.B) {
		SetDefault(logger)
		for i := 0; i < b.N; i++ {
			IsDebug()
		}
	})
}
