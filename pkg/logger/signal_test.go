// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"bytes"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"
)

// syncBuffer wraps bytes.Buffer with a mutex for thread-safe access
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (sb *syncBuffer) Write(p []byte) (n int, err error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Write(p)
}

func (sb *syncBuffer) Reset() {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	sb.buf.Reset()
}

func (sb *syncBuffer) Len() int {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Len()
}

func TestSignalHandler(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Create a thread-safe buffer to capture log output
	var buf syncBuffer

	// Create a logger with custom config
	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		NoColor:      true,
		DisableAsync: true,
	}
	logger := New(config)
	SetDefault(logger)

	// Setup signal handler
	cancel := SetupSignalHandler()
	t.Cleanup(cancel)

	// Give signal handler time to initialize
	time.Sleep(50 * time.Millisecond)

	// Initial level should be INFO
	if GetLevel() != LevelInfo {
		t.Errorf("Expected initial level INFO, got %v", GetLevel())
	}

	// Test that debug messages are not logged initially
	buf.Reset()
	Debug("This should not appear")
	if buf.Len() > 0 {
		t.Error("Debug message appeared when level was INFO")
	}

	// Send SIGUSR1 signal to trigger level change
	proc, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("Failed to find current process: %v", err)
	}

	err = proc.Signal(syscall.SIGUSR1)
	if err != nil {
		t.Fatalf("Failed to send signal: %v", err)
	}

	// Give the signal handler more time to process
	time.Sleep(200 * time.Millisecond)

	// Level should now be DEBUG
	if GetLevel() != LevelDebug {
		t.Errorf("Expected level DEBUG after signal, got %v", GetLevel())
	}

	// Test that debug messages are now logged
	buf.Reset()
	Debug("This should appear")
	if buf.Len() == 0 {
		t.Error("Debug message did not appear when level was DEBUG")
	}

	// Send another SIGUSR1 to toggle back
	err = proc.Signal(syscall.SIGUSR1)
	if err != nil {
		t.Fatalf("Failed to send second signal: %v", err)
	}

	// Give the signal handler more time to process
	time.Sleep(200 * time.Millisecond)

	// Level should be back to INFO
	if GetLevel() != LevelInfo {
		t.Errorf("Expected level INFO after second signal, got %v", GetLevel())
	}
}

func TestAtomicLevelChanges(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	// Create a logger
	logger := New(nil)

	// Test initial level
	if logger.GetLevel() != LevelInfo {
		t.Errorf("Expected initial level INFO, got %v", logger.GetLevel())
	}

	// Test setting different levels
	testLevels := []Level{LevelDebug, LevelWarn, LevelError, LevelInfo}

	for _, level := range testLevels {
		logger.SetLevel(level)
		if logger.GetLevel() != level {
			t.Errorf("Expected level %v, got %v", level, logger.GetLevel())
		}
	}
}

func TestDynamicHandlerLevelFiltering(t *testing.T) {
	if os.Getenv("LOG_LEVEL") != "" {
		t.Skip("LOG_LEVEL environment variable is set, skipping.")
	}

	var buf bytes.Buffer

	// Create a logger with custom config
	config := &Config{
		Level:        LevelInfo,
		Output:       &buf,
		NoColor:      true,
		DisableAsync: true,
	}
	logger := New(config)

	// Initially at INFO level, debug should not appear
	buf.Reset()
	logger.Debug("debug message")
	if buf.Len() > 0 {
		t.Error("Debug message appeared when level was INFO")
	}

	// Info should appear
	buf.Reset()
	logger.Info("info message")
	if buf.Len() == 0 {
		t.Error("Info message did not appear when level was INFO")
	}

	// Change to DEBUG level
	logger.SetLevel(LevelDebug)

	// Now debug should appear
	buf.Reset()
	logger.Debug("debug message")
	if buf.Len() == 0 {
		t.Error("Debug message did not appear when level was DEBUG")
	}

	// Change to ERROR level
	logger.SetLevel(LevelError)

	// Info should not appear
	buf.Reset()
	logger.Info("info message")
	if buf.Len() > 0 {
		t.Error("Info message appeared when level was ERROR")
	}

	// Error should appear
	buf.Reset()
	logger.Error("error message")
	if buf.Len() == 0 {
		t.Error("Error message did not appear when level was ERROR")
	}
}
