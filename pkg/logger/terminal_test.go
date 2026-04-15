// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"bytes"
	"io"
	"os"
	"testing"
)

func TestIsTerminal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		writer io.Writer
		want   bool
	}{
		{
			name:   "bytes buffer is not terminal",
			writer: &bytes.Buffer{},
			want:   false,
		},
		{
			name:   "nil writer is not terminal",
			writer: nil,
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := isTerminal(tt.writer)
			if got != tt.want {
				t.Errorf("isTerminal() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsTerminal_OSFile(t *testing.T) {
	// Create a temp file which is not a terminal
	f, err := os.CreateTemp("", "terminal_test")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	defer f.Close()

	got := isTerminal(f)
	if got {
		t.Error("isTerminal() = true for temp file, want false")
	}
}

func TestIsTerminalFile(t *testing.T) {
	// Create a temp file which is not a terminal
	f, err := os.CreateTemp("", "terminal_test")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	defer f.Close()

	got := isTerminalFile(f)
	if got {
		t.Error("isTerminalFile() = true for temp file, want false")
	}
}

func TestIsTerminal_StdoutStderr(t *testing.T) {
	// Note: In CI/CD environments, stdout and stderr are typically not terminals
	// This test documents the behavior but doesn't fail if stdout is a tty

	// These tests are informational - they check stdout/stderr
	// In a real terminal: these would return true
	// In CI/tests: these typically return false

	gotStdout := isTerminal(os.Stdout)
	gotStderr := isTerminal(os.Stderr)

	// Just verify the function doesn't panic
	t.Logf("os.Stdout is terminal: %v", gotStdout)
	t.Logf("os.Stderr is terminal: %v", gotStderr)
}

// customWriter is a non-file writer for testing
type customWriter struct{}

func (w *customWriter) Write(p []byte) (n int, err error) {
	return len(p), nil
}

func TestIsTerminal_CustomWriter(t *testing.T) {
	t.Parallel()

	w := &customWriter{}
	got := isTerminal(w)
	if got {
		t.Error("isTerminal() = true for custom writer, want false")
	}
}

func BenchmarkIsTerminal_File(b *testing.B) {
	f, err := os.CreateTemp("", "bench_terminal")
	if err != nil {
		b.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	defer f.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		isTerminal(f)
	}
}

func BenchmarkIsTerminal_Buffer(b *testing.B) {
	buf := &bytes.Buffer{}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		isTerminal(buf)
	}
}

func BenchmarkIsTerminalFile(b *testing.B) {
	f, err := os.CreateTemp("", "bench_terminal")
	if err != nil {
		b.Fatalf("failed to create temp file: %v", err)
	}
	defer os.Remove(f.Name())
	defer f.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		isTerminalFile(f)
	}
}
