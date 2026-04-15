// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"io"
	"os"

	"github.com/mattn/go-isatty"
)

// isTerminal checks if the given writer is a terminal
func isTerminal(w io.Writer) bool {
	switch v := w.(type) {
	case *os.File:
		return isTerminalFile(v)
	default:
		return false
	}
}

// isTerminalFile checks if a file is a terminal using go-isatty
func isTerminalFile(f *os.File) bool {
	return isatty.IsTerminal(f.Fd()) || isatty.IsCygwinTerminal(f.Fd())
}
