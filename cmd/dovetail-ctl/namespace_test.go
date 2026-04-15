// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"testing"
)

func TestNewNamespaceCommand(t *testing.T) {
	cmd := NewNamespaceCommand()

	if cmd == nil {
		t.Fatal("NewNamespaceCommand returned nil")
	}

	if cmd.Use != "namespace" {
		t.Errorf("Use = %q, want %q", cmd.Use, "namespace")
	}

	if cmd.Short == "" {
		t.Error("Short description should not be empty")
	}

	if cmd.Long == "" {
		t.Error("Long description should not be empty")
	}
}

func TestNewNamespaceCommand_NoRunE(t *testing.T) {
	cmd := NewNamespaceCommand()

	// The namespace command is a parent command with no direct action
	// It should not have a RunE function
	if cmd.RunE != nil {
		t.Error("namespace command should not have RunE (it's a parent command)")
	}
}
