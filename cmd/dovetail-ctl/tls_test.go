// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewTLSCommand(t *testing.T) {
	cmd := NewTLSCommand()

	require.NotNil(t, cmd, "NewTLSCommand returned nil")

	if cmd.Use != "tls" {
		t.Errorf("Use = %q, want %q", cmd.Use, "tls")
	}

	if cmd.Short == "" {
		t.Error("Short description should not be empty")
	}

	// Verify subcommands are added
	subcommands := cmd.Commands()
	if len(subcommands) != 3 {
		t.Errorf("expected 3 subcommands, got %d", len(subcommands))
	}

	// Check subcommand names
	subcommandNames := make(map[string]bool)
	for _, sub := range subcommands {
		subcommandNames[sub.Use] = true
	}

	expectedSubs := []string{"create-ca", "create-server-cert", "create-client-cert"}
	for _, name := range expectedSubs {
		if !subcommandNames[name] {
			t.Errorf("missing subcommand: %s", name)
		}
	}
}

func TestNewCreateCACommand(t *testing.T) {
	cmd := NewCreateCACommand()

	require.NotNil(t, cmd, "NewCreateCACommand returned nil")

	if cmd.Use != "create-ca" {
		t.Errorf("Use = %q, want %q", cmd.Use, "create-ca")
	}

	// Check flags exist
	flags := []string{"output-dir", "ca-name", "organization", "country", "valid-days"}
	for _, flag := range flags {
		if cmd.Flags().Lookup(flag) == nil {
			t.Errorf("missing flag: %s", flag)
		}
	}
}

func TestNewCreateServerCertCommand(t *testing.T) {
	cmd := NewCreateServerCertCommand()

	require.NotNil(t, cmd, "NewCreateServerCertCommand returned nil")

	if cmd.Use != "create-server-cert" {
		t.Errorf("Use = %q, want %q", cmd.Use, "create-server-cert")
	}

	// Check flags exist
	flags := []string{"output-dir", "ca-file", "ca-key-file", "server-name", "hostnames", "ips", "valid-days"}
	for _, flag := range flags {
		if cmd.Flags().Lookup(flag) == nil {
			t.Errorf("missing flag: %s", flag)
		}
	}
}

func TestNewCreateClientCertCommand(t *testing.T) {
	cmd := NewCreateClientCertCommand()

	require.NotNil(t, cmd, "NewCreateClientCertCommand returned nil")

	if cmd.Use != "create-client-cert" {
		t.Errorf("Use = %q, want %q", cmd.Use, "create-client-cert")
	}

	// Check flags exist
	flags := []string{"output-dir", "ca-file", "ca-key-file", "client-name", "organization", "valid-days"}
	for _, flag := range flags {
		if cmd.Flags().Lookup(flag) == nil {
			t.Errorf("missing flag: %s", flag)
		}
	}
}

func TestCreateCA(t *testing.T) {
	tmpDir := t.TempDir()

	err := createCA(tmpDir, "test-ca", "Test Org", "US", 365)
	if err != nil {
		t.Fatalf("createCA() error = %v", err)
	}

	// Verify files were created
	caCertPath := filepath.Join(tmpDir, "ca.crt")
	caKeyPath := filepath.Join(tmpDir, "ca.key")

	if _, err := os.Stat(caCertPath); os.IsNotExist(err) {
		t.Error("ca.crt not created")
	}

	if _, err := os.Stat(caKeyPath); os.IsNotExist(err) {
		t.Error("ca.key not created")
	}

	// Verify key file permissions (should be 0600)
	info, err := os.Stat(caKeyPath)
	if err != nil {
		t.Fatalf("failed to stat ca.key: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Errorf("ca.key permissions = %o, want 0600", info.Mode().Perm())
	}
}

func TestCreateServerCert(t *testing.T) {
	tmpDir := t.TempDir()

	// First create a CA
	err := createCA(tmpDir, "test-ca", "Test Org", "US", 365)
	if err != nil {
		t.Fatalf("createCA() error = %v", err)
	}

	caFile := filepath.Join(tmpDir, "ca.crt")
	caKeyFile := filepath.Join(tmpDir, "ca.key")

	// Create server cert
	err = createServerCert(certConfig{outputDir: tmpDir, caFile: caFile, caKeyFile: caKeyFile, validDays: 365}, "test-server",
		[]string{"localhost", "server.local"},
		[]string{"127.0.0.1", "::1"})
	if err != nil {
		t.Fatalf("createServerCert() error = %v", err)
	}

	// Verify files were created
	serverCertPath := filepath.Join(tmpDir, "server.crt")
	serverKeyPath := filepath.Join(tmpDir, "server.key")

	if _, err := os.Stat(serverCertPath); os.IsNotExist(err) {
		t.Error("server.crt not created")
	}

	if _, err := os.Stat(serverKeyPath); os.IsNotExist(err) {
		t.Error("server.key not created")
	}

	// Verify key file permissions
	info, err := os.Stat(serverKeyPath)
	if err != nil {
		t.Fatalf("failed to stat server.key: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Errorf("server.key permissions = %o, want 0600", info.Mode().Perm())
	}
}

func TestCreateClientCert(t *testing.T) {
	tmpDir := t.TempDir()

	// First create a CA
	err := createCA(tmpDir, "test-ca", "Test Org", "US", 365)
	if err != nil {
		t.Fatalf("createCA() error = %v", err)
	}

	caFile := filepath.Join(tmpDir, "ca.crt")
	caKeyFile := filepath.Join(tmpDir, "ca.key")

	// Create client cert
	err = createClientCert(certConfig{outputDir: tmpDir, caFile: caFile, caKeyFile: caKeyFile, validDays: 365}, "test-client", "Client Org")
	if err != nil {
		t.Fatalf("createClientCert() error = %v", err)
	}

	// Verify files were created
	clientCertPath := filepath.Join(tmpDir, "test-client.crt")
	clientKeyPath := filepath.Join(tmpDir, "test-client.key")

	if _, err := os.Stat(clientCertPath); os.IsNotExist(err) {
		t.Error("client.crt not created")
	}

	if _, err := os.Stat(clientKeyPath); os.IsNotExist(err) {
		t.Error("client.key not created")
	}

	// Verify key file permissions
	info, err := os.Stat(clientKeyPath)
	if err != nil {
		t.Fatalf("failed to stat client.key: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Errorf("client.key permissions = %o, want 0600", info.Mode().Perm())
	}
}

func TestLoadCA(t *testing.T) {
	tmpDir := t.TempDir()

	// Create a CA first
	err := createCA(tmpDir, "test-ca", "Test Org", "US", 365)
	if err != nil {
		t.Fatalf("createCA() error = %v", err)
	}

	caFile := filepath.Join(tmpDir, "ca.crt")
	caKeyFile := filepath.Join(tmpDir, "ca.key")

	// Load the CA
	cert, key, err := loadCA(caFile, caKeyFile)
	if err != nil {
		t.Fatalf("loadCA() error = %v", err)
	}

	require.NotNil(t, cert, "loadCA() returned nil certificate")

	if key == nil {
		t.Error("loadCA() returned nil key")
	}

	// Verify certificate properties
	if !cert.IsCA {
		t.Error("loaded certificate should be a CA")
	}
}

func TestLoadCA_MissingFile(t *testing.T) {
	tmpDir := t.TempDir()

	// Try to load non-existent CA
	_, _, err := loadCA(
		filepath.Join(tmpDir, "nonexistent.crt"),
		filepath.Join(tmpDir, "nonexistent.key"),
	)

	if err == nil {
		t.Error("loadCA() should fail for non-existent files")
	}
}

func TestLoadCA_InvalidCert(t *testing.T) {
	tmpDir := t.TempDir()

	// Create invalid cert file
	certPath := filepath.Join(tmpDir, "invalid.crt")
	keyPath := filepath.Join(tmpDir, "invalid.key")

	err := os.WriteFile(certPath, []byte("invalid cert data"), 0644)
	if err != nil {
		t.Fatalf("failed to write invalid cert: %v", err)
	}

	err = os.WriteFile(keyPath, []byte("invalid key data"), 0600)
	if err != nil {
		t.Fatalf("failed to write invalid key: %v", err)
	}

	_, _, err = loadCA(certPath, keyPath)
	if err == nil {
		t.Error("loadCA() should fail for invalid certificate data")
	}
}

func TestCreateServerCert_InvalidCA(t *testing.T) {
	tmpDir := t.TempDir()

	err := createServerCert(certConfig{
		outputDir: tmpDir,
		caFile:    filepath.Join(tmpDir, "nonexistent.crt"),
		caKeyFile: filepath.Join(tmpDir, "nonexistent.key"),
		validDays: 365,
	}, "test-server",
		[]string{"localhost"},
		[]string{"127.0.0.1"})

	if err == nil {
		t.Error("createServerCert() should fail with non-existent CA")
	}
}

func TestCreateClientCert_InvalidCA(t *testing.T) {
	tmpDir := t.TempDir()

	err := createClientCert(certConfig{
		outputDir: tmpDir,
		caFile:    filepath.Join(tmpDir, "nonexistent.crt"),
		caKeyFile: filepath.Join(tmpDir, "nonexistent.key"),
		validDays: 365,
	}, "test-client", "Client Org")

	if err == nil {
		t.Error("createClientCert() should fail with non-existent CA")
	}
}
