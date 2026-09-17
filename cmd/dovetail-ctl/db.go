// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/Azure/dovetail/backend/postgres"

	"github.com/spf13/cobra"
)

// dbFlags holds common flags for all db commands
type dbFlags struct {
	dsn     string
	jsonOut bool
	timeout time.Duration
}

// NewDBCommand creates the db management command hierarchy
func NewDBCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "db",
		Short: "Database management commands",
		Long:  "Commands for inspecting and managing the PostgreSQL backend database",
	}

	// Add subcommands
	cmd.AddCommand(NewDBStatsCommand())
	cmd.AddCommand(NewDBInfoCommand())
	cmd.AddCommand(NewDBKeysCommand())
	cmd.AddCommand(NewDBEventsCommand())
	cmd.AddCommand(NewDBCompactionCommand())
	cmd.AddCommand(NewDBLeasesCommand())
	cmd.AddCommand(NewDBWatchCommand())
	cmd.AddCommand(NewDBResetCommand())
	cmd.AddCommand(NewDBFencingInitCommand())

	return cmd
}

// addCommonFlags adds the common --dsn, --json, and --timeout flags to a command
func addCommonFlags(cmd *cobra.Command, flags *dbFlags) {
	cmd.Flags().StringVar(&flags.dsn, "dsn", "", "PostgreSQL connection string (required)")
	cmd.Flags().BoolVar(&flags.jsonOut, "json", false, "Output JSON for scripting")
	cmd.Flags().DurationVar(&flags.timeout, "timeout", 30*time.Second, "Command timeout")
	cmd.MarkFlagRequired("dsn")
}

// connectDB creates a backend connection with the given DSN
func connectDB(ctx context.Context, dsn string) (*postgres.Backend, error) {
	backend, err := postgres.NewBackend(dsn, postgres.PoolConfig{
		WriteMaxConns: 4,
		WriteMinConns: 2,
		ReadMaxConns:  4,
		ReadMinConns:  2,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	return backend, nil
}

// outputResult outputs data as JSON or formatted text
func outputResult(jsonOut bool, data any, formatter func()) {
	if jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		enc.Encode(data)
	} else {
		formatter()
	}
}

// formatBytes formats a byte count as a human-readable string
func formatBytes(bytes int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case bytes >= GB:
		return fmt.Sprintf("%.2f GB", float64(bytes)/GB)
	case bytes >= MB:
		return fmt.Sprintf("%.2f MB", float64(bytes)/MB)
	case bytes >= KB:
		return fmt.Sprintf("%.2f KB", float64(bytes)/KB)
	default:
		return fmt.Sprintf("%d B", bytes)
	}
}
