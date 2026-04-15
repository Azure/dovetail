// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"fmt"
	"os"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/spf13/cobra"
)

// Version information set by goreleaser ldflags
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func main() {
	// Configure logger with request-id as a priority key
	loggerConfig := &logger.Config{
		Level:        logger.LevelInfo,
		Output:       os.Stdout,
		AddSource:    false,
		TimeFormat:   "2006-01-02T15:04:05.000000Z",
		NoColor:      false,                             // Allow colors in terminal
		PriorityKeys: []string{logger.RequestIDKeyName}, // Make requestId appear first in log output
	}

	// Create and set the custom logger as default
	customLogger := logger.New(loggerConfig)
	logger.SetDefault(customLogger)

	// Setup signal handler for runtime log level changes
	logger.SetupSignalHandler()

	rootCmd := &cobra.Command{
		Use:     "dovetail-ctl",
		Short:   "Command line interface for dovetail operations",
		Long:    "A CLI tool for managing and interacting with dovetail instances",
		Version: fmt.Sprintf("%s (commit: %s, built: %s)", version, commit, date),
	}

	// Add TLS certificate management commands
	rootCmd.AddCommand(NewTLSCommand())

	// Add namespace management commands (includes compact and delete)
	rootCmd.AddCommand(NewNamespaceCommand())

	// Add snapshot management commands (restore, status)
	rootCmd.AddCommand(NewSnapshotCommand())

	// Add database management commands
	rootCmd.AddCommand(NewDBCommand())

	if err := rootCmd.Execute(); err != nil {
		logger.Error("Command execution failed", "error", err)
		os.Exit(1)
	}
}
