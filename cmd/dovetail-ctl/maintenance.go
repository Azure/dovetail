// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

// NewMaintenanceCommand creates the maintenance command group.
func NewMaintenanceCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "maintenance",
		Short: "PostgreSQL maintenance operations",
		Long:  "View and manage PostgreSQL maintenance status",
	}

	cmd.AddCommand(NewMaintenanceStatusCommand())
	return cmd
}

// NewMaintenanceStatusCommand creates the maintenance status subcommand.
func NewMaintenanceStatusCommand() *cobra.Command {
	var endpoints string
	var timeout time.Duration

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show maintenance worker status",
		Long:  "Display the current PostgreSQL maintenance worker status including table stats, index stats, cooldowns, and recent actions",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMaintenanceStatus(endpoints, timeout)
		},
	}

	cmd.Flags().StringVar(&endpoints, "endpoints", "http://localhost:6060", "Dovetail admin endpoint (pprof/admin port)")
	cmd.Flags().DurationVar(&timeout, "timeout", 10*time.Second, "Request timeout")

	return cmd
}

func runMaintenanceStatus(endpoints string, timeout time.Duration) error {
	endpoint := strings.TrimRight(endpoints, "/")
	endpoint = strings.TrimPrefix(endpoint, "http://")
	endpoint = strings.TrimPrefix(endpoint, "https://")

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	url := fmt.Sprintf("http://%s/admin/api/maintenance/status", endpoint)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to connect to dovetail admin endpoint: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	// Pretty-print the JSON
	var pretty json.RawMessage
	if err := json.Unmarshal(body, &pretty); err != nil {
		fmt.Println(string(body))
		return nil
	}

	formatted, err := json.MarshalIndent(pretty, "", "  ")
	if err != nil {
		fmt.Println(string(body))
		return nil
	}
	fmt.Println(string(formatted))
	return nil
}
