// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"
)

// LeaseCountResult holds lease counts
type LeaseCountResult struct {
	Active  int64 `json:"active"`
	Expired int64 `json:"expired"`
	Total   int64 `json:"total"`
}

// LeaseInfo holds lease information
type LeaseInfo struct {
	LeaseID    int64     `json:"lease_id"`
	TTLSeconds int       `json:"ttl_seconds"`
	ExpiresAt  time.Time `json:"expires_at"`
	CreatedAt  time.Time `json:"created_at"`
	KeyCount   int64     `json:"key_count"`
	IsExpired  bool      `json:"is_expired"`
	Remaining  string    `json:"remaining,omitempty"`
}

// LeaseListResult holds the list of leases
type LeaseListResult struct {
	Leases []LeaseInfo `json:"leases"`
	Count  int         `json:"count"`
}

// NewDBLeasesCommand creates the db leases command
func NewDBLeasesCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "leases",
		Short: "Lease inspection commands",
		Long:  "Commands for inspecting leases in the database",
	}

	cmd.AddCommand(NewDBLeasesCountCommand())
	cmd.AddCommand(NewDBLeasesListCommand())

	return cmd
}

// NewDBLeasesCountCommand creates the db leases count command
func NewDBLeasesCountCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "count",
		Short: "Count active and expired leases",
		Long: `Count leases broken down by active and expired status.

Examples:
  dovetail-ctl db leases count --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLeasesCount(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

// NewDBLeasesListCommand creates the db leases list command
func NewDBLeasesListCommand() *cobra.Command {
	var flags dbFlags
	var limit int
	var showExpired bool

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List leases with TTL info",
		Long: `List leases with their TTL and expiration information.

Examples:
  # List active leases
  dovetail-ctl db leases list --dsn="..."

  # List all leases including expired
  dovetail-ctl db leases list --dsn="..." --show-expired`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLeasesList(flags, limit, showExpired)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().IntVar(&limit, "limit", 100, "Maximum number of leases to return")
	cmd.Flags().BoolVar(&showExpired, "show-expired", false, "Include expired leases")

	return cmd
}

func runLeasesCount(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	result := LeaseCountResult{}

	err = pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE expires_at > now()),
			COUNT(*) FILTER (WHERE expires_at <= now()),
			COUNT(*)
		FROM kv_leases
	`).Scan(&result.Active, &result.Expired, &result.Total)
	if err != nil {
		return fmt.Errorf("failed to count leases: %w", err)
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Lease Count\n")
		fmt.Printf("===========\n")
		fmt.Printf("Active:   %d\n", result.Active)
		fmt.Printf("Expired:  %d\n", result.Expired)
		fmt.Printf("Total:    %d\n", result.Total)
	})

	return nil
}

func runLeasesList(flags dbFlags, limit int, showExpired bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	query := `
		SELECT l.lease_id, l.ttl_seconds, l.expires_at, l.created_at,
		       COALESCE(kl.key_count, 0)
		FROM kv_leases l
		LEFT JOIN (
			SELECT lease_id, COUNT(*) as key_count
			FROM kv_key_leases
			GROUP BY lease_id
		) kl ON l.lease_id = kl.lease_id
	`
	if !showExpired {
		query += ` WHERE l.expires_at > now()`
	}
	query += ` ORDER BY l.expires_at ASC LIMIT $1`

	rows, err := pool.Query(ctx, query, limit)
	if err != nil {
		return fmt.Errorf("failed to query leases: %w", err)
	}
	defer rows.Close()

	result := LeaseListResult{Leases: []LeaseInfo{}}
	now := time.Now()

	for rows.Next() {
		var info LeaseInfo
		err = rows.Scan(&info.LeaseID, &info.TTLSeconds, &info.ExpiresAt, &info.CreatedAt, &info.KeyCount)
		if err != nil {
			return fmt.Errorf("failed to scan lease: %w", err)
		}

		info.IsExpired = info.ExpiresAt.Before(now)
		if !info.IsExpired {
			remaining := info.ExpiresAt.Sub(now)
			info.Remaining = formatDuration(remaining)
		}

		result.Leases = append(result.Leases, info)
	}
	result.Count = len(result.Leases)

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Leases (%d)\n", result.Count)
		fmt.Printf("==========\n")
		fmt.Printf("%-20s %8s %8s %12s %s\n", "Lease ID", "TTL", "Keys", "Remaining", "Status")
		fmt.Printf("%-20s %8s %8s %12s %s\n", "--------", "---", "----", "---------", "------")
		for _, l := range result.Leases {
			status := "active"
			remaining := l.Remaining
			if l.IsExpired {
				status = "expired"
				remaining = "-"
			}
			fmt.Printf("%-20d %8d %8d %12s %s\n",
				l.LeaseID, l.TTLSeconds, l.KeyCount, remaining, status)
		}
	})

	return nil
}

// formatDuration formats a duration as a human-readable string
func formatDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm%ds", int(d.Minutes()), int(d.Seconds())%60)
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	}
	days := int(d.Hours()) / 24
	hours := int(d.Hours()) % 24
	return fmt.Sprintf("%dd%dh", days, hours)
}
