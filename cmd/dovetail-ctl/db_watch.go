// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/spf13/cobra"
)

// WatchPatternInfo holds watch pattern information
type WatchPatternInfo struct {
	PatternType   int       `json:"pattern_type"`
	PatternKey    string    `json:"pattern_key"`
	PatternBase64 string    `json:"pattern_key_base64,omitempty"`
	InstanceID    string    `json:"instance_id"`
	HeartbeatAt   time.Time `json:"heartbeat_at"`
	IsStale       bool      `json:"is_stale"`
}

// WatchPatternsResult holds the list of watch patterns
type WatchPatternsResult struct {
	Patterns []WatchPatternInfo `json:"patterns"`
	Count    int                `json:"count"`
}

// WatchIndexStats holds watch index statistics
type WatchIndexStats struct {
	TotalEntries   int64 `json:"total_entries"`
	UniquePatterns int64 `json:"unique_patterns"`
	MinRevision    int64 `json:"min_revision"`
	MaxRevision    int64 `json:"max_revision"`
	IndexSize      int64 `json:"index_size"`
	SequencesCount int64 `json:"sequences_count"`
}

// NewDBWatchCommand creates the db watch command
func NewDBWatchCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Watch system inspection commands",
		Long:  "Commands for inspecting the watch system (patterns and index)",
	}

	cmd.AddCommand(NewDBWatchPatternsCommand())
	cmd.AddCommand(NewDBWatchIndexCommand())

	return cmd
}

// NewDBWatchPatternsCommand creates the db watch patterns command
func NewDBWatchPatternsCommand() *cobra.Command {
	var flags dbFlags
	var limit int
	var showStale bool

	cmd := &cobra.Command{
		Use:   "patterns",
		Short: "List registered watch patterns",
		Long: `List watch patterns registered in the cluster.

Pattern types:
  0 = exact key match
  1 = prefix match

Examples:
  dovetail-ctl db watch patterns --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runWatchPatterns(flags, limit, showStale)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().IntVar(&limit, "limit", 100, "Maximum number of patterns to return")
	cmd.Flags().BoolVar(&showStale, "show-stale", false, "Include stale patterns (heartbeat > 5 min ago)")

	return cmd
}

// NewDBWatchIndexCommand creates the db watch index command
func NewDBWatchIndexCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "index",
		Short: "Show watch index statistics",
		Long: `Show statistics about the watch index including:
- Total indexed entries
- Unique pattern count
- Revision range
- Index size

Examples:
  dovetail-ctl db watch index --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runWatchIndex(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

func runWatchPatterns(flags dbFlags, limit int, showStale bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	query := `
		SELECT pattern_type, pattern_key, instance_id, heartbeat_at
		FROM kv_watch_registry
	`
	if !showStale {
		query += ` WHERE heartbeat_at > now() - interval '5 minutes'`
	}
	query += ` ORDER BY heartbeat_at DESC LIMIT $1`

	rows, err := pool.Query(ctx, query, limit)
	if err != nil {
		return fmt.Errorf("failed to query watch patterns: %w", err)
	}
	defer rows.Close()

	result := WatchPatternsResult{Patterns: []WatchPatternInfo{}}
	staleThreshold := time.Now().Add(-5 * time.Minute)

	for rows.Next() {
		var info WatchPatternInfo
		var patternKey []byte
		err = rows.Scan(&info.PatternType, &patternKey, &info.InstanceID, &info.HeartbeatAt)
		if err != nil {
			return fmt.Errorf("failed to scan pattern: %w", err)
		}

		if isPrintable(patternKey) {
			info.PatternKey = string(patternKey)
		} else {
			info.PatternBase64 = base64.StdEncoding.EncodeToString(patternKey)
		}
		info.IsStale = info.HeartbeatAt.Before(staleThreshold)

		result.Patterns = append(result.Patterns, info)
	}
	result.Count = len(result.Patterns)

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Watch Patterns (%d)\n", result.Count)
		fmt.Printf("==================\n")
		fmt.Printf("%-6s %-40s %-20s %s\n", "Type", "Pattern", "Instance", "Status")
		fmt.Printf("%-6s %-40s %-20s %s\n", "----", "-------", "--------", "------")
		for _, p := range result.Patterns {
			typeStr := "exact"
			if p.PatternType == 1 {
				typeStr = "prefix"
			}
			pattern := p.PatternKey
			if pattern == "" {
				pattern = "(base64:" + p.PatternBase64 + ")"
			}
			if len(pattern) > 40 {
				pattern = pattern[:37] + "..."
			}
			status := "active"
			if p.IsStale {
				status = "stale"
			}
			fmt.Printf("%-6s %-40s %-20s %s\n", typeStr, pattern, p.InstanceID, status)
		}
	})

	return nil
}

func runWatchIndex(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	stats := WatchIndexStats{}

	// Get total entries
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_watch_index`).Scan(&stats.TotalEntries)
	if err != nil {
		return fmt.Errorf("failed to count watch index entries: %w", err)
	}

	// Get unique patterns
	err = pool.QueryRow(ctx, `
		SELECT COUNT(DISTINCT (pattern_type, pattern_key)) FROM kv_watch_index
	`).Scan(&stats.UniquePatterns)
	if err != nil {
		return fmt.Errorf("failed to count unique patterns: %w", err)
	}

	// Get revision range
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(MIN(revision), 0), COALESCE(MAX(revision), 0) FROM kv_watch_index
	`).Scan(&stats.MinRevision, &stats.MaxRevision)
	if err != nil {
		return fmt.Errorf("failed to get revision range: %w", err)
	}

	// Get index size
	err = pool.QueryRow(ctx, `SELECT pg_total_relation_size('kv_watch_index')`).Scan(&stats.IndexSize)
	if err != nil {
		return fmt.Errorf("failed to get index size: %w", err)
	}

	// Get sequences count
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_watch_sequences`).Scan(&stats.SequencesCount)
	if err != nil {
		return fmt.Errorf("failed to count sequences: %w", err)
	}

	outputResult(flags.jsonOut, stats, func() {
		fmt.Printf("Watch Index Statistics\n")
		fmt.Printf("======================\n")
		fmt.Printf("Total entries:    %d\n", stats.TotalEntries)
		fmt.Printf("Unique patterns:  %d\n", stats.UniquePatterns)
		fmt.Printf("Min revision:     %d\n", stats.MinRevision)
		fmt.Printf("Max revision:     %d\n", stats.MaxRevision)
		fmt.Printf("Index size:       %s\n", formatBytes(stats.IndexSize))
		fmt.Printf("Sequences:        %d\n", stats.SequencesCount)
	})

	return nil
}
