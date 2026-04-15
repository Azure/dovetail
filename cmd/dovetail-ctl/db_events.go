// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
)

// EventCountResult holds event count
type EventCountResult struct {
	Total int64 `json:"total"`
}

// EventRangeResult holds revision boundaries
type EventRangeResult struct {
	MinRevision       int64 `json:"min_revision"`
	MaxRevision       int64 `json:"max_revision"`
	MinEventID        int64 `json:"min_event_id"`
	MaxEventID        int64 `json:"max_event_id"`
	CompactedRevision int64 `json:"compacted_revision"`
	VisibleRevision   int64 `json:"visible_revision"`
}

// NewDBEventsCommand creates the db events command
func NewDBEventsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "events",
		Short: "Event log inspection commands",
		Long:  "Commands for inspecting the event log (kv_events)",
	}

	cmd.AddCommand(NewDBEventsCountCommand())
	cmd.AddCommand(NewDBEventsRangeCommand())

	return cmd
}

// NewDBEventsCountCommand creates the db events count command
func NewDBEventsCountCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "count",
		Short: "Count total events",
		Long: `Count the total number of events in the event log.

Examples:
  dovetail-ctl db events count --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runEventsCount(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

// NewDBEventsRangeCommand creates the db events range command
func NewDBEventsRangeCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "range",
		Short: "Show revision and event ID boundaries",
		Long: `Show the revision and event ID boundaries including:
- Minimum and maximum revision
- Minimum and maximum event ID
- Compacted revision and event ID
- Visible revision watermark

Examples:
  dovetail-ctl db events range --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runEventsRange(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

func runEventsCount(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	result := EventCountResult{}

	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events`).Scan(&result.Total)
	if err != nil {
		return fmt.Errorf("failed to count events: %w", err)
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Total events: %d\n", result.Total)
	})

	return nil
}

func runEventsRange(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	result := EventRangeResult{}

	// Get event range
	err = pool.QueryRow(ctx, `
		SELECT
			COALESCE(MIN(revision), 0),
			COALESCE(MAX(revision), 0),
			COALESCE(MIN(event_id), 0),
			COALESCE(MAX(event_id), 0)
		FROM kv_events
	`).Scan(&result.MinRevision, &result.MaxRevision, &result.MinEventID, &result.MaxEventID)
	if err != nil {
		return fmt.Errorf("failed to get event range: %w", err)
	}

	// Get compaction state
	result.CompactedRevision, err = backend.GetCompactedRevision(ctx)
	if err != nil {
		return fmt.Errorf("failed to get compaction state: %w", err)
	}

	// Get visible revision
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(visible_revision, 0) FROM revision_watermark WHERE id = true
	`).Scan(&result.VisibleRevision)
	if err != nil {
		return fmt.Errorf("failed to get visible revision: %w", err)
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Event Range\n")
		fmt.Printf("===========\n")
		fmt.Printf("Event IDs:\n")
		fmt.Printf("  Min:        %d\n", result.MinEventID)
		fmt.Printf("  Max:        %d\n", result.MaxEventID)
		fmt.Printf("\nRevisions:\n")
		fmt.Printf("  Min:        %d\n", result.MinRevision)
		fmt.Printf("  Max:        %d\n", result.MaxRevision)
		fmt.Printf("  Visible:    %d\n", result.VisibleRevision)
		fmt.Printf("  Compacted:  %d\n", result.CompactedRevision)
	})

	return nil
}
