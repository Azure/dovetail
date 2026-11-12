// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

// KeyCountResult holds key count results
type KeyCountResult struct {
	Total      int64 `json:"total"`
	Live       int64 `json:"live"`
	Tombstones int64 `json:"tombstones"`
}

// KeyEntry represents a key with metadata
type KeyEntry struct {
	Key            string `json:"key"`
	KeyBase64      string `json:"key_base64,omitempty"`
	Revision       int64  `json:"revision"`
	CreateRevision int64  `json:"create_revision"`
	ModRevision    int64  `json:"mod_revision"`
	Version        int64  `json:"version"`
	LeaseID        int64  `json:"lease_id,omitempty"`
	EventType      int    `json:"event_type"`
	Value          string `json:"value,omitempty"`
	ValueBase64    string `json:"value_base64,omitempty"`
}

// KeyListResult holds the list of keys
type KeyListResult struct {
	Keys  []KeyEntry `json:"keys"`
	Count int        `json:"count"`
}

// KeyDeleteResult holds deletion results
type KeyDeleteResult struct {
	Deleted int64 `json:"deleted"`
	DryRun  bool  `json:"dry_run"`
}

// NewDBKeysCommand creates the db keys command
func NewDBKeysCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "keys",
		Short: "Key inspection and management commands",
		Long:  "Commands for counting, listing, and deleting keys in the database",
	}

	cmd.AddCommand(NewDBKeysCountCommand())
	cmd.AddCommand(NewDBKeysListCommand())
	cmd.AddCommand(NewDBKeysDeleteCommand())

	return cmd
}

// NewDBKeysCountCommand creates the db keys count command
func NewDBKeysCountCommand() *cobra.Command {
	var flags dbFlags
	var prefix, start, end string
	var includeTombstones bool

	cmd := &cobra.Command{
		Use:   "count",
		Short: "Count keys in range",
		Long: `Count keys matching the specified criteria.

Examples:
  # Count all live keys
  dovetail-ctl db keys count --dsn="..."

  # Count keys with prefix
  dovetail-ctl db keys count --dsn="..." --prefix="/registry/"

  # Count keys in range including tombstones
  dovetail-ctl db keys count --dsn="..." --start="/a" --end="/z" --include-tombstones`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runKeysCount(flags, prefix, start, end, includeTombstones)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().StringVar(&prefix, "prefix", "", "Key prefix to match")
	cmd.Flags().StringVar(&start, "start", "", "Start of key range (inclusive)")
	cmd.Flags().StringVar(&end, "end", "", "End of key range (exclusive)")
	cmd.Flags().BoolVar(&includeTombstones, "include-tombstones", false, "Include tombstones in count")

	return cmd
}

// NewDBKeysListCommand creates the db keys list command
func NewDBKeysListCommand() *cobra.Command {
	var flags dbFlags
	var prefix, start, end string
	var limit int
	var showValues bool
	var valueMaxLen int

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List keys with metadata",
		Long: `List keys matching the specified criteria with their metadata.

Examples:
  # List first 100 keys
  dovetail-ctl db keys list --dsn="..."

  # List keys with prefix and values
  dovetail-ctl db keys list --dsn="..." --prefix="/registry/" --show-values

  # List keys with limited value output
  dovetail-ctl db keys list --dsn="..." --show-values --value-max-len=50`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runKeysList(flags, prefix, start, end, limit, showValues, valueMaxLen)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().StringVar(&prefix, "prefix", "", "Key prefix to match")
	cmd.Flags().StringVar(&start, "start", "", "Start of key range (inclusive)")
	cmd.Flags().StringVar(&end, "end", "", "End of key range (exclusive)")
	cmd.Flags().IntVar(&limit, "limit", 100, "Maximum number of keys to return")
	cmd.Flags().BoolVar(&showValues, "show-values", false, "Include values in output")
	cmd.Flags().IntVar(&valueMaxLen, "value-max-len", 256, "Maximum value length to display")

	return cmd
}

// NewDBKeysDeleteCommand creates the db keys delete command
func NewDBKeysDeleteCommand() *cobra.Command {
	var flags dbFlags
	var prefix, start, end string
	var dryRun, force bool
	var batchSize int

	cmd := &cobra.Command{
		Use:   "delete",
		Short: "Delete keys in range (DANGEROUS)",
		Long: `Delete keys matching the specified criteria.

WARNING: This performs direct SQL deletion. The dovetail server must be
stopped before running this command to avoid data corruption.

At least one of --prefix, --start, or --end must be specified.
Use --dry-run to see what would be deleted without making changes.

Examples:
  # Dry run - see what would be deleted
  dovetail-ctl db keys delete --dsn="..." --prefix="/old-data/" --dry-run

  # Delete with confirmation
  dovetail-ctl db keys delete --dsn="..." --prefix="/old-data/"

  # Delete without confirmation
  dovetail-ctl db keys delete --dsn="..." --prefix="/old-data/" --force`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if prefix == "" && start == "" && end == "" {
				return errors.New("at least one of --prefix, --start, or --end must be specified")
			}
			return runKeysDelete(flags, prefix, start, end, dryRun, force, batchSize)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().StringVar(&prefix, "prefix", "", "Key prefix to match")
	cmd.Flags().StringVar(&start, "start", "", "Start of key range (inclusive)")
	cmd.Flags().StringVar(&end, "end", "", "End of key range (exclusive)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Show what would be deleted without deleting")
	cmd.Flags().BoolVar(&force, "force", false, "Skip confirmation prompt")
	cmd.Flags().IntVar(&batchSize, "batch-size", 1000, "Number of keys to delete per batch")

	return cmd
}

func runKeysCount(flags dbFlags, prefix, start, end string, includeTombstones bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	// Build query with conditions
	query := `SELECT COUNT(*) FILTER (WHERE event_type = 0), COUNT(*) FILTER (WHERE event_type = 1) FROM kv_latest WHERE 1=1`
	var args []any
	argNum := 1

	if prefix != "" {
		query += fmt.Sprintf(" AND key >= $%d AND key < $%d", argNum, argNum+1)
		args = append(args, []byte(prefix), prefixEnd([]byte(prefix)))
		argNum += 2
	}
	if start != "" {
		query += fmt.Sprintf(" AND key >= $%d", argNum)
		args = append(args, []byte(start))
		argNum++
	}
	if end != "" {
		query += fmt.Sprintf(" AND key < $%d", argNum)
		args = append(args, []byte(end))
	}

	result := KeyCountResult{}
	err = pool.QueryRow(ctx, query, args...).Scan(&result.Live, &result.Tombstones)
	if err != nil {
		return fmt.Errorf("failed to count keys: %w", err)
	}

	if includeTombstones {
		result.Total = result.Live + result.Tombstones
	} else {
		result.Total = result.Live
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Key Count\n")
		fmt.Printf("=========\n")
		fmt.Printf("Live keys:    %d\n", result.Live)
		fmt.Printf("Tombstones:   %d\n", result.Tombstones)
		if includeTombstones {
			fmt.Printf("Total:        %d\n", result.Total)
		}
	})

	return nil
}

func runKeysList(flags dbFlags, prefix, start, end string, limit int, showValues bool, valueMaxLen int) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	// Build query
	selectCols := `l.key, l.revision, l.create_revision, l.mod_revision, l.version, COALESCE(l.lease_id, 0), l.event_type`
	if showValues {
		selectCols += `, e.value`
	}

	query := fmt.Sprintf(`SELECT %s FROM kv_latest l`, selectCols)
	if showValues {
		// The revision lets every layout use the (revision, event_id)
		// primary key; the range layout has no index on event_id alone.
		query += ` JOIN kv_events e ON e.revision = l.revision AND e.event_id = l.event_id`
	}
	query += ` WHERE 1=1`

	var args []any
	argNum := 1

	if prefix != "" {
		query += fmt.Sprintf(" AND l.key >= $%d AND l.key < $%d", argNum, argNum+1)
		args = append(args, []byte(prefix), prefixEnd([]byte(prefix)))
		argNum += 2
	}
	if start != "" {
		query += fmt.Sprintf(" AND l.key >= $%d", argNum)
		args = append(args, []byte(start))
		argNum++
	}
	if end != "" {
		query += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, []byte(end))
		argNum++
	}

	query += fmt.Sprintf(" ORDER BY l.key LIMIT $%d", argNum)
	args = append(args, limit)

	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to query keys: %w", err)
	}
	defer rows.Close()

	result := KeyListResult{Keys: []KeyEntry{}}
	for rows.Next() {
		var keyBytes []byte
		var valueBytes []byte
		entry := KeyEntry{}

		if showValues {
			err = rows.Scan(&keyBytes, &entry.Revision, &entry.CreateRevision, &entry.ModRevision,
				&entry.Version, &entry.LeaseID, &entry.EventType, &valueBytes)
		} else {
			err = rows.Scan(&keyBytes, &entry.Revision, &entry.CreateRevision, &entry.ModRevision,
				&entry.Version, &entry.LeaseID, &entry.EventType)
		}
		if err != nil {
			return fmt.Errorf("failed to scan key: %w", err)
		}

		// Store key as string if printable, otherwise base64
		if isPrintable(keyBytes) {
			entry.Key = string(keyBytes)
		} else {
			entry.KeyBase64 = base64.StdEncoding.EncodeToString(keyBytes)
		}

		if showValues && valueBytes != nil {
			if len(valueBytes) > valueMaxLen {
				valueBytes = valueBytes[:valueMaxLen]
			}
			if isPrintable(valueBytes) {
				entry.Value = string(valueBytes)
			} else {
				entry.ValueBase64 = base64.StdEncoding.EncodeToString(valueBytes)
			}
		}

		result.Keys = append(result.Keys, entry)
	}
	result.Count = len(result.Keys)

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Keys (%d)\n", result.Count)
		fmt.Printf("=========\n")
		for _, k := range result.Keys {
			key := k.Key
			if key == "" {
				key = "(base64:" + k.KeyBase64 + ")"
			}
			typeStr := "PUT"
			if k.EventType == 1 {
				typeStr = "DEL"
			}
			fmt.Printf("%-50s rev=%d create=%d mod=%d ver=%d type=%s\n",
				key, k.Revision, k.CreateRevision, k.ModRevision, k.Version, typeStr)
			if k.Value != "" || k.ValueBase64 != "" {
				val := k.Value
				if val == "" {
					val = "(base64:" + k.ValueBase64 + ")"
				}
				fmt.Printf("  value: %s\n", val)
			}
		}
	})

	return nil
}

func runKeysDelete(flags dbFlags, prefix, start, end string, dryRun, force bool, batchSize int) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	// Build WHERE clause
	whereClause := "1=1"
	var args []any
	argNum := 1

	if prefix != "" {
		whereClause += fmt.Sprintf(" AND key >= $%d AND key < $%d", argNum, argNum+1)
		args = append(args, []byte(prefix), prefixEnd([]byte(prefix)))
		argNum += 2
	}
	if start != "" {
		whereClause += fmt.Sprintf(" AND key >= $%d", argNum)
		args = append(args, []byte(start))
		argNum++
	}
	if end != "" {
		whereClause += fmt.Sprintf(" AND key < $%d", argNum)
		args = append(args, []byte(end))
		argNum++
	}

	// Count affected keys
	countQuery := fmt.Sprintf(`SELECT COUNT(*) FROM kv_latest WHERE %s`, whereClause) //nolint:perfsprint
	var count int64
	err = pool.QueryRow(ctx, countQuery, args...).Scan(&count)
	if err != nil {
		return fmt.Errorf("failed to count keys: %w", err)
	}

	if count == 0 {
		fmt.Println("No keys match the specified criteria.")
		return nil
	}

	if dryRun {
		result := KeyDeleteResult{Deleted: count, DryRun: true}
		outputResult(flags.jsonOut, result, func() {
			fmt.Printf("Dry run: would delete %d keys\n", count)
		})
		return nil
	}
	state, err := backend.RevisionManager().LoadRevisionState(ctx)
	if err != nil {
		return err
	}
	if state.Active {
		return errors.New("direct key deletion is unavailable for revision-fenced databases; use the KV API or confirmed offline reset")
	}

	// Confirm deletion
	if !force {
		fmt.Printf("\n")
		fmt.Printf("WARNING: This will delete %d keys from the database.\n", count)
		fmt.Printf("The dovetail server should be stopped before running this command.\n")
		fmt.Printf("\n")
		fmt.Printf("Type 'yes' to confirm: ")

		reader := bufio.NewReader(os.Stdin)
		response, _ := reader.ReadString('\n')
		response = strings.TrimSpace(response)

		if response != "yes" {
			fmt.Println("Aborted.")
			return nil
		}
	}

	// Delete in batches
	var totalDeleted int64
	for {
		// Delete from kv_latest and kv_events in a transaction
		tx, err := pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}

		// Get keys to delete
		keysQuery := fmt.Sprintf(`SELECT key FROM kv_latest WHERE %s LIMIT $%d`, whereClause, argNum)
		keysArgs := append(args, batchSize)
		rows, err := tx.Query(ctx, keysQuery, keysArgs...)
		if err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("failed to get keys: %w", err)
		}

		var keys [][]byte
		for rows.Next() {
			var key []byte
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				tx.Rollback(ctx)
				return fmt.Errorf("failed to scan key: %w", err)
			}
			keys = append(keys, key)
		}
		rows.Close()

		if len(keys) == 0 {
			tx.Rollback(ctx)
			break
		}

		// Delete from kv_key_leases
		_, err = tx.Exec(ctx, `DELETE FROM kv_key_leases WHERE key = ANY($1)`, keys)
		if err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("failed to delete from kv_key_leases: %w", err)
		}

		// Delete from kv_latest
		result, err := tx.Exec(ctx, `DELETE FROM kv_latest WHERE key = ANY($1)`, keys)
		if err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("failed to delete from kv_latest: %w", err)
		}

		// Delete from kv_events
		_, err = tx.Exec(ctx, `DELETE FROM kv_events WHERE key = ANY($1)`, keys)
		if err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("failed to delete from kv_events: %w", err)
		}

		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit: %w", err)
		}

		totalDeleted += result.RowsAffected()
		fmt.Printf("Deleted batch of %d keys (total: %d)\n", len(keys), totalDeleted)
	}

	result := KeyDeleteResult{Deleted: totalDeleted, DryRun: false}
	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("\nDeleted %d keys total\n", totalDeleted)
	})

	return nil
}

// prefixEnd returns the end key for a prefix range query
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	// Prefix is all 0xff, return nil to indicate no upper bound
	return nil
}

// isPrintable returns true if all bytes are printable ASCII
func isPrintable(b []byte) bool {
	for _, c := range b {
		if c < 32 || c > 126 {
			return false
		}
	}
	return true
}
