// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
)

// WatchIndexIteratorImpl implements backend.WatchIndexIterator
type WatchIndexIteratorImpl struct {
	rows    pgx.Rows
	current *backend.WatchIndexEntry
	valid   bool
	err     error
}

// Valid returns true if the iterator is positioned at a valid entry.
func (it *WatchIndexIteratorImpl) Valid() bool {
	return it.valid
}

// Next advances to the next entry.
func (it *WatchIndexIteratorImpl) Next() error {
	if it.rows == nil {
		return nil
	}

	if !it.rows.Next() {
		it.valid = false
		if err := it.rows.Err(); err != nil {
			it.err = err
			return err
		}
		return nil
	}

	entry := &backend.WatchIndexEntry{}
	err := it.rows.Scan(
		&entry.PatternType, &entry.PatternKey, &entry.Revision, &entry.Sequence,
		&entry.EventKey, &entry.EventType, &entry.EventValue, &entry.CreateRevision,
		&entry.ModRevision, &entry.Version, &entry.LeaseID, &entry.EventID, &entry.PrevEventID,
	)
	if err != nil {
		it.err = err
		it.valid = false
		return fmt.Errorf("failed to scan watch index entry: %w", err)
	}

	it.current = entry
	it.valid = true
	return nil
}

// Entry returns the current WatchIndexEntry.
func (it *WatchIndexIteratorImpl) Entry() *backend.WatchIndexEntry {
	return it.current
}

// Close releases resources associated with the iterator.
func (it *WatchIndexIteratorImpl) Close() {
	if it.rows != nil {
		it.rows.Close()
	}
}
