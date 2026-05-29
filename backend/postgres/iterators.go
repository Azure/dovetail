// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"errors"
	"context"
	"fmt"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
)

// keyValuePair holds a key-value pair for iteration
type keyValuePair struct {
	key   []byte
	value []byte
}

// Iterator implements the backend.Iterator interface
type Iterator struct {
	pairs []keyValuePair
	index int
}

// Valid returns true if the iterator is positioned at a valid key-value pair
func (i *Iterator) Valid() bool {
	return i.index >= 0 && i.index < len(i.pairs)
}

// Next advances the iterator to the next key-value pair
func (i *Iterator) Next() error {
	i.index++
	return nil
}

// Key returns the current key
func (i *Iterator) Key() []byte {
	if !i.Valid() {
		return nil
	}
	return i.pairs[i.index].key
}

// Value returns the current value
func (i *Iterator) Value() []byte {
	if !i.Valid() {
		return nil
	}
	return i.pairs[i.index].value
}

// Close releases resources associated with the iterator
func (i *Iterator) Close() {
	// Nothing to close for in-memory iterator
}

// StreamingIterator streams rows from pgx.Rows on-demand without buffering.
// This is used by Snapshot.Iter() to avoid loading all rows into memory.
type StreamingIterator struct {
	rows       pgx.Rows
	ctx        context.Context
	currentKey []byte
	currentVal []byte
	valid      bool
	err        error
	closed     bool
}

// Compile-time check that StreamingIterator implements backend.Iterator
var _ backend.Iterator = (*StreamingIterator)(nil)

func (i *StreamingIterator) advance() {
	if i.closed || i.err != nil {
		i.valid = false
		return
	}

	// Check context cancellation
	select {
	case <-i.ctx.Done():
		i.err = i.ctx.Err()
		i.valid = false
		return
	default:
	}

	if i.rows.Next() {
		var key, value []byte
		if err := i.rows.Scan(&key, &value); err != nil {
			i.err = err
			i.valid = false
			return
		}
		i.currentKey = key
		i.currentVal = value
		i.valid = true
	} else {
		if err := i.rows.Err(); err != nil {
			i.err = err
		}
		i.valid = false
	}
}

// Valid returns true if the iterator is positioned at a valid key-value pair
func (i *StreamingIterator) Valid() bool {
	return i.valid
}

// Next advances the iterator to the next key-value pair
func (i *StreamingIterator) Next() error {
	if i.closed {
		return errors.New("iterator is closed")
	}
	if i.err != nil {
		return i.err
	}
	i.advance()
	return i.err
}

// Key returns the current key
func (i *StreamingIterator) Key() []byte {
	if !i.valid {
		return nil
	}
	return i.currentKey
}

// Value returns the current value
func (i *StreamingIterator) Value() []byte {
	if !i.valid {
		return nil
	}
	return i.currentVal
}

// Close releases resources associated with the iterator
func (i *StreamingIterator) Close() {
	if i.closed {
		return
	}
	i.closed = true
	i.valid = false
	if i.rows != nil {
		i.rows.Close()
	}
}

// StreamingLatestEntryIterator streams LatestEntry rows from pgx.Rows on-demand without buffering.
// This is used for memory-efficient range queries that process entries in batches.
type StreamingLatestEntryIterator struct {
	rows         pgx.Rows
	ctx          context.Context
	currentEntry backend.LatestEntry
	valid        bool
	err          error
	closed       bool
}

// Compile-time check that StreamingLatestEntryIterator implements backend.LatestEntryIterator
var _ backend.LatestEntryIterator = (*StreamingLatestEntryIterator)(nil)

func (i *StreamingLatestEntryIterator) advance() {
	if i.closed || i.err != nil {
		i.valid = false
		return
	}

	// Check context cancellation
	select {
	case <-i.ctx.Done():
		i.err = i.ctx.Err()
		i.valid = false
		return
	default:
	}

	if i.rows.Next() {
		if err := i.rows.Scan(&i.currentEntry.Key, &i.currentEntry.EventID); err != nil {
			i.err = err
			i.valid = false
			return
		}
		i.valid = true
	} else {
		if err := i.rows.Err(); err != nil {
			i.err = err
		}
		i.valid = false
	}
}

// Valid returns true if the iterator is positioned at a valid entry
func (i *StreamingLatestEntryIterator) Valid() bool {
	return i.valid
}

// Next advances the iterator to the next entry
func (i *StreamingLatestEntryIterator) Next() error {
	if i.closed {
		return errors.New("iterator is closed")
	}
	if i.err != nil {
		return i.err
	}
	i.advance()
	return i.err
}

// Entry returns the current LatestEntry
func (i *StreamingLatestEntryIterator) Entry() backend.LatestEntry {
	return i.currentEntry
}

// Close releases resources associated with the iterator
func (i *StreamingLatestEntryIterator) Close() {
	if i.closed {
		return
	}
	i.closed = true
	i.valid = false
	if i.rows != nil {
		i.rows.Close()
	}
}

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
