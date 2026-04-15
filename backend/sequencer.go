// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
)

// Sequencer provides high-performance sequence number allocation.
//
// A sequencer allocates monotonically increasing sequence numbers in a
// distributed environment. It's designed to support high-throughput scenarios
// where multiple goroutines or hosts need unique sequence numbers.
//
// The implementation uses optimistic concurrency control (CAS operations) and
// batch allocation to minimize contention and backend operations. When multiple
// goroutines concurrently request sequences, the sequencer batches their requests
// and allocates a range of N sequences with a single CAS operation, then distributes
// those sequences to the waiting goroutines.
//
// Example usage:
//
//	sequencer := postgres.NewSequencer(pool, []byte("my-sequence-key"))
//
//	// Allocate the next sequence number
//	seq, err := sequencer.Next(ctx)
//	if err != nil {
//	    return err
//	}
//	fmt.Printf("Allocated sequence: %d\n", seq)
type Sequencer interface {
	// Next allocates and returns the next sequence number.
	//
	// This method is thread-safe and can be called concurrently from multiple
	// goroutines. When called concurrently, the implementation batches requests
	// and allocates multiple sequences with a single backend operation.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control
	//
	// Returns the next sequence number (monotonically increasing) or an error
	// if allocation fails. Sequence numbers start at 1 and increase by 1 for
	// each allocation.
	Next(ctx context.Context) (uint64, error)

	// NextN allocates and returns n consecutive sequence numbers.
	//
	// This method is significantly more efficient than calling Next() n times,
	// as it acquires the mutex only once and may allocate a new range only once
	// regardless of n. This is useful for batch operations where multiple
	// revisions need to be allocated upfront.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control
	//   - n: Number of sequence numbers to allocate
	//
	// Returns a slice of n consecutive sequence numbers or an error.
	NextN(ctx context.Context, n int) ([]uint64, error)

	// Current returns the last allocated sequence number without allocating a new one.
	//
	// This method returns the highest sequence number that has been successfully
	// allocated by this sequencer instance. Note that in a distributed environment,
	// other hosts may have allocated higher sequence numbers.
	//
	// Returns 0 if no sequences have been allocated yet by this instance.
	Current() uint64

	// SetCurrent updates the sequencer's current observed highest revision.
	//
	// Use this when a process observes a revision allocated by another host which
	// is higher than any locally allocated or previously observed revision. This
	// makes Revision()/Current() reflect that higher value immediately while
	// preserving any remaining locally reserved numbers in the active batch.
	//
	// Scenario:
	//   A allocates 1-10
	//   B allocates 11-20
	//   A sees 12 -> A.SetCurrent(12)
	//   A still hands out 1-10. When exhausted it will allocate starting after 20.
	//
	// Passing a value lower than or equal to the current known value is ignored.
	SetCurrent(observedRevision uint64)

	// Close stops the sequencer and releases any resources.
	// After Close is called, any pending or future Next() calls will return an error.
	// Safe to call multiple times.
	Close() error
}
