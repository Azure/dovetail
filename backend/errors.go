// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// IsRetriableError returns true if the error indicates a retriable
// write conflict from any supported backend (PostgreSQL, etc.)
func IsRetriableError(err error) bool {
	if err == nil {
		return false
	}
	var finalization interface{ RevisionFinalizationFailure() }
	if errors.As(err, &finalization) {
		return false
	}
	if outcome, ok := errors.AsType[*RevisionOutcomeError](err); ok && outcome.Outcome == RevisionOutcomeUnknown {
		return false
	}

	// Check for PostgreSQL serialization failures (SQLSTATE 40001) and
	// deadlocks (SQLSTATE 40P01). Both are transient concurrency conflicts that
	// succeed on retry. Consistent key lock-ordering in the write path makes
	// deadlocks rare, but multi-key commands can still produce them, so retry
	// rather than surfacing the error to the client.
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case "40001", "40P01":
			return true
		}
	}

	return false
}
