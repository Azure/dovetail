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

	// Check for PostgreSQL serialization failures (SQLSTATE 40001)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "40001" {
			return true
		}
	}

	return false
}

// IsPartitionError returns true if the error is a partition exhaustion error.
// This occurs when an INSERT targets a partitioned table but no partition
// exists to hold the row (SQLSTATE 23514 = check_violation).
func IsPartitionError(err error) bool {
	if err == nil {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// 23514 = check_violation (used by partition constraints when no matching partition exists)
		return pgErr.Code == "23514"
	}

	return false
}
