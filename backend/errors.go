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

// PartitionErrorDetails contains extracted PostgreSQL error fields for diagnostics.
type PartitionErrorDetails struct {
	Message        string
	Detail         string
	Hint           string
	Where          string
	TableName      string
	ConstraintName string
}

// ExtractPartitionErrorDetails extracts details from a PostgreSQL partition error.
// Returns nil if the error is not a pgconn.PgError.
func ExtractPartitionErrorDetails(err error) *PartitionErrorDetails {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return nil
	}
	return &PartitionErrorDetails{
		Message:        pgErr.Message,
		Detail:         pgErr.Detail,
		Hint:           pgErr.Hint,
		Where:          pgErr.Where,
		TableName:      pgErr.TableName,
		ConstraintName: pgErr.ConstraintName,
	}
}
