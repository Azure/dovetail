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

	// Check for PostgreSQL serialization failures (SQLSTATE 40001)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "40001" {
			return true
		}
	}

	return false
}
