// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const compiledConnectionLimit = DefaultWriteMaxConns + DefaultReadMaxConns + DefaultLeasePoolMaxConns

// ConnectionLimitSource identifies how the connection budget was selected.
type ConnectionLimitSource string

const (
	// ConnectionLimitExplicit means the operator supplied the total budget.
	ConnectionLimitExplicit ConnectionLimitSource = "explicit"
	// ConnectionLimitDetected means the budget came from PostgreSQL settings.
	ConnectionLimitDetected ConnectionLimitSource = "detected"
	// ConnectionLimitFallback means detection failed and compiled defaults are in use.
	ConnectionLimitFallback ConnectionLimitSource = "compiled-fallback"
)

// ResolveConnectionLimit applies explicit-over-detected precedence. When detection
// fails it returns the compiled fallback together with the detection error so the
// caller can warn and continue compatibly.
func ResolveConnectionLimit(configured int32, configuredSet bool, detect func() (int32, error)) (int32, ConnectionLimitSource, error) {
	if configured < 0 {
		return 0, "", fmt.Errorf("postgres max connections must not be negative: %d", configured)
	}
	if configuredSet && configured > 0 {
		return configured, ConnectionLimitExplicit, nil
	}

	limit, err := detect()
	if err != nil {
		return compiledConnectionLimit, ConnectionLimitFallback, err
	}
	if limit <= 0 {
		return compiledConnectionLimit, ConnectionLimitFallback, fmt.Errorf("detected postgres connection limit must be positive: %d", limit)
	}
	return limit, ConnectionLimitDetected, nil
}

// DetectConnectionLimit reads PostgreSQL's configured connection limit using one
// short-lived bootstrap connection and subtracts reserved connection classes.
func DetectConnectionLimit(ctx context.Context, dsn string) (int32, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("connect to detect PostgreSQL connection limit: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	var maximum int32
	var superuserReserved int32
	var reserved *int32
	err = conn.QueryRow(ctx, `
		SELECT current_setting('max_connections')::int,
		       current_setting('superuser_reserved_connections')::int,
		       NULLIF(current_setting('reserved_connections', true), '')::int
	`).Scan(&maximum, &superuserReserved, &reserved)
	if err != nil {
		return 0, fmt.Errorf("query PostgreSQL connection limit: %w", err)
	}
	var reservedValue int32
	if reserved != nil {
		reservedValue = *reserved
	}
	return usableConnectionLimit(maximum, superuserReserved, reservedValue)
}

func usableConnectionLimit(maximum, superuserReserved, reserved int32) (int32, error) {
	usable := maximum - superuserReserved - reserved
	if usable <= 0 {
		return 0, fmt.Errorf(
			"PostgreSQL settings leave no usable connections: max_connections=%d superuser_reserved_connections=%d reserved_connections=%d",
			maximum, superuserReserved, reserved,
		)
	}
	return usable, nil
}
