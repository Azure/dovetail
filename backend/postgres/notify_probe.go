// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// probeChannel is the dedicated LISTEN channel used by ProbeNotifySupport.
// It must not collide with any production channel name.
const probeChannel = "__dovetail_notify_probe"

// SQLSTATE codes we explicitly classify (see
// https://www.postgresql.org/docs/current/errcodes-appendix.html).
const (
	sqlstateFeatureNotSupported = "0A000"
	sqlstateUndefinedFunction   = "42883"
)

// NotifyProbeResult captures whether the backend supports LISTEN/NOTIFY and a
// short human-readable reason when it does not.
type NotifyProbeResult struct {
	Supported bool
	// Reason is empty when Supported is true. When Supported is false it
	// contains a short tag suitable for logging (for example
	// "feature_not_supported", "pg_notify_undefined", "crdb_unimplemented",
	// "timeout after retry", or "probe error: ...").
	Reason string
}

// ProbeNotifySupport runs a single round-trip LISTEN/pg_notify/WaitForNotification
// against pool and reports whether the backend supports LISTEN/NOTIFY.
//
// Procedure:
//  1. Acquire a dedicated connection.
//  2. Defensive UNLISTEN *, then LISTEN __dovetail_notify_probe.
//  3. SELECT pg_notify('__dovetail_notify_probe', 'ping').
//  4. WaitForNotification with timeout (default 500ms when zero).
//
// Classification (in order):
//   - 0A000 (feature_not_supported) on LISTEN or pg_notify -> Supported=false,
//     "feature_not_supported".
//   - 42883 (undefined_function) on pg_notify -> Supported=false,
//     "pg_notify_undefined".
//   - Any error message containing the substring "unimplemented" (e.g.
//     CockroachDB returns this when LISTEN is rejected) -> Supported=false,
//     "crdb_unimplemented".
//   - context.DeadlineExceeded on WaitForNotification: probe is retried once;
//     if the retry also times out, Supported=false, "timeout after retry".
//   - Any other error -> Supported=false with a descriptive Reason.
//
// On success Supported=true, Reason="".
//
// ProbeNotifySupport never panics and always releases its connection. The
// supplied ctx bounds the whole probe; pass a context that is cancelled when
// the caller is shutting down.
func ProbeNotifySupport(ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) NotifyProbeResult {
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}

	// We allow one retry on a pure WaitForNotification timeout. Any other
	// classification short-circuits.
	for attempt := 0; attempt < 2; attempt++ {
		res, retryable := probeOnce(ctx, pool, timeout)
		if !retryable {
			return res
		}
		// Retryable timeout — try once more.
		if ctx.Err() != nil {
			return res
		}
	}
	return NotifyProbeResult{Supported: false, Reason: "timeout after retry"}
}

// probeOnce performs a single probe attempt. The bool return indicates whether
// the caller should retry on DeadlineExceeded.
func probeOnce(ctx context.Context, pool *pgxpool.Pool, timeout time.Duration) (NotifyProbeResult, bool) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return NotifyProbeResult{Supported: false, Reason: fmt.Sprintf("probe error: acquire: %v", err)}, false
	}
	defer conn.Release()

	// Defensive cleanup; ignore errors here.
	_, _ = conn.Exec(ctx, "UNLISTEN *")
	defer func() {
		// Best-effort release: explicitly UNLISTEN before returning the
		// connection to the pool so a future probe on this conn is clean.
		_, _ = conn.Exec(ctx, "UNLISTEN *")
	}()

	if _, err := conn.Exec(ctx, fmt.Sprintf("LISTEN %s", probeChannel)); err != nil { //nolint:perfsprint
		return classifyProbeErr(err), false
	}

	if _, err := conn.Exec(ctx, "SELECT pg_notify($1, $2)", probeChannel, "ping"); err != nil {
		return classifyProbeErr(err), false
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if _, err := conn.Conn().WaitForNotification(waitCtx); err != nil {
		// Distinguish probe timeout (retryable) from other failures.
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return NotifyProbeResult{Supported: false, Reason: "timeout"}, true
		}
		return classifyProbeErr(err), false
	}

	return NotifyProbeResult{Supported: true}, false
}

// classifyProbeErr inspects err and returns a NotifyProbeResult with a stable
// Reason tag.
func classifyProbeErr(err error) NotifyProbeResult {
	if err == nil {
		return NotifyProbeResult{Supported: true}
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case sqlstateFeatureNotSupported:
			return NotifyProbeResult{Supported: false, Reason: "feature_not_supported"}
		case sqlstateUndefinedFunction:
			return NotifyProbeResult{Supported: false, Reason: "pg_notify_undefined"}
		}
	}

	// CockroachDB historically returns a generic error whose message contains
	// "unimplemented" rather than a recognised SQLSTATE.
	if strings.Contains(strings.ToLower(err.Error()), "unimplemented") {
		return NotifyProbeResult{Supported: false, Reason: "crdb_unimplemented"}
	}

	return NotifyProbeResult{Supported: false, Reason: fmt.Sprintf("probe error: %v", err)}
}
