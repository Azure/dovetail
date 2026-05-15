// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/pkg/logger"
)

// Notifier abstracts cross-instance wake-up signalling between Dovetail nodes
// sharing a PostgreSQL backend. There are two implementations:
//
//   - pgNotifier uses PostgreSQL LISTEN / pg_notify (preferred when the backend
//     supports it).
//   - pollNotifier ignores Broadcast and synthesizes wake-ups by ticking on a
//     fixed cadence (used when the backend does not support LISTEN/NOTIFY,
//     e.g. CockroachDB or YugabyteDB).
//
// Contract:
//
//   - Listen BLOCKS until the supplied context is cancelled. The caller is
//     responsible for running it on a goroutine and tracking its lifetime with
//     a sync.WaitGroup. Listen returns nil on context cancellation; a non-nil
//     return indicates an unrecoverable misconfiguration.
//   - onWake is invoked INLINE on the listener goroutine. It must not block.
//   - Broadcast performs a single best-effort SQL round-trip with no retry on
//     pgNotifier; on pollNotifier it is a no-op that returns nil.
//   - SupportsNotify reports whether Broadcast actually attempts I/O.
//
// pgNotifier preserves the existing per-site reconnect behaviour: each call to
// Listen acquires a dedicated *pgxpool.Conn, issues LISTEN, and reconnects with
// a configurable delay on error until the context is cancelled.
type Notifier interface {
	// Broadcast sends a notification on the given channel with the supplied
	// payload. The semantics differ per implementation; see Notifier doc.
	Broadcast(ctx context.Context, channel, payload string) error

	// Listen blocks until ctx is cancelled, invoking onWake inline for each
	// wake-up event. payload is the pg_notify payload for pgNotifier; for
	// pollNotifier payload is always the empty string.
	Listen(ctx context.Context, channel string, onWake func(payload string)) error

	// SupportsNotify reports whether Broadcast performs real cross-instance
	// I/O. Returns false for pollNotifier.
	SupportsNotify() bool
}

// pgNotifier uses PostgreSQL LISTEN/pg_notify to propagate wake-ups between
// instances sharing a backend.
type pgNotifier struct {
	pool *pgxpool.Pool

	// retryDelay is the back-off applied between reconnect attempts in
	// Listen when the dedicated connection or LISTEN fails. Defaults to
	// one second when zero.
	retryDelay time.Duration
}

// NewPGNotifier returns a Notifier backed by PostgreSQL LISTEN/pg_notify.
// pool must be non-nil; passing nil is a programming error and will panic
// when Broadcast or Listen is invoked.
func NewPGNotifier(pool *pgxpool.Pool) Notifier {
	return &pgNotifier{pool: pool, retryDelay: time.Second}
}

// Broadcast issues `SELECT pg_notify(channel, payload)` against the pool with
// no retry. Errors are returned to the caller (current call-sites log and
// continue).
func (p *pgNotifier) Broadcast(ctx context.Context, channel, payload string) error {
	_, err := p.pool.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, payload)
	return err
}

// Listen acquires a dedicated connection, issues `LISTEN <channel>`, and
// invokes onWake inline for each notification until ctx is cancelled. On
// connection or LISTEN errors the connection is released and a new one is
// acquired after retryDelay. Returns nil on context cancellation.
func (p *pgNotifier) Listen(ctx context.Context, channel string, onWake func(payload string)) error {
	delay := p.retryDelay
	if delay <= 0 {
		delay = time.Second
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		conn, err := p.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			logger.Warn("pgNotifier: failed to acquire connection",
				"channel", channel, "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
				continue
			}
		}

		// Defensive cleanup of any pre-existing subscriptions on this
		// pooled connection.
		_, _ = conn.Exec(ctx, "UNLISTEN *")

		if _, err := conn.Exec(ctx, "LISTEN "+quoteIdentifier(channel)); err != nil {
			conn.Release()
			if ctx.Err() != nil {
				return nil
			}
			logger.Warn("pgNotifier: failed to LISTEN",
				"channel", channel, "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
				continue
			}
		}

		logger.Debug("pgNotifier: listening", "channel", channel)

		// Inner loop: receive notifications until error or ctx cancel.
		for {
			notification, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				conn.Release()
				if ctx.Err() != nil {
					return nil
				}
				logger.Warn("pgNotifier: notification error, reconnecting",
					"channel", channel, "error", err)
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(delay):
				}
				break // outer loop reconnects
			}

			if notification.Channel != channel {
				continue
			}

			onWake(notification.Payload)
		}
	}
}

func (p *pgNotifier) SupportsNotify() bool { return true }

// pollNotifier ignores Broadcast and emits synthetic empty-payload wake-ups on
// a fixed interval. Used when the backend does not support LISTEN/NOTIFY.
type pollNotifier struct {
	interval time.Duration
}

// NewPollNotifier returns a Notifier that ticks every interval, invoking
// onWake("") on each tick. Broadcast is a no-op that returns nil.
func NewPollNotifier(interval time.Duration) Notifier {
	if interval <= 0 {
		interval = time.Second
	}
	return &pollNotifier{interval: interval}
}

// Broadcast is a no-op; pollNotifier does not perform cross-instance signalling.
// Callers should not treat a nil return as delivery confirmation.
func (p *pollNotifier) Broadcast(ctx context.Context, channel, payload string) error {
	return nil
}

// Listen ticks every p.interval and invokes onWake("") on each tick until ctx
// is cancelled. Returns nil on context cancellation.
func (p *pollNotifier) Listen(ctx context.Context, channel string, onWake func(payload string)) error {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	logger.Debug("pollNotifier: polling", "channel", channel, "interval", p.interval)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			onWake("")
		}
	}
}

func (p *pollNotifier) SupportsNotify() bool { return false }

// quoteIdentifier returns a double-quoted SQL identifier, escaping embedded
// double quotes. Used to safely interpolate channel names into LISTEN
// statements (pgx does not bind LISTEN arguments).
func quoteIdentifier(name string) string {
	out := make([]byte, 0, len(name)+2)
	out = append(out, '"')
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '"' {
			out = append(out, '"', '"')
		} else {
			out = append(out, c)
		}
	}
	out = append(out, '"')
	return string(out)
}

// Compile-time interface assertions.
var (
	_ Notifier = (*pgNotifier)(nil)
	_ Notifier = (*pollNotifier)(nil)
)
