// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const (
	operationTimeout = 5 * time.Second
	caseTimeout      = 60 * time.Second
	lockTimeout      = 150 * time.Millisecond
	idleTimeout      = 500 * time.Millisecond
)

type configuration struct {
	connection *pgx.ConnConfig
	engine     string
}

func configurationFromEnv(t *testing.T) configuration {
	t.Helper()
	if testing.Short() {
		t.Skip("external revision-fence contract disabled in short mode")
	}
	dsn, engine := os.Getenv("DOVETAIL_REVISION_FENCE_DSN"), os.Getenv("DOVETAIL_REVISION_FENCE_ENGINE")
	if dsn == "" && engine == "" {
		t.Skip("set both DOVETAIL_REVISION_FENCE_DSN and DOVETAIL_REVISION_FENCE_ENGINE")
	}
	require.True(t, dsn != "" && engine != "", "both revision-fence environment variables are required")
	switch engine {
	case "postgres", "citus", "cockroach", "yugabyte":
	default:
		t.Fatal("invalid DOVETAIL_REVISION_FENCE_ENGINE; expected postgres|citus|cockroach|yugabyte")
	}
	connection, err := pgx.ParseConfig(dsn)
	// Neither parser nor connection errors may expose the DSN or credentials.
	require.True(t, err == nil, "invalid DOVETAIL_REVISION_FENCE_DSN (details redacted)")
	connection.ConnectTimeout = operationTimeout
	return configuration{connection: connection, engine: engine}
}

var sqlStatePattern = regexp.MustCompile(`^[0-9A-Z]{5}$`)

type oldErrorEvent struct {
	Sequence                    uint64
	ReceiptUTC                  time.Time
	Code, Severity, Role, Phase string
}

type oldErrorRecorder struct {
	mu               sync.Mutex
	sequence         uint64
	phase            string
	firstFatal, last oldErrorEvent
}

func (r *oldErrorRecorder) setPhase(phase string) {
	switch phase {
	case "connect", "begin", "guard", "mutation", "activity", "commit", "cleanup":
	default:
		phase = "unknown"
	}
	r.mu.Lock()
	r.phase = phase
	r.mu.Unlock()
}

func (r *oldErrorRecorder) wrap(previous pgconn.PgErrorHandler) pgconn.PgErrorHandler {
	return func(conn *pgconn.PgConn, pgErr *pgconn.PgError) bool {
		r.mu.Lock()
		r.sequence++
		event := oldErrorEvent{Sequence: r.sequence, ReceiptUTC: time.Now().UTC(), Role: "old", Phase: r.phase}
		if event.Phase == "" {
			event.Phase = "unknown"
		}
		if sqlStatePattern.MatchString(pgErr.Code) {
			event.Code = pgErr.Code
		}
		switch severity := strings.ToUpper(pgErr.Severity); severity {
		case "DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC":
			event.Severity = severity
		default:
			event.Severity = "UNKNOWN"
		}
		r.last = event
		if event.Severity == "FATAL" && r.firstFatal.Sequence == 0 {
			r.firstFatal = event
		}
		r.mu.Unlock()
		// Never retain pgErr, log, or perform connection operations here. The
		// original handler runs exactly once with original arguments, outside mu.
		if previous != nil {
			return previous(conn, pgErr)
		}
		return !strings.EqualFold(pgErr.Severity, "FATAL")
	}
}

func (r *oldErrorRecorder) snapshot() []oldErrorEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var events []oldErrorEvent
	if r.firstFatal.Sequence != 0 && r.firstFatal.Sequence != r.last.Sequence {
		events = append(events, r.firstFatal)
	}
	if r.last.Sequence != 0 {
		events = append(events, r.last)
	}
	return events
}

var credentialIndicatorPattern = regexp.MustCompile(`(?i)([a-z][a-z0-9+.-]*://|password|passwd|pwd\s*[:=])`)

func takeoverDiagnostic(enabled, engine, mode, policy, scenario string, err error) string {
	if enabled != "1" || engine != "yugabyte" || mode != "real_update" || policy != "default" ||
		scenario != "TestRevisionFenceContract/real_update/default/RetainedGuardMutationDelayed" {
		return ""
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return ""
	}
	message := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(pgErr.Message, " "))
	message = strings.Join(strings.Fields(message), " ")
	// Conservatively suppress the entire message rather than risk retaining
	// part of a URI or password value. This is not a general secrets scrubber.
	if credentialIndicatorPattern.MatchString(message) {
		message = "[redacted credential indicator]"
	}
	if len(message) > 512 {
		message = message[:512]
		for !utf8.ValidString(message) {
			message = message[:len(message)-1]
		}
	}
	return message
}

func sqlState(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && sqlStatePattern.MatchString(pgErr.Code) {
		return pgErr.Code
	}
	return ""
}

type commitEvidence struct {
	ChainTypes                                     []string
	SQLState                                       string
	EOF, UnexpectedEOF, Canceled, DeadlineExceeded bool
	CommitRollback, NetTimeout                     bool
	ContextCanceled, ContextDeadlineExceeded       bool
	ConnIsClosed                                   bool
	TxStatus                                       byte
}

// This is diagnostic evidence only, never a substitute for outcome assertions.
func captureCommitEvidence(ctx context.Context, err error, closed bool, status byte) commitEvidence {
	evidence := commitEvidence{
		SQLState: sqlState(err), EOF: errors.Is(err, io.EOF), UnexpectedEOF: errors.Is(err, io.ErrUnexpectedEOF),
		Canceled: errors.Is(err, context.Canceled), DeadlineExceeded: errors.Is(err, context.DeadlineExceeded),
		CommitRollback:  errors.Is(err, pgx.ErrTxCommitRollback),
		ContextCanceled: errors.Is(ctx.Err(), context.Canceled), ContextDeadlineExceeded: errors.Is(ctx.Err(), context.DeadlineExceeded),
		ConnIsClosed: closed, TxStatus: status,
	}
	if netErr, ok := errors.AsType[net.Error](err); ok {
		evidence.NetTimeout = netErr.Timeout()
	}
	for current := err; current != nil && len(evidence.ChainTypes) < 8; current = errors.Unwrap(current) {
		// %T records types only, never Error(), server messages, or addresses.
		evidence.ChainTypes = append(evidence.ChainTypes, fmt.Sprintf("%T", current))
	}
	return evidence
}

func safeError(err error) error {
	if err == nil {
		return nil
	}
	if code := sqlState(err); code != "" {
		return fmt.Errorf("database SQLSTATE=%s (details redacted)", code)
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return errors.New("INDETERMINATE: client context expired")
	case errors.Is(err, pgx.ErrTxCommitRollback):
		return errors.New("transaction commit returned rollback")
	case errors.Is(err, pgx.ErrNoRows):
		return errors.New("no rows")
	default:
		return errors.New("INDETERMINATE: transport/client error (details redacted)")
	}
}

type querier interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type fixture struct {
	t                       *testing.T
	ctx                     context.Context
	engine, version, mode   string
	policy, schema          string
	isolation               string
	old, takeover, observer *pgx.Conn
	heartbeat               *pgx.Conn
	connections             []*pgx.Conn
	transactions            []pgx.Tx
	created                 bool
	oldErrors               oldErrorRecorder
	oldOperation            func(string)
	applications            [4]string
}

func newFixture(t *testing.T, cfg configuration, mode, policy string) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), caseTimeout)
	f := &fixture{t: t, ctx: ctx, engine: cfg.engine, mode: mode, policy: policy}
	var id [16]byte
	_, err := rand.Read(id[:])
	require.NoError(t, safeError(err), "schema UUID")
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	f.schema = fmt.Sprintf("revision_fence_%x_%x_%x_%x_%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
	t.Cleanup(func() {
		defer cancel()
		f.oldErrors.setPhase("cleanup")
		// No workers exist. Finish all case sessions before opening a fresh cleanup
		// session: the observer may have been closed by an earlier query deadline.
		for i := len(f.transactions) - 1; i >= 0; i-- {
			tx := f.transactions[i]
			if tx.Conn().IsClosed() {
				continue // Server-terminated sessions cannot be rolled back by the client.
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), operationTimeout)
			f.noteOldOperation(tx, "cleanup_rollback")
			err := tx.Rollback(cleanupCtx)
			cleanupCancel()
			if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
				t.Errorf("cleanup rollback: %v", safeError(err))
			}
		}
		for _, conn := range f.connections {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), operationTimeout)
			f.noteOldOperation(conn, "cleanup_close")
			err := conn.Close(cleanupCtx)
			cleanupCancel()
			if err != nil {
				t.Errorf("cleanup connection: %v", safeError(err))
			}
		}
		if f.created {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), operationTimeout)
			conn, err := pgx.ConnectConfig(cleanupCtx, cfg.connection.Copy())
			cleanupCancel()
			if err != nil {
				t.Errorf("connect fresh schema cleanup session: %v", safeError(err))
				return
			}
			cleanupCtx, cleanupCancel = context.WithTimeout(context.Background(), operationTimeout)
			_, err = conn.Exec(cleanupCtx, "DROP SCHEMA "+pgx.Identifier{f.schema}.Sanitize()+" CASCADE")
			cleanupCancel()
			if err != nil {
				t.Errorf("cleanup owned schema: %v", safeError(err))
			}
			cleanupCtx, cleanupCancel = context.WithTimeout(context.Background(), operationTimeout)
			err = conn.Close(cleanupCtx)
			cleanupCancel()
			if err != nil {
				t.Errorf("close schema cleanup session: %v", safeError(err))
			}
		}
	})
	for i := range 4 {
		connectCtx, connectCancel := context.WithTimeout(ctx, operationTimeout)
		connection := cfg.connection.Copy()
		role := []string{"old", "takeover", "observer", "heartbeat"}[i]
		f.applications[i] = fmt.Sprintf("rf_%x_%s", id, role)
		connection.RuntimeParams["application_name"] = f.applications[i]
		if i == 0 {
			f.oldErrors.setPhase("connect")
			connection.OnPgError = f.oldErrors.wrap(connection.OnPgError)
		}
		conn, err := pgx.ConnectConfig(connectCtx, connection)
		connectCancel()
		f.must(err, "connect dedicated session")
		f.connections = append(f.connections, conn)
	}
	f.old, f.takeover, f.observer, f.heartbeat = f.connections[0], f.connections[1], f.connections[2], f.connections[3]
	f.must(f.scan(f.observer, "SELECT version()", nil, &f.version), "engine version")
	version := strings.ToLower(f.version)
	observed := "postgres"
	switch {
	case strings.Contains(version, "cockroach"):
		observed = "cockroach"
	case strings.Contains(version, "yugabyte"), strings.Contains(version, "-yb-"):
		observed = "yugabyte"
	default:
		require.Contains(t, version, "postgresql", "unrecognized database identity")
	}
	var citusVersion string
	err = f.scan(f.observer, "SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'citus'", nil, &citusVersion)
	if !errors.Is(err, pgx.ErrNoRows) {
		f.must(err, "inspect Citus extension (never create it)")
		require.Equal(t, "postgres", observed, "inconsistent engine identity")
		observed = "citus"
	}
	require.Equal(t, cfg.engine, observed, "explicit engine/version mismatch")
	t.Logf("engine=%s version=%q citus_extension=%q guard=%s isolation_policy=%s", f.engine, f.version, citusVersion, mode, policy)
	for i, conn := range f.connections {
		// These are read-only observations, not attempts to strengthen locking.
		settings := []string{"transaction_timeout"}
		if f.engine == "cockroach" {
			settings = append(settings, "enable_shared_locking", "enable_durable_locking_for_serializable", "enable_implicit_select_for_update")
		}
		if f.engine == "yugabyte" {
			settings = append(settings, "yb_enable_read_committed_isolation", "yb_enable_docdb_wait_queues")
		}
		for _, setting := range settings {
			var value string
			err := f.scan(conn, "SHOW "+pgx.Identifier{setting}.Sanitize(), nil, &value)
			if sqlState(err) == "42704" {
				t.Logf("session=%d optional_setting=%s capability=ABSENT", i, setting)
				continue
			}
			f.must(err, "optional setting introspection")
			t.Logf("session=%d optional_setting=%s observed=%q enforced_by_test=false", i, setting, value)
		}
	}
	f.mustExec(f.observer, "CREATE SCHEMA "+pgx.Identifier{f.schema}.Sanitize())
	f.created = true
	var ownedByCurrentUser bool
	f.must(f.scan(f.observer, "SELECT r.rolname = CURRENT_USER FROM pg_catalog.pg_namespace AS n JOIN pg_catalog.pg_roles AS r ON r.oid = n.nspowner WHERE n.nspname = $1", []any{f.schema}, &ownedByCurrentUser), "verify created schema ownership")
	require.True(t, ownedByCurrentUser, "created schema must be owned by CURRENT_USER")
	f.mustExec(f.observer, "CREATE TABLE "+f.table("fence")+" (slot INT PRIMARY KEY, epoch BIGINT NOT NULL, owner TEXT NOT NULL, conflict_counter BIGINT NOT NULL)")
	f.mustExec(f.observer, "CREATE TABLE "+f.table("mutations")+" (key TEXT PRIMARY KEY, epoch BIGINT NOT NULL, owner TEXT NOT NULL, value TEXT NOT NULL)")
	f.mustExec(f.observer, "CREATE TABLE "+f.table("heartbeat")+" (slot INT PRIMARY KEY, epoch BIGINT NOT NULL, owner TEXT NOT NULL, beat_counter BIGINT NOT NULL)")
	f.mustExec(f.observer, "INSERT INTO "+f.table("fence")+" VALUES (1, 1, 'old', 0)")
	f.mustExec(f.observer, "INSERT INTO "+f.table("heartbeat")+" VALUES (1, 1, 'old', 0)")
	return f
}

func (f *fixture) table(name string) string {
	return pgx.Identifier{f.schema, name}.Sanitize()
}

func (f *fixture) must(err error, operation string) {
	f.t.Helper()
	require.NoError(f.t, safeError(err), operation)
}

func (f *fixture) scan(q querier, sql string, args []any, dest ...any) error {
	return f.scanContext(f.ctx, q, sql, args, dest...)
}

func (f *fixture) scanContext(parent context.Context, q querier, sql string, args []any, dest ...any) error {
	ctx, cancel := operationContext(parent)
	defer cancel()
	f.noteOldOperation(q, "query")
	return q.QueryRow(ctx, sql, args...).Scan(dest...)
}

// The lifetime schedule observes actual old-session call sites, including cleanup.
func (f *fixture) noteOldOperation(q querier, operation string) {
	if f.oldOperation == nil {
		return
	}
	var conn *pgx.Conn
	switch q := q.(type) {
	case *pgx.Conn:
		conn = q
	case pgx.Tx:
		conn = q.Conn()
	}
	if conn == f.old {
		f.oldOperation(operation)
	}
}

func (f *fixture) exec(q querier, sql string, args ...any) error {
	return f.execContext(f.ctx, q, sql, args...)
}

func operationContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, operationTimeout)
}

func (f *fixture) execContext(parent context.Context, q querier, sql string, args ...any) error {
	ctx, cancel := operationContext(parent)
	defer cancel()
	f.noteOldOperation(q, "exec")
	_, err := q.Exec(ctx, sql, args...)
	return err
}

func (f *fixture) mustExec(q querier, sql string, args ...any) {
	f.t.Helper()
	f.must(f.exec(q, sql, args...), "execute contract SQL")
}

func parseTimeoutSetting(value string) (time.Duration, error) {
	value = strings.TrimSpace(value)
	digitsOnly := value != ""
	for _, char := range value {
		if char < '0' || char > '9' {
			digitsOnly = false
			break
		}
	}
	if digitsOnly {
		// PostgreSQL-compatible SHOW may report timeout values in bare milliseconds.
		value += "ms"
	}
	duration, err := time.ParseDuration(value)
	if err != nil || strings.HasPrefix(value, "-") || duration < 0 {
		return 0, errors.New("invalid timeout setting (details redacted)")
	}
	return duration, nil
}

func (f *fixture) setting(q querier, name, value string, local bool) {
	f.t.Helper()
	f.settingContext(f.ctx, q, name, value, local)
}

func (f *fixture) settingContext(parent context.Context, q querier, name, value string, local bool) {
	f.t.Helper()
	scope := ""
	if local {
		scope = "LOCAL "
	}
	// Names and values are harness constants, never DSN/user input.
	f.must(f.execContext(parent, q, "SET "+scope+pgx.Identifier{name}.Sanitize()+" = '"+value+"'"), "INDETERMINATE: required timeout setting")
	var observed string
	f.must(f.scanContext(parent, q, "SHOW "+pgx.Identifier{name}.Sanitize(), nil, &observed), "verify required timeout setting")
	actual, err := parseTimeoutSetting(observed)
	f.must(err, "INDETERMINATE: timeout setting duration")
	// Only log the server value after validating its numeric/duration grammar.
	f.t.Logf("SETTING name=%s observed=%q normalized=%s", name, strings.TrimSpace(observed), actual)
	expected, err := time.ParseDuration(value)
	f.must(err, "harness timeout constant")
	require.Equal(f.t, expected, actual, "INDETERMINATE: server timeout was not applied exactly")
	f.t.Logf("required_setting=%s verified=%s local=%t", name, actual, local)
}

func (f *fixture) begin(conn *pgx.Conn) pgx.Tx {
	f.t.Helper()
	return f.beginContext(f.ctx, conn)
}

func (f *fixture) beginContext(parent context.Context, conn *pgx.Conn) pgx.Tx {
	f.t.Helper()
	if conn == f.old {
		f.oldErrors.setPhase("begin")
	}
	opts := pgx.TxOptions{}
	if f.policy == "read_committed" {
		opts.IsoLevel = pgx.ReadCommitted
	}
	ctx, cancel := operationContext(parent)
	f.noteOldOperation(conn, "begin")
	tx, err := conn.BeginTx(ctx, opts)
	cancel()
	f.must(err, "begin transaction")
	f.transactions = append(f.transactions, tx)
	var isolation string
	f.must(f.scanContext(parent, tx, "SHOW transaction_isolation", nil, &isolation), "actual transaction isolation")
	f.isolation = isolation
	f.t.Logf("transaction_session=%d isolation_policy=%s observed_isolation=%q (label is not semantic proof)", conn.PgConn().PID(), f.policy, isolation)
	f.settingContext(parent, tx, "lock_timeout", lockTimeout.String(), true)
	f.settingContext(parent, tx, "statement_timeout", "2s", true)
	return tx
}

func (f *fixture) commit(tx pgx.Tx) error {
	return f.commitContext(f.ctx, tx)
}

func (f *fixture) commitContext(parent context.Context, tx pgx.Tx) error {
	ctx, cancel := operationContext(parent)
	defer cancel()
	if tx.Conn() == f.old {
		f.oldErrors.setPhase("commit")
	}
	f.noteOldOperation(tx, "commit")
	err := tx.Commit(ctx)
	evidence := captureCommitEvidence(ctx, err, tx.Conn().IsClosed(), tx.Conn().PgConn().TxStatus())
	if tx.Conn() == f.old {
		events := f.oldErrors.snapshot()
		f.t.Logf("old_commit_callback_snapshot events=%+v timestamps=client_receipt_not_server_occurrence cause_not_inferred=true no_callback=%t", events, len(events) == 0)
	}
	f.t.Logf("commit_return evidence=%+v", evidence)
	return err
}

func (f *fixture) rollback(tx pgx.Tx) {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, operationTimeout)
	defer cancel()
	f.noteOldOperation(tx, "rollback")
	err := tx.Rollback(ctx)
	if !errors.Is(err, pgx.ErrTxClosed) {
		f.must(err, "rollback transaction")
	}
}

func (f *fixture) guard(tx pgx.Tx, epoch int64, owner string) (bool, error) {
	if tx.Conn() == f.old {
		f.oldErrors.setPhase("guard")
	}
	var capturedEpoch int64
	var capturedOwner string
	sql := "SELECT epoch, owner FROM " + f.table("fence") + " WHERE slot = 1 FOR SHARE"
	var args []any
	if f.mode == "real_update" {
		sql = "UPDATE " + f.table("fence") + " SET conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = $1 AND owner = $2 RETURNING epoch, owner"
		args = []any{epoch, owner}
	}
	err := f.scan(tx, sql, args, &capturedEpoch, &capturedOwner)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return capturedEpoch == epoch && capturedOwner == owner, nil
}

func (f *fixture) requireGuard(tx pgx.Tx, epoch int64, owner string) {
	f.t.Helper()
	accepted, err := f.guard(tx, epoch, owner)
	f.must(err, "guard captured token")
	require.True(f.t, accepted, "expected guard to accept current epoch/owner")
}

func (f *fixture) mutation(tx pgx.Tx, key string, epoch int64, owner string) error {
	if tx.Conn() == f.old {
		f.oldErrors.setPhase("mutation")
	}
	return f.exec(tx, "INSERT INTO "+f.table("mutations")+" (key, epoch, owner, value) VALUES ($1, $2, $3, 'payload')", key, epoch, owner)
}

// takeoverAttempt returns success only after Commit, never merely RETURNING.
func (f *fixture) takeoverAttempt(tx pgx.Tx) error {
	var epoch int64
	var owner string
	err := f.scan(tx, "UPDATE "+f.table("fence")+" SET epoch = epoch + 1, owner = 'new', conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = 1 AND owner = 'old' RETURNING epoch, owner", nil, &epoch, &owner)
	if err != nil {
		return f.takeoverQueryError(err)
	}
	require.Equal(f.t, int64(2), epoch, "takeover must return exactly the next epoch")
	require.Equal(f.t, "new", owner)
	return f.commit(tx)
}

func (f *fixture) takeoverQueryError(err error) error {
	message := takeoverDiagnostic(os.Getenv("DOVETAIL_REVISION_FENCE_DIAGNOSTICS"), f.engine, f.mode, f.policy, f.t.Name(), err)
	if message != "" {
		f.t.Logf("OPT_IN_SYNTHETIC_FIXTURE takeover_update_message=%q SQLSTATE=%s diagnostic_only=true", message, sqlState(err))
	}
	return err
}

func (f *fixture) observe(oldCount int) {
	f.t.Helper()
	// Autocommit reads on a separate session, never the writer's snapshot.
	var epoch int64
	var owner string
	f.must(f.scan(f.observer, "SELECT epoch, owner FROM "+f.table("fence")+" WHERE slot = 1", nil, &epoch, &owner), "observe committed fence")
	require.Equal(f.t, int64(2), epoch)
	require.Equal(f.t, "new", owner)
	var count int
	f.must(f.scan(f.observer, "SELECT count(*) FROM "+f.table("mutations")+" WHERE epoch = 1 OR owner = 'old'", nil, &count), "observe committed old mutations")
	require.Equal(f.t, oldCount, count, "UNSAFE: unexpected committed old mutations")
}

func (f *fixture) newWriter(oldCount int) {
	f.t.Helper()
	tx := f.begin(f.takeover)
	f.requireGuard(tx, 2, "new")
	f.must(f.mutation(tx, "new-distinct-key", 2, "new"), "new-term distinct-key mutation")
	f.must(f.commit(tx), "commit new-term writer")
	f.observe(oldCount)
	var epoch int64
	var owner, value string
	f.must(f.scan(f.observer, "SELECT epoch, owner, value FROM "+f.table("mutations")+" WHERE key = 'new-distinct-key'", nil, &epoch, &owner, &value), "observe committed new-term mutation")
	require.Equal(f.t, int64(2), epoch)
	require.Equal(f.t, "new", owner)
	require.Equal(f.t, "payload", value)
}

func (f *fixture) passed() {
	f.t.Helper()
	qualification := "QUALIFIED_SINGLE_NODE"
	if f.engine == "citus" {
		qualification = "COORDINATOR_LOCAL"
	}
	f.t.Logf("%s engine=%s version=%q guard=%s isolation_policy=%s observed_isolation=%q scenario=%s passed", qualification, f.engine, f.version, f.mode, f.policy, f.isolation, f.t.Name())
}

func optionalShareUnsupported(engine string, err error) bool {
	if engine != "cockroach" && engine != "yugabyte" {
		return false
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || pgErr.Code != "0A000" {
		return false
	}
	// Inspect only for this known capability error; never print server text.
	message := strings.ToLower(pgErr.Message)
	share := strings.Contains(message, "for share") || strings.Contains(message, "shared locking")
	unsupported := strings.Contains(message, "not supported") || strings.Contains(message, "unsupported") || strings.Contains(message, "disabled") || strings.Contains(message, "not enabled")
	return share && unsupported
}
