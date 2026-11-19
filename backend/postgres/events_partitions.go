// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

// The range-partitioned kv_events layout.
//
// kv_events is PARTITION BY LIST (tier) with two partitions:
//
//   - kv_events_live (tier = 0), itself PARTITION BY RANGE (revision): new
//     events take the column default tier = 0 and land in the tier-0 leaf
//     that covers their revision. The leaves are contiguous from the lowest
//     one (MINVALUE until partitions are retired) up to the horizon, the
//     exclusive upper bound recorded in kv_events_partition_state, and are
//     created ahead of writes.
//   - kv_events_retained (tier = 1): the events compaction keeps once whole
//     tier-0 leaves are retired.
//
// Tier leads the partitioning, so a query must not leave it to the range
// level: with a single-level RANGE (tier, revision) key nothing constrains
// tier, and no predicate on revision alone prunes. Here the list level
// always keeps both of its partitions, and a predicate on revision prunes
// the tier-0 leaves, so a revision-bounded query reads its leaves and the
// retained partition. Lookups by event_id carry the event's revision for
// that reason: kv_latest.revision for a key's latest event, and
// kv_events.prev_revision, written with prev_event_id, for an event's
// previous value. A lookup then reads one tier-0 leaf and the retained
// partition, whatever the number of leaves.
//
// There is no DEFAULT partition: it would forbid DETACH CONCURRENTLY and make
// every ATTACH scan it.
//
// A leaf is created with CREATE TABLE ... (LIKE kv_events_live) and ATTACH
// PARTITION, which lock kv_events_live only in SHARE UPDATE EXCLUSIVE mode,
// so creating one never blocks reads or writes. LIKE does not copy the
// identity of event_id: PostgreSQL 17 and later reject attaching a table with
// its own identity column and give the partition the parent's identity
// instead. Every insert goes through kv_events, which assigns event_id from
// its sequence on every version.
//
// The PRIMARY KEY must contain both levels' partition keys, so it is
// (revision, event_id, tier). It also serves lookups by revision, and (key,
// revision) serves lookups by key, so the layout has neither
// kv_events_revision_idx nor kv_events_key_idx. Nor has it
// kv_events_event_id_idx: every lookup by event_id carries the event's
// revision (above) and probes the primary key, and every insert would
// otherwise maintain a second B-tree on an ever-increasing key, whose
// rightmost leaf, like the primary key's, all concurrent writers contend on.
const (
	kvEventsLayoutRangePartitioned kvEventsLayout = "range-partitioned"

	// kvEventsRangeMinServerVersion is the oldest server_version_num a new
	// database gets the range layout on; older vanilla servers get the hash
	// layout.
	kvEventsRangeMinServerVersion = 160000

	// kvEventsRangeMinWidth is the narrowest tier-0 partition, in revisions,
	// and the width of the partitions schema creation makes.
	kvEventsRangeMinWidth int64 = 1 << 20
	// kvEventsRangeMaxWidth is the widest tier-0 partition, in revisions.
	kvEventsRangeMaxWidth int64 = 1 << 31
	// kvEventsRangeInitialPartitions is how many tier-0 partitions a new
	// database starts with: enough for a lead of two widths over the first
	// reservation.
	kvEventsRangeInitialPartitions = 3

	// kvEventsPartitionLockTimeout bounds how long creating a partition waits
	// for its locks, so a VACUUM or ANALYZE of kv_events, which conflicts
	// with ATTACH, delays it instead of queueing it indefinitely.
	kvEventsPartitionLockTimeout = 2 * time.Second

	// kvEventsLayoutEnv selects the layout of a new database. It is a test
	// escape hatch, not a user option: "hash" keeps the hash layout on
	// PostgreSQL 16 and later. An existing kv_events keeps its layout.
	kvEventsLayoutEnv = "DOVETAIL_KV_EVENTS_LAYOUT"

	kvEventsLivePartition     = "kv_events_live"
	kvEventsRetainedPartition = "kv_events_retained"
	kvEventsPartitionState    = "kv_events_partition_state"
	kvEventsPartitionLog      = "kv_events_partition_log"

	// kvEventsRangeReloptions are the storage parameters of each partition,
	// as on the hash layout's partitions.
	kvEventsRangeReloptions = `autovacuum_vacuum_scale_factor = 0.01, autovacuum_analyze_scale_factor = 0.01, toast_tuple_target = 8160`
)

// rangeSchemaTables are the tables only the range layout has.
var rangeSchemaTables = []string{kvEventsPartitionState, kvEventsPartitionLog}

// errKVEventsHorizonMoved reports that the horizon changed while a partition
// was being created: another process created it first.
var errKVEventsHorizonMoved = errors.New("kv_events horizon moved during partition creation")

// kvEventsPartitionHookKey keys a test hook in a context: a
// func(ctx context.Context, step string) error that runs after each step of
// createKVEventsRangePartition; an error aborts the creation there.
type kvEventsPartitionHookKey struct{}

func kvEventsPartitionHook(ctx context.Context, step string) error {
	if hook, ok := ctx.Value(kvEventsPartitionHookKey{}).(func(context.Context, string) error); ok {
		return hook(ctx, step)
	}
	return nil
}

// existingKVEventsLayout returns the layout of an existing kv_events, or ""
// when there is none.
func existingKVEventsLayout(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (kvEventsLayout, error) {
	var kind, strategy string
	err := q.QueryRow(ctx, `
		SELECT c.relkind::text, COALESCE(p.partstrat::text, '')
		FROM pg_class c
		LEFT JOIN pg_partitioned_table p ON p.partrelid = c.oid
		WHERE c.oid = to_regclass('kv_events')
	`).Scan(&kind, &strategy)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to inspect kv_events layout: %w", err)
	}
	switch {
	case kind == "r":
		return kvEventsLayoutUnpartitioned, nil
	case kind == "p" && strategy == "h":
		return kvEventsLayoutHashPartitioned, nil
	case kind == "p" && strategy == "l":
		return kvEventsLayoutRangePartitioned, nil
	}
	return "", fmt.Errorf("unsupported kv_events relation (kind %q, partition strategy %q)", kind, strategy)
}

// newKVEventsLayout returns the layout for a new database on flavor at
// server_version_num version, and why it was chosen. override is
// kvEventsLayoutEnv's value. Vanilla PostgreSQL 16 or later gets the range
// layout; older vanilla servers fall back to the hash layout.
func newKVEventsLayout(flavor PGFlavor, version int, override string) (kvEventsLayout, string, error) {
	switch override {
	case "", "auto", "hash":
	default:
		return "", "", fmt.Errorf("invalid %s %q: want hash or auto", kvEventsLayoutEnv, override)
	}
	layout := kvEventsLayoutForFlavor(flavor)
	if layout != kvEventsLayoutHashPartitioned || flavor != PGFlavorVanilla {
		return layout, "flavor " + string(flavor), nil
	}
	if override == "hash" {
		return kvEventsLayoutHashPartitioned, kvEventsLayoutEnv + "=hash", nil
	}
	if version < kvEventsRangeMinServerVersion {
		return kvEventsLayoutHashPartitioned, fmt.Sprintf("the range layout requires PostgreSQL 16 or later (server_version_num %d)", version), nil
	}
	return kvEventsLayoutRangePartitioned, "vanilla PostgreSQL 16 or later", nil
}

// chooseKVEventsLayout returns the layout createSchema must ensure: that of
// the existing kv_events, which is never rewritten, or for a new database
// the layout for its flavor and version.
func chooseKVEventsLayout(ctx context.Context, pool *pgxpool.Pool, flavor PGFlavor) (kvEventsLayout, error) {
	override := envKVEventsLayout()
	existing, err := existingKVEventsLayout(ctx, pool)
	if err != nil {
		return "", err
	}
	if existing != "" {
		if override != "" && override != "auto" && existing != kvEventsLayoutHashPartitioned {
			logger.Warn("Schema: ignoring kv_events layout override for an existing table", "env", kvEventsLayoutEnv, "value", override, "layout", existing)
		}
		if existing == kvEventsLayoutUnpartitioned {
			// Preserve today's behaviour: the flavor's layout is passed on, and
			// ensureKVEvents keeps the existing ordinary table.
			return kvEventsLayoutForFlavor(flavor), nil
		}
		return existing, nil
	}
	version := 0
	if flavor == PGFlavorVanilla {
		var text string
		if err := pool.QueryRow(ctx, `SHOW server_version_num`).Scan(&text); err != nil {
			return "", fmt.Errorf("failed to read server_version_num: %w", err)
		}
		if version, err = strconv.Atoi(strings.TrimSpace(text)); err != nil {
			return "", fmt.Errorf("failed to parse server_version_num %q: %w", text, err)
		}
	}
	layout, reason, err := newKVEventsLayout(flavor, version, override)
	if err != nil {
		return "", err
	}
	logger.Info("Schema: kv_events layout for a new database", "layout", layout, "reason", reason)
	return layout, nil
}

// kvEventsWidthEnv fixes the width of every tier-0 leaf, in revisions, for
// tests and benchmarks that need leaves to fill and retire quickly. It is
// not a user option. The maintainer's lead never falls below a fully grown
// reservation extension (16 reservation blocks), so a width well below that
// keeps about extension/width empty leaves ahead: with a 1,024-revision
// block (the default when SequenceBumpSize is unset) and a width of 20,
// about 820 of them; with the server's 100k default, 80,000. Choose a width
// near the extension, or a small SequenceBumpSize.
const kvEventsWidthEnv = "DOVETAIL_KV_EVENTS_PARTITION_WIDTH"

// KVEventsFixedPartitionWidth returns the width kvEventsWidthEnv fixes, or
// 0 when it is not set.
func KVEventsFixedPartitionWidth() int64 {
	width, err := strconv.ParseInt(os.Getenv(kvEventsWidthEnv), 10, 64)
	if err != nil || width <= 0 {
		return 0
	}
	return width
}

// kvEventsRangeWidth is the width of the leaves created outside the
// maintainer: at schema creation, activation and offline imports.
func kvEventsRangeWidth() int64 {
	if width := KVEventsFixedPartitionWidth(); width > 0 {
		return width
	}
	return kvEventsRangeMinWidth
}

// envKVEventsLayout returns kvEventsLayoutEnv's value.
func envKVEventsLayout() string { return os.Getenv(kvEventsLayoutEnv) }

// kvEventsRangePartitionName is the name of the tier-0 partition starting at
// lo (0 for the first, which starts at MINVALUE).
func kvEventsRangePartitionName(lo int64) string {
	return fmt.Sprintf("kv_events_r%020d", lo)
}

// sqlExecer runs one statement.
type sqlExecer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// sqlQueryRower reads one row.
type sqlQueryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// relationNamer names a relation of the data schema in SQL.
type relationNamer func(name string) string

// unqualifiedRelation names a relation as the search_path resolves it.
func unqualifiedRelation(name string) string { return pgx.Identifier{name}.Sanitize() }

// attachKVEventsLeaf creates the tier-0 leaf [lo, hi), attaches it to
// kv_events_live and logs it, in the caller's transaction. The new table is
// empty, so ATTACH neither scans it nor builds more than empty indexes.
func attachKVEventsLeaf(ctx context.Context, tx sqlExecer, rel relationNamer, lo, hi int64) error {
	if lo < 0 || hi <= lo {
		return fmt.Errorf("invalid kv_events partition bounds [%d, %d)", lo, hi)
	}
	name := kvEventsRangePartitionName(lo)
	from := strconv.FormatInt(lo, 10)
	if lo == 0 {
		from = "MINVALUE"
	}
	step := func(label, sql string, args ...any) error {
		if _, err := tx.Exec(ctx, sql, args...); err != nil {
			return fmt.Errorf("failed to %s kv_events partition %s: %w", label, name, err)
		}
		return kvEventsPartitionHook(ctx, label)
	}
	if err := step("time out locks for", fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, kvEventsPartitionLockTimeout.Milliseconds())); err != nil {
		return err
	}
	if err := step("create", fmt.Sprintf(`CREATE TABLE %s (LIKE %s INCLUDING DEFAULTS INCLUDING STORAGE) WITH (%s)`,
		rel(name), rel(kvEventsLivePartition), kvEventsRangeReloptions)); err != nil {
		return err
	}
	if err := step("attach", fmt.Sprintf(`ALTER TABLE %s ATTACH PARTITION %s FOR VALUES FROM (%s) TO (%d)`,
		rel(kvEventsLivePartition), rel(name), from, hi)); err != nil {
		return err
	}
	// A name can come back: a gap refilled, or a range recreated after
	// its partition was retired.
	return step("log", `INSERT INTO `+rel(kvEventsPartitionLog)+` (name, lo, hi, state) VALUES ($1, $2, $3, 'attached')
		ON CONFLICT (name) DO UPDATE SET lo = EXCLUDED.lo, hi = EXCLUDED.hi, state = EXCLUDED.state, updated_at = now()`, name, lo, hi)
}

// createKVEventsRangePartition creates the tier-0 leaf [lo, hi) and
// advances the horizon from lo to hi, in the caller's transaction, which
// must commit or roll back all of it. lo must be the current horizon; if
// another process advanced it meanwhile, the UPDATE matches nothing and
// errKVEventsHorizonMoved is returned (or CREATE TABLE fails on the existing
// name).
func createKVEventsRangePartition(ctx context.Context, tx sqlExecer, rel relationNamer, lo, hi int64) error {
	if err := attachKVEventsLeaf(ctx, tx, rel, lo, hi); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE `+rel(kvEventsPartitionState)+` SET horizon = $1 WHERE id AND horizon = $2`, hi, lo)
	if err != nil {
		return fmt.Errorf("failed to advance kv_events horizon to %d: %w", hi, err)
	}
	if tag.RowsAffected() != 1 {
		return errKVEventsHorizonMoved
	}
	return kvEventsPartitionHook(ctx, "horizon")
}

// readKVEventsHorizon returns the horizon.
func readKVEventsHorizon(ctx context.Context, q sqlQueryRower, rel relationNamer) (int64, error) {
	var horizon int64
	if err := q.QueryRow(ctx, `SELECT horizon FROM `+rel(kvEventsPartitionState)+` WHERE id`).Scan(&horizon); err != nil {
		return 0, fmt.Errorf("failed to read kv_events horizon: %w", err)
	}
	return horizon, nil
}

// ensureKVEventsRange ensures the range layout's partitions and tables
// around an existing range-partitioned parent: the retained partition, the
// state and log tables and the initial tier-0 partitions. Each tier-0
// partition is created in its own transaction, so a crash never leaves one
// half-created; concurrent starts may race, and the loser re-reads the
// horizon.
func ensureKVEventsRange(ctx context.Context, pool *pgxpool.Pool) error {
	for _, sql := range []string{
		`CREATE TABLE IF NOT EXISTS ` + kvEventsPartitionState + ` (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
			horizon BIGINT NOT NULL CHECK (horizon >= 0)
		)`,
		`CREATE TABLE IF NOT EXISTS ` + kvEventsPartitionLog + ` (
			name TEXT PRIMARY KEY,
			lo BIGINT NOT NULL,
			hi BIGINT NOT NULL,
			state TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`INSERT INTO ` + kvEventsPartitionState + ` (id, horizon) VALUES (true, 0) ON CONFLICT (id) DO NOTHING`,
		`CREATE TABLE IF NOT EXISTS ` + kvEventsLivePartition + ` PARTITION OF kv_events
			FOR VALUES IN (0) PARTITION BY RANGE (revision)`,
		`CREATE TABLE IF NOT EXISTS ` + kvEventsRetainedPartition + ` PARTITION OF kv_events
			FOR VALUES IN (1) WITH (` + kvEventsRangeReloptions + `)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			return fmt.Errorf("failed to create kv_events range layout: %w", err)
		}
	}
	target := kvEventsRangeInitialPartitions * kvEventsRangeWidth()
	for failures := 0; ; {
		horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
		if err != nil {
			return err
		}
		if horizon >= target {
			break
		}
		err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return createKVEventsRangePartition(ctx, tx, unqualifiedRelation, horizon, horizon+kvEventsRangeWidth())
		})
		if err == nil {
			failures = 0
			continue
		}
		// Another process may have created it (the next read shows), or a
		// lock is held: retry a few times with backoff.
		if failures++; failures > 5 {
			return err
		}
		logger.Warn("Schema: retrying kv_events partition creation", "horizon", horizon, "failures", failures, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(failures) * 200 * time.Millisecond):
		}
	}
	return repairKVEventsRangeTopology(ctx, pool)
}

// kvEventsRangeBounds parses a tier-0 leaf bound "for values from (lo) to
// (hi)", normalized as kvEventsChildBounds returns it; lo is 0 for MINVALUE.
func kvEventsRangeBounds(bound string) (lo, hi int64, ok bool) {
	rest, found := strings.CutPrefix(bound, "forvaluesfrom(")
	if !found {
		return 0, 0, false
	}
	from, rest, found := strings.Cut(rest, ")to(")
	if !found {
		return 0, 0, false
	}
	to, found := strings.CutSuffix(rest, ")")
	if !found {
		return 0, 0, false
	}
	var err error
	if from == "minvalue" {
		lo = 0
	} else if lo, err = strconv.ParseInt(from, 10, 64); err != nil || lo <= 0 {
		return 0, 0, false
	}
	if hi, err = strconv.ParseInt(to, 10, 64); err != nil || hi <= lo {
		return 0, 0, false
	}
	return lo, hi, true
}

// kvEventsChildBounds returns parent's partitions by name, each with its
// bound expression lowercased, without whitespace and without quotes.
func kvEventsChildBounds(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, parent string) (map[string]string, error) {
	rows, err := q.Query(ctx, `
		SELECT c.relname, pg_get_expr(c.relpartbound, c.oid)
		FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = to_regclass($1)`, parent)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect %s partitions: %w", parent, err)
	}
	bounds := map[string]string{}
	var name, bound string
	_, err = pgx.ForEachRow(rows, []any{&name, &bound}, func() error {
		bounds[name] = strings.ReplaceAll(strings.Join(strings.Fields(strings.ToLower(bound)), ""), "'", "")
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to inspect %s partitions: %w", parent, err)
	}
	return bounds, nil
}

// kvEventsLeaves returns the tier-0 leaves' bounds, lo to hi.
func kvEventsLeaves(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) (map[int64]int64, error) {
	bounds, err := kvEventsChildBounds(ctx, q, kvEventsLivePartition)
	if err != nil {
		return nil, err
	}
	his := make(map[int64]int64, len(bounds))
	for name, bound := range bounds {
		lo, hi, ok := kvEventsRangeBounds(bound)
		if !ok || name != kvEventsRangePartitionName(lo) {
			return nil, fmt.Errorf("kv_events range layout: partition %s has unexpected bound %q", name, bound)
		}
		his[lo] = hi
	}
	return his, nil
}

// kvEventsRangeGaps returns the ranges between the lowest tier-0 leaf and
// the end of the leaves that no leaf covers, and that end.
func kvEventsRangeGaps(his map[int64]int64) (gaps [][2]int64, end int64) {
	for i, lo := range slices.Sorted(maps.Keys(his)) {
		if i > 0 && lo > end {
			gaps = append(gaps, [2]int64{end, lo})
		}
		end = max(end, his[lo])
	}
	return gaps, end
}

// checkKVEventsRangeTopology checks the range layout's partitions:
// kv_events_live and kv_events_retained under kv_events, and tier-0 leaves
// named for their lower bound that are contiguous from the lowest one (the
// MINVALUE one until partitions are retired) to the horizon. It returns nil
// when the layout is complete.
func checkKVEventsRangeTopology(ctx context.Context, pool *pgxpool.Pool) error {
	top, err := kvEventsChildBounds(ctx, pool, "kv_events")
	if err != nil {
		return err
	}
	if len(top) != 2 || top[kvEventsLivePartition] != "forvaluesin(0)" || top[kvEventsRetainedPartition] != "forvaluesin(1)" {
		return fmt.Errorf("kv_events range layout: unexpected partitions %v", top)
	}
	his, err := kvEventsLeaves(ctx, pool)
	if err != nil {
		return err
	}
	if len(his) == 0 {
		return errors.New("kv_events range layout: no tier-0 partition")
	}
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	if err != nil {
		return err
	}
	gaps, end := kvEventsRangeGaps(his)
	if len(gaps) > 0 {
		return fmt.Errorf("kv_events range layout: no partition covers %v", gaps)
	}
	if end != horizon {
		return fmt.Errorf("kv_events range layout: partitions end at %d, horizon is %d", end, horizon)
	}
	return nil
}

// repairKVEventsRangeTopology makes the tier-0 leaves contiguous up to the
// horizon. Neither a gap nor a horizon apart from the leaves' end arises
// from a crash (each leaf is created in one transaction with its horizon);
// they mean manual changes or a bug. A gap that kv_latest references held
// live data: it is never papered over, and startup fails, since an empty
// leaf there would serve wrong reads; the operator must restore it. A gap
// nothing references is filled with an empty leaf (the error log says so),
// and the leaves or the horizon are extended to meet. A table holding a gap
// leaf's name is never overwritten: the fill fails, and the operator must
// reattach or drop it.
func repairKVEventsRangeTopology(ctx context.Context, pool *pgxpool.Pool) error {
	err := checkKVEventsRangeTopology(ctx, pool)
	if err == nil {
		return nil
	}
	his, listErr := kvEventsLeaves(ctx, pool)
	if listErr != nil || len(his) == 0 {
		return err
	}
	horizon, hErr := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	if hErr != nil {
		return err
	}
	gaps, end := kvEventsRangeGaps(his)
	if end < horizon {
		gaps = append(gaps, [2]int64{end, horizon})
	}
	for _, gap := range gaps {
		// A gap that anything references lost events: kv_latest's (a key's
		// latest event) or an event's previous value (prev_revision, which
		// also names a key's last event below a later write). A lost
		// tombstone that a later put does not name is not detectable here.
		var latest, previous bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM kv_latest WHERE revision >= $1 AND revision < $2),
			EXISTS (SELECT 1 FROM kv_events WHERE prev_revision >= $1 AND prev_revision < $2)`, gap[0], gap[1]).Scan(&latest, &previous); err != nil {
			return fmt.Errorf("failed to inspect references to kv_events partition gap [%d, %d): %w", gap[0], gap[1], err)
		}
		if latest {
			return fmt.Errorf("kv_events range layout: no partition covers revisions [%d, %d), which kv_latest references; restore the partition before starting", gap[0], gap[1])
		}
		if previous {
			return fmt.Errorf("kv_events range layout: no partition covers revisions [%d, %d), which kv_events.prev_revision references; restore the partition before starting", gap[0], gap[1])
		}
	}
	logger.Error("Schema: kv_events tier-0 partitions are not contiguous; filling with empty partitions",
		"gaps", gaps, "horizon", horizon, "partitions_end", end, "error", err)
	for _, gap := range gaps {
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return attachKVEventsLeaf(ctx, tx, unqualifiedRelation, gap[0], gap[1]) }); err != nil {
			return fmt.Errorf("failed to fill kv_events partition gap [%d, %d): %w", gap[0], gap[1], err)
		}
	}
	if end > horizon {
		if _, err := pool.Exec(ctx, `UPDATE `+kvEventsPartitionState+` SET horizon = $1 WHERE id AND horizon < $1`, end); err != nil {
			return fmt.Errorf("failed to raise the kv_events horizon to %d: %w", end, err)
		}
	}
	return checkKVEventsRangeTopology(ctx, pool)
}

// coverKVEventsRange creates partitions in tx until the horizon exceeds
// through, for revisions from `from` on. When from is more than a minimum
// width above the horizon, the revisions below it are covered by one empty
// partition [horizon, from): nothing is ever written there (every
// reservation is at or above from), and it retires as soon as compaction
// passes it. The rest is covered by partitions of about an eighth of the
// range each, within [kvEventsRangeMinWidth, kvEventsRangeMaxWidth]. tx's
// lock_timeout is restored afterwards.
func coverKVEventsRange(ctx context.Context, tx pgx.Tx, rel relationNamer, from, through int64) error {
	horizon, err := readKVEventsHorizon(ctx, tx, rel)
	if err != nil || horizon > through {
		return err
	}
	if from > horizon+kvEventsRangeWidth() {
		if err := createKVEventsRangePartition(ctx, tx, rel, horizon, from); err != nil {
			return err
		}
		horizon = from
	}
	width := min(max((through+1-horizon+7)/8, kvEventsRangeWidth()), kvEventsRangeMaxWidth)
	for horizon <= through {
		hi := horizon + min(width, math.MaxInt64-horizon)
		if err := createKVEventsRangePartition(ctx, tx, rel, horizon, hi); err != nil {
			return err
		}
		horizon = hi
	}
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout TO DEFAULT`); err != nil {
		return fmt.Errorf("failed to restore lock_timeout: %w", err)
	}
	return nil
}

// EnsureKVEventsCoverage makes sure a range-partitioned kv_events has a
// partition for every revision in [from, through], creating them in tx (see
// coverKVEventsRange); it does nothing on other layouts. Offline imports call
// it before they insert events at revisions of their own, since the
// partition maintainer only runs in a revision term.
func EnsureKVEventsCoverage(ctx context.Context, tx pgx.Tx, from, through int64) error {
	layout, err := existingKVEventsLayout(ctx, tx)
	if err != nil || layout != kvEventsLayoutRangePartitioned {
		return err
	}
	return coverKVEventsRange(ctx, tx, unqualifiedRelation, from, through)
}

// KVEventsPartitionStatus is the state of the range layout's partitions.
type KVEventsPartitionStatus struct {
	// Horizon is the exclusive upper bound of the tier-0 partitions.
	Horizon int64
	// ReservedThrough is the highest revision any term has reserved.
	ReservedThrough int64
	// LivePartitions counts the tier-0 partitions.
	LivePartitions int
	// FilledPartitions counts the tier-0 partitions that start at or below
	// ReservedThrough: those writes have reached.
	FilledPartitions int
	// BacklogPartitions counts the filled partitions wholly below
	// CompactedRevision: those retirement may take now.
	BacklogPartitions int
	// CompactedRevision is the durable compacted revision.
	CompactedRevision int64
}

// KVEventsPartitionStatus reads the horizon, the highest reserved revision
// and the number of tier-0 partitions of a range-partitioned kv_events.
func (b *Backend) KVEventsPartitionStatus(ctx context.Context) (KVEventsPartitionStatus, error) {
	var st KVEventsPartitionStatus
	err := b.pool.QueryRow(ctx, `SELECT
		(SELECT horizon FROM `+kvEventsPartitionState+` WHERE id),
		COALESCE((SELECT max(reserved_through) FROM revision_allocator), 0),
		(SELECT count(*)::int FROM pg_inherits WHERE inhparent = to_regclass($1)),
		COALESCE((SELECT compacted_revision FROM kv_compaction WHERE id = 1), 0)`, kvEventsLivePartition).
		Scan(&st.Horizon, &st.ReservedThrough, &st.LivePartitions, &st.CompactedRevision)
	if err == nil {
		err = b.pool.QueryRow(ctx, `SELECT count(*)::int, (count(*) FILTER (WHERE l.hi <= $3))::int FROM `+kvEventsPartitionLog+` l
			JOIN pg_inherits i ON i.inhrelid = to_regclass(l.name) AND i.inhparent = to_regclass($2)
			WHERE l.lo <= $1`, st.ReservedThrough, kvEventsLivePartition, st.CompactedRevision).Scan(&st.FilledPartitions, &st.BacklogPartitions)
	}
	if err != nil {
		return st, fmt.Errorf("failed to read kv_events partition status: %w", err)
	}
	return st, nil
}

// kvEventsExtendLimits bounds a horizon extension: setup, guard, horizon
// read, the partition's four statements and lock_timeout, and COMMIT.
var kvEventsExtendLimits = backend.RevisionExecutionLimits{
	MaxStatements: 20, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, SharedGuard: true,
}

// ExtendKVEventsHorizon creates the next tier-0 partition, [horizon,
// horizon+width), and returns the new horizon. It runs under token's shared
// epoch guard, like a write batch: a superseded term's guard matches no
// epoch row, so a stale term never attaches a partition, and a takeover
// waits for it to commit. A failure, including an unknown COMMIT outcome,
// leaves the horizon to be re-read by the next call: a partition is created
// only at the horizon it reads, so retrying is safe and needs no recovery.
func (b *Backend) ExtendKVEventsHorizon(ctx context.Context, token backend.RevisionToken, width int64) (int64, error) {
	if b.kvEventsLayout != kvEventsLayoutRangePartitioned {
		return 0, errors.New("kv_events is not range-partitioned")
	}
	if width <= 0 {
		return 0, fmt.Errorf("invalid kv_events partition width %d", width)
	}
	pool := b.partitionPool
	if pool == nil {
		pool = b.pool
	}
	txn, err := b.beginFenced(ctx, pool, token, kvEventsExtendLimits, revisionCommitSynchronous)
	if err != nil {
		return 0, err
	}
	defer func() { _ = txn.fenced.rollbackAttempt(ctx) }()
	if b.partitionHook != nil {
		b.partitionHook("begun")
	}
	if err := txn.GuardRevision(ctx); err != nil {
		return 0, err
	}
	horizon, err := readKVEventsHorizon(ctx, txn.fenced, unqualifiedRelation)
	if err != nil {
		return 0, err
	}
	if width > math.MaxInt64-horizon {
		return 0, backend.ErrRevisionOverflow
	}
	if err := createKVEventsRangePartition(ctx, txn.fenced, unqualifiedRelation, horizon, horizon+width); err != nil {
		return 0, err
	}
	if err := txn.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to commit kv_events partition at %d: %w", horizon, err)
	}
	return horizon + width, nil
}

// KVEventsDDLBlockers describes the sessions holding a lock on kv_events
// that conflicts with ATTACH PARTITION (SHARE UPDATE EXCLUSIVE or stronger):
// VACUUM, ANALYZE, CREATE INDEX CONCURRENTLY, REINDEX CONCURRENTLY or other
// DDL of the parent. pg_maintenance's VACUUM, ANALYZE and REINDEX
// CONCURRENTLY of kv_events are such sessions: partition creation waits
// kvEventsPartitionLockTimeout for them and is retried, and the horizon's
// lead covers the delay.
func (b *Backend) KVEventsDDLBlockers(ctx context.Context) ([]string, error) {
	rows, err := b.pool.Query(ctx, `SELECT a.pid || ' ' || l.mode || ' ' || COALESCE(a.state, '') || ' ' || left(COALESCE(a.query, ''), 120)
		FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		WHERE l.granted AND l.relation IN ('kv_events'::regclass, to_regclass('kv_events_live')) AND a.pid <> pg_backend_pid()
		  AND l.mode IN ('ShareUpdateExclusiveLock', 'ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')`)
	if err != nil {
		return nil, fmt.Errorf("failed to list kv_events lock holders: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// rangeLookupRewriter adds the event's revision to the lookups by event_id
// of the read paths' SQL, for the range layout (see the layout comment):
// kv_latest's latest event is at kv_latest.revision, and an event's previous
// value at its prev_revision.
var rangeLookupRewriter = strings.NewReplacer(
	"ON l.event_id = e.event_id", "ON e.revision = l.revision AND e.event_id = l.event_id",
	"e.event_id=l.event_id", "e.revision=l.revision AND e.event_id=l.event_id",
	"WHERE e.event_id = l.event_id)", "WHERE e.revision = l.revision AND e.event_id = l.event_id)",
	"ON e.prev_event_id = p.event_id", "ON p.revision = e.prev_revision AND p.event_id = e.prev_event_id",
)

// rangeLookupSQL returns sql with its lookups by event_id carrying the
// revision, and its latest-at probes split by tier (rangeLatestAtSQL), when
// rangeLayout is set, and sql unchanged otherwise, so that other layouts keep
// their statements.
func rangeLookupSQL(rangeLayout bool, sql string) string {
	if !rangeLayout {
		return sql
	}
	return rangeLookupSQLCache.get(sql)
}

// rangeLookupSQLCache memoizes rewriteRangeLookupSQL, which runs a regular
// expression over every statement and is on every range-layout read.
var rangeLookupSQLCache = newSQLRewriteCache(rewriteRangeLookupSQL)

// rangeLatestAtSQLCache memoizes rangeLatestAtSQL for callers that split a
// latest-at probe without the event_id rewrite.
var rangeLatestAtSQLCache = newSQLRewriteCache(rangeLatestAtSQL)

// rewriteRangeLookupSQL is rangeLookupSQL for the range layout, uncached.
func rewriteRangeLookupSQL(sql string) string {
	return rangeLatestAtSQL(rangeLookupRewriter.Replace(sql))
}

// rangeLatestAtProbe matches the read paths' probe for a key's latest event
// at or before a revision: SELECT e.<columns> FROM kv_events e WHERE e.key =
// <key> AND e.revision <= $n ORDER BY e.revision DESC, e.event_id DESC
// LIMIT 1, where <key> is a column (current.key) or a parameter ($1).
var rangeLatestAtProbe = regexp.MustCompile(`SELECT ((?:e\.\w+,\s*)*e\.\w+)\s+FROM kv_events e\s+WHERE e\.key = ([\w.]+|\$\d+) AND e\.revision <= (\$\d+)\s+ORDER BY e\.revision DESC, e\.event_id DESC\s+LIMIT 1`)

// rangeLatestAtSQL splits each latest-at probe in sql by tier. Over kv_events
// as a whole, the probe is a Merge Append over every leaf, which reads each
// leaf's index for every key. Per tier, the tier-0 branch is an ordered
// Append over kv_events_live's leaves (partitioned by revision), which stops
// at the first leaf with a match, and the tier-1 branch probes the retained
// partition once; the newer of the two answers. A probe that does not
// project e.revision and e.event_id is left as it is.
func rangeLatestAtSQL(sql string) string {
	return rangeLatestAtProbe.ReplaceAllStringFunc(sql, func(probe string) string {
		m := rangeLatestAtProbe.FindStringSubmatch(probe)
		columns := strings.Fields(strings.ReplaceAll(m[1], ",", " "))
		if !slices.Contains(columns, "e.revision") || !slices.Contains(columns, "e.event_id") {
			return probe
		}
		branch := func(tier int) string {
			return fmt.Sprintf(`(SELECT %s FROM kv_events e WHERE e.tier = %d AND e.key = %s AND e.revision <= %s
				ORDER BY e.revision DESC, e.event_id DESC LIMIT 1)`, m[1], tier, m[2], m[3])
		}
		return `SELECT * FROM (` + branch(0) + ` UNION ALL ` + branch(1) + `) u
				ORDER BY u.revision DESC, u.event_id DESC LIMIT 1`
	})
}
