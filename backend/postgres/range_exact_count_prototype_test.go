// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type exactCountPrototypeStrategy string

const (
	exactCountMaterializedAggregate exactCountPrototypeStrategy = "materialized-aggregate"
	exactCountMaterializedWindow    exactCountPrototypeStrategy = "materialized-window"
	exactCountInlineAggregate       exactCountPrototypeStrategy = "inline-aggregate"
	exactCountScalarSeparate        exactCountPrototypeStrategy = "scalar-separate"
)

var postgresParameterPattern = regexp.MustCompile(`\$(\d+)`)

type exactCountPrototypeResult struct {
	rows  []DirectLatestRow
	count int64
	more  bool
}

// buildExactCountPrototypeQuery is deliberately test-only. It evaluates query
// shapes that derive an exact pre-filter count and a post-filter page from one
// PostgreSQL statement without changing production dispatch.
func buildExactCountPrototypeQuery(opts *backend.RangeQueryOptions, safeRevision int64, strategy exactCountPrototypeStrategy) (string, []any) {
	if strategy == exactCountScalarSeparate {
		return buildExactCountScalarSeparateQuery(opts, safeRevision)
	}

	args := []any{opts.StartKey}
	argNum := 2
	keyBounds := "l.key >= $1"
	currentKeyBounds := "current.key >= $1"
	if len(opts.EndKey) > 0 {
		keyBounds += fmt.Sprintf(" AND l.key < $%d", argNum)
		currentKeyBounds += fmt.Sprintf(" AND current.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	materialized := "MATERIALIZED"
	if strategy == exactCountInlineAggregate {
		materialized = "NOT MATERIALIZED"
	}

	var visible string
	if safeRevision > 0 {
		safeArg := argNum
		args = append(args, safeRevision)
		argNum++
		visible = fmt.Sprintf(`
		visible AS %s (
			(SELECT l.key,l.event_id,l.revision,l.mod_revision,l.create_revision,
			        COALESCE(l.lease_id,0)::bigint AS lease_id,
			        COALESCE(l.version,1)::bigint AS version,l.event_type
			 FROM kv_latest l
			 WHERE %s AND l.revision <= $%d
			 ORDER BY l.key ASC)
			UNION ALL
			(SELECT prior.key,prior.event_id,prior.revision,prior.mod_revision,
			        prior.create_revision,COALESCE(prior.lease_id,0)::bigint AS lease_id,
			        COALESCE(prior.version,1)::bigint AS version,prior.event_type
			 FROM kv_latest current
			 JOIN LATERAL (
				SELECT e.key,e.event_id,e.revision,e.mod_revision,e.create_revision,
				       e.lease_id,e.version,e.event_type
				FROM kv_events e
				WHERE e.key=current.key AND e.revision <= $%d
				ORDER BY e.revision DESC,e.event_id DESC
				LIMIT 1
			 ) prior ON true
			 WHERE %s AND current.revision > $%d
			 ORDER BY prior.key ASC)
		)`, materialized, keyBounds, safeArg, safeArg, currentKeyBounds, safeArg)
	} else {
		visible = fmt.Sprintf(`
		visible AS %s (
			SELECT l.key,l.event_id,l.revision,l.mod_revision,l.create_revision,
			       COALESCE(l.lease_id,0)::bigint AS lease_id,
			       COALESCE(l.version,1)::bigint AS version,l.event_type
			FROM kv_latest l
			WHERE %s
		)`, materialized, keyBounds)
	}

	filter := "TRUE"
	if opts.MinModRevision != 0 {
		filter += fmt.Sprintf(" AND mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision != 0 {
		filter += fmt.Sprintf(" AND mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision != 0 {
		filter += fmt.Sprintf(" AND create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision != 0 {
		filter += fmt.Sprintf(" AND create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
		argNum++
	}

	limitClause := ""
	if opts.Limit > 0 {
		limitClause = fmt.Sprintf("LIMIT $%d", argNum)
		args = append(args, opts.Limit+1)
	}
	valueProjection := "payload.value"
	payloadJoin := `LEFT JOIN kv_events payload
	  ON carrier.page_ordinal IS NOT NULL
	 AND payload.key=carrier.key
	 AND payload.revision=carrier.revision
	 AND payload.event_id=carrier.event_id`
	if opts.KeysOnly {
		valueProjection = "NULL::bytea"
		payloadJoin = ""
	}

	liveProjection := `key,event_id,revision,mod_revision,create_revision,
		lease_id,version,event_type`
	totalSource := "total"
	liveWindowTotal := "SELECT 0::bigint AS total_count WHERE false"
	if strategy == exactCountMaterializedWindow {
		liveProjection += ",COUNT(*) OVER ()::bigint AS window_count"
		totalSource = "live_window_total"
		liveWindowTotal = "SELECT COALESCE((SELECT window_count FROM live LIMIT 1),0)::bigint AS total_count"
	}

	return fmt.Sprintf(`WITH
		%s,
		live AS %s (
			SELECT %s FROM visible WHERE event_type=0
		),
		live_window_total AS (
			%s
		),
		total AS (
			SELECT COUNT(*)::bigint AS total_count FROM live
		),
		filtered_live AS (
			SELECT * FROM live WHERE %s
		),
		page AS MATERIALIZED (
			SELECT ROW_NUMBER() OVER (ORDER BY key ASC)::bigint AS page_ordinal,
			       key,event_id,revision,mod_revision,create_revision,lease_id,version,event_type
			FROM filtered_live
			ORDER BY key ASC
			%s
		),
		carrier AS (
			SELECT totals.total_count,page.*
			FROM %s totals LEFT JOIN page ON true
		)
	SELECT carrier.total_count,carrier.page_ordinal,carrier.key,
	       %s,
	       carrier.event_id,carrier.revision,carrier.mod_revision,carrier.create_revision,
	       carrier.lease_id,carrier.version,carrier.event_type
	FROM carrier
	%s
	ORDER BY carrier.page_ordinal ASC NULLS FIRST`, visible, materialized, liveProjection,
		liveWindowTotal, filter, limitClause, totalSource, valueProjection, payloadJoin), args
}

func buildExactCountScalarSeparateQuery(opts *backend.RangeQueryOptions, safeRevision int64) (string, []any) {
	pageQuery, pageArgs := buildDirectLatestQuery(opts, safeRevision)
	countQuery, countArgs := buildCountQuery(opts, safeRevision)
	countQuery = postgresParameterPattern.ReplaceAllStringFunc(countQuery, func(parameter string) string {
		index, err := strconv.Atoi(parameter[1:])
		if err != nil {
			panic(err)
		}
		return fmt.Sprintf("$%d", index+len(pageArgs))
	})
	args := append(append([]any(nil), pageArgs...), countArgs...)

	return fmt.Sprintf(`WITH
		page_data(key,value,event_id,revision,mod_revision,create_revision,lease_id,version,event_type) AS MATERIALIZED (%s),
		page AS MATERIALIZED (
			SELECT ROW_NUMBER() OVER (ORDER BY key ASC)::bigint AS page_ordinal,page_data.*
			FROM page_data
		),
		total AS (%s),
		carrier AS (
			SELECT total.count::bigint AS total_count,page.*
			FROM total LEFT JOIN page ON true
		)
	SELECT carrier.total_count,carrier.page_ordinal,carrier.key,carrier.value,
	       carrier.event_id,carrier.revision,carrier.mod_revision,carrier.create_revision,
	       carrier.lease_id,carrier.version,carrier.event_type
	FROM carrier
	ORDER BY carrier.page_ordinal ASC NULLS FIRST`, pageQuery, countQuery), args
}

func validateExactCountPrototypeFields(fields []pgconn.FieldDescription) error {
	wantOIDs := [...]uint32{
		pgtype.Int8OID, pgtype.Int8OID, pgtype.ByteaOID, pgtype.ByteaOID,
		pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID,
		pgtype.Int8OID, pgtype.Int8OID, pgtype.Int2OID,
	}
	if len(fields) != len(wantOIDs) {
		return fmt.Errorf("got %d columns, want %d", len(fields), len(wantOIDs))
	}
	for i := range fields {
		if fields[i].Format != pgx.BinaryFormatCode {
			return fmt.Errorf("column %d uses format %d, want binary", i, fields[i].Format)
		}
		if fields[i].DataTypeOID != wantOIDs[i] {
			return fmt.Errorf("column %d has OID %d, want %d", i, fields[i].DataTypeOID, wantOIDs[i])
		}
	}
	return nil
}

func scanExactCountPrototypeRows(rows pgx.Rows, limit int64, keysOnly bool) (exactCountPrototypeResult, error) {
	defer rows.Close()
	if err := validateExactCountPrototypeFields(rows.FieldDescriptions()); err != nil {
		return exactCountPrototypeResult{}, err
	}

	rowHint := directLatestRowCapacityHint(limit)
	result := exactCountPrototypeResult{rows: make([]DirectLatestRow, 0, rowHint)}
	keyOffsets := make([]int, 0, rowHint)
	keyArena := make([]byte, 0, rowHint*32)
	valueArena := newDirectValueArena()
	var wantOrdinal int64 = 1
	for rows.Next() {
		raw := rows.RawValues()
		if len(raw[0]) != 8 {
			return exactCountPrototypeResult{}, fmt.Errorf("total_count has width %d", len(raw[0]))
		}
		count := int64(binary.BigEndian.Uint64(raw[0]))
		if wantOrdinal == 1 {
			result.count = count
		} else if result.count != count {
			return exactCountPrototypeResult{}, fmt.Errorf("total_count changed from %d to %d", result.count, count)
		}

		if raw[1] == nil {
			for i := 2; i < len(raw); i++ {
				if raw[i] != nil {
					return exactCountPrototypeResult{}, fmt.Errorf("carrier column %d is non-NULL", i)
				}
			}
			continue
		}
		if len(raw[1]) != 8 {
			return exactCountPrototypeResult{}, fmt.Errorf("page_ordinal has width %d", len(raw[1]))
		}
		ordinal := int64(binary.BigEndian.Uint64(raw[1]))
		if ordinal != wantOrdinal {
			return exactCountPrototypeResult{}, fmt.Errorf("page ordinal %d, want %d", ordinal, wantOrdinal)
		}
		wantOrdinal++
		if limit > 0 && ordinal > limit {
			result.more = true
			continue
		}

		if raw[2] == nil {
			return exactCountPrototypeResult{}, errors.New("page key is NULL")
		}
		if raw[3] == nil && !keysOnly {
			return exactCountPrototypeResult{}, errors.New("page value is NULL")
		}
		for i := 4; i <= 9; i++ {
			if len(raw[i]) != 8 {
				return exactCountPrototypeResult{}, fmt.Errorf("page column %d has width %d", i, len(raw[i]))
			}
		}
		if len(raw[10]) != 2 {
			return exactCountPrototypeResult{}, fmt.Errorf("page event_type has width %d", len(raw[10]))
		}

		keyOffsets = append(keyOffsets, len(keyArena))
		keyArena = append(keyArena, raw[2]...)
		row := DirectLatestRow{
			EventID:        int64(binary.BigEndian.Uint64(raw[4])),
			Revision:       int64(binary.BigEndian.Uint64(raw[5])),
			ModRevision:    int64(binary.BigEndian.Uint64(raw[6])),
			CreateRevision: int64(binary.BigEndian.Uint64(raw[7])),
			LeaseID:        int64(binary.BigEndian.Uint64(raw[8])),
			Version:        int64(binary.BigEndian.Uint64(raw[9])),
			EventType:      int16(binary.BigEndian.Uint16(raw[10])),
		}
		if raw[3] != nil {
			row.Value = valueArena.copyValue(raw[3])
		}
		result.rows = append(result.rows, row)
	}
	if err := rows.Err(); err != nil {
		return exactCountPrototypeResult{}, err
	}
	for i := range result.rows {
		end := len(keyArena)
		if i+1 < len(keyOffsets) {
			end = keyOffsets[i+1]
		}
		result.rows[i].Key = keyArena[keyOffsets[i]:end:end]
	}
	return result, nil
}

func scanExactCountPrototypeRowsGeneric(rows pgx.Rows, limit int64, keysOnly bool) (exactCountPrototypeResult, error) {
	defer rows.Close()
	result := exactCountPrototypeResult{rows: []DirectLatestRow{}}
	var wantOrdinal int64 = 1
	for rows.Next() {
		var total int64
		var ordinal, eventID, revision, modRevision, createRevision, leaseID, version *int64
		var key, value []byte
		var eventType *int16
		if err := rows.Scan(&total, &ordinal, &key, &value, &eventID, &revision,
			&modRevision, &createRevision, &leaseID, &version, &eventType); err != nil {
			return exactCountPrototypeResult{}, err
		}
		if wantOrdinal == 1 {
			result.count = total
		} else if result.count != total {
			return exactCountPrototypeResult{}, errors.New("total_count changed")
		}
		if ordinal == nil {
			if key != nil || value != nil || eventID != nil || revision != nil || modRevision != nil ||
				createRevision != nil || leaseID != nil || version != nil || eventType != nil {
				return exactCountPrototypeResult{}, errors.New("malformed carrier row")
			}
			continue
		}
		if *ordinal != wantOrdinal {
			return exactCountPrototypeResult{}, fmt.Errorf("page ordinal %d, want %d", *ordinal, wantOrdinal)
		}
		wantOrdinal++
		if limit > 0 && *ordinal > limit {
			result.more = true
			continue
		}
		if key == nil || (!keysOnly && value == nil) || eventID == nil || revision == nil ||
			modRevision == nil || createRevision == nil || leaseID == nil || version == nil || eventType == nil {
			return exactCountPrototypeResult{}, errors.New("malformed page row")
		}
		result.rows = append(result.rows, DirectLatestRow{
			Key: key, Value: value, EventID: *eventID, Revision: *revision,
			ModRevision: *modRevision, CreateRevision: *createRevision,
			LeaseID: *leaseID, Version: *version, EventType: *eventType,
		})
	}
	if err := rows.Err(); err != nil {
		return exactCountPrototypeResult{}, err
	}
	return result, nil
}

func setupExactCountPrototypeFixture(t testing.TB, conn *pgx.Conn, rows int) {
	t.Helper()
	ctx := context.Background()
	_, err := conn.Exec(ctx, `
		SET work_mem='4MB';
		DROP TABLE IF EXISTS kv_latest;
		DROP TABLE IF EXISTS kv_events;
		CREATE TEMP TABLE kv_latest (
			key BYTEA PRIMARY KEY,value BYTEA,event_id BIGINT,revision BIGINT,
			mod_revision BIGINT,create_revision BIGINT,lease_id BIGINT,
			version BIGINT,event_type SMALLINT
		);
		CREATE TEMP TABLE kv_events (
			event_id BIGINT,revision BIGINT,key BYTEA,value BYTEA,event_type SMALLINT,
			lease_id BIGINT,create_revision BIGINT,mod_revision BIGINT,version BIGINT,
			PRIMARY KEY(revision,event_id)
		);`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO kv_latest
		SELECT convert_to('/registry/pods/ns/item-' || lpad(i::text,7,'0'),'UTF8'),
		       decode(repeat('78',1024),'hex'),i+1000000,
		       CASE WHEN i <= $2 THEN 201 ELSE 100 END,
		       CASE WHEN i <= $2 THEN 201 ELSE 100 END,90,0,2,0
		FROM generate_series(1,$1) i
	`, rows, max(1, rows/1000))
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO kv_events
		SELECT event_id,revision,key,value,event_type,lease_id,create_revision,
		       mod_revision,version FROM kv_latest WHERE revision <= 100`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		INSERT INTO kv_events
		SELECT event_id-1000000,90,key,value,0,lease_id,90,90,1
		FROM kv_latest WHERE revision > 100`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `UPDATE kv_latest SET lease_id=NULL,version=NULL WHERE key=(SELECT key FROM kv_latest ORDER BY key LIMIT 1)`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `UPDATE kv_events SET lease_id=NULL,version=NULL WHERE key=(SELECT key FROM kv_latest ORDER BY key LIMIT 1)`)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE INDEX ON kv_events(key,revision);
		CREATE INDEX ON kv_events(event_id);
		ANALYZE kv_latest;
		ANALYZE kv_events;`)
	require.NoError(t, err)
}

func exactCountPrototypePool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Skipf("unable to connect to PostgreSQL: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Skipf("unable to ping PostgreSQL: %v", err)
	}
	return pool
}

func TestExactCountPrototypeMatchesCurrentQueries(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	pool := exactCountPrototypePool(t)
	defer pool.Close()
	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)
	defer conn.Release()
	setupExactCountPrototypeFixture(t, conn.Conn(), 1000)

	for _, tc := range []struct {
		name     string
		limit    int64
		maxMod   int64
		keysOnly bool
	}{
		{name: "limited", limit: 100},
		{name: "exact-limit", limit: 1000},
		{name: "all-filtered-carrier", limit: 100, maxMod: -1},
		{name: "filtered-terminal", limit: 100, maxMod: 100},
		{name: "keys-only", limit: 100, keysOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := &backend.RangeQueryOptions{
				StartKey: []byte("/registry/pods/ns/"), EndKey: []byte("/registry/pods/ns0"),
				Limit: tc.limit, MaxModRevision: tc.maxMod, KeysOnly: tc.keysOnly,
				SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
			}
			pageQuery, pageArgs := buildDirectLatestQuery(opts, 100)
			pageRows, err := conn.Query(context.Background(), pageQuery, pageArgs...)
			require.NoError(t, err)
			wantRows, err := scanDirectLatestRows(pageRows)
			require.NoError(t, err)
			wantMore := tc.limit > 0 && int64(len(wantRows)) > tc.limit
			if wantMore {
				wantRows = wantRows[:tc.limit]
			}
			countQuery, countArgs := buildCountQuery(opts, 100)
			var wantCount int64
			require.NoError(t, conn.QueryRow(context.Background(), countQuery, countArgs...).Scan(&wantCount))

			for _, strategy := range []exactCountPrototypeStrategy{
				exactCountMaterializedAggregate,
				exactCountMaterializedWindow,
				exactCountInlineAggregate,
				exactCountScalarSeparate,
			} {
				t.Run(string(strategy), func(t *testing.T) {
					query, args := buildExactCountPrototypeQuery(opts, 100, strategy)
					rows, err := conn.Query(context.Background(), query, args...)
					require.NoError(t, err)
					got, err := scanExactCountPrototypeRows(rows, opts.Limit, opts.KeysOnly)
					require.NoError(t, err)
					require.Equal(t, wantCount, got.count)
					require.Equal(t, wantMore, got.more)
					require.Equal(t, wantRows, got.rows)

					genericArgs := append([]any{pgx.QueryExecModeSimpleProtocol}, args...)
					genericRows, err := conn.Query(context.Background(), query, genericArgs...)
					require.NoError(t, err)
					generic, err := scanExactCountPrototypeRowsGeneric(genericRows, opts.Limit, opts.KeysOnly)
					require.NoError(t, err)
					require.Equal(t, got, generic)
				})
			}
		})
	}
}

func TestExactCountPrototypeQueryShape(t *testing.T) {
	t.Parallel()
	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/a"), EndKey: []byte("/b"), Limit: 500,
		MaxModRevision: 100, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
	}
	query, args := buildExactCountPrototypeQuery(opts, 90, exactCountMaterializedAggregate)
	require.Contains(t, query, "visible AS MATERIALIZED")
	require.Contains(t, query, "COUNT(*)::bigint AS total_count FROM live")
	require.Contains(t, query, "FROM total totals LEFT JOIN page ON true")
	require.Contains(t, query, "payload.key=carrier.key")
	require.Contains(t, query, "payload.revision=carrier.revision")
	require.Contains(t, query, "payload.event_id=carrier.event_id")
	require.Contains(t, query, "ORDER BY carrier.page_ordinal ASC NULLS FIRST")
	require.NotContains(t, query[strings.Index(query, "visible AS"):strings.Index(query, "live AS")], ".value")
	require.Equal(t, []any{opts.StartKey, opts.EndKey, int64(90), int64(100), int64(501)}, args)
}

func BenchmarkExactCountPrototype(b *testing.B) {
	if testing.Short() {
		b.Skip("requires PostgreSQL")
	}
	pool := exactCountPrototypePool(b)
	defer pool.Close()
	conn, err := pool.Acquire(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Release()
	setupExactCountPrototypeFixture(b, conn.Conn(), 150000)

	for _, tc := range []struct {
		name     string
		limit    int64
		maxMod   int64
		keysOnly bool
	}{
		{name: "limit=100", limit: 100},
		{name: "limit=500", limit: 500},
		{name: "limit=1000", limit: 1000},
		{name: "limit=10000", limit: 10000},
		{name: "filtered-empty", limit: 500, maxMod: -1},
		{name: "keys-only", limit: 500, keysOnly: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			opts := &backend.RangeQueryOptions{
				StartKey: []byte("/registry/pods/ns/"), EndKey: []byte("/registry/pods/ns0"),
				Limit: tc.limit, MaxModRevision: tc.maxMod, KeysOnly: tc.keysOnly,
				SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
			}
			b.Run("baseline", func(b *testing.B) {
				pageQuery, pageArgs := buildDirectLatestQuery(opts, 100)
				countQuery, countArgs := buildCountQuery(opts, 100)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rows, err := conn.Query(context.Background(), pageQuery, pageArgs...)
					if err != nil {
						b.Fatal(err)
					}
					rowHint := directLatestRowCapacityHint(opts.Limit)
					if _, _, _, err := scanDirectLatestRowsHinted(rows, rowHint, 0, opts.Limit <= 0); err != nil {
						b.Fatal(err)
					}
					var count int64
					if err := conn.QueryRow(context.Background(), countQuery, countArgs...).Scan(&count); err != nil {
						b.Fatal(err)
					}
				}
			})
			for _, strategy := range []exactCountPrototypeStrategy{
				exactCountMaterializedAggregate,
				exactCountMaterializedWindow,
				exactCountInlineAggregate,
				exactCountScalarSeparate,
			} {
				b.Run(string(strategy), func(b *testing.B) {
					query, args := buildExactCountPrototypeQuery(opts, 100, strategy)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						rows, err := conn.Query(context.Background(), query, args...)
						if err != nil {
							b.Fatal(err)
						}
						if _, err := scanExactCountPrototypeRows(rows, opts.Limit, opts.KeysOnly); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

func TestExactCountPrototypePairedScreen(t *testing.T) {
	if os.Getenv("DOVETAIL_EXACT_COUNT_SCREEN") != "1" {
		t.Skip("set DOVETAIL_EXACT_COUNT_SCREEN=1 to run the 30-sample PostgreSQL screen")
	}
	pool := exactCountPrototypePool(t)
	defer pool.Close()
	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)
	defer conn.Release()

	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/registry/pods/ns/"), EndKey: []byte("/registry/pods/ns0"),
		Limit: 500, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
	}
	pageQuery, pageArgs := buildDirectLatestQuery(opts, 100)
	countQuery, countArgs := buildCountQuery(opts, 100)
	candidateQuery, candidateArgs := buildExactCountPrototypeQuery(opts, 100, exactCountScalarSeparate)

	baseline := make([]time.Duration, 0, 30)
	candidate := make([]time.Duration, 0, 30)
	for fixture := 0; fixture < 3; fixture++ {
		setupExactCountPrototypeFixture(t, conn.Conn(), 150000)
		for pair := 0; pair < 10; pair++ {
			measureBaseline := func() {
				started := time.Now()
				rows, queryErr := conn.Query(context.Background(), pageQuery, pageArgs...)
				require.NoError(t, queryErr)
				rowHint := directLatestRowCapacityHint(opts.Limit)
				_, _, _, scanErr := scanDirectLatestRowsHinted(rows, rowHint, 0, false)
				require.NoError(t, scanErr)
				var count int64
				require.NoError(t, conn.QueryRow(context.Background(), countQuery, countArgs...).Scan(&count))
				require.Equal(t, int64(150000), count)
				baseline = append(baseline, time.Since(started))
			}
			measureCandidate := func() {
				started := time.Now()
				rows, queryErr := conn.Query(context.Background(), candidateQuery, candidateArgs...)
				require.NoError(t, queryErr)
				result, scanErr := scanExactCountPrototypeRows(rows, opts.Limit, false)
				require.NoError(t, scanErr)
				require.Equal(t, int64(150000), result.count)
				require.True(t, result.more)
				candidate = append(candidate, time.Since(started))
			}
			if pair%2 == 0 {
				measureBaseline()
				measureCandidate()
			} else {
				measureCandidate()
				measureBaseline()
			}
		}
	}

	baselineMedian, baselineP95 := exactCountPrototypeQuantiles(baseline)
	candidateMedian, candidateP95 := exactCountPrototypeQuantiles(candidate)
	qualified := exactCountPrototypeQualifies(baselineMedian, baselineP95, candidateMedian, candidateP95)
	t.Logf("baseline median=%s p95=%s; scalar-separate median=%s p95=%s; median change=%.2f%% p95 change=%.2f%%; qualifies=%t",
		baselineMedian, baselineP95, candidateMedian, candidateP95,
		100*(float64(candidateMedian)/float64(baselineMedian)-1),
		100*(float64(candidateP95)/float64(baselineP95)-1), qualified)
}

func exactCountPrototypeQuantiles(samples []time.Duration) (time.Duration, time.Duration) {
	ordered := append([]time.Duration(nil), samples...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	return ordered[len(ordered)/2], ordered[(95*len(ordered)+99)/100-1]
}

func exactCountPrototypeQualifies(baselineMedian, baselineP95, candidateMedian, candidateP95 time.Duration) bool {
	return candidateMedian*100 <= baselineMedian*85 && candidateP95*100 <= baselineP95*85
}

func TestExactCountPrototypeQualificationGate(t *testing.T) {
	t.Parallel()
	require.True(t, exactCountPrototypeQualifies(100*time.Millisecond, 200*time.Millisecond, 85*time.Millisecond, 170*time.Millisecond))
	require.False(t, exactCountPrototypeQualifies(100*time.Millisecond, 200*time.Millisecond, 84*time.Millisecond, 171*time.Millisecond))
	require.False(t, exactCountPrototypeQualifies(100*time.Millisecond, 200*time.Millisecond, 86*time.Millisecond, 169*time.Millisecond))
}
