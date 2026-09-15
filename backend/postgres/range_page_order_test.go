// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// The candidate is the production query; retain an independent pre-change
// baseline by reversing exactly the two qualified ordered-key expressions.
func pageOrderCandidate(t *testing.T, opts *backend.RangeQueryOptions, revision int64) (string, []any) {
	t.Helper()
	return buildDirectLatestQuery(opts, revision)
}

func pageOrderBaseline(t *testing.T, opts *backend.RangeQueryOptions, revision int64) (string, []any) {
	t.Helper()
	query, args := buildDirectLatestQuery(opts, revision)
	if revision <= 0 || opts.SortTarget != backend.SortByKey || opts.SortOrder != backend.SortAscend {
		return query, args
	}
	require.Equal(t, 1, strings.Count(query, "SELECT current.key AS key, prior.value"))
	require.Equal(t, 1, strings.Count(query, "ORDER BY current.key ASC"))
	query = strings.Replace(query, "SELECT current.key AS key, prior.value", "SELECT prior.key, prior.value", 1)
	query = strings.Replace(query, "ORDER BY current.key ASC", "ORDER BY prior.key ASC", 1)
	return query, args
}

func TestPageOrderCandidateShape(t *testing.T) {
	t.Parallel()
	for _, revision := range []int64{-1, 0, 10} {
		for _, order := range []backend.SortOrder{backend.SortAscend, backend.SortDescend} {
			opts := &backend.RangeQueryOptions{StartKey: []byte{0}, EndKey: []byte{255}, Limit: 500, SortTarget: backend.SortByKey, SortOrder: order}
			old, args := pageOrderBaseline(t, opts, revision)
			candidate, candidateArgs := pageOrderCandidate(t, opts, revision)
			require.Equal(t, args, candidateArgs)
			if revision > 0 && order == backend.SortAscend {
				require.NotEqual(t, old, candidate)
				require.Contains(t, candidate, "SELECT current.key AS key")
				require.Contains(t, candidate, "ORDER BY e.revision DESC, e.event_id DESC")
				require.Equal(t, 2, strings.Count(candidate, "LIMIT"))
			} else {
				require.Equal(t, old, candidate)
			}
			require.Equal(t, int64(501), args[len(args)-1])
			count, _ := buildCountQuery(opts, revision)
			require.NotContains(t, count, "current.key AS key")
		}
	}
}

func pageOrderFixture(t *testing.T, ctx context.Context, partitioned bool) *pgx.Conn {
	t.Helper()
	if testing.Short() || os.Getenv("DOVETAIL_TEST_DSN") == "" {
		t.Skip("requires explicit isolated local PostgreSQL18 DSN")
	}
	cfg, err := pgx.ParseConfig(os.Getenv("DOVETAIL_TEST_DSN"))
	require.NoError(t, err)
	local := func(host string) bool {
		return host == "localhost" || host == "127.0.0.1" || host == "::1" || strings.HasPrefix(host, "/")
	}
	require.True(t, local(cfg.Host))
	for _, fallback := range cfg.Fallbacks {
		require.True(t, local(fallback.Host))
	}
	schema := "page_order_" + rand.Text()
	cfg.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	cfg.RuntimeParams["statement_timeout"] = "5s"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	})
	var version int
	require.NoError(t, conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version))
	require.Equal(t, 18, version/10000)
	_, err = conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := pgx.ConnectConfig(cleanup, cfg)
		require.NoError(t, err)
		defer c.Close(cleanup) //nolint:errcheck
		_, err = c.Exec(cleanup, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		require.NoError(t, err)
	})
	partition := ""
	if partitioned {
		partition = " PARTITION BY HASH(event_id)"
	}
	_, err = conn.Exec(ctx, `CREATE TABLE kv_events(event_id bigint,revision bigint,key bytea,value bytea,event_type smallint,
		lease_id bigint,create_revision bigint,mod_revision bigint,version bigint,PRIMARY KEY(revision,event_id))`+partition)
	require.NoError(t, err)
	if partitioned {
		for i := 0; i < 32; i++ {
			_, err = conn.Exec(ctx, fmt.Sprintf("CREATE TABLE events_p%d PARTITION OF kv_events FOR VALUES WITH(MODULUS 32,REMAINDER %d)", i, i))
			require.NoError(t, err)
		}
	}
	_, err = conn.Exec(ctx, `CREATE INDEX ON kv_events(key,revision); CREATE INDEX ON kv_events(event_id);
		CREATE INDEX ON kv_events(key); CREATE INDEX ON kv_events(revision);
		CREATE TABLE kv_latest(key bytea PRIMARY KEY,event_id bigint,revision bigint,mod_revision bigint,create_revision bigint,lease_id bigint,version bigint,event_type smallint) WITH(fillfactor=70)`)
	require.NoError(t, err)
	return conn
}

func pageOrderScan(ctx context.Context, conn *pgx.Conn, query string, args ...any) ([]DirectLatestRow, error) {
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDirectLatestRows(rows)
}

func pageOrderPayload(id int64) []byte {
	value := make([]byte, 2048)
	var seed [16]byte
	binary.LittleEndian.PutUint64(seed[:8], uint64(id))
	for offset := 0; offset < len(value); offset += 32 {
		binary.LittleEndian.PutUint64(seed[8:], uint64(offset))
		digest := sha256.Sum256(seed[:])
		copy(value[offset:], digest[:])
	}
	return value
}

func TestPageOrderExactPageBoundaries(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		t.Run(strconv.FormatBool(partitioned), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			conn := pageOrderFixture(t, ctx, partitioned)
			_, err := conn.Exec(ctx, `INSERT INTO kv_events SELECT i,10,convert_to('k'||lpad(i::text,4,'0'),'UTF8'),'old',0,0,1,10,1 FROM generate_series(1,503) i;
		INSERT INTO kv_events SELECT 1000+i,20,convert_to('k'||lpad(i::text,4,'0'),'UTF8'),'new',0,0,1,20,2 FROM generate_series(1,503) i WHERE i%2=0;
		INSERT INTO kv_latest SELECT DISTINCT ON(key) key,event_id,revision,mod_revision,create_revision,lease_id,version,event_type FROM kv_events ORDER BY key,revision DESC,event_id DESC`)
			require.NoError(t, err)
			for _, n := range []int{0, 500, 501, 503} {
				for _, filter := range []bool{false, true} {
					opts := &backend.RangeQueryOptions{StartKey: []byte("k0001"), EndKey: []byte(fmt.Sprintf("k%04d", n+1)), Limit: 500, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend}
					if filter {
						opts.MinModRevision = 11
					}
					for _, candidate := range []bool{false, true} {
						q, args := pageOrderBaseline(t, opts, 10)
						if candidate {
							q, args = pageOrderCandidate(t, opts, 10)
						}
						got, err := pageOrderScan(ctx, conn, q, args...)
						require.NoError(t, err)
						want := min(n, 501)
						if filter {
							want = 0
						}
						require.Len(t, got, want)
						for i, row := range got {
							require.Equal(t, []byte(fmt.Sprintf("k%04d", i+1)), row.Key)
							require.Equal(t, []byte("old"), row.Value)
						}
						require.Equal(t, !filter && n > 500, len(got) > 500)
						q, args = buildCountQuery(opts, 10)
						var count int64
						require.NoError(t, conn.QueryRow(ctx, q, args...).Scan(&count))
						require.Equal(t, int64(n), count)
					}
				}
			}
			opts := &backend.RangeQueryOptions{StartKey: []byte("k0500\x00"), EndKey: []byte("l"), Limit: 500, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend}
			q, args := pageOrderCandidate(t, opts, 10)
			got, err := pageOrderScan(ctx, conn, q, args...)
			require.NoError(t, err)
			require.Len(t, got, 3)
			require.Equal(t, []byte("k0501"), got[0].Key)
		})
	}
}

func TestPageOrderCandidateParity(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		t.Run(strconv.FormatBool(partitioned), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			conn := pageOrderFixture(t, ctx, partitioned)
			var events []DirectLatestRow
			add := func(key []byte, rev int64, deleted bool) {
				kind := int16(0)
				if deleted {
					kind = 1
				}
				id := int64(len(events) + 1)
				events = append(events, DirectLatestRow{Key: key, Value: []byte(strconv.FormatInt(id, 10)), EventID: id, Revision: rev, ModRevision: rev, CreateRevision: 1, Version: id, EventType: kind})
			}
			for i := 0; i < 620; i++ {
				key := []byte(fmt.Sprintf("k%04d", i))
				if i%11 != 0 {
					add(key, 5, false)
					add(key, 10, i%7 == 0)
					if i%13 == 0 {
						add(key, 10, false)
					}
				}
				if i%2 == 0 || i%11 == 0 {
					add(key, 20, i%3 == 0)
				}
			}
			for _, key := range [][]byte{{0}, {0, 255}, {128}, {255}} {
				add(key, 5, false)
				add(key, 20, true)
			}
			rows := make([][]any, 0, len(events))
			for _, e := range events {
				rows = append(rows, []any{e.EventID, e.Revision, e.Key, e.Value, e.EventType, e.LeaseID, e.CreateRevision, e.ModRevision, e.Version})
			}
			_, err := conn.CopyFrom(ctx, pgx.Identifier{"kv_events"}, []string{"event_id", "revision", "key", "value", "event_type", "lease_id", "create_revision", "mod_revision", "version"}, pgx.CopyFromRows(rows))
			require.NoError(t, err)
			_, err = conn.Exec(ctx, `INSERT INTO kv_latest SELECT DISTINCT ON(key) key,event_id,revision,mod_revision,create_revision,lease_id,version,event_type FROM kv_events ORDER BY key,revision DESC,event_id DESC`)
			require.NoError(t, err)
			for _, limit := range []int64{0, 1, 500, 501} {
				for _, filter := range []bool{false, true} {
					for _, keysOnly := range []bool{false, true} {
						opts := &backend.RangeQueryOptions{StartKey: []byte{0}, Limit: limit, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend, KeysOnly: keysOnly}
						if filter {
							opts.MinModRevision = 10
							opts.EndKey = []byte{128}
						}
						latest := map[string]DirectLatestRow{}
						for _, e := range events {
							if e.Revision <= 10 && bytes.Compare(e.Key, opts.StartKey) >= 0 && (len(opts.EndKey) == 0 || bytes.Compare(e.Key, opts.EndKey) < 0) {
								old, ok := latest[string(e.Key)]
								if !ok || e.Revision > old.Revision || e.Revision == old.Revision && e.EventID > old.EventID {
									latest[string(e.Key)] = e
								}
							}
						}
						want := []DirectLatestRow{}
						var count int64
						for _, e := range latest {
							if e.EventType != 0 {
								continue
							}
							count++
							if e.ModRevision < opts.MinModRevision {
								continue
							}
							if keysOnly {
								e.Value = nil
							}
							want = append(want, e)
						}
						sort.Slice(want, func(i, j int) bool { return bytes.Compare(want[i].Key, want[j].Key) < 0 })
						if limit > 0 && int64(len(want)) > limit+1 {
							want = want[:limit+1]
						}
						for _, candidate := range []bool{false, true} {
							q, args := pageOrderBaseline(t, opts, 10)
							if candidate {
								q, args = pageOrderCandidate(t, opts, 10)
							}
							got, err := pageOrderScan(ctx, conn, q, args...)
							require.NoError(t, err)
							require.Equal(t, want, got)
						}
						q, args := buildCountQuery(opts, 10)
						var gotCount int64
						require.NoError(t, conn.QueryRow(ctx, q, args...).Scan(&gotCount))
						require.Equal(t, count, gotCount)
					}
				}
			}
		})
	}
}

func TestPageOrderPreparedQualification(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_PAGE_ORDER_QUALIFY") != "1" {
		t.Skip("opt-in bounded page qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for _, depth := range []int{2, 20} {
		for _, percent := range []int{1, 100} {
			t.Run(fmt.Sprintf("depth%d/ahead%d", depth, percent), func(t *testing.T) {
				conn := pageOrderFixture(t, ctx, true)
				_, err := conn.Exec(ctx, "SET statement_timeout='120s'; ALTER TABLE kv_events ALTER COLUMN value SET STORAGE MAIN")
				require.NoError(t, err)
				row := int64(0)
				_, err = conn.CopyFrom(ctx, pgx.Identifier{"kv_events"}, []string{"event_id", "revision", "key", "value", "event_type", "lease_id", "create_revision", "mod_revision", "version"}, pgx.CopyFromFunc(func() ([]any, error) {
					row++
					if row > int64(10000*depth) {
						return nil, nil
					}
					rev := (row-1)/10000 + 1
					return []any{row, rev, []byte(fmt.Sprintf("k%05d", (row-1)%10000+1)), pageOrderPayload(row), int16(0), int64(0), int64(1), rev, rev}, nil
				}))
				require.NoError(t, err)
				_, err = conn.Exec(ctx, `INSERT INTO kv_latest SELECT key,event_id,revision,mod_revision,create_revision,lease_id,version,event_type FROM kv_events WHERE revision=$1`, depth)
				require.NoError(t, err)
				_, err = conn.Exec(ctx, `WITH added AS(INSERT INTO kv_events SELECT $1*10000+i,$1+1,convert_to('k'||lpad(i::text,5,'0'),'UTF8'),'new',0,0,1,$1+1,$1+1 FROM generate_series(1,10000) i WHERE (i*37)%100<$2 RETURNING *) UPDATE kv_latest l SET event_id=e.event_id,revision=e.revision,mod_revision=e.mod_revision,version=e.version FROM added e WHERE l.key=e.key`, depth, percent)
				require.NoError(t, err)
				for i := 0; i < 32; i++ {
					_, err = conn.Exec(ctx, fmt.Sprintf("ANALYZE events_p%d", i))
					require.NoError(t, err)
				}
				_, err = conn.Exec(ctx, "ANALYZE kv_latest; ANALYZE kv_events")
				require.NoError(t, err)
				_, err = conn.Exec(ctx, "SET statement_timeout='5s'")
				require.NoError(t, err)
				var size int64
				require.NoError(t, conn.QueryRow(ctx, `SELECT sum(pg_total_relation_size(relid)) FROM pg_partition_tree('kv_events') WHERE isleaf`).Scan(&size))
				t.Logf("payload=deterministic-high-entropy-2048B leaf_total_bytes=%d", size)
				for _, mode := range []string{"force_custom_plan", "force_generic_plan", "auto"} {
					t.Run(mode, func(t *testing.T) {
						_, err = conn.Exec(ctx, "DEALLOCATE ALL; SET plan_cache_mode="+mode)
						require.NoError(t, err)
						opts := &backend.RangeQueryOptions{StartKey: []byte("k"), EndKey: []byte("l"), Limit: 500, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend}
						old, _ := pageOrderBaseline(t, opts, int64(depth))
						candidate, _ := pageOrderCandidate(t, opts, int64(depth))
						for i, q := range []string{old, candidate} {
							_, err = conn.Exec(ctx, fmt.Sprintf("PREPARE page%d(bytea,bytea,bigint,bigint) AS %s", i, q))
							require.NoError(t, err)
						}
						var timedOut [2]bool
						for attempt := 0; attempt < 11; attempt++ {
							r := depth
							if attempt < 8 && attempt%3 == 0 {
								r = depth + 1
							}
							first, last := 1, 10001
							if attempt < 8 && attempt%2 == 1 {
								first, last = 4001, 6001
							}
							var reference []DirectLatestRow
							for order := 0; order < 2; order++ {
								i := (attempt + order) % 2
								if timedOut[i] {
									continue
								}
								command := fmt.Sprintf("EXECUTE page%d('k%05d'::bytea,'k%05d'::bytea,%d,501)", i, first, last, r)
								start := time.Now()
								got, err := pageOrderScan(ctx, conn, command, pgx.QueryExecModeSimpleProtocol)
								if err != nil {
									var pgErr *pgconn.PgError
									require.ErrorAs(t, err, &pgErr)
									require.Equal(t, "57014", pgErr.Code)
									timedOut[i] = true
									t.Logf("incomplete attempt=%d query=%d timeout=%v", attempt, i, err)
									continue
								}
								elapsed := time.Since(start)
								require.Len(t, got, 501)
								for offset, actual := range got {
									key := first + offset
									rev := depth
									if r > depth && (key*37)%100 < percent {
										rev = depth + 1
									}
									id := int64((rev-1)*10000 + key)
									value := pageOrderPayload(id)
									if rev > depth {
										value = []byte("new")
									}
									require.Equal(t, DirectLatestRow{Key: []byte(fmt.Sprintf("k%05d", key)), Value: value, EventID: id, Revision: int64(rev), ModRevision: int64(rev), CreateRevision: 1, Version: int64(rev)}, actual)
								}
								if reference != nil {
									require.Equal(t, reference, got)
								}
								reference = got
								t.Logf("attempt=%d query=%d ms=%.3f", attempt, i, float64(elapsed.Microseconds())/1000)
							}
						}
						for i := 0; i < 2; i++ {
							var custom, generic int64
							require.NoError(t, conn.QueryRow(ctx, "SELECT custom_plans,generic_plans FROM pg_prepared_statements WHERE name=$1", pgx.QueryExecModeExec, fmt.Sprintf("page%d", i)).Scan(&custom, &generic))
							var raw []byte
							options := "ANALYZE,BUFFERS,SETTINGS,FORMAT JSON"
							if timedOut[i] {
								options = "SETTINGS,FORMAT JSON"
							}
							require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("EXPLAIN (%s) EXECUTE page%d('k'::bytea,'l'::bytea,%d,501)", options, i, depth), pgx.QueryExecModeSimpleProtocol).Scan(&raw))
							var plan any
							require.NoError(t, json.Unmarshal(raw, &plan))
							t.Logf("query=%d complete=%t custom=%d generic=%d plan=%s", i, !timedOut[i], custom, generic, raw)
						}
					})
				}
			})
		}
	}
}
