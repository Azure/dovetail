// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func BenchmarkScanDirectLatestRows(b *testing.B) {
	if testing.Short() {
		b.Skip("requires PostgreSQL")
	}

	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		b.Skipf("unable to connect to PostgreSQL: %v", err)
	}
	defer pool.Close()
	ctx := context.Background()
	if err := pool.Ping(ctx); err != nil {
		b.Skipf("unable to ping PostgreSQL: %v", err)
	}

	for _, tc := range []struct {
		rows      int
		valueSize int
	}{
		{rows: 100, valueSize: 0},
		{rows: 1000, valueSize: 2048},
		{rows: 10000, valueSize: 2048},
	} {
		b.Run(fmt.Sprintf("rows=%d/value=%d", tc.rows, tc.valueSize), func(b *testing.B) {
			conn, err := pool.Acquire(ctx)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Release()

			tableName := fmt.Sprintf("range_direct_benchmark_%d_%d", tc.rows, tc.valueSize)
			if _, err = conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName); err != nil {
				b.Fatal(err)
			}
			_, err = conn.Exec(ctx, fmt.Sprintf(`CREATE TEMP TABLE %s AS
				SELECT convert_to('/registry/pods/pod-' || i, 'UTF8')::bytea AS key,
				       decode(repeat('78', $2), 'hex') AS value,
				       i::int8 AS event_id, i::int8 AS revision, i::int8 AS mod_revision,
				       i::int8 AS create_revision, 0::int8 AS lease_id,
				       1::int8 AS version, 0::int2 AS event_type
				FROM generate_series(1, $1) AS i`, tableName), tc.rows, tc.valueSize)
			if err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := conn.Query(ctx, fmt.Sprintf(`SELECT key, value, event_id, revision,
					mod_revision, create_revision, lease_id, version, event_type
					FROM %s ORDER BY key`, tableName))
				if err != nil {
					b.Fatal(err)
				}
				result, _, _, err := scanDirectLatestRowsHinted(rows, tc.rows, 0, 0)
				rows.Close()
				if err != nil {
					b.Fatal(err)
				}
				if len(result) != tc.rows {
					b.Fatalf("got %d rows, want %d", len(result), tc.rows)
				}
			}
		})
	}
}
