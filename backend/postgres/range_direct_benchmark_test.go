// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type benchmarkDirectRows struct {
	rowCount    int
	valueSize   int
	nullEvery   int
	index       int
	closed      bool
	fields      []pgconn.FieldDescription
	raw         [9][]byte
	key         []byte
	values      [][]byte
	int64Buf    [6][8]byte
	int16Buf    [2]byte
	errAfter    int
	terminalErr error
	failed      bool
}

func newBenchmarkDirectRows(rowCount, valueSize, nullEvery int) *benchmarkDirectRows {
	r := &benchmarkDirectRows{
		rowCount:  rowCount,
		valueSize: valueSize,
		nullEvery: nullEvery,
		fields:    make([]pgconn.FieldDescription, 9),
		key:       make([]byte, 0, 80),
		values:    make([][]byte, 16),
	}
	for i := range r.fields {
		r.fields[i].Format = pgx.BinaryFormatCode
	}
	for variant := range r.values {
		value := make([]byte, valueSize)
		state := uint64(variant + 1)
		for i := range value {
			state ^= state << 13
			state ^= state >> 7
			state ^= state << 17
			value[i] = byte(state)
		}
		r.values[variant] = value
	}
	return r
}

func (r *benchmarkDirectRows) reset() {
	r.index = 0
	r.closed = false
	r.failed = false
}

func (r *benchmarkDirectRows) Close() { r.closed = true }

func (r *benchmarkDirectRows) Err() error {
	if r.failed {
		return r.terminalErr
	}
	return nil
}

func (r *benchmarkDirectRows) CommandTag() pgconn.CommandTag { return pgconn.CommandTag{} }

func (r *benchmarkDirectRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }

func (r *benchmarkDirectRows) Next() bool {
	if r.terminalErr != nil && r.index >= r.errAfter {
		r.failed = true
		r.closed = true
		return false
	}
	if r.index >= r.rowCount {
		r.closed = true
		return false
	}

	r.key = strconv.AppendInt(append(r.key[:0], "/registry/configmaps/dovetail-bench-list/cm-"...), int64(r.index), 10)
	r.raw[0] = r.key
	if r.nullEvery > 0 && r.index%r.nullEvery == 0 {
		r.raw[1] = nil
	} else {
		r.raw[1] = r.values[r.index%len(r.values)]
	}
	for i := range r.int64Buf {
		binary.BigEndian.PutUint64(r.int64Buf[i][:], uint64(r.index+1))
		r.raw[i+2] = r.int64Buf[i][:]
	}
	r.raw[8] = r.int16Buf[:]
	r.index++
	return true
}

func (r *benchmarkDirectRows) Scan(...any) error {
	return fmt.Errorf("benchmark rows only support RawValues")
}

func (r *benchmarkDirectRows) Values() ([]any, error) {
	return nil, fmt.Errorf("benchmark rows only support RawValues")
}

func (r *benchmarkDirectRows) RawValues() [][]byte { return r.raw[:] }

func (r *benchmarkDirectRows) Conn() *pgx.Conn { return nil }

func BenchmarkScanDirectLatestRowsSynthetic(b *testing.B) {
	for _, tc := range []struct {
		name      string
		rows      int
		valueSize int
		nullEvery int
		rowHint   int
		unlimited bool
	}{
		{name: "empty-values", rows: 100, rowHint: 100},
		{name: "keys-only-null", rows: 10_000, valueSize: 1024, nullEvery: 1, rowHint: 10_000},
		{name: "unlimited", rows: 10_000, valueSize: 1024, rowHint: 100, unlimited: true},
		{name: "limited", rows: 10_000, valueSize: 1024, rowHint: 10_000},
		{name: "boundary-minus-one", rows: 4, valueSize: 1024*1024 - 1, rowHint: 4},
		{name: "boundary", rows: 4, valueSize: 1024 * 1024, rowHint: 4},
		{name: "oversized", rows: 4, valueSize: 1024*1024 + 1, rowHint: 4},
		{name: "production-150k", rows: 150_000, valueSize: 1024, rowHint: 100, unlimited: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rows := newBenchmarkDirectRows(tc.rows, tc.valueSize, tc.nullEvery)
			payloadBytes := tc.rows * tc.valueSize
			if tc.nullEvery > 0 {
				payloadBytes -= ((tc.rows + tc.nullEvery - 1) / tc.nullEvery) * tc.valueSize
			}
			b.ReportAllocs()
			b.ReportMetric(float64(payloadBytes), "value-payload-B/op")
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows.reset()
				result, _, _, err := scanDirectLatestRowsHinted(rows, tc.rowHint, 0, tc.unlimited)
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
				result, _, _, err := scanDirectLatestRowsHinted(rows, tc.rows, 0, false)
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
