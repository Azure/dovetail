// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/mem"
)

const directRangeEncodingChunkSize = 1 << 20

var errDirectRangeEncodingLimit = errors.New("direct Range encoding exceeds limit")

// directRangeChunkWriter is a test-only prototype. It writes protobuf fields
// forward into fixed-size immutable chunks and never exposes partially built data.
type directRangeChunkWriter struct {
	chunks  [][]byte
	logical int
	maximum int
}

func (w *directRangeChunkWriter) appendByte(value byte) error {
	return w.appendBytes([]byte{value})
}

func (w *directRangeChunkWriter) appendVarint(value uint64) error {
	var encoded [10]byte
	i := 0
	for value >= 0x80 {
		encoded[i] = byte(value) | 0x80
		value >>= 7
		i++
	}
	encoded[i] = byte(value)
	return w.appendBytes(encoded[:i+1])
}

func (w *directRangeChunkWriter) appendBytes(value []byte) error {
	if w.maximum > 0 && len(value) > w.maximum-w.logical {
		return errDirectRangeEncodingLimit
	}
	for len(value) > 0 {
		if len(w.chunks) == 0 || len(w.chunks[len(w.chunks)-1]) == cap(w.chunks[len(w.chunks)-1]) {
			w.chunks = append(w.chunks, make([]byte, 0, directRangeEncodingChunkSize))
		}
		last := len(w.chunks) - 1
		available := cap(w.chunks[last]) - len(w.chunks[last])
		copied := len(value)
		if copied > available {
			copied = available
		}
		w.chunks[last] = append(w.chunks[last], value[:copied]...)
		w.logical += copied
		value = value[copied:]
	}
	return nil
}

func (w *directRangeChunkWriter) appendDelimitedField(tag byte, value []byte) error {
	if err := w.appendByte(tag); err != nil {
		return err
	}
	if err := w.appendVarint(uint64(len(value))); err != nil {
		return err
	}
	return w.appendBytes(value)
}

func (w *directRangeChunkWriter) capacity() int {
	return len(w.chunks) * directRangeEncodingChunkSize
}

func (w *directRangeChunkWriter) flatten() []byte {
	result := make([]byte, 0, w.logical)
	for _, chunk := range w.chunks {
		result = append(result, chunk...)
	}
	return result
}

type directRangeEncodingResult struct {
	chunks   [][]byte
	logical  int
	capacity int
	rows     int
}

func encodeDirectRangeRows(
	ctx context.Context,
	rows pgx.Rows,
	header *etcdserverpb.ResponseHeader,
	limit int,
	count int64,
	maximum int,
) (directRangeEncodingResult, error) {
	w := directRangeChunkWriter{maximum: maximum}
	headerBytes, err := header.MarshalVT()
	if err != nil {
		return directRangeEncodingResult{}, err
	}
	if err := w.appendDelimitedField(0x0a, headerBytes); err != nil {
		return directRangeEncodingResult{}, err
	}

	encodedRows := 0
	more := false
	for {
		if err := ctx.Err(); err != nil {
			return directRangeEncodingResult{}, err
		}
		if !rows.Next() {
			break
		}
		if limit > 0 && encodedRows == limit {
			more = true
			break
		}
		raw := rows.RawValues()
		if len(raw) < 9 {
			return directRangeEncodingResult{}, fmt.Errorf("unexpected column count %d", len(raw))
		}
		kv := mvccpb.KeyValue{
			Key:            raw[0],
			CreateRevision: decBinInt64(raw[5]),
			ModRevision:    decBinInt64(raw[4]),
			Version:        decBinInt64(raw[7]),
			Value:          raw[1],
			Lease:          decBinInt64(raw[6]),
		}
		if err := w.appendByte(0x12); err != nil {
			return directRangeEncodingResult{}, err
		}
		if err := w.appendVarint(uint64(kv.SizeVT())); err != nil {
			return directRangeEncodingResult{}, err
		}
		if err := appendDirectKeyValue(&w, &kv); err != nil {
			return directRangeEncodingResult{}, err
		}
		encodedRows++
	}
	if err := rows.Err(); err != nil {
		return directRangeEncodingResult{}, err
	}
	if more {
		if err := w.appendBytes([]byte{0x18, 0x01}); err != nil {
			return directRangeEncodingResult{}, err
		}
	}
	if count != 0 {
		if err := w.appendByte(0x20); err != nil {
			return directRangeEncodingResult{}, err
		}
		if err := w.appendVarint(uint64(count)); err != nil {
			return directRangeEncodingResult{}, err
		}
	}
	return directRangeEncodingResult{
		chunks:   w.chunks,
		logical:  w.logical,
		capacity: w.capacity(),
		rows:     encodedRows,
	}, nil
}

func appendDirectKeyValue(w *directRangeChunkWriter, kv *mvccpb.KeyValue) error {
	if len(kv.Key) > 0 {
		if err := w.appendDelimitedField(0x0a, kv.Key); err != nil {
			return err
		}
	}
	if kv.CreateRevision != 0 {
		if err := w.appendByte(0x10); err != nil {
			return err
		}
		if err := w.appendVarint(uint64(kv.CreateRevision)); err != nil {
			return err
		}
	}
	if kv.ModRevision != 0 {
		if err := w.appendByte(0x18); err != nil {
			return err
		}
		if err := w.appendVarint(uint64(kv.ModRevision)); err != nil {
			return err
		}
	}
	if kv.Version != 0 {
		if err := w.appendByte(0x20); err != nil {
			return err
		}
		if err := w.appendVarint(uint64(kv.Version)); err != nil {
			return err
		}
	}
	if len(kv.Value) > 0 {
		if err := w.appendDelimitedField(0x2a, kv.Value); err != nil {
			return err
		}
	}
	if kv.Lease != 0 {
		if err := w.appendByte(0x30); err != nil {
			return err
		}
		if err := w.appendVarint(uint64(kv.Lease)); err != nil {
			return err
		}
	}
	return nil
}

func encodeCurrentRangeRows(rows pgx.Rows, header *etcdserverpb.ResponseHeader, limit int, count int64) ([]byte, error) {
	rowHint := limit
	unlimited := limit == 0
	if unlimited {
		rowHint = initialLatestEntryCapacity
	} else {
		rowHint++
	}
	scanned, _, _, err := scanDirectLatestRowsHinted(rows, rowHint, 0, unlimited)
	if err != nil {
		return nil, err
	}
	more := limit > 0 && len(scanned) > limit
	if more {
		scanned = scanned[:limit]
	}
	backing := make([]mvccpb.KeyValue, len(scanned))
	kvs := make([]*mvccpb.KeyValue, len(scanned))
	for i := range scanned {
		row := &scanned[i]
		backing[i] = mvccpb.KeyValue{
			Key:            row.Key,
			CreateRevision: row.CreateRevision,
			ModRevision:    row.ModRevision,
			Version:        row.Version,
			Value:          row.Value,
			Lease:          row.LeaseID,
		}
		kvs[i] = &backing[i]
	}
	response := &etcdserverpb.RangeResponse{Header: header, Kvs: kvs, More: more, Count: count}
	encoded := make([]byte, response.SizeVT())
	n, err := response.MarshalToVT(encoded)
	if err != nil {
		return nil, err
	}
	return encoded[:n], nil
}

func TestDirectRangeChunkEncodingMatchesCurrent(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		rows      int
		valueSize int
		nullEvery int
		limit     int
	}{
		{name: "unlimited", rows: 100, valueSize: 1024},
		{name: "empty non-null", rows: 100},
		{name: "keys only", rows: 100, valueSize: 1024, nullEvery: 1},
		{name: "exact limit", rows: 1000, valueSize: 1024, limit: 1000},
		{name: "limit and sentinel", rows: 1001, valueSize: 1024, limit: 1000},
		{name: "limit with many remaining", rows: 2000, valueSize: 1024, limit: 1000},
		{name: "chunk boundary", rows: 1025, valueSize: 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			header := &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 128, RaftTerm: 256}
			count := int64(tc.rows)
			currentRows := newBenchmarkDirectRows(tc.rows, tc.valueSize, tc.nullEvery)
			current, err := encodeCurrentRangeRows(currentRows, header, tc.limit, count)
			if err != nil {
				t.Fatal(err)
			}
			directRows := newBenchmarkDirectRows(tc.rows, tc.valueSize, tc.nullEvery)
			direct, err := encodeDirectRangeRows(context.Background(), directRows, header, tc.limit, count, 0)
			if err != nil {
				t.Fatal(err)
			}
			if got := (&directRangeChunkWriter{chunks: direct.chunks, logical: direct.logical}).flatten(); !bytes.Equal(got, current) {
				t.Fatalf("wire mismatch: direct=%d current=%d", len(got), len(current))
			}
			var decoded etcdserverpb.RangeResponse
			if err := decoded.UnmarshalVT(current); err != nil {
				t.Fatal(err)
			}
			if len(decoded.Kvs) != direct.rows {
				t.Fatalf("decoded %d KVs, direct encoded %d", len(decoded.Kvs), direct.rows)
			}
		})
	}
}

func TestDirectRangeChunkEncodingErrors(t *testing.T) {
	t.Parallel()

	header := &etcdserverpb.ResponseHeader{Revision: 1}
	t.Run("maximum", func(t *testing.T) {
		rows := newBenchmarkDirectRows(2, 1024, 0)
		_, err := encodeDirectRangeRows(context.Background(), rows, header, 0, 2, 32)
		if !errors.Is(err, errDirectRangeEncodingLimit) {
			t.Fatalf("got %v, want size limit", err)
		}
	})
	t.Run("rows error", func(t *testing.T) {
		rows := newBenchmarkDirectRows(10, 16, 0)
		rows.errAfter = 3
		rows.terminalErr = errors.New("rows failed")
		_, err := encodeDirectRangeRows(context.Background(), rows, header, 0, 10, 0)
		if !errors.Is(err, rows.terminalErr) {
			t.Fatalf("got %v, want rows error", err)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		rows := newBenchmarkDirectRows(10, 16, 0)
		_, err := encodeDirectRangeRows(ctx, rows, header, 0, 10, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want canceled", err)
		}
	})
}

type directRangeAggregateRelease struct {
	remaining atomic.Int64
	released  atomic.Int64
}

func (r *directRangeAggregateRelease) done() {
	if r.remaining.Add(-1) == 0 {
		r.released.Add(1)
	}
}

type directRangeChunkPool struct {
	once    sync.Once
	release func()
}

func (p *directRangeChunkPool) Get(length int) *[]byte {
	result := make([]byte, length)
	return &result
}

func (p *directRangeChunkPool) Put(value *[]byte) {
	*value = nil
	p.once.Do(p.release)
}

func TestDirectRangeChunkAggregateRelease(t *testing.T) {
	t.Parallel()

	release := &directRangeAggregateRelease{}
	release.remaining.Store(2)
	firstBytes := make([]byte, directRangeEncodingChunkSize)
	secondBytes := make([]byte, directRangeEncodingChunkSize)
	first := mem.NewBuffer(&firstBytes, &directRangeChunkPool{release: release.done})
	second := mem.NewBuffer(&secondBytes, &directRangeChunkPool{release: release.done})
	first.Ref()
	first.Free()
	if release.released.Load() != 0 {
		t.Fatal("released before final references")
	}
	first.Free()
	if release.released.Load() != 0 {
		t.Fatal("released before all chunks")
	}
	second.Free()
	if release.released.Load() != 1 {
		t.Fatalf("released %d times, want once", release.released.Load())
	}
}

func BenchmarkDirectRangeEncodingPostgres(b *testing.B) {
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
	conn, err := pool.Acquire(ctx)
	if err != nil {
		b.Skipf("unable to acquire PostgreSQL connection: %v", err)
	}
	defer conn.Release()

	const rowCount = 10_000
	const valueSize = 2048
	const tableName = "range_direct_encoding_benchmark"
	if _, err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName); err != nil {
		b.Fatal(err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TEMP TABLE %s AS
		SELECT convert_to('/registry/configmaps/dovetail-bench-list/cm-' || i, 'UTF8')::bytea AS key,
		       decode(repeat('78', $2), 'hex') AS value,
		       i::int8 AS event_id, i::int8 AS revision, i::int8 AS mod_revision,
		       i::int8 AS create_revision, 0::int8 AS lease_id,
		       1::int8 AS version, 0::int2 AS event_type
		FROM generate_series(1, $1) AS i`, tableName), rowCount, valueSize); err != nil {
		b.Fatal(err)
	}
	query := fmt.Sprintf(`SELECT key, value, event_id, revision, mod_revision,
		create_revision, lease_id, version, event_type FROM %s ORDER BY key`, tableName)
	header := &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: rowCount + 1, RaftTerm: 1}

	for _, mode := range []string{"current", "direct"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				rows, err := conn.Query(ctx, query)
				if err != nil {
					b.Fatal(err)
				}
				if mode == "current" {
					_, err = encodeCurrentRangeRows(rows, header, 0, rowCount)
				} else {
					_, err = encodeDirectRangeRows(ctx, rows, header, 0, rowCount, 0)
				}
				rows.Close()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDirectRangeEncodingSynthetic(b *testing.B) {
	for _, tc := range []struct {
		name      string
		rows      int
		valueSize int
		nullEvery int
		limit     int
	}{
		{name: "production-150k", rows: 150_000, valueSize: 1024},
		{name: "unlimited-10k", rows: 10_000, valueSize: 2048},
		{name: "empty-values", rows: 1000},
		{name: "keys-only-null", rows: 1000, valueSize: 1024, nullEvery: 1},
		{name: "limited-more", rows: 1001, valueSize: 1024, limit: 1000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			header := &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 150_001, RaftTerm: 1}
			count := int64(tc.rows)
			b.Run("current", func(b *testing.B) {
				rows := newBenchmarkDirectRows(tc.rows, tc.valueSize, tc.nullEvery)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rows.reset()
					encoded, err := encodeCurrentRangeRows(rows, header, tc.limit, count)
					if err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(len(encoded)), "logical-B/op")
				}
			})
			b.Run("direct", func(b *testing.B) {
				rows := newBenchmarkDirectRows(tc.rows, tc.valueSize, tc.nullEvery)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rows.reset()
					encoded, err := encodeDirectRangeRows(context.Background(), rows, header, tc.limit, count, 0)
					if err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(encoded.logical), "logical-B/op")
					b.ReportMetric(float64(encoded.capacity), "capacity-B/op")
				}
			})
		})
	}
}
