// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"math"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestRangeStreamPage(t *testing.T) {
	t.Parallel()
	large := bytes.Repeat([]byte("x"), 2<<20)
	for _, tt := range []struct {
		name       string
		keysOnly   bool
		limit      int64
		include    int
		more       bool
		oversized  bool
		hardMax    int
		wantError  bool
		keySizes   []int
		valueSizes []int32
	}{
		{name: "byte lookahead", limit: 3, include: 1, more: true, valueSizes: []int32{1, int32(len(large)), 1}},
		{name: "oversized row makes progress", limit: 2, include: 1, more: true, oversized: true, valueSizes: []int32{int32(len(large)), 1}},
		{name: "row lookahead", limit: 1, include: 1, more: true, valueSizes: []int32{1, 1}},
		{name: "exact fit last row", limit: 1, include: 1, valueSizes: []int32{1}},
		{name: "empty value before nonempty value", limit: 2, include: 2, valueSizes: []int32{0, 1}},
		{name: "keys only", keysOnly: true, limit: 3, include: 2, valueSizes: []int32{0, 0}},
		{name: "empty range", limit: 3},
		{name: "hard limit rejects first value before loading", limit: 2, hardMax: 128, wantError: true, valueSizes: []int32{int32(len(large)), 1}},
		{name: "hard limit rejects first key before loading", keysOnly: true, limit: 2, hardMax: 128, wantError: true, keySizes: []int{1024}, valueSizes: []int32{0}},
		{name: "hard limit defers oversized value lookahead", limit: 2, include: 1, more: true, hardMax: 128, valueSizes: []int32{1, int32(len(large))}},
		{name: "hard limit defers oversized key lookahead", keysOnly: true, limit: 2, include: 1, more: true, hardMax: 128, keySizes: []int{2, 1024}, valueSizes: []int32{0, 0}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			start, end := []byte("k\x00"), []byte("z")
			want := make([]*mvccpb.KeyValue, 0, tt.include)
			meta := &rangeStreamTestRows{}
			payload := &rangeStreamTestRows{}
			var ids, revisions []int64
			targetBytes := 0
			for i, size := range tt.valueSizes {
				key := []byte{'k', byte(i)}
				if tt.keySizes != nil {
					key = append(key, bytes.Repeat([]byte("x"), tt.keySizes[i]-len(key))...)
				}
				id, revision := int64(i+120), int64(i+150)
				meta.data = append(meta.data, []any{int32(len(key)), id, revision, revision, revision, int64(1), int64(513), size})
				if i >= tt.include {
					continue
				}
				kv := &mvccpb.KeyValue{Key: key, CreateRevision: revision, ModRevision: revision, Version: 1, Lease: 513}
				row := []any{int64(i + 1), key}
				if !tt.keysOnly {
					kv.Value = large[:size]
					row = append(row, kv.Value)
				}
				ids, revisions = append(ids, id), append(revisions, revision)
				payload.data = append(payload.data, row)
				want = append(want, kv)
				targetBytes += protowire.SizeTag(2) + protowire.SizeBytes(kv.SizeVT())
			}
			maxBytes := tt.hardMax
			if maxBytes == 0 {
				maxBytes = 4 << 20
			}
			if tt.oversized {
				maxBytes = targetBytes // verify a KV exactly at the hard limit fits
			}
			if tt.oversized || targetBytes == 0 {
				targetBytes = 1
			}
			calls := 0
			s := &Snapshot{tx: &rangeStreamTestTx{query: func(sql string, args []any) pgx.Rows {
				calls++
				if calls == 1 {
					require.Contains(t, sql, latestAsOfLateral)
					require.Contains(t, sql, "l.key >= $1 AND l.key < $3")
					require.Contains(t, sql, "ORDER BY l.key LIMIT $4")
					require.Equal(t, []any{start, int64(999), end, tt.limit + 1}, args)
					if tt.keysOnly {
						require.NotContains(t, sql, "e.value")
					} else {
						require.Contains(t, sql, "octet_length(e.value)")
					}
					require.Contains(t, sql, "SELECT octet_length(p.key),", "metadata must not load key bytes")
					return meta
				}
				require.Equal(t, 2, calls)
				require.True(t, meta.closed, "metadata must be drained before querying payloads")
				require.Equal(t, []any{revisions, ids}, args, "only admitted KVs may fetch payloads")
				if tt.keysOnly {
					require.NotContains(t, sql, "e.value")
				}
				return payload
			}}}

			got, more, err := s.RangeStreamPage(t.Context(), 999, &backend.RangeQueryOptions{
				StartKey: start, EndKey: end, Limit: tt.limit, KeysOnly: tt.keysOnly,
			}, targetBytes, maxBytes)
			if tt.wantError {
				require.ErrorIs(t, err, backend.ErrRangeStreamKVTooLarge)
				require.Empty(t, got)
				require.False(t, more)
				require.Equal(t, 1, calls, "hard-limit failure must not fetch payloads")
				return
			}
			require.NoError(t, err)
			require.Len(t, got, len(want))
			for i := range want {
				require.Equal(t, want[i], got[i])
			}
			require.Equal(t, tt.more, more)
			if len(want) == 0 {
				require.Equal(t, 1, calls)
			} else {
				require.Equal(t, 2, calls)
			}
		})
	}
}

func TestRangeStreamKVSizeWide(t *testing.T) {
	t.Parallel()
	// Each bytea size fits int32, but the complete repeated field does not.
	const fieldSize = 1 + 5 + int64(math.MaxInt32)
	require.Equal(t, 1+5+2*fieldSize, rangeStreamKVSize(&mvccpb.KeyValue{}, math.MaxInt32, math.MaxInt32))
}

type rangeStreamTestTx struct {
	pgx.Tx
	query func(string, []any) pgx.Rows
}

func (tx *rangeStreamTestTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	return tx.query(sql, args), nil
}

type rangeStreamTestRows struct {
	pgx.Rows
	data   [][]any
	next   int
	closed bool
}

func (r *rangeStreamTestRows) Close()     { r.closed = true }
func (r *rangeStreamTestRows) Err() error { return nil }
func (r *rangeStreamTestRows) Next() bool {
	if r.next == len(r.data) {
		r.Close()
		return false
	}
	r.next++
	return true
}

func (r *rangeStreamTestRows) Scan(dest ...any) error {
	for i, value := range r.data[r.next-1] {
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(value))
	}
	return nil
}
