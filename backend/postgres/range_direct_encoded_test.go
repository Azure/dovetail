// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

type collectingDirectRangeEncoder struct {
	rows []DirectLatestRow
}

func (e *collectingDirectRangeEncoder) AppendDirectRangeKeyValue(key, value []byte, createRevision, modRevision, version, lease int64) error {
	e.rows = append(e.rows, DirectLatestRow{
		Key:            append([]byte(nil), key...),
		Value:          append([]byte{}, value...),
		CreateRevision: createRevision,
		ModRevision:    modRevision,
		Version:        version,
		LeaseID:        lease,
	})
	return nil
}

func TestValidateDirectLatestFields(t *testing.T) {
	t.Parallel()
	fields := directLatestTestFields()
	require.NoError(t, validateDirectLatestFields(fields))

	tests := []struct {
		name   string
		mutate func([]pgconn.FieldDescription) []pgconn.FieldDescription
		want   string
	}{
		{name: "column count", mutate: func(f []pgconn.FieldDescription) []pgconn.FieldDescription { return f[:8] }, want: "8 columns"},
		{name: "format", mutate: func(f []pgconn.FieldDescription) []pgconn.FieldDescription {
			f[1].Format = pgx.TextFormatCode
			return f
		}, want: "want binary"},
		{name: "oid", mutate: func(f []pgconn.FieldDescription) []pgconn.FieldDescription {
			f[8].DataTypeOID = pgtype.Int8OID
			return f
		}, want: "want 21"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			copyFields := append([]pgconn.FieldDescription(nil), fields...)
			require.ErrorContains(t, validateDirectLatestFields(tt.mutate(copyFields)), tt.want)
		})
	}
}

func TestValidateDirectLatestRawRow(t *testing.T) {
	t.Parallel()
	row := directLatestTestRawRow()
	require.NoError(t, validateDirectLatestRawRow(row, false))

	valueNull := cloneRawRow(row)
	valueNull[1] = nil
	require.NoError(t, validateDirectLatestRawRow(valueNull, true))
	require.ErrorContains(t, validateDirectLatestRawRow(valueNull, false), "value is NULL")

	keyNull := cloneRawRow(row)
	keyNull[0] = nil
	require.ErrorContains(t, validateDirectLatestRawRow(keyNull, false), "key is NULL")

	short := cloneRawRow(row)
	short[4] = short[4][:7]
	require.ErrorContains(t, validateDirectLatestRawRow(short, false), "width 7")

	shortType := cloneRawRow(row)
	shortType[8] = shortType[8][:1]
	require.ErrorContains(t, validateDirectLatestRawRow(shortType, false), "width 1")
}

func TestRangeLatestDirectEncoded_LivePostgres(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()
	pool.Config().MaxConns = 1

	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_events (event_id BIGINT PRIMARY KEY, value BYTEA);
		CREATE TEMP TABLE kv_latest (
			key BYTEA PRIMARY KEY, event_id BIGINT, revision BIGINT,
			mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT,
			version BIGINT, event_type SMALLINT
		);
		INSERT INTO kv_events VALUES
			(1, 'a'), (2, ''), (3, 'c'), (4, NULL);
		INSERT INTO kv_latest VALUES
			('/a', 1, 1, 1, 1, 10, 1, 0),
			('/b', 2, 2, 2, 2, 20, 2, 0),
			('/c', 3, 3, 3, 3, 30, 3, 0),
			('/d', 4, 4, 4, 4, 40, 4, 1)
	`)
	require.NoError(t, err)
	conn.Release()

	b := &Backend{readPool: pool}
	encoder := &collectingDirectRangeEncoder{}
	count, more, err := b.RangeLatestDirectEncoded(ctx, &backend.RangeQueryOptions{
		StartKey:   []byte("/"),
		EndKey:     []byte("0"),
		Limit:      2,
		SortTarget: backend.SortByKey,
		SortOrder:  backend.SortAscend,
	}, 0, encoder)
	require.NoError(t, err)
	require.True(t, more)
	require.Equal(t, int64(3), count)
	require.Len(t, encoder.rows, 2)
	require.Equal(t, []byte("/a"), encoder.rows[0].Key)
	require.Equal(t, []byte("a"), encoder.rows[0].Value)
	require.Equal(t, int64(10), encoder.rows[0].LeaseID)
	require.Equal(t, []byte("/b"), encoder.rows[1].Key)
	require.NotNil(t, encoder.rows[1].Value)
	require.Empty(t, encoder.rows[1].Value)
}

func directLatestTestFields() []pgconn.FieldDescription {
	oids := []uint32{pgtype.ByteaOID, pgtype.ByteaOID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int2OID}
	fields := make([]pgconn.FieldDescription, len(oids))
	for i, oid := range oids {
		fields[i] = pgconn.FieldDescription{DataTypeOID: oid, Format: pgx.BinaryFormatCode}
	}
	return fields
}

func directLatestTestRawRow() [][]byte {
	row := make([][]byte, 9)
	row[0] = []byte("key")
	row[1] = []byte("value")
	for i := 2; i <= 7; i++ {
		row[i] = make([]byte, 8)
		binary.BigEndian.PutUint64(row[i], uint64(i))
	}
	row[8] = []byte{0, 0}
	return row
}

func cloneRawRow(row [][]byte) [][]byte {
	result := make([][]byte, len(row))
	for i := range row {
		result[i] = append([]byte(nil), row[i]...)
	}
	return result
}
