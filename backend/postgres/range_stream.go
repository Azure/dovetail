// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

var _ backend.RangeStreamSnapshot = (*Snapshot)(nil)

// RangeStreamPage reads bounded metadata first, then fetches payloads only for
// the prefix admitted by the byte and row limits. This also keeps pgx from
// having to drain large, unneeded keys or values when a page reaches its target.
func (s *Snapshot) RangeStreamPage(ctx context.Context, revision int64, opts *backend.RangeQueryOptions, targetBytes, maxBytes int) ([]*mvccpb.KeyValue, bool, error) {
	if s.closed {
		return nil, false, errors.New("snapshot is closed")
	}
	if opts == nil || opts.CountOnly || !latestReconstructable(opts) {
		return nil, false, errors.New("range stream page requires ascending key order without revision filters or count-only mode")
	}
	if opts.Limit <= 0 || opts.Limit == math.MaxInt64 {
		return nil, false, errors.New("range stream page requires a positive row limit with room for lookahead")
	}
	if targetBytes <= 0 || maxBytes < targetBytes {
		return nil, false, errors.New("range stream page requires a positive byte target no greater than the hard limit")
	}

	query, args := buildRangeStreamMetadataQuery(revision, opts)
	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query range stream metadata: %w", err)
	}
	defer rows.Close()

	var kvs []*mvccpb.KeyValue
	var revisions, eventIDs []int64
	remaining := int64(targetBytes)
	more := false
	for rows.Next() {
		if int64(len(kvs)) == opts.Limit {
			more = true
			break
		}
		var kv mvccpb.KeyValue
		var eventID, eventRevision int64
		var keyBytes, valueBytes int32
		if err := rows.Scan(&keyBytes, &eventID, &eventRevision, &kv.CreateRevision, &kv.ModRevision, &kv.Version, &kv.Lease, &valueBytes); err != nil {
			return nil, false, fmt.Errorf("failed to scan range stream metadata: %w", err)
		}
		size := rangeStreamKVSize(&kv, keyBytes, valueBytes)
		// An oversized lookahead belongs to the next page, where it may cause
		// a hard-limit error. Do not lose the KVs already admitted to this page.
		if len(kvs) > 0 && size > remaining {
			more = true
			break
		}
		if size > int64(maxBytes) {
			return nil, false, fmt.Errorf("encoded KV field is %d bytes (limit %d): %w", size, maxBytes, backend.ErrRangeStreamKVTooLarge)
		}
		remaining -= size
		kvs = append(kvs, &kv)
		revisions, eventIDs = append(revisions, eventRevision), append(eventIDs, eventID)
	}
	// Close explicitly both to release the connection for the next statement
	// in this snapshot and to surface any errors while draining metadata.
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("failed to read range stream metadata: %w", err)
	}
	if len(eventIDs) > 0 {
		if err := s.loadRangeStreamPayloads(ctx, kvs, revisions, eventIDs, opts.KeysOnly); err != nil {
			return nil, false, err
		}
	}
	return kvs, more, nil
}

// rangeStreamKVSize sizes a repeated KV field without fetching either bytea.
// Use int64 for the combined width of PostgreSQL's int32 octet_length results,
// including protobuf framing, even on a 32-bit Go build.
func rangeStreamKVSize(kv *mvccpb.KeyValue, keyBytes, valueBytes int32) int64 {
	fieldSize := func(tag protowire.Number, size int64) int64 {
		return int64(protowire.SizeTag(tag)) + int64(protowire.SizeVarint(uint64(size))) + size
	}
	size := int64(kv.SizeVT())
	if keyBytes > 0 {
		size += fieldSize(1, int64(keyBytes))
	}
	if valueBytes > 0 {
		size += fieldSize(5, int64(valueBytes))
	}
	return fieldSize(2, size) // RangeResponse.kvs
}

func buildRangeStreamMetadataQuery(revision int64, opts *backend.RangeQueryOptions) (string, []any) {
	page := *opts
	if page.StartKey == nil {
		page.StartKey = []byte{}
	}
	refs, args := buildAtRevisionFromLatestQuery(revision, &page)
	valueSize := "0"
	if !page.KeysOnly {
		valueSize = "COALESCE(octet_length(e.value), 0)"
	}
	// Apply the keyset bounds and LIMIT before probing historical metadata.
	// The lateral point lookup uses (revision, event_id), so range partition
	// pruning works even when no standalone event_id index exists.
	return fmt.Sprintf(`
		SELECT octet_length(p.key), p.event_id, p.revision, m.create_revision, m.mod_revision, m.version, m.lease_id, m.value_size
		FROM (%s) p
		CROSS JOIN LATERAL (
			SELECT e.create_revision, e.mod_revision, e.version, COALESCE(e.lease_id, 0) AS lease_id, %s AS value_size
			FROM kv_events e WHERE e.revision = p.revision AND e.event_id = p.event_id
			LIMIT 1
		) m
		ORDER BY p.key`, refs, valueSize), args
}

func (s *Snapshot) loadRangeStreamPayloads(ctx context.Context, kvs []*mvccpb.KeyValue, revisions, eventIDs []int64, keysOnly bool) error {
	input, output := "e.key", "v.key"
	if !keysOnly {
		input, output = "e.key, e.value", "v.key, v.value"
	}
	query := fmt.Sprintf(`
		SELECT p.ordinality, %s
		FROM unnest($1::bigint[], $2::bigint[]) WITH ORDINALITY AS p(revision, event_id, ordinality)
		CROSS JOIN LATERAL (
			SELECT %s FROM kv_events e WHERE e.revision = p.revision AND e.event_id = p.event_id LIMIT 1
		) v
		ORDER BY p.ordinality`, output, input)
	rows, err := s.tx.Query(ctx, query, revisions, eventIDs)
	if err != nil {
		return fmt.Errorf("failed to query range stream payloads: %w", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		if count >= len(kvs) {
			return errors.New("too many range stream payloads")
		}
		kv := kvs[count]
		var ordinal int64
		if keysOnly {
			err = rows.Scan(&ordinal, &kv.Key)
		} else {
			err = rows.Scan(&ordinal, &kv.Key, &kv.Value)
		}
		if err != nil {
			return fmt.Errorf("failed to scan range stream payload: %w", err)
		}
		count++
		if ordinal != int64(count) {
			return errors.New("unexpected range stream payload position")
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read range stream payloads: %w", err)
	}
	if count != len(kvs) {
		return errors.New("missing range stream payloads")
	}
	return nil
}
