// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"fmt"

	"github.com/Azure/dovetail/backend/postgres"
)

// Sweep a fixed key interval so appending new keys faster than we scan cannot
// starve earlier keys. Restarting a sweep (including on restart) is harmless.
type tombstoneCursor struct {
	start []byte // inclusive; nil starts at the empty byte string
	upper []byte // inclusive; nil takes a new high key at the start of the sweep
}

// Apply LIMIT to keys, not tombstones. Even a page with no eligible deletes
// advances. Only return the cursor and the keys that need a locked recheck.
const fencedTombstonePageQuery = `WITH bounds AS MATERIALIZED (
	SELECT COALESCE($2::bytea, (SELECT key FROM kv_latest ORDER BY key DESC LIMIT 1)) AS upper_key
), page AS MATERIALIZED (
	SELECT key, event_type, revision FROM kv_latest
	WHERE key >= $1 AND key <= (SELECT upper_key FROM bounds)
	ORDER BY key LIMIT $3
)
SELECT (SELECT upper_key FROM bounds), (SELECT key FROM page ORDER BY key DESC LIMIT 1),
	ARRAY(SELECT key FROM page WHERE event_type = 1 AND revision < $4)`

// A writer may revive a key between selection and deletion. Skip locked rows
// until the next sweep and recheck the tombstone and revision under the lock.
const fencedTombstoneDeleteQuery = `WITH candidates AS MATERIALIZED (
	SELECT key FROM kv_latest
	WHERE event_type = 1 AND revision < $1 AND key = ANY($2::bytea[])
	ORDER BY key FOR UPDATE SKIP LOCKED
)
DELETE FROM kv_latest AS l USING candidates AS c
WHERE l.key = c.key AND l.event_type = 1 AND l.revision < $1`

func (c tombstoneCursor) sweep(ctx context.Context, tx postgres.RevisionMetadataSQL, compacted int64, batch int) (tombstoneCursor, error) {
	var upper, last []byte
	var keys [][]byte
	start := c.start
	if start == nil {
		start = []byte{}
	}
	if err := tx.QueryRow(ctx, fencedTombstonePageQuery, start, c.upper, batch, compacted).Scan(&upper, &last, &keys); err != nil {
		return c, fmt.Errorf("failed to select tombstone page: %w", err)
	}
	if len(keys) > 0 {
		if _, err := tx.Exec(ctx, fencedTombstoneDeleteQuery, compacted, keys); err != nil {
			return c, fmt.Errorf("failed to delete tombstone page: %w", err)
		}
	}
	if last == nil || bytes.Equal(last, upper) {
		return tombstoneCursor{}, nil
	}
	return tombstoneCursor{start: append(last, 0), upper: upper}, nil
}
