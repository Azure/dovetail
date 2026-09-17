// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCompactionDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		valid     bool
	}{
		{"present", "", true},
		{"missing", "DELETE FROM %s WHERE id=1", false},
		{"negative", "UPDATE %s SET compacted_revision=-1 WHERE id=1", false},
		{"ahead", "UPDATE %s SET compacted_revision=9223372036854775806 WHERE id=1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, c, pool, _ := newRevisionCoreFixture(t)
			ctx := coreTestContext(t)
			before, err := c.LoadRevisionDiscovery(ctx)
			require.NoError(t, err)
			if tc.sql != "" {
				// Corrupt only this fixture's isolated schema to test discovery rejection.
				_, err = pool.Exec(ctx, fmt.Sprintf(tc.sql, c.table("kv_compaction")))
				require.NoError(t, err)
			}
			after, err := c.LoadRevisionDiscovery(ctx)
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, before, after)
			} else {
				require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
			}
		})
	}
}
