// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// LegacyUnsafe tests pass when they reproduce unsafe behavior, not when fencing
// is correct. Convert these assertions when revision fencing is implemented.
func TestRevisionFencingLegacyUnsafe_RecoveryCompletesOutstandingAllocation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		count         int
		completeLater bool
		wantSafe      int64
	}{
		{"outstanding_owner_is_bypassed", 100, true, 200},
		{"gap_99_does_not_recover", 99, true, 100},
		{"no_later_completion_does_not_recover", 100, false, 100},
	}
	// Sequential subtests keep the 16 MiB completion rings' memory use modest.
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seq := newTestRevisionSequencer()
			seq.SetInitialState(100, 1000000)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			start, count, end, err := seq.AllocateRevisions(ctx, tt.count)
			require.NoError(t, err)
			require.Equal(t, int64(101), start)
			require.Equal(t, tt.count, count)
			require.Equal(t, int64(100+tt.count), end)
			if tt.completeLater {
				for revision := start + 1; revision <= end; revision++ {
					seq.MarkComplete(revision)
				}
			}
			require.Equal(t, int64(100), seq.SafeRevision())
			require.Zero(t, seq.completed[start&completionRingMask].Load())
			wake := seq.revisionWaitChannel()
			sub := seq.Subscribe()
			defer seq.Unsubscribe(sub)
			seq.recoveryMu.Lock()
			seq.lastVisibleRevision = 100
			seq.lastAdvanceTime = time.Now().Add(-seq.stuckWatermarkTimeout - time.Second)
			seq.recoveryMu.Unlock()

			seq.detectAndRecoverStuckWatermark()

			require.Equal(t, tt.wantSafe, seq.SafeRevision())
			if tt.wantSafe == 100 {
				require.Zero(t, seq.completed[start&completionRingMask].Load())
				select {
				case <-wake:
					t.Fatal("control unexpectedly woke revision waiters")
				default:
				}
				select {
				case <-sub:
					t.Fatal("control unexpectedly notified subscribers")
				default:
				}
				return
			}
			select {
			case <-wake:
			default:
				t.Fatal("recovery did not close the captured wake channel")
			}
			select {
			case revision := <-sub:
				require.Equal(t, int64(200), revision)
			default:
				t.Fatal("recovery did not notify the subscriber")
			}
			require.NoError(t, seq.WaitForRevision(ctx, 101))
			require.NoError(t, seq.WaitForRevision(ctx, 200))
			t.Logf("legacy unsafe: allocation=%d..%d owner_unfinished=%d safe=%d", start, end, start, seq.SafeRevision())
			seq.MarkComplete(start)
			require.Equal(t, int64(200), seq.SafeRevision(), "late owner completion changes nothing")
		})
	}
}
