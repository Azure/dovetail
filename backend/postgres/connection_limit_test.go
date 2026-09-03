// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveConnectionLimit(t *testing.T) {
	t.Parallel()

	t.Run("explicit value bypasses detection", func(t *testing.T) {
		t.Parallel()
		called := false
		limit, source, err := ResolveConnectionLimit(120, true, func() (int32, error) {
			called = true
			return 0, errors.New("must not be called")
		})
		require.NoError(t, err)
		assert.Equal(t, int32(120), limit)
		assert.Equal(t, ConnectionLimitExplicit, source)
		assert.False(t, called)
	})

	t.Run("automatic value uses detection", func(t *testing.T) {
		t.Parallel()
		limit, source, err := ResolveConnectionLimit(0, false, func() (int32, error) {
			return 97, nil
		})
		require.NoError(t, err)
		assert.Equal(t, int32(97), limit)
		assert.Equal(t, ConnectionLimitDetected, source)
	})

	t.Run("detection failure uses compiled fallback", func(t *testing.T) {
		t.Parallel()
		limit, source, err := ResolveConnectionLimit(0, false, func() (int32, error) {
			return 0, errors.New("database unavailable")
		})
		require.ErrorContains(t, err, "database unavailable")
		assert.Equal(t, int32(378), limit)
		assert.Equal(t, ConnectionLimitFallback, source)
	})

	t.Run("negative explicit value fails without detection", func(t *testing.T) {
		t.Parallel()
		called := false
		_, _, err := ResolveConnectionLimit(-1, true, func() (int32, error) {
			called = true
			return 0, nil
		})
		require.ErrorContains(t, err, "must not be negative")
		assert.False(t, called)
	})
}

func TestUsableConnectionLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		maximum           int32
		superuserReserved int32
		reserved          int32
		want              int32
		wantErr           string
	}{
		{name: "subtracts both reserved classes", maximum: 100, superuserReserved: 3, reserved: 2, want: 95},
		{name: "postgres before reserved_connections", maximum: 100, superuserReserved: 3, want: 97},
		{name: "invalid settings", maximum: 4, superuserReserved: 3, reserved: 2, wantErr: "no usable connections"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := usableConnectionLimit(tt.maximum, tt.superuserReserved, tt.reserved)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
