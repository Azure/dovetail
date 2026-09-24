// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPrefixEnd(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		prefix []byte
		want   []byte
	}{
		{name: "nil"},
		{name: "empty", prefix: []byte{}},
		{name: "all ff", prefix: []byte{0xff, 0xff}},
		{name: "increment last byte", prefix: []byte{'a', 'b'}, want: []byte{'a', 'c'}},
		{name: "truncate trailing ff", prefix: []byte{'a', 0xff}, want: []byte{'b'}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := prefixEnd(tt.prefix)
			assert.Equal(t, tt.want, got)
			if len(got) > 0 {
				got[0] = 0
				assert.NotEqual(t, byte(0), tt.prefix[0])
			}
		})
	}
}
