// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package logger

import (
	"bytes"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
)

func TestAddValueToEvent_NilAndFallback(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "nil", value: nil, want: `{"level":"info","value":null}`},
		{name: "typed nil", value: (*int)(nil), want: `{"level":"info","value":null}`},
		{name: "fallback", value: struct{ Count int }{Count: 3}, want: `{"level":"info","value":{"Count":3}}`},
		{name: "string", value: "test", want: `{"level":"info","value":"test"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			log := zerolog.New(&buf)
			addValueToEvent(log.Info(), "value", tt.value).Send()
			assert.JSONEq(t, tt.want, buf.String())
		})
	}
}
