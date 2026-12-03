// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseTimeoutSetting(t *testing.T) {
	t.Parallel()
	const secret = "credential-canary-must-not-appear"
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		invalid bool
	}{
		{name: "bare_lock", input: "150", want: 150 * time.Millisecond},
		{name: "unit_lock", input: "150ms", want: 150 * time.Millisecond},
		{name: "fractional_seconds", input: "0.15s", want: 150 * time.Millisecond},
		{name: "bare_statement", input: "2000", want: 2 * time.Second},
		{name: "unit_statement", input: "2s", want: 2 * time.Second},
		{name: "bare_idle", input: "500", want: 500 * time.Millisecond},
		{name: "unit_idle", input: "500ms", want: 500 * time.Millisecond},
		{name: "bare_short_statement", input: "100", want: 100 * time.Millisecond},
		{name: "zero", input: "0", want: 0},
		{name: "unit_zero", input: "0ms", want: 0},
		{name: "surrounding_whitespace", input: " \t150\r\n", want: 150 * time.Millisecond},
		{name: "unit_whitespace", input: " 0.15s ", want: 150 * time.Millisecond},
		{name: "fractional_milliseconds", input: "150.5ms", want: 150500 * time.Microsecond},
		{name: "distinct_value", input: "151", want: 151 * time.Millisecond},
		{name: "bare_fraction", input: "0.15", invalid: true},
		{name: "negative_bare", input: "-150", invalid: true},
		{name: "negative_unit", input: "-150ms", invalid: true},
		{name: "negative_zero", input: "-0ms", invalid: true},
		{name: "empty", input: "", invalid: true},
		{name: "whitespace_only", input: " \t\n", invalid: true},
		{name: "internal_whitespace", input: "150 ms", invalid: true},
		{name: "malformed", input: "150..5ms", invalid: true},
		{name: "bare_overflow", input: "9223372036854775808", invalid: true},
		{name: "unit_overflow", input: "9223372036854775808ms", invalid: true},
		{name: "colon_interval", input: "00:00:00.150", invalid: true},
		{name: "non_ascii_digits", input: "\u0661\u0665\u0660", invalid: true},
		{name: "secret", input: secret, invalid: true},
		{name: "secret_with_numeric_prefix", input: "150ms" + secret, invalid: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			actual, err := parseTimeoutSetting(test.input)
			if test.invalid {
				require.EqualError(t, err, "invalid timeout setting (details redacted)")
				require.NotContains(t, err.Error(), secret)
				require.Zero(t, actual)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, actual)
			if test.name == "distinct_value" {
				require.NotEqual(t, 150*time.Millisecond, actual)
			}
		})
	}
}
