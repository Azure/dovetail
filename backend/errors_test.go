// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsRetriableError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "generic error",
			err:  errors.New("some error"),
			want: false,
		},
		{
			name: "pg serialization failure 40001",
			err: &pgconn.PgError{
				Code: "40001",
			},
			want: true,
		},
		{
			name: "pg other error code",
			err: &pgconn.PgError{
				Code: "23505", // unique_violation
			},
			want: false,
		},
		{
			name: "pg syntax error",
			err: &pgconn.PgError{
				Code: "42601", // syntax_error
			},
			want: false,
		},
		{
			name: "wrapped pg serialization failure",
			err: errors.Join(errors.New("wrapper"), &pgconn.PgError{
				Code: "40001",
			}),
			want: true,
		},
		{
			name: "wrapped pg other error",
			err: errors.Join(errors.New("wrapper"), &pgconn.PgError{
				Code: "23505",
			}),
			want: false,
		},
		{
			name: "pg deadlock detected 40P01",
			err: &pgconn.PgError{
				Code: "40P01", // deadlock_detected
			},
			want: true, // Deadlocks are transient; retry rather than surface to client
		},
		{
			name: "wrapped pg deadlock 40P01",
			err: errors.Join(errors.New("wrapper"), &pgconn.PgError{
				Code: "40P01",
			}),
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := IsRetriableError(tt.err)
			if got != tt.want {
				t.Errorf("IsRetriableError() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsRetriableError_WithWrappedErrors(t *testing.T) {
	t.Parallel()

	// Test deeply wrapped PgError
	pgErr := &pgconn.PgError{Code: "40001"}
	wrapped := errors.Join(
		errors.New("level 1"),
		errors.Join(
			errors.New("level 2"),
			pgErr,
		),
	)

	if !IsRetriableError(wrapped) {
		t.Error("IsRetriableError should return true for deeply wrapped 40001 error")
	}
}

func BenchmarkIsRetriableError(b *testing.B) {
	tests := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"generic", errors.New("error")},
		{"pg_40001", &pgconn.PgError{Code: "40001"}},
		{"pg_other", &pgconn.PgError{Code: "23505"}},
	}

	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				IsRetriableError(tt.err)
			}
		})
	}
}
