// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHealthProbes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                                 string
		standalone, leader, closed, canceled bool
		want                                 int
	}{
		{name: "standalone", standalone: true, want: http.StatusOK},
		{name: "leader", leader: true, want: http.StatusOK},
		{name: "follower or election", want: http.StatusServiceUnavailable},
		{name: "draining", leader: true, closed: true, want: http.StatusServiceUnavailable},
		{name: "canceled", leader: true, canceled: true, want: http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := &Server{}
			if !tt.standalone {
				s.leaderElection = &LeaderElection{}
				s.leaderElection.isLeader.Store(tt.leader)
			}
			h := s.createHTTPServer(ctx).Handler
			s.closed.Store(tt.closed)
			if tt.canceled {
				cancel()
			}
			for path, want := range map[string]int{
				"/health": 200, "/livez": 200, "/healthz": 200,
				"/readyz": tt.want, "/health/leader": tt.want,
			} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
				assert.Equal(t, want, w.Code, path)
				if path == "/health" {
					assert.JSONEq(t, `{"health":"true"}`, w.Body.String())
				} else {
					assert.Equal(t, "no-store", w.Header().Get("Cache-Control"), path)
				}
				w = httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, nil))
				assert.Equal(t, http.StatusMethodNotAllowed, w.Code, path)
			}
		})
	}
}
