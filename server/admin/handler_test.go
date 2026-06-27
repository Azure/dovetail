// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/pkg/adminstore"
)

func TestPendingCompactionCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		set    func(*Handler)
		status int
	}{
		{name: "method", method: http.MethodGet, status: http.StatusMethodNotAllowed},
		{name: "unavailable", method: http.MethodPost, status: http.StatusServiceUnavailable},
		{name: "timeout", method: http.MethodPost, status: http.StatusGatewayTimeout, set: func(h *Handler) {
			h.SetPendingCompactionCountFunc(func(context.Context) (any, error) { return nil, context.DeadlineExceeded })
		}},
		{name: "error", method: http.MethodPost, status: http.StatusServiceUnavailable, set: func(h *Handler) {
			h.SetPendingCompactionCountFunc(func(context.Context) (any, error) { return nil, errors.New("unavailable") })
		}},
		{name: "success", method: http.MethodPost, status: http.StatusOK, set: func(h *Handler) {
			h.SetPendingCompactionCountFunc(func(context.Context) (any, error) {
				return map[string]any{"available": true, "count": 42}, nil
			})
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := NewHandler(nil)
			if tc.set != nil {
				tc.set(h)
			}
			response := httptest.NewRecorder()
			h.ServeHTTP(response, httptest.NewRequest(tc.method, "/admin/api/compaction/pending-count", nil))
			assert.Equal(t, tc.status, response.Code)
			if tc.name == "success" {
				assert.JSONEq(t, `{"available":true,"count":42}`, response.Body.String())
			}
		})
	}
}

func TestNewHandler(t *testing.T) {
	t.Parallel()

	t.Run("nil store", func(t *testing.T) {
		t.Parallel()
		h := NewHandler(nil)
		assert.NotNil(t, h)
		assert.Nil(t, h.store)
		assert.NotNil(t, h.mux)
	})

	t.Run("with store", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		store, err := adminstore.Open(dir, 0)
		require.NoError(t, err)
		defer store.Close()

		h := NewHandler(store)
		assert.NotNil(t, h)
		assert.NotNil(t, h.store)
	})
}

func TestHandleMetrics_NilStore(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var result map[string]json.RawMessage
	err := json.Unmarshal(w.Body.Bytes(), &result)
	require.NoError(t, err)
	assert.Empty(t, result)
}

func TestHandleMetrics_WithData(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := adminstore.Open(dir, 0)
	require.NoError(t, err)
	defer store.Close()

	// Write test data
	rpcData := `{"ts":"2025-01-01T00:00:00Z","methods":[]}`
	err = store.WriteSnapshot("rpc", []byte(rpcData))
	require.NoError(t, err)

	revData := `{"ts":"2025-01-01T00:00:00Z","revision":42}`
	err = store.WriteSnapshot("revision", []byte(revData))
	require.NoError(t, err)

	h := NewHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var result map[string]json.RawMessage
	err = json.Unmarshal(w.Body.Bytes(), &result)
	require.NoError(t, err)

	// Both categories should be present
	assert.Contains(t, result, "rpc")
	assert.Contains(t, result, "revision")

	// Verify revision data roundtrips
	var rev map[string]interface{}
	err = json.Unmarshal(result["revision"], &rev)
	require.NoError(t, err)
	assert.Equal(t, float64(42), rev["revision"])
}

func TestHandleMetrics_MethodNotAllowed(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodPost, "/admin/api/metrics", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)
}

func TestHandleHistory_NilStore(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics/history?category=rpc&duration=5m", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var entries []interface{}
	err := json.Unmarshal(w.Body.Bytes(), &entries)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestHandleHistory_MissingCategory(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics/history", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleHistory_InvalidDuration(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics/history?category=rpc&duration=invalid", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleHistory_WithData(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := adminstore.Open(dir, 0)
	require.NoError(t, err)
	defer store.Close()

	// Write some test data
	for i := 0; i < 3; i++ {
		data := []byte(`{"value":` + string(rune('0'+i)) + `}`)
		err = store.WriteSnapshot("rpc", data)
		require.NoError(t, err)
	}

	h := NewHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics/history?category=rpc&duration=1m", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var entries []map[string]interface{}
	err = json.Unmarshal(w.Body.Bytes(), &entries)
	require.NoError(t, err)
	// All entries should be recent enough to appear in the 1m window
	assert.NotEmpty(t, entries)
}

func TestHandleHistory_MethodNotAllowed(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	req := httptest.NewRequest(http.MethodPost, "/admin/api/metrics/history?category=rpc", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)
}

func TestStaticFiles(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	tests := []struct {
		name        string
		path        string
		wantCode    int
		wantContain string
	}{
		{
			name:        "index.html",
			path:        "/admin/",
			wantCode:    http.StatusOK,
			wantContain: "Dovetail Admin",
		},
		{
			name:        "style.css",
			path:        "/admin/style.css",
			wantCode:    http.StatusOK,
			wantContain: "--bg-primary",
		},
		{
			name:        "app.js",
			path:        "/admin/app.js",
			wantCode:    http.StatusOK,
			wantContain: "fetchMetrics",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequest(http.MethodGet, tt.path, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			assert.Equal(t, tt.wantCode, w.Code)
			if tt.wantContain != "" {
				assert.Contains(t, w.Body.String(), tt.wantContain)
			}
		})
	}
}

func TestHandleHistory_DurationCap(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)

	// Request 48h — should be capped to 24h but still succeed
	req := httptest.NewRequest(http.MethodGet, "/admin/api/metrics/history?category=rpc&duration=48h", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var entries []interface{}
	err := json.Unmarshal(w.Body.Bytes(), &entries)
	require.NoError(t, err)
	assert.Empty(t, entries) // No data, but request succeeded
}

func TestHandlePGHealth_NilStore(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/pg/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var result map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	assert.Empty(t, result)
}

func TestHandlePGHealth_WithData(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := adminstore.Open(dir, 0)
	require.NoError(t, err)
	defer store.Close()

	require.NoError(t, store.WriteSnapshot("pg_overview", []byte(`{"ts":"2025-01-01T00:00:00Z","snapshot":{"cache_hit_ratio":0.99}}`)))
	require.NoError(t, store.WriteSnapshot("pg_sizes", []byte(`{"ts":"2025-01-01T00:00:00Z","snapshot":{"database_size_bytes":1024}}`)))
	require.NoError(t, store.WriteSnapshot("pg_io", []byte(`{"ts":"2025-01-01T00:00:00Z","snapshot":{"database_hit":1}}`)))
	require.NoError(t, store.WriteSnapshot("pg_host", []byte(`{"ts":"2025-01-01T00:00:00Z","snapshot":{"available":true}}`)))
	// Should NOT appear in composite — not a pg_ category.
	require.NoError(t, store.WriteSnapshot("rpc", []byte(`{"unrelated":true}`)))

	h := NewHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/pg/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var result map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	assert.Contains(t, result, "pg_overview")
	assert.Contains(t, result, "pg_sizes")
	assert.Contains(t, result, "pg_io")
	assert.Contains(t, result, "pg_host")
	assert.NotContains(t, result, "rpc")
}

func TestHandlePGHealth_MethodNotAllowed(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	req := httptest.NewRequest(http.MethodPost, "/admin/api/pg/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)
}

func TestHandleMaintenanceStatus_NoCallback(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	req := httptest.NewRequest(http.MethodGet, "/admin/api/maintenance/status", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"enabled":false}`, w.Body.String())
}

func TestHandleMaintenanceStatus_WithCallback(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	h.SetMaintenanceStatusFunc(func() json.RawMessage {
		return json.RawMessage(`{"enabled":true,"workers":4}`)
	})

	req := httptest.NewRequest(http.MethodGet, "/admin/api/maintenance/status", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"enabled":true,"workers":4}`, w.Body.String())
}

func TestHandleMaintenanceStatus_NilData(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	h.SetMaintenanceStatusFunc(func() json.RawMessage {
		return nil // callback returns nil → fallback to {"enabled":false}
	})

	req := httptest.NewRequest(http.MethodGet, "/admin/api/maintenance/status", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{"enabled":false}`, w.Body.String())
}

func TestHandleMaintenanceStatus_MethodNotAllowed(t *testing.T) {
	t.Parallel()

	h := NewHandler(nil)
	req := httptest.NewRequest(http.MethodPost, "/admin/api/maintenance/status", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusMethodNotAllowed, w.Code)
}
