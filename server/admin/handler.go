// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package admin provides the embedded admin dashboard for Dovetail.
// It serves API endpoints for metrics data and a single-page static UI
// that renders charts using Apache ECharts.
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"time"

	"github.com/Azure/dovetail/pkg/adminstore"
	"github.com/Azure/dovetail/pkg/logger"
)

// Handler serves the admin dashboard and its API endpoints.
type Handler struct {
	store                  *adminstore.Store
	mux                    *http.ServeMux
	maintenanceStatus      func() json.RawMessage // optional: returns live maintenance status
	pendingCompactionCount func(context.Context) (any, error)
}

// NewHandler creates a new admin dashboard handler.
// If store is nil, the API will return empty results.
func NewHandler(store *adminstore.Store) *Handler {
	h := &Handler{
		store: store,
		mux:   http.NewServeMux(),
	}

	// API endpoints
	h.mux.HandleFunc("/admin/api/metrics", h.handleMetrics)
	h.mux.HandleFunc("/admin/api/metrics/history", h.handleHistory)
	h.mux.HandleFunc("/admin/api/maintenance/status", h.handleMaintenanceStatus)
	h.mux.HandleFunc("/admin/api/pg/health", h.handlePGHealth)
	h.mux.HandleFunc("/admin/api/compaction/pending-count", h.handlePendingCompactionCount)

	// Static files (strip /admin/ prefix so static/index.html serves at /admin/index.html)
	staticSub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(staticSub))
	h.mux.Handle("/admin/", http.StripPrefix("/admin/", fileServer))

	return h
}

// SetMaintenanceStatusFunc sets the callback for live maintenance status.
func (h *Handler) SetMaintenanceStatusFunc(fn func() json.RawMessage) {
	h.maintenanceStatus = fn
}

// SetPendingCompactionCountFunc sets the callback for the on-demand exact count.
func (h *Handler) SetPendingCompactionCountFunc(fn func(context.Context) (any, error)) {
	h.pendingCompactionCount = fn
}

func (h *Handler) handlePendingCompactionCount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.pendingCompactionCount == nil {
		http.Error(w, "pending compaction count unavailable", http.StatusServiceUnavailable)
		return
	}
	result, err := h.pendingCompactionCount(r.Context())
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		http.Error(w, err.Error(), status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// categories is the list of metric categories to include in the latest snapshot.
var categories = []string{
	"rpc",
	"cmdq",
	"pool",
	"watch",
	"revision",
	"keyspace",
	"process",
	"readpipeline",
	"grpcconn",
}

// pgCategories is the list of Postgres health categories exposed via
// /admin/api/pg/health. The composite handler returns the latest snapshot
// for each in one response so the UI can refresh the Database tab in a
// single round trip.
var pgCategories = []string{
	"pg_features",
	"pg_overview",
	"pg_locks",
	"pg_sizes",
	"pg_vacuum",
	"pg_indexes",
	"pg_slow_queries",
	"pg_bgwriter_wal",
	"pg_replication",
	"pg_io",
	"pg_host",
	"pg_bloat",
}

// writeJSON encodes v as JSON into the response writer. If encoding fails
// (e.g. due to an unserializable value), a 500 error is sent. Write errors
// caused by client disconnection are logged at debug level and otherwise
// ignored — the server cannot recover from a broken pipe.
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		logger.Debug("admin: failed to write JSON response", "error", err)
	}
}

// handleMetrics returns the latest snapshot for all categories.
// GET /admin/api/metrics
func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	result := make(map[string]json.RawMessage, len(categories))

	if h.store != nil {
		for _, cat := range categories {
			data, err := h.store.ReadLatest(cat)
			if err != nil || data == nil {
				continue
			}
			result[cat] = json.RawMessage(data)
		}
	}

	writeJSON(w, result)
}

// handleHistory returns time-series data for a category over a duration.
// GET /admin/api/metrics/history?category=rpc&duration=5m
func (h *Handler) handleHistory(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	category := r.URL.Query().Get("category")
	if category == "" {
		http.Error(w, "category parameter required", http.StatusBadRequest)
		return
	}

	// Parse duration (default 5 minutes)
	durationStr := r.URL.Query().Get("duration")
	dur := 5 * time.Minute
	if durationStr != "" {
		parsed, err := time.ParseDuration(durationStr)
		if err != nil {
			http.Error(w, "invalid duration parameter", http.StatusBadRequest)
			return
		}
		dur = parsed
	}

	// Cap at 24 hours
	if dur > 24*time.Hour {
		dur = 24 * time.Hour
	}

	since := time.Now().Add(-dur)

	type historyEntry struct {
		Timestamp time.Time       `json:"ts"`
		Data      json.RawMessage `json:"data"`
	}

	var entries []historyEntry

	if h.store != nil {
		raw, err := h.store.ReadRange(category, since)
		if err == nil {
			for _, e := range raw {
				entries = append(entries, historyEntry{
					Timestamp: e.Timestamp,
					Data:      json.RawMessage(e.Data),
				})
			}
		}
	}

	if entries == nil {
		entries = []historyEntry{}
	}

	writeJSON(w, entries)
}

// handleMaintenanceStatus returns the live maintenance worker status.
// GET /admin/api/maintenance/status
func (h *Handler) handleMaintenanceStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if h.maintenanceStatus != nil {
		data := h.maintenanceStatus()
		if data != nil {
			if _, err := w.Write(data); err != nil {
				logger.Debug("admin: failed to write maintenance status", "error", err)
			}
			return
		}
	}
	if _, err := w.Write([]byte(`{"enabled":false}`)); err != nil {
		logger.Debug("admin: failed to write maintenance status", "error", err)
	}
}

// handlePGHealth returns the latest snapshot for every pg_* category in a
// single JSON object so the UI can refresh the Database tab in one round
// trip instead of nine.
// GET /admin/api/pg/health
func (h *Handler) handlePGHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	result := make(map[string]json.RawMessage, len(pgCategories))
	if h.store != nil {
		for _, cat := range pgCategories {
			data, err := h.store.ReadLatest(cat)
			if err != nil || data == nil {
				continue
			}
			result[cat] = json.RawMessage(data)
		}
	}

	writeJSON(w, result)
}
