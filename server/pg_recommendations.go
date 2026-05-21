// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"

	"github.com/Azure/dovetail/backend/postgres"
)

// Severity classifies the urgency of a PG advisory.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// Advisory is one rule-engine recommendation. Stable IDs allow the UI to
// dedupe and link to documentation.
type Advisory struct {
	ID       string   `json:"id"`
	Severity Severity `json:"severity"`
	Title    string   `json:"title"`
	Detail   string   `json:"detail"`
	Metric   string   `json:"metric,omitempty"`
}

// pgRecommender holds the cross-tick state the rule engine needs
// (sustain-window counters keyed by advisory ID). Methods are safe for
// concurrent use; in practice only the PGHealthCollector goroutine calls
// Evaluate.
type pgRecommender struct {
	mu      sync.Mutex
	sustain map[string]int

	// Most-recent input snapshots so a fast-tick recompute can still emit
	// advisories that depend on slow-tick data and vice versa.
	lastOverview *postgres.PGOverview
	lastLocks    *postgres.PGLocks
	lastSizes    *postgres.PGSizes
	lastVacuum   *postgres.PGVacuum
	lastIndexes  *postgres.PGIndexes
	lastSlowQ    *postgres.PGSlowQueries
	lastBGW      *postgres.PGBGWriterWAL
	lastRepl     *postgres.PGReplication
}

func newPGRecommender() *pgRecommender {
	return &pgRecommender{sustain: make(map[string]int)}
}

// Evaluate is implemented in pg_recommendations.go (Commit 3). This stub
// returns no advisories so the collector compiles before the rules land.
func (r *pgRecommender) Evaluate(
	feats postgres.PGFeatures,
	overview *postgres.PGOverview,
	locks *postgres.PGLocks,
	sizes *postgres.PGSizes,
	vacuum *postgres.PGVacuum,
	indexes *postgres.PGIndexes,
	slowQ *postgres.PGSlowQueries,
	bgw *postgres.PGBGWriterWAL,
	repl *postgres.PGReplication,
) []Advisory {
	r.mu.Lock()
	defer r.mu.Unlock()

	if overview != nil {
		r.lastOverview = overview
	}
	if locks != nil {
		r.lastLocks = locks
	}
	if sizes != nil {
		r.lastSizes = sizes
	}
	if vacuum != nil {
		r.lastVacuum = vacuum
	}
	if indexes != nil {
		r.lastIndexes = indexes
	}
	if slowQ != nil {
		r.lastSlowQ = slowQ
	}
	if bgw != nil {
		r.lastBGW = bgw
	}
	if repl != nil {
		r.lastRepl = repl
	}

	if !feats.IsVanilla() {
		return nil
	}
	return r.evaluateRules(feats)
}

// evaluateRules is overridden in pg_recommendations.go.
func (r *pgRecommender) evaluateRules(feats postgres.PGFeatures) []Advisory {
	return nil
}
