// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// instancePrefix is a random string generated once at process start,
// ensuring request IDs are unique across Dovetail instances and restarts.
var instancePrefix = strconv.FormatUint(rand.Uint64()>>32, 36)

var requestCounter atomic.Uint64

// nextRequestID returns a lock-free, unique correlation ID for structured
// logging. The instance prefix (computed once from a random value) makes IDs
// unique across Dovetail instances; the atomic counter makes them unique
// within a single process. Format: "<instance>-<counter>" (e.g., "1k8f3q-1").
func nextRequestID() string {
	return instancePrefix + "-" + strconv.FormatUint(requestCounter.Add(1), 36)
}

const (
	// slowRequestLogSamplingRate controls how frequently slow request warnings
	// are logged. Only every Nth slow request is logged to reduce contention
	// and log volume under sustained high load.
	slowRequestLogSamplingRate = 100
)

// createHTTPServer creates an HTTP server with version and health endpoints
func (s *Server) createHTTPServer(ctx context.Context) *http.Server {
	mux := http.NewServeMux()

	// Version endpoint - similar to etcd's /version endpoint
	mux.HandleFunc("/version", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		version := map[string]any{
			"etcdcluster": "3.5.0", // etcd API compatibility version
			"etcdserver":  "3.5.0", // etcd API compatibility version
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(version); err != nil {
			http.Error(w, "Internal server error", http.StatusInternalServerError)
			return
		}
	})

	// Health endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		health := map[string]any{
			"health": "true",
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(health); err != nil {
			http.Error(w, "Internal server error", http.StatusInternalServerError)
			return
		}
	})

	// Only the leader is eligible for new connections in active/passive
	// deployments. Followers must still pass liveness during elections.
	probe := func(leaderOnly bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if leaderOnly && (ctx.Err() != nil || s.closed.Load() || !s.IsLeader()) {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("ok\n"))
		}
	}
	mux.HandleFunc("/livez", probe(false))
	mux.HandleFunc("/healthz", probe(false))
	mux.HandleFunc("/readyz", probe(true))
	mux.HandleFunc("/health/leader", probe(true))

	return &http.Server{
		Handler: mux,
	}
}

func isPrefixRange(key, rangeEnd []byte) bool {
	if len(rangeEnd) == 0 || bytes.Compare(rangeEnd, key) <= 0 {
		return false
	}

	// Compare rangeEnd to key with last byte incremented
	i := len(key) - 1
	for i >= 0 {
		if key[i] < 0xFF {
			// Check if rangeEnd matches key[:i] + (key[i]+1)
			if len(rangeEnd) != i+1 {
				return false
			}
			for j := 0; j < i; j++ {
				if key[j] != rangeEnd[j] {
					return false
				}
			}
			return rangeEnd[i] == key[i]+1
		}
		i--
	}

	// If all bytes are 0xFF, WithPrefix would result in 0x00 (empty rangeEnd)
	return len(rangeEnd) == 0
}

func isCanonicalKubernetesPrefixRange(key, rangeEnd []byte) bool {
	return bytes.HasPrefix(key, []byte("/registry/")) &&
		key[len(key)-1] == '/' &&
		isPrefixRange(key, rangeEnd)
}

func getCallerInfo(ctx context.Context) (string, string, string) {
	// Get client address from gRPC peer
	clientAddr := "unknown"
	if p, ok := peer.FromContext(ctx); ok {
		clientAddr = p.Addr.String()
	}

	// Get user agent from gRPC metadata
	userAgent := "unknown"
	if ua := metadata.ValueFromIncomingContext(ctx, "user-agent"); len(ua) > 0 {
		userAgent = ua[0]
	}

	// Get function name from runtime
	pc, _, _, ok := runtime.Caller(1)
	funcName := "unknown"
	if ok {
		funcName = runtime.FuncForPC(pc).Name()
	}

	return clientAddr, userAgent, funcName
}

// logRPC is a package-level function for logging RPC calls from non-Server types
// (e.g., maintenanceHandler). Uses package-level defaults for thresholds.
// Server methods should use s.logRPC() instead, which reads from opts.
func logRPC(ctx context.Context, msg string, args ...any) func(error) {
	start := time.Now()

	return func(err error) {
		shouldLog := logger.IsDebug()
		isSlow := false
		duration := time.Since(start)

		if duration > slowOperationThreshold {
			shouldLog = true
			isSlow = true
		}
		rpcStatus := "SUCCESS"
		errorMsg := ""
		if err != nil {
			rpcStatus = "ERROR"
			errorMsg = fmt.Sprintf(" error=%v", err)
			shouldLog = true
		}

		if shouldLog {
			// Only extract client info when we're going to log
			clientAddr, userAgent, _ := getCallerInfo(ctx)
			args := append(args, "client", clientAddr, "user-agent", userAgent,
				"duration", duration, "status", rpcStatus, "error", errorMsg)
			if isSlow {
				count := slowRequestLogCounter.Add(1)
				if count%slowRequestLogSamplingRate == 1 {
					logger.WarnContext(ctx, fmt.Sprintf("%s (sampled 1/%d)", msg, slowRequestLogSamplingRate), args...)
				}
				return
			}
			logger.InfoContext(ctx, msg, args...)
		}
	}
}

// logRPC is a method on *Server that reads slow operation threshold and
// sampling rate from opts, falling back to package constants.
func (s *Server) logRPC(ctx context.Context, msg string, args ...any) func(error) {
	start := time.Now()

	threshold := slowOperationThreshold
	if s.opts.SlowOperationThreshold > 0 {
		threshold = s.opts.SlowOperationThreshold
	}
	samplingRate := slowRequestLogSamplingRate
	if s.opts.SlowRequestLogRate > 0 {
		samplingRate = s.opts.SlowRequestLogRate
	}

	return func(err error) {
		shouldLog := logger.IsDebug()
		isSlow := false
		duration := time.Since(start)

		if duration > threshold {
			shouldLog = true
			isSlow = true
		}
		rpcStatus := "SUCCESS"
		errorMsg := ""
		if err != nil {
			rpcStatus = "ERROR"
			errorMsg = fmt.Sprintf(" error=%v", err)
			shouldLog = true
		}

		if shouldLog {
			// Only extract client info when we're going to log
			clientAddr, userAgent, _ := getCallerInfo(ctx)
			args := append(args, "client", clientAddr, "user-agent", userAgent,
				"duration", duration, "status", rpcStatus, "error", errorMsg)
			if isSlow {
				// Sample slow request warnings: log every Nth occurrence
				// to reduce contention under high load
				count := slowRequestLogCounter.Add(1)
				if count%uint64(samplingRate) == 1 {
					logger.WarnContext(ctx, fmt.Sprintf("%s (sampled 1/%d)", msg, samplingRate), args...)
				}
				return
			}
			logger.InfoContext(ctx, msg, args...)
		}
	}
}

// effectiveRevision returns the best-known current revision for use in
// response headers. In multi-instance mode, SafeRevision (watermark) can
// advance ahead of MaxCommittedRevision due to goroutine scheduling delay
// in watermarkRevisionSyncer. Returns max(Revision, SafeRevision) to
// prevent returning a header revision behind the actual visible data.
func effectiveRevision(store Storer) int64 {
	rev := store.Revision()
	if sr := store.SafeRevision(); sr > rev {
		return sr
	}
	return rev
}

func newResponseHeaderRevision(clusterInfo clusterInfo, rev int64) *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{
		ClusterId: clusterInfo.clusterID,
		MemberId:  clusterInfo.memberID,
		Revision:  rev,
		RaftTerm:  clusterInfo.raftTerm,
	}
}

// comparisonResultOperator returns the operator string for a comparison result.
func comparisonResultOperator(result etcdserverpb.Compare_CompareResult) string {
	switch result {
	case etcdserverpb.Compare_EQUAL:
		return "=="
	case etcdserverpb.Compare_GREATER:
		return ">"
	case etcdserverpb.Compare_LESS:
		return "<"
	case etcdserverpb.Compare_NOT_EQUAL:
		return "!="
	default:
		return "?"
	}
}

// formatCompares returns a string representation of the compare clauses for debugging
func (s *Server) formatCompares(compares []*etcdserverpb.Compare) string {
	if len(compares) == 0 {
		return "[]"
	}

	var parts []string
	for _, cmp := range compares {
		var targetStr string
		switch cmp.Target {
		case etcdserverpb.Compare_VERSION:
			targetStr = "VERSION"
		case etcdserverpb.Compare_CREATE:
			targetStr = "CREATE"
		case etcdserverpb.Compare_MOD:
			targetStr = "MOD"
		case etcdserverpb.Compare_VALUE:
			targetStr = "VALUE"
		case etcdserverpb.Compare_LEASE:
			targetStr = "LEASE"
		default:
			targetStr = fmt.Sprintf("UNKNOWN(%d)", cmp.Target)
		}

		parts = append(parts, fmt.Sprintf("key=%q target=%s result=%s",
			string(cmp.Key), targetStr, comparisonResultOperator(cmp.Result)))
	}

	return fmt.Sprintf("[%s]", parts)
}

// formatOperations returns a string representation of the operations for debugging
func (s *Server) formatOperations(operations []*etcdserverpb.RequestOp) string {
	if len(operations) == 0 {
		return "[]"
	}

	var parts []string
	for _, op := range operations {
		switch req := op.Request.(type) {
		case *etcdserverpb.RequestOp_RequestRange:
			parts = append(parts, fmt.Sprintf("RANGE(key=%q)", string(req.RequestRange.Key)))
		case *etcdserverpb.RequestOp_RequestPut:
			parts = append(parts, fmt.Sprintf("PUT(key=%q)", string(req.RequestPut.Key)))
		case *etcdserverpb.RequestOp_RequestDeleteRange:
			parts = append(parts, fmt.Sprintf("DELETE(key=%q)", string(req.RequestDeleteRange.Key)))
		case *etcdserverpb.RequestOp_RequestTxn:
			parts = append(parts, "TXN(...)")
		default:
			parts = append(parts, "UNKNOWN")
		}
	}

	return fmt.Sprintf("[%s]", parts)
}
