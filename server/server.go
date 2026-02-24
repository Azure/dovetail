package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/partmap"

	"github.com/oklog/ulid/v2"
	"github.com/soheilhy/cmux"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
)

const slowOperationThreshold = 250 * time.Millisecond

// slowRequestLogCounter is used to sample slow request warnings (1 in 100)
var slowRequestLogCounter atomic.Uint64

var NewBroadcasterFn func(store Storer) Broadcaster

type Options struct {
	Port    string
	Backend backend.Backend

	Namespace         string
	MaxWatchBatchSize int

	// TLS configuration
	CertFile       string // Path to server TLS certificate
	KeyFile        string // Path to server TLS private key
	ClientCertAuth bool   // Enable client certificate authentication
	TrustedCAFile  string // Path to trusted CA certificate for client cert verification

	// Cache configuration
	CacheDir         string // Directory for cache storage
	CacheMemorySize  int64  // Maximum memory size for cache in bytes
	CacheSegmentSize int64  // Segment size for cache in bytes

	// Test configuration
	SkipInitialDiscovery bool // Skip initial WatchRegistry discovery for faster test startup
}

type clusterInfo struct {
	clusterId uint64
	memberId  uint64
	namespace string
	raftTerm  uint64
}
type Server struct {
	opts       *Options
	cancelFn   context.CancelFunc
	mux        cmux.CMux
	server     *grpc.Server
	httpServer *http.Server

	clusterInfo clusterInfo

	clusterId uint64
	memberId  uint64
	namespace string

	store       Storer
	broadcaster Broadcaster
	leases      *partmap.Map[int64]

	commandQueue *CommandQueue

	maintenanceHandler etcdserverpb.MaintenanceServer
	clusterHandler     etcdserverpb.ClusterServer

	wg sync.WaitGroup
}

func NewServer(opts *Options) (*Server, error) {
	info := clusterInfo{
		clusterId: rand.Uint64(),
		memberId:  opts.Backend.GetClusterID(),
		namespace: opts.Namespace,
		raftTerm:  1,
	}

	store := NewStore(opts.Backend, opts.Namespace, opts.CacheDir, opts.CacheMemorySize, opts.CacheSegmentSize)
	s := &Server{
		opts:        opts,
		clusterInfo: info,
		memberId:    rand.Uint64(),
		clusterId:   opts.Backend.GetClusterID(),
		store:       store,
		leases:      partmap.NewMap[int64](1024),

		maintenanceHandler: &maintenanceHandler{
			clusterInfo: info,
			store:       store,
		},
		clusterHandler: &clusterHandler{
			clusterInfo: info,
			opts:        opts,
			store:       store,
		},
	}

	// Initialize command queue for batching operations
	s.commandQueue = NewCommandQueue(s)

	return s, nil
}

// configureTLS creates a TLS configuration based on the server options
func (s *Server) configureTLS() (*tls.Config, error) {
	if s.opts.CertFile == "" || s.opts.KeyFile == "" {
		return nil, nil // No TLS configuration
	}

	// Load server certificate and key
	cert, err := tls.LoadX509KeyPair(s.opts.CertFile, s.opts.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load server certificate: %w", err)
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"}, // Add ALPN support
		MinVersion:   tls.VersionTLS12,
	}

	// Configure client certificate authentication if enabled
	if s.opts.ClientCertAuth {
		if s.opts.TrustedCAFile == "" {
			return nil, fmt.Errorf("client cert auth enabled but no trusted CA file specified")
		}

		// Load CA certificate for client verification
		caCert, err := ioutil.ReadFile(s.opts.TrustedCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read trusted CA file: %w", err)
		}

		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse trusted CA certificate")
		}

		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		tlsConfig.ClientCAs = caCertPool
	}

	return tlsConfig, nil
}

func (s *Server) Open(ctx context.Context) error {
	serverOpenStart := time.Now()
	ctx, s.cancelFn = context.WithCancel(ctx)

	// Configure TLS if specified
	tlsStart := time.Now()
	tlsConfig, err := s.configureTLS()
	if err != nil {
		return fmt.Errorf("failed to configure TLS: %w", err)
	}
	logger.InfoContext(ctx, "Server opened", "section", "tls_config", "duration", time.Since(tlsStart))

	// Create listener
	listenerStart := time.Now()
	lis, err := net.Listen("tcp", ":"+s.opts.Port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	// Wrap listener with TLS if configured
	if tlsConfig != nil {
		lis = tls.NewListener(lis, tlsConfig)
		logger.Info("TLS enabled", "client_cert_auth", s.opts.ClientCertAuth)
	}

	// Create connection multiplexer
	mux := cmux.New(lis)

	// Match gRPC connections first (they have specific headers)
	grpcL := mux.MatchWithWriters(cmux.HTTP2MatchHeaderFieldSendSettings("content-type", "application/grpc"))

	// Match HTTP connections (everything else)
	httpL := mux.Match(cmux.HTTP1Fast())
	s.mux = mux
	logger.InfoContext(ctx, "Server opened", "section", "listener", "duration", time.Since(listenerStart))

	grpcStart := time.Now()
	grpc.EnableTracing = false
	// Create gRPC server with error logging interceptors and keepalive options
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(s.errorLoggingUnaryInterceptor),
		grpc.StreamInterceptor(s.errorLoggingStreamInterceptor),
		grpc.InitialWindowSize(64*1024),
		grpc.InitialConnWindowSize(512*1024),
		grpc.NumStreamWorkers(64),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     15 * time.Minute, // Max idle time before connection is closed
			MaxConnectionAge:      30 * time.Minute, // Max connection age before forced close
			MaxConnectionAgeGrace: 5 * time.Minute,  // Grace period for active RPCs during forced close
			Time:                  5 * time.Second,  // Send keepalive ping every 5 seconds
			Timeout:               1 * time.Second,  // Keepalive ping timeout
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second, // Minimum time between keepalive pings from client
			PermitWithoutStream: true,            // Allow pings even when no active streams
		}),
	)
	etcdserverpb.RegisterKVServer(grpcServer, s)
	etcdserverpb.RegisterLeaseServer(grpcServer, s)
	etcdserverpb.RegisterWatchServer(grpcServer, s)
	etcdserverpb.RegisterMaintenanceServer(grpcServer, s.maintenanceHandler)
	etcdserverpb.RegisterClusterServer(grpcServer, s.clusterHandler)

	s.server = grpcServer

	// Create HTTP server with version endpoint
	httpServer := s.createHTTPServer()
	s.httpServer = httpServer
	logger.InfoContext(ctx, "Server opened", "section", "grpc_server", "duration", time.Since(grpcStart))

	storeStart := time.Now()
	if err := s.store.Open(ctx); err != nil {
		return err
	}
	logger.InfoContext(ctx, "Server opened", "section", "store", "duration", time.Since(storeStart))

	// Start cache worker now that bitcache is initialized
	s.commandQueue.StartCacheWorker()

	// Initialize ReadBatcher for postgres backend
	// This is a postgres-specific optimization that uses connection pool access.
	// The type assertion is kept here since ReadBatcher requires postgres-specific types.
	readBatcherStart := time.Now()
	if store, ok := s.store.(*Store); ok {
		if pgBackend, ok := store.backend.(*postgres.Backend); ok {
			store.readBatcher = NewReadBatcher(pgBackend.GetReadPool())
			// Wire the range query multiplexer for reduced connection overhead
			// This routes range queries through dedicated long-lived connections
			if multiplexer := pgBackend.GetRangeMultiplexer(); multiplexer != nil {
				store.readBatcher.SetMultiplexer(multiplexer)
			}
		}
	}
	logger.InfoContext(ctx, "Server opened", "section", "read_batcher", "duration", time.Since(readBatcherStart))

	loadLeasesStart := time.Now()
	if err := s.loadLeases(ctx); err != nil {
		return err
	}
	logger.InfoContext(ctx, "Server opened", "section", "load_leases", "duration", time.Since(loadLeasesStart))

	broadcasterStart := time.Now()
	broadcaster := NewBroadcasterFn(s.store)
	s.broadcaster = broadcaster

	// Set up callback to notify broadcaster when backend transactions commit
	// This allows the broadcaster to immediately process new events instead of waiting for the next poll
	if store, ok := s.store.(*Store); ok {
		if defaultBroadcaster, ok := broadcaster.(*DefaultBroadcaster); ok {
			store.notifyCommitFn = defaultBroadcaster.Notify

			// Set up WatchRegistry callbacks to manage pattern workers cluster-wide
			// When patterns are discovered from other instances, start/stop pattern workers automatically
			store.watchRegistry.SetCallbacks(
				defaultBroadcaster.onPatternAdded,
				defaultBroadcaster.onPatternRemoved,
			)

			// Configure skipInitialDiscovery for faster test startup
			if s.opts.SkipInitialDiscovery {
				store.watchRegistry.SetSkipInitialDiscovery(true)
			}

			// Open watch registry cluster coordination NOW that callbacks are set
			// This must be done after SetCallbacks so discovery can trigger pattern workers
			if err := store.watchRegistry.Start(ctx); err != nil {
				return err
			}
		}
	}

	if err := s.broadcaster.Open(ctx); err != nil {
		return err
	}
	logger.InfoContext(ctx, "Server opened", "section", "broadcaster", "duration", time.Since(broadcasterStart))
	logger.InfoContext(ctx, "Server startup complete", "duration", time.Since(serverOpenStart))

	s.wg.Add(1)
	// Open the lease expiration background goroutine using the same context
	go s.leaseExpirationWorker(ctx)

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.server.Serve(grpcL); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				log.Fatalf("failed to serve gRPC: %v", err)
			}
		}
	}()

	// Open HTTP server
	go func() {
		if err := httpServer.Serve(httpL); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				log.Fatalf("failed to serve HTTP: %v", err)
			}
		}
	}()

	// Open the multiplexer
	go func() {
		if err := mux.Serve(); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				log.Fatalf("failed to serve cmux: %v", err)
			}
		}
	}()

	return nil
}

func (s *Server) Close() error {
	// Stop gRPC server first to stop accepting new requests
	// and allow in-flight requests to complete
	s.server.Stop()

	// Now safe to close command queue since no new requests
	if s.commandQueue != nil {
		s.commandQueue.Close()
	}

	// Gracefully shutdown HTTP server with a timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	s.httpServer.Shutdown(shutdownCtx)

	// Close the broadcaster
	s.broadcaster.Close()

	// Now close the multiplexer after servers have stopped
	s.mux.Close()

	// Cancel the context first to signal all goroutines to stop
	s.cancelFn()

	// Close the broadcaster before closing the store to ensure all goroutines
	// using snapshots are finished
	if s.broadcaster != nil {
		s.broadcaster.Close()
	}

	// Close the store BEFORE waiting for goroutines. This is critical because:
	// 1. Store.Close() will close the backend, cancelling its context
	// 2. This allows goroutines stuck in database operations to be unblocked
	// 3. Without this, server goroutines may hang waiting on uncancellable DB queries
	s.store.Close()

	// Wait for all goroutines (like leaseExpirationWorker) to finish
	s.wg.Wait()

	return nil
}

// gRPC interceptors for error logging

// errorLoggingUnaryInterceptor logs all errors returned from unary RPC handlers
func (s *Server) errorLoggingUnaryInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp interface{}, err error) {
	start := time.Now()

	// Call the actual handler
	resp, err = handler(ctx, req)

	// Log errors and slow requests
	duration := time.Since(start)

	if err != nil {
		grpcStatus := status.Convert(err)
		// Don't log context cancellation errors - they're expected during shutdown or client disconnects
		// Check both the gRPC status code and the error message content since some libraries
		// (like some DB clients) wrap context.Canceled in other error types
		if grpcStatus.Code() != codes.Canceled &&
			!errors.Is(err, context.Canceled) &&
			!strings.Contains(err.Error(), "context canceled") {
			// Only extract client info when we're going to log
			clientAddr, userAgent, _ := getCallerInfo(ctx)
			logger.ErrorContext(ctx, "gRPC unary error",
				"method", info.FullMethod,
				"client", clientAddr,
				"user-agent", userAgent,
				"duration", duration,
				"error", err,
				"grpc_code", grpcStatus.Code(),
				"grpc_message", grpcStatus.Message(),
			)
		}
	} else if duration > slowOperationThreshold {
		// Log slow successful requests for performance monitoring
		// logger.WarnContext(ctx, "gRPC slow unary request",
		// 	"method", info.FullMethod,
		// 	"client", clientAddr,
		// 	"user-agent", userAgent,
		// 	"duration", duration,
		// )
	} else if logger.IsDebug() {
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log successful requests in debug mode
		logger.DebugContext(ctx, "gRPC unary success",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
		)
	}

	return resp, err
}

// errorLoggingStreamInterceptor logs all errors returned from streaming RPC handlers
func (s *Server) errorLoggingStreamInterceptor(
	srv interface{},
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	start := time.Now()
	ctx := ss.Context()

	// Call the actual handler
	err := handler(srv, ss)

	// Log errors and duration
	duration := time.Since(start)

	if err != nil {
		grpcStatus := status.Convert(err)
		if grpcStatus.Code() == codes.Canceled {
			// Suppress logging for context canceled errors
			return nil
		}
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Always log other errors
		logger.ErrorContext(ctx, "gRPC stream error",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"error", err,
			"grpc_code", grpcStatus.Code(),
			"grpc_message", grpcStatus.Message(),
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	} else if duration > slowOperationThreshold {
		if info.FullMethod == "/etcdserverpb.Watch/Watch" {
			return nil
		}
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log slow successful streams for performance monitoring
		logger.WarnContext(ctx, "gRPC slow stream request",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	} else if logger.IsDebug() {
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log successful streams in debug mode
		logger.DebugContext(ctx, "gRPC stream success",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	}

	return err
}

func (s *Server) Range(ctx context.Context, request *etcdserverpb.RangeRequest) (resp *etcdserverpb.RangeResponse, err error) {
	// ctx, cancel := context.WithTimeout(ctx, 600*time.Second)
	// defer cancel()

	ctx = logger.WithRequestID(ctx, ulid.Make().String())
	defer logRPC(ctx, "Range", "key", string(request.Key), "end", string(request.RangeEnd), "limit", request.Limit, "revision", request.Revision)(err)

	// Check if the requested revision has been compacted
	if request.Revision != 0 && request.Revision < s.store.CompactedRevision() {
		err = rpctypes.ErrGRPCCompacted
		return nil, err
	}

	// Use SafeRevision for response header to prevent clients from getting a revision
	// with uncommitted gaps below it. This ensures watch continuity when parallel
	// batches commit out of order.
	responseRevision := s.store.SafeRevision()
	resp, err = s.executeRangeInTxn(ctx, request, responseRevision)
	if err != nil {
		return nil, err
	}
	s.setCommonHeaders(resp.Header)

	return resp, err
}

func (s *Server) Put(ctx context.Context, request *etcdserverpb.PutRequest) (resp *etcdserverpb.PutResponse, err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	defer logRPC(ctx, "Put", "key", string(request.Key), "prevKv", request.PrevKv, "lease", request.Lease)(err)

	revision := s.store.Revision()

	hdr := newResponseHeaderRevision(s.clusterInfo, revision)
	if request.Lease != 0 && request.IgnoreLease {
		err := rpctypes.ErrGRPCLeaseProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	if len(request.Value) > 0 && request.IgnoreValue {
		err := rpctypes.ErrGRPCValueProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	// Submit command to queue for batched execution
	cmd := NewPutCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.PutResponse)
	s.setCommonHeaders(resp.Header)
	return resp, nil
}

func (s *Server) putWithLock(ctx context.Context, txn *Transaction, request *etcdserverpb.PutRequest, revision int64) (*etcdserverpb.PutResponse, error) {
	// Create a response
	hdr := newResponseHeaderRevision(s.clusterInfo, revision)
	response := &etcdserverpb.PutResponse{
		Header: hdr,
	}

	// Determine the lease to use based on ignoreLease flag
	leaseToUse := request.Lease

	// Create a new KeyValue object
	revEntry := &RevisionEntry{
		Revision:       revision,
		CreateRevision: revision,
		ModRevision:    revision,
		Version:        1,
		Lease:          leaseToUse,
		Key:            request.Key,
		Type:           mvccpb.PUT,
		Value:          request.Value,
	}

	// Check for prefetched data first to avoid GetLatest() call
	keyStr := string(request.Key)
	if prefetched, ok := txn.prefetchedData[keyStr]; ok && prefetched != nil {
		if prefetched.CreateRevision == 0 {
			// New key - no previous version exists
			// revEntry already has correct defaults (Version=1, CreateRevision=revision)
			// Nothing to do here
		} else {
			// Existing key - use prefetched data
			if request.IgnoreLease {
				revEntry.Lease = prefetched.Lease
			}

			revEntry.CreateRevision = prefetched.CreateRevision
			revEntry.Version = prefetched.Version + 1

			// Return the previous key-value pair if requested
			if request.PrevKv {
				response.PrevKv = &mvccpb.KeyValue{
					Key:            request.Key,
					Value:          prefetched.Value,
					ModRevision:    prefetched.ModRevision,
					Version:        prefetched.Version,
					Lease:          prefetched.Lease,
					CreateRevision: prefetched.CreateRevision,
				}
			}
			revEntry.PrevEventID = prefetched.EventID
		}
	} else {
		// Fallback to GetLatest() for keys not in prefetch (should not happen if prefetch covers all keys)
		logger.Debug("putWithLock: fallback to GetLatest",
			"key", keyStr,
			"prefetchedData_nil", txn.prefetchedData == nil,
			"prefetchedData_len", len(txn.prefetchedData))
		packed, err := txn.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}

		if packed != nil {
			// Handle ignoreLease flag - preserve existing lease if ignoreLease=true
			if request.IgnoreLease {
				revEntry.Lease = packed.Lease()
			}

			revEntry.CreateRevision = packed.CreateRevision()
			revEntry.Version = packed.Version() + 1

			// Return the previous key-value pair if requested
			if request.PrevKv {
				response.PrevKv = &mvccpb.KeyValue{
					Key:            request.Key,
					Value:          packed.Value(),
					ModRevision:    packed.ModRevision(),
					Version:        packed.Version(),
					Lease:          packed.Lease(),
					CreateRevision: packed.CreateRevision(),
				}
			}
			revEntry.PrevEventID = packed.EventID()
		}
	}

	packedEntry := PackRevisionEntry(revEntry)

	if err := txn.SetEvent(request.Key, packedEntry, revision); err != nil {
		return nil, err
	}

	// NOTE: Lease-key mapping is now written by Transaction.Commit() as part of the
	// batch query execution when packedEntry.Lease is set. No separate call needed.

	response.Header.Revision = revision
	s.setCommonHeaders(response.Header)

	return response, nil
}

func (s *Server) DeleteRange(ctx context.Context, request *etcdserverpb.DeleteRangeRequest) (resp *etcdserverpb.DeleteRangeResponse, err error) {
	defer logRPC(ctx, "DeleteRange", "key", string(request.Key), "end", string(request.RangeEnd), "prevKv", request.PrevKv)(err)

	// Submit command to queue for batched execution
	cmd := NewDeleteRangeCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.DeleteRangeResponse)
	s.setCommonHeaders(resp.Header)
	return resp, nil
}

func (s *Server) deleteKey(ctx context.Context, prev mvccpb.KeyValue, prevEventID int64, revision int64, txn *Transaction) (*mvccpb.KeyValue, error) {
	if len(prev.Key) > 0 {

		// If the key being deleted has a lease, we need to clean up the lease-key mapping
		// However, we can't easily find the specific ULID for this mapping without iterating
		// For now, we'll leave the mapping - it will be cleaned up during lease expiration
		// TODO: Consider storing the ULID in the KeyValue for easier cleanup

		// Create PackedRevisionEntry for the DELETE event
		// For DELETE events, we store the previous value in the entry and PrevEventID
		// This allows PrevKv to work even after compaction
		revEntry := &RevisionEntry{
			Revision:       revision,
			CreateRevision: prev.CreateRevision,
			ModRevision:    revision,
			Version:        prev.Version,
			Lease:          prev.Lease,
			Key:            prev.Key,
			EventID:        0, // Will be set in SetEvent
			PrevEventID:    prevEventID,
			Type:           mvccpb.DELETE,
			Value:          prev.Value, // Store the previous value, not a marshaled Event
		}
		packed := PackRevisionEntry(revEntry)

		if err := txn.SetEvent(prev.Key, packed, revision); err != nil {
			return nil, err
		}

		return &prev, nil
	}
	return nil, nil
}

// Logging helper functions

// getCallerInfo retrieves caller information from gRPC context and runtime
func (s *Server) getCallerInfo(ctx context.Context) (string, string, string) {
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

func (s *Server) evaluateComparison(ctx context.Context, txn *Transaction, cmp *etcdserverpb.Compare) (bool, error) {
	// Get the current value of the key
	var kv *mvccpb.KeyValue
	packed, err := txn.GetLatest(ctx, cmp.Key)
	if err != nil {
		return false, err
	}
	if packed != nil {
		kv = &mvccpb.KeyValue{
			Key:            packed.Key(),
			ModRevision:    packed.ModRevision(),
			Version:        packed.Version(),
			Lease:          packed.Lease(),
			CreateRevision: packed.CreateRevision(),
			Value:          packed.Value(),
		}
	}

	switch cmp.Target {
	case etcdserverpb.Compare_VALUE:
		if kv == nil {
			// Key doesn't exist - in etcd, value comparisons against non-existent keys always fail
			return false, nil
		}
		return s.compareValues(kv.Value, cmp.TargetUnion.(*etcdserverpb.Compare_Value).Value, cmp.Result), nil

	case etcdserverpb.Compare_VERSION:
		keyVersion := int64(0)
		if kv != nil {
			keyVersion = kv.Version
		}
		targetVersion := cmp.TargetUnion.(*etcdserverpb.Compare_Version).Version
		return s.compareInt64(keyVersion, targetVersion, cmp.Result), nil

	case etcdserverpb.Compare_CREATE:
		createRev := int64(0)
		if kv != nil {
			createRev = kv.CreateRevision
		}
		targetCreate := cmp.TargetUnion.(*etcdserverpb.Compare_CreateRevision).CreateRevision
		return s.compareInt64(createRev, targetCreate, cmp.Result), nil

	case etcdserverpb.Compare_MOD:
		modRev := int64(0)
		if kv != nil {
			modRev = kv.ModRevision
		}
		targetMod := cmp.TargetUnion.(*etcdserverpb.Compare_ModRevision).ModRevision
		return s.compareInt64(modRev, targetMod, cmp.Result), nil

	case etcdserverpb.Compare_LEASE:
		lease := int64(0)
		if kv != nil {
			lease = kv.Lease
		}
		targetLease := cmp.TargetUnion.(*etcdserverpb.Compare_Lease).Lease
		return s.compareInt64(lease, targetLease, cmp.Result), nil

	default:
		return false, status.Errorf(codes.InvalidArgument, "unknown comparison target: %v", cmp.Target)
	}
}

// evaluateComparisonWithDetails evaluates a comparison and returns both result and detailed info for logging
func (s *Server) evaluateComparisonWithDetails(ctx context.Context, txn *Transaction, cmp *etcdserverpb.Compare) (bool, string, error) {
	var kv *mvccpb.KeyValue
	var keyExists bool
	var eventType mvccpb.Event_EventType
	// Get the current value of the key using the transaction to ensure we see
	// uncommitted writes from the same batch (for proper Txn compare-and-swap semantics)
	packed, err := txn.GetLatest(ctx, cmp.Key)
	if err != nil {
		return false, "", err
	}

	if packed != nil {
		eventType = packed.EventType()

		if eventType != mvccpb.DELETE {
			keyExists = true
			kv = &mvccpb.KeyValue{
				Key:            packed.Key(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
				CreateRevision: packed.CreateRevision(),
				Value:          packed.Value(),
			}

			// Check if the lease is expired, if so, we treat it as not available
			if kv.Lease != 0 {
				expires, ok := s.leases.Get(strconv.FormatInt(kv.Lease, 10))
				// Compare Unix seconds to avoid sub-second precision issues
				if !ok || time.Now().UTC().Unix() > expires {
					keyExists = false
					kv = nil
				}
			}
		}
	}

	var result bool
	var details string

	switch cmp.Target {
	case etcdserverpb.Compare_VALUE:
		if !keyExists {
			return false, fmt.Sprintf("key %s does not exist", cmp.Key), nil
		}

		var actualValue []byte
		if kv != nil {
			actualValue = kv.Value
		}
		targetValue := cmp.TargetUnion.(*etcdserverpb.Compare_Value).Value
		result = s.compareValues(actualValue, targetValue, cmp.Result)

		var op string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			op = "=="
		case etcdserverpb.Compare_GREATER:
			op = ">"
		case etcdserverpb.Compare_LESS:
			op = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			op = "!="
		default:
			op = "?"
		}

		details = fmt.Sprintf("%s: actual=%q %s expected=%q -> %t",
			string(cmp.Key), string(actualValue), op, string(targetValue), result)

	case etcdserverpb.Compare_VERSION:
		actualVersion := int64(0)
		if kv != nil {
			actualVersion = kv.Version
		}
		targetVersion := cmp.TargetUnion.(*etcdserverpb.Compare_Version).Version
		result = s.compareInt64(actualVersion, targetVersion, cmp.Result)

		var op string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			op = "=="
		case etcdserverpb.Compare_GREATER:
			op = ">"
		case etcdserverpb.Compare_LESS:
			op = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			op = "!="
		default:
			op = "?"
		}

		details = fmt.Sprintf("%s: actual_version=%d %s expected_version=%d -> %t",
			string(cmp.Key), actualVersion, op, targetVersion, result)

	case etcdserverpb.Compare_CREATE:
		actualCreateRev := int64(0)
		if kv != nil {
			actualCreateRev = kv.CreateRevision
		}
		targetCreate := cmp.TargetUnion.(*etcdserverpb.Compare_CreateRevision).CreateRevision
		result = s.compareInt64(actualCreateRev, targetCreate, cmp.Result)

		var op string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			op = "=="
		case etcdserverpb.Compare_GREATER:
			op = ">"
		case etcdserverpb.Compare_LESS:
			op = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			op = "!="
		default:
			op = "?"
		}

		details = fmt.Sprintf("%s: actual_create=%d %s expected_create=%d -> %t",
			string(cmp.Key), actualCreateRev, op, targetCreate, result)

	case etcdserverpb.Compare_MOD:
		actualModRev := int64(0)
		if kv != nil && eventType != mvccpb.DELETE {
			actualModRev = kv.ModRevision
		}

		if kv != nil && kv.Lease != 0 {
			expires, ok := s.leases.Get(strconv.FormatInt(kv.Lease, 10))
			// Compare Unix seconds to avoid sub-second precision issues
			if !ok || time.Now().UTC().Unix() > expires {
				actualModRev = 0
			}
		}

		targetMod := cmp.TargetUnion.(*etcdserverpb.Compare_ModRevision).ModRevision
		result = s.compareInt64(actualModRev, targetMod, cmp.Result)

		var op string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			op = "=="
		case etcdserverpb.Compare_GREATER:
			op = ">"
		case etcdserverpb.Compare_LESS:
			op = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			op = "!="
		default:
			op = "?"
		}

		details = fmt.Sprintf("%s: actual_mod=%d %s expected_mod=%d -> %t",
			string(cmp.Key), actualModRev, op, targetMod, result)

	case etcdserverpb.Compare_LEASE:
		actualLease := int64(0)
		if kv != nil {
			actualLease = kv.Lease
		}
		targetLease := cmp.TargetUnion.(*etcdserverpb.Compare_Lease).Lease
		result = s.compareInt64(actualLease, targetLease, cmp.Result)

		var op string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			op = "=="
		case etcdserverpb.Compare_GREATER:
			op = ">"
		case etcdserverpb.Compare_LESS:
			op = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			op = "!="
		default:
			op = "?"
		}

		details = fmt.Sprintf("%s: actual_lease=%d %s expected_lease=%d -> %t",
			string(cmp.Key), actualLease, op, targetLease, result)

	default:
		return false, "", status.Errorf(codes.InvalidArgument, "unknown comparison target: %v", cmp.Target)
	}

	return result, details, nil
}

func (s *Server) compareValues(a, b []byte, result etcdserverpb.Compare_CompareResult) bool {
	cmp := bytes.Compare(a, b)
	switch result {
	case etcdserverpb.Compare_EQUAL:
		return cmp == 0
	case etcdserverpb.Compare_NOT_EQUAL:
		return cmp != 0
	case etcdserverpb.Compare_LESS:
		return cmp < 0
	case etcdserverpb.Compare_GREATER:
		return cmp > 0
	default:
		return false
	}
}

func (s *Server) compareInt64(a, b int64, result etcdserverpb.Compare_CompareResult) bool {
	switch result {
	case etcdserverpb.Compare_EQUAL:
		return a == b
	case etcdserverpb.Compare_NOT_EQUAL:
		return a != b
	case etcdserverpb.Compare_LESS:
		return a < b
	case etcdserverpb.Compare_GREATER:
		return a > b
	default:
		return false
	}
}

func (s *Server) executeOperation(ctx context.Context, txn *Transaction, op *etcdserverpb.RequestOp, revision int64) (*etcdserverpb.ResponseOp, error) {
	switch req := op.Request.(type) {
	case *etcdserverpb.RequestOp_RequestRange:
		resp, err := s.executeRangeInTxn(ctx, req.RequestRange, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestPut:
		resp, err := s.executePutInTxn(ctx, txn, req.RequestPut, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponsePut{ResponsePut: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestDeleteRange:
		resp, err := s.executeDeleteRangeInTxn(ctx, txn, req.RequestDeleteRange, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestTxn:
		// Nested transactions - recursively handle
		resp, err := s.executeTxnInTxn(ctx, txn, req.RequestTxn, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseTxn{ResponseTxn: resp},
		}, nil

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown operation type")
	}
}

func (s *Server) executeTxnInTxn(ctx context.Context, txn *Transaction, req *etcdserverpb.TxnRequest, revision int64) (*etcdserverpb.TxnResponse, error) {
	// For nested transactions, we reuse the existing transaction
	// Evaluate comparisons
	succeeded := true
	for _, cmp := range req.Compare {
		result, err := s.evaluateComparison(ctx, txn, cmp)
		if err != nil {
			return nil, err
		}
		if !result {
			succeeded = false
			break
		}
	}

	// Choose operations
	var operations []*etcdserverpb.RequestOp
	if succeeded {
		operations = req.Success
	} else {
		operations = req.Failure
	}

	// Execute operations
	responses := make([]*etcdserverpb.ResponseOp, 0, len(operations))
	for _, op := range operations {
		resp, err := s.executeOperation(ctx, txn, op, revision)
		if err != nil {
			return nil, err
		}
		responses = append(responses, resp)
	}

	return &etcdserverpb.TxnResponse{
		Header: &etcdserverpb.ResponseHeader{
			Revision: revision,
		},
		Succeeded: succeeded,
		Responses: responses,
	}, nil
}

func (s *Server) executeRangeInTxn(ctx context.Context, request *etcdserverpb.RangeRequest, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	resp := &etcdserverpb.RangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, responseRevision)}

	var err error
	// Create a new snapshot for the queries because under concurrent writes, the passed in snapshot might be too
	// old and not able to see latest commits.
	txnSnapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer txnSnapshot.Close()

	kvs := make([]*mvccpb.KeyValue, 0)
	fn := func(key []byte, entry PackedRevisionEntry) (bool, error) {
		if entry.EventType() == mvccpb.DELETE {
			return true, nil
		}

		if logger.IsDebug() {
			logger.DebugContext(ctx, "Range latest key",
				"key", string(key),
				"modRev", entry.ModRevision(),
				"createRev", entry.CreateRevision(),
				"version", entry.Version(),
				"lease", entry.Lease(),
				"type", entry.EventType())
		}

		if request.MinModRevision > 0 && entry.ModRevision() < request.MinModRevision {
			return true, nil
		}
		if request.MaxModRevision > 0 && entry.ModRevision() > request.MaxModRevision {
			return true, nil
		}
		if request.MinCreateRevision > 0 && entry.CreateRevision() < request.MinCreateRevision {
			return true, nil
		}
		if request.MaxCreateRevision > 0 && entry.CreateRevision() > request.MaxCreateRevision {
			return true, nil
		}

		if entry.Lease() > 0 {
			expires, ok := s.leases.Get(strconv.FormatInt(entry.Lease(), 10))
			if !ok {
				return true, nil
			}
			// Compare Unix seconds to avoid sub-second precision issues
			if time.Now().UTC().Unix() > expires {
				return true, nil
			}
		}

		// Build KeyValue directly from the packed entry (no protobuf unmarshaling)
		kv := &mvccpb.KeyValue{
			Key:            entry.Key(),
			Value:          entry.Value(),
			CreateRevision: entry.CreateRevision(),
			ModRevision:    entry.ModRevision(),
			Version:        entry.Version(),
			Lease:          entry.Lease(),
		}

		if request.KeysOnly {
			kv.Value = nil
		}

		kvs = append(kvs, kv)

		return true, nil
	}

	// Callback for RangeAtRevision which receives *mvccpb.Event
	fnAtRevision := func(key []byte, event *mvccpb.Event) (bool, error) {
		if event.Type == mvccpb.DELETE {
			return true, nil
		}

		if event.Kv == nil {
			return true, nil
		}

		if logger.IsDebug() {
			logger.DebugContext(ctx, "Range at revision key",
				"key", string(key),
				"modRev", event.Kv.ModRevision,
				"createRev", event.Kv.CreateRevision,
				"version", event.Kv.Version,
				"lease", event.Kv.Lease,
				"type", event.Type)
		}

		if request.MinModRevision > 0 && event.Kv.ModRevision < request.MinModRevision {
			return true, nil
		}
		if request.MaxModRevision > 0 && event.Kv.ModRevision > request.MaxModRevision {
			return true, nil
		}
		if request.MinCreateRevision > 0 && event.Kv.CreateRevision < request.MinCreateRevision {
			return true, nil
		}
		if request.MaxCreateRevision > 0 && event.Kv.CreateRevision > request.MaxCreateRevision {
			return true, nil
		}

		if event.Kv.Lease > 0 {
			expires, ok := s.leases.Get(strconv.FormatInt(event.Kv.Lease, 10))
			if !ok {
				return true, nil
			}
			// Compare Unix seconds to avoid sub-second precision issues
			if time.Now().UTC().Unix() > expires {
				return true, nil
			}
		}

		if request.KeysOnly {
			event.Kv.Value = nil
		}

		kvs = append(kvs, event.Kv)

		return true, nil
	}

	// Callback for RangePrefix which receives PackedRevisionEntry
	fnPrefix := func(key []byte, packed PackedRevisionEntry) (bool, error) {
		eventType := packed.EventType()
		if eventType == mvccpb.DELETE {
			return true, nil
		}

		if logger.IsDebug() {
			logger.DebugContext(ctx, "Range prefix key",
				"key", string(key),
				"modRev", packed.ModRevision(),
				"createRev", packed.CreateRevision(),
				"version", packed.Version(),
				"lease", packed.Lease(),
				"type", eventType)
		}

		if request.MinModRevision > 0 && packed.ModRevision() < request.MinModRevision {
			return true, nil
		}
		if request.MaxModRevision > 0 && packed.ModRevision() > request.MaxModRevision {
			return true, nil
		}
		if request.MinCreateRevision > 0 && packed.CreateRevision() < request.MinCreateRevision {
			return true, nil
		}
		if request.MaxCreateRevision > 0 && packed.CreateRevision() > request.MaxCreateRevision {
			return true, nil
		}

		if packed.Lease() > 0 {
			expires, ok := s.leases.Get(strconv.FormatInt(packed.Lease(), 10))
			if !ok {
				return true, nil
			}
			// Compare Unix seconds to avoid sub-second precision issues
			if time.Now().UTC().Unix() > expires {
				return true, nil
			}
		}

		kv := &mvccpb.KeyValue{
			Key:            packed.Key(),
			CreateRevision: packed.CreateRevision(),
			ModRevision:    packed.ModRevision(),
			Version:        packed.Version(),
			Lease:          packed.Lease(),
		}

		if !request.KeysOnly {
			kv.Value = packed.Value()
		}

		kvs = append(kvs, kv)

		return true, nil
	}

	if request.Revision != 0 {
		// Request for a given key at a specific revision
		if len(request.RangeEnd) == 0 {

			if request.Revision < s.store.CompactedRevision() {
				return nil, rpctypes.ErrGRPCCompacted
			}
			entry, err := txnSnapshot.GetAtRevision(ctx, request.Key, request.Revision)
			if err != nil {
				return nil, err
			}
			if entry == nil || entry.Kv == nil || entry.Type == mvccpb.DELETE {
				return resp, nil
			}

			if entry.Kv.Lease > 0 {
				expires, ok := s.leases.Get(strconv.FormatInt(entry.Kv.Lease, 10))
				if !ok {
					return resp, nil
				}
				// Compare Unix seconds to avoid sub-second precision issues
				if time.Now().UTC().Unix() > expires {
					return resp, nil
				}
			}

			resp.Kvs = append(resp.Kvs, entry.Kv)
			resp.Count = 1

			return resp, nil
		}

		// Compute proper rangeEnd for different query types
		var rangeEnd []byte
		if bytes.Equal(request.RangeEnd, []byte("\x00")) {
			// \x00 means unbounded (WithFromKey) - query all keys >= startKey
			rangeEnd = nil
		} else if isPrefixRange(request.Key, request.RangeEnd) {
			// Prefix query - convert to proper end key by incrementing last byte
			rangeEnd = make([]byte, len(request.Key))
			copy(rangeEnd, request.Key)
			if len(rangeEnd) > 0 {
				rangeEnd[len(rangeEnd)-1]++
			}
		} else {
			// Explicit range
			rangeEnd = request.RangeEnd
		}
		if err := txnSnapshot.RangeAtRevision(ctx, request.Key, rangeEnd, request.Revision, fnAtRevision); err != nil {
			return nil, err
		}
	} else if len(request.RangeEnd) == 0 {
		// This is a request for the latest value of a single key.
		packed, err := txnSnapshot.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}

		if packed != nil {
			// Skip deleted keys
			if packed.EventType() == mvccpb.DELETE {
				return resp, nil
			}

			// Check lease expiration
			if packed.Lease() > 0 {
				expires, ok := s.leases.Get(strconv.FormatInt(packed.Lease(), 10))
				if !ok {
					return resp, nil
				}
				// Compare Unix seconds to avoid sub-second precision issues
				if time.Now().UTC().Unix() > expires {
					return resp, nil
				}
			}

			if logger.IsDebug() {
				logger.DebugContext(ctx, "Range latest key",
					"key", string(packed.Key()),
					"modRev", packed.ModRevision(),
					"createRev", packed.CreateRevision(),
					"version", packed.Version(),
					"lease", packed.Lease())
			}

			// Build KeyValue directly from PackedRevisionEntry
			kv := &mvccpb.KeyValue{
				Key:            packed.Key(),
				CreateRevision: packed.CreateRevision(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
				Value:          packed.Value(),
			}

			if request.KeysOnly {
				kv.Value = nil
			}
			resp.Kvs = append(resp.Kvs, kv)
			resp.Count = 1
		}

		return resp, nil
	} else {
		var err error
		if isPrefixRange(request.Key, request.RangeEnd) {
			err = txnSnapshot.RangePrefix(ctx, request.Key, fnPrefix)
		} else if bytes.Equal(request.RangeEnd, []byte("\x00")) {
			// \x00 means unbounded (WithFromKey) - query all keys >= startKey
			err = txnSnapshot.Range(ctx, request.Key, nil, fn)
		} else {
			err = txnSnapshot.Range(ctx, request.Key, request.RangeEnd, fn)
		}
		if err != nil {
			return nil, err
		}
	}

	resp.Count = int64(len(kvs))

	if !request.CountOnly {
		switch request.SortOrder {
		case etcdserverpb.RangeRequest_ASCEND:
			switch request.SortTarget {
			case etcdserverpb.RangeRequest_KEY:
				// No-op because this is the default sort order
			case etcdserverpb.RangeRequest_CREATE:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].CreateRevision < kvs[j].CreateRevision
				})
			case etcdserverpb.RangeRequest_VALUE:
				sort.Slice(kvs, func(i, j int) bool {
					return bytes.Compare(kvs[i].Value, kvs[j].Value) < 0
				})
			case etcdserverpb.RangeRequest_MOD:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].ModRevision < kvs[j].ModRevision
				})
			case etcdserverpb.RangeRequest_VERSION:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].Version < kvs[j].Version
				})
			}
		case etcdserverpb.RangeRequest_DESCEND:
			switch request.SortTarget {
			case etcdserverpb.RangeRequest_KEY:
				sort.Slice(kvs, func(i, j int) bool {
					return bytes.Compare(kvs[i].Key, kvs[j].Key) > 0
				})
			case etcdserverpb.RangeRequest_CREATE:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].CreateRevision > kvs[j].CreateRevision
				})
			case etcdserverpb.RangeRequest_VALUE:
				sort.Slice(kvs, func(i, j int) bool {
					return bytes.Compare(kvs[i].Value, kvs[j].Value) > 0
				})
			case etcdserverpb.RangeRequest_MOD:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].ModRevision > kvs[j].ModRevision
				})
			case etcdserverpb.RangeRequest_VERSION:
				sort.Slice(kvs, func(i, j int) bool {
					return kvs[i].Version > kvs[j].Version
				})
			}
		}
		resp.Kvs = kvs

		if request.Limit > 0 && int64(len(resp.Kvs)) >= request.Limit {
			resp.More = true
			resp.Kvs = resp.Kvs[:request.Limit]
		}
	}

	if logger.IsDebug() {
		for _, kv := range resp.Kvs {
			logger.DebugContext(ctx, "Range Found", "key", string(kv.Key), "modRev", kv.ModRevision, "createRev", kv.CreateRevision, "version", kv.Version, "lease", kv.Lease)
		}
	}

	return resp, nil

}

func (s *Server) executePutInTxn(ctx context.Context, txn *Transaction, request *etcdserverpb.PutRequest, revision int64) (*etcdserverpb.PutResponse, error) {
	hdr := newResponseHeaderRevision(s.clusterInfo, revision)
	if request.Lease != 0 && request.IgnoreLease {
		err := rpctypes.ErrGRPCLeaseProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	if len(request.Value) > 0 && request.IgnoreValue {
		err := rpctypes.ErrGRPCValueProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	resp, err := s.putWithLock(ctx, txn, request, revision)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *Server) executeDeleteRangeInTxn(ctx context.Context, txn *Transaction, request *etcdserverpb.DeleteRangeRequest, revision int64) (response *etcdserverpb.DeleteRangeResponse, err error) {
	hdr := &etcdserverpb.ResponseHeader{
		Revision: revision,
	}

	response = &etcdserverpb.DeleteRangeResponse{
		Header: hdr,
	}

	var deleted int64
	var (
		keys    [][]byte
		kvs     []mvccpb.KeyValue
		entries []PackedRevisionEntry
	)
	if len(request.RangeEnd) > 0 {
		if isPrefixRange(request.Key, request.RangeEnd) {
			if err := txn.RangePrefix(ctx, request.Key, func(key []byte, packed PackedRevisionEntry) (bool, error) {
				if packed.EventType() == mvccpb.DELETE {
					return true, nil
				}

				keys = append(keys, key)
				kvs = append(kvs, mvccpb.KeyValue{
					Key:            packed.Key(),
					Value:          packed.Value(),
					CreateRevision: packed.CreateRevision(),
					ModRevision:    packed.ModRevision(),
					Version:        packed.Version(),
					Lease:          packed.Lease(),
				})
				entries = append(entries, packed)
				return true, nil
			}); err != nil {
				return nil, err
			}
		} else {
			if err := txn.Range(ctx, request.Key, request.RangeEnd, func(key []byte, entry PackedRevisionEntry) (bool, error) {
				if entry.EventType() == mvccpb.DELETE {
					return true, nil
				}

				keys = append(keys, key)
				kvs = append(kvs, mvccpb.KeyValue{
					Key:            entry.Key(),
					Value:          entry.Value(),
					CreateRevision: entry.CreateRevision(),
					ModRevision:    entry.ModRevision(),
					Version:        entry.Version(),
					Lease:          entry.Lease(),
				})
				entries = append(entries, entry)
				return true, nil
			}); err != nil {
				return nil, err
			}
		}

		for i := range kvs {

			prev, err := s.deleteKey(ctx, kvs[i], entries[i].EventID(), revision, txn)
			if err != nil {
				return nil, err
			}

			if prev != nil {
				deleted++
				if request.PrevKv {
					response.PrevKvs = append(response.PrevKvs, prev)
				}
			}
		}

	} else {
		packed, err := txn.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}
		if packed != nil {
			// Check if it's a DELETE event
			eventType := packed.EventType()
			if eventType == mvccpb.DELETE {
				return response, nil
			}

			// Build KeyValue from packed entry
			kv := mvccpb.KeyValue{
				Key:            packed.Key(),
				Value:          packed.Value(),
				CreateRevision: packed.CreateRevision(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
			}

			prev, err := s.deleteKey(ctx, kv, packed.EventID(), revision, txn)
			if err != nil {
				return nil, err
			}

			if prev != nil {
				deleted++
				if request.PrevKv {
					response.PrevKvs = append(response.PrevKvs, prev)
				}
			}
		}
	}

	response.Header.Revision = revision
	response.Deleted = deleted

	return response, nil
}

func (s *Server) setCommonHeaders(hdr *etcdserverpb.ResponseHeader) {
	hdr.RaftTerm = 1
	hdr.ClusterId = s.clusterId
	hdr.MemberId = s.memberId
}

func (s *Server) Compact(ctx context.Context, request *etcdserverpb.CompactionRequest) (resp *etcdserverpb.CompactionResponse, err error) {
	defer logRPC(ctx, "Compact", "revision", request.Revision)(err)

	compactRevision := request.Revision
	currentRevision := s.store.Revision()
	currentCompacted := s.store.CompactedRevision()

	// Validate the revision
	if compactRevision <= 0 || compactRevision == currentCompacted {
		return nil, rpctypes.ErrGRPCCompacted
	}

	logger.InfoContext(ctx, "Compact request received", "revision", compactRevision, "currentRevision", currentRevision, "compactedRevision", currentCompacted)
	if compactRevision > currentRevision {
		return nil, rpctypes.ErrGRPCFutureRev
	}

	if compactRevision <= currentCompacted {
		return nil, rpctypes.ErrGRPCCompacted
	}

	// Use async compaction - updates compacted revision immediately and queues background deletion
	if err := s.store.CompactEvents(ctx, compactRevision); err != nil {
		return nil, err
	}

	return &etcdserverpb.CompactionResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, currentRevision),
	}, nil
}

// leaseExpirationWorker is the background worker that manages lease expiration
func (s *Server) leaseExpirationWorker(ctx context.Context) {
	defer s.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				more, err := s.expireLeases(ctx)
				if err != nil {
					logger.InfoContext(ctx, "lease expiration worker failed", "err", err)
					break
				}
				if !more {
					break
				}
			}
		}
	}
}

func (s *Server) formatCompares(compares []*etcdserverpb.Compare) string {
	if len(compares) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(compares))
	for _, cmp := range compares {
		var target string
		switch cmp.Target {
		case etcdserverpb.Compare_VERSION:
			target = fmt.Sprintf("version(%d)", cmp.GetVersion())
		case etcdserverpb.Compare_CREATE:
			target = fmt.Sprintf("create(%d)", cmp.GetCreateRevision())
		case etcdserverpb.Compare_MOD:
			target = fmt.Sprintf("seq(%d)", cmp.GetModRevision())
		case etcdserverpb.Compare_VALUE:
			target = fmt.Sprintf("value(%s)", string(cmp.GetValue()))
		case etcdserverpb.Compare_LEASE:
			target = fmt.Sprintf("lease(%d)", cmp.GetLease())
		default:
			target = "unknown"
		}

		var result string
		switch cmp.Result {
		case etcdserverpb.Compare_EQUAL:
			result = "=="
		case etcdserverpb.Compare_GREATER:
			result = ">"
		case etcdserverpb.Compare_LESS:
			result = "<"
		case etcdserverpb.Compare_NOT_EQUAL:
			result = "!="
		default:
			result = "?"
		}

		parts = append(parts, fmt.Sprintf("%s%s%s", string(cmp.Key), result, target))
	}
	return fmt.Sprintf("[%s]", strings.Join(parts, ","))
}

func (s *Server) formatOperations(operations []*etcdserverpb.RequestOp) string {
	if len(operations) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(operations))
	for _, op := range operations {
		switch {
		case op.GetRequestPut() != nil:
			put := op.GetRequestPut()
			parts = append(parts, fmt.Sprintf("PUT(%s)", string(put.Key)))
		case op.GetRequestDeleteRange() != nil:
			del := op.GetRequestDeleteRange()
			if len(del.RangeEnd) > 0 {
				parts = append(parts, fmt.Sprintf("DELETE_RANGE(%s:%s)", string(del.Key), string(del.RangeEnd)))
			} else {
				parts = append(parts, fmt.Sprintf("DELETE(%s)", string(del.Key)))
			}
		case op.GetRequestRange() != nil:
			rng := op.GetRequestRange()
			if len(rng.RangeEnd) > 0 {
				parts = append(parts, fmt.Sprintf("GET_RANGE(%s:%s)", string(rng.Key), string(rng.RangeEnd)))
			} else {
				parts = append(parts, fmt.Sprintf("GET(%s)", string(rng.Key)))
			}
		case op.GetRequestTxn() != nil:
			parts = append(parts, "TXN(nested)")
		default:
			parts = append(parts, "UNKNOWN")
		}
	}
	return fmt.Sprintf("[%s]", strings.Join(parts, ","))
}

func (s *Server) Txn(ctx context.Context, request *etcdserverpb.TxnRequest) (resp *etcdserverpb.TxnResponse, err error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if logger.IsDebug() {
		ctx = logger.WithRequestID(ctx, ulid.Make().String())

		// Format transaction details for logging
		comparesStr := s.formatCompares(request.Compare)
		successStr := s.formatOperations(request.Success)
		failureStr := s.formatOperations(request.Failure)

		defer logRPC(ctx, "Txn", "compares", comparesStr, "success", successStr, "failures", failureStr)(err)
	}

	// Submit command to queue for batched execution
	cmd := NewTxnCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.TxnResponse)
	s.setCommonHeaders(resp.Header)

	// Log the final revision returned to the caller
	if logger.IsDebug() {
		logger.DebugContext(ctx, "Txn completed", "revision",
			slog.Group("resp", "revision", resp.Header.Revision, "succeeded", resp.Succeeded))
	}

	return resp, nil
}

// collectKeysToLock recursively collects all keys that might be modified by the given operations
func (s *Server) collectKeysToLock(operations []*etcdserverpb.RequestOp, keysToLock map[string]struct{}) {
	for _, op := range operations {
		switch req := op.Request.(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			keysToLock[string(req.RequestPut.Key)] = struct{}{}
		case *etcdserverpb.RequestOp_RequestDeleteRange:
			// For delete range operations, we need to be more careful
			// For simplicity, we'll lock the start key. In a more sophisticated implementation,
			// you might want to determine all affected keys or use range locking
			keysToLock[string(req.RequestDeleteRange.Key)] = struct{}{}
		case *etcdserverpb.RequestOp_RequestTxn:
			// Recursively collect keys from nested transactions
			nestedTxn := req.RequestTxn
			s.collectKeysToLock(nestedTxn.Success, keysToLock)
			s.collectKeysToLock(nestedTxn.Failure, keysToLock)
		case *etcdserverpb.RequestOp_RequestRange:
			// Range operations don't modify keys, so no locking needed
		}
	}
}

// createHTTPServer creates an HTTP server with version and health endpoints
func (s *Server) createHTTPServer() *http.Server {
	mux := http.NewServeMux()

	// Version endpoint - similar to etcd's /version endpoint
	mux.HandleFunc("/version", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		version := map[string]interface{}{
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

		health := map[string]interface{}{
			"health": "true",
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(health); err != nil {
			http.Error(w, "Internal server error", http.StatusInternalServerError)
			return
		}
	})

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
				// Sample slow request warnings: log every 100th occurrence
				// to reduce contention under high load
				count := slowRequestLogCounter.Add(1)
				if count%100 == 1 {
					logger.WarnContext(ctx, msg+" (sampled 1/100)", args...)
				}
				return
			}
			logger.InfoContext(ctx, msg, args...)
		}
	}
}

func newResponseHeaderRevision(clusterInfo clusterInfo, rev int64) *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{
		ClusterId: clusterInfo.clusterId,
		MemberId:  clusterInfo.memberId,
		Revision:  rev,
		RaftTerm:  clusterInfo.raftTerm,
	}
}
