package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/dovetail/backend"
	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/server"

	"github.com/spf13/cobra"
)

const (
	// defaultMaxRequestBytes is the default maximum size of any gRPC request
	// body (1.5 MiB). Matches etcd's default for compatibility.
	defaultMaxRequestBytes = 1572864

	// defaultMaxDeleteRange is the default cap on the number of keys a single
	// DeleteRange operation may remove. Prevents accidental mass-deletion.
	// 0 = unlimited.
	defaultMaxDeleteRange = 100000

	// defaultMaxWatchBatchSize is the maximum number of watch events grouped
	// into a single WatchResponse message.
	defaultMaxWatchBatchSize = 1000

	// defaultProfileRate is the sampling rate for block, mutex, and CPU
	// profiling exposed via pprof. Higher values give finer detail at the
	// cost of more overhead.
	defaultProfileRate = 100
)

// Version information set by goreleaser ldflags
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

var (
	port           string
	pprofPort      string
	namespace      string
	certFile       string
	keyFile        string
	clientCertAuth bool
	trustedCAFile  string
	// Backend configuration
	backendType     string
	postgresDSN     string
	postgresDSNFile string
	// Bitcache configuration
	cacheDir         string
	cacheMemorySize  int64
	cacheSegmentSize int64
	// Logging configuration
	jsonLogs bool
	// Request limits
	maxRequestBytes int64
	maxDeleteRange  int64
	// Connection pool tuning
	writePoolMaxConns int32
	writePoolMinConns int32
	readPoolMaxConns  int32
	readPoolMinConns  int32
	// Batching configuration
	writeBatchSize   int
	writeBatchWaitMs int
	readBatchSize    int
	readBatchWaitMs  int
	// Leader election configuration
	leaderHeartbeatInterval string
	leaderLeaseTimeout      string
	grpcAddress             string
)

func main() {
	rootCmd := &cobra.Command{
		Use:     "dovetail",
		Short:   "Dovetail etcd-compatible server",
		Long:    "Dovetail is an etcd-compatible server backed by PostgreSQL for distributed key-value storage",
		Version: fmt.Sprintf("%s (commit: %s, built: %s)", version, commit, date),
		PersistentPreRun: func(cmd *cobra.Command, args []string) {
			// Configure logger with request-id as a priority key
			// This runs after flags are parsed so jsonLogs is available
			loggerConfig := &logger.Config{
				Level:        logger.LevelInfo,
				Output:       os.Stdout,
				AddSource:    false,
				TimeFormat:   "2006-01-02T15:04:05.000000Z",
				NoColor:      false,                             // Allow colors in terminal
				PriorityKeys: []string{logger.RequestIDKeyName}, // Make requestId appear first in log output
				JSONFormat:   jsonLogs,
			}

			// Create and set the custom logger as default
			customLogger := logger.New(loggerConfig)
			logger.SetDefault(customLogger)

			// Setup signal handler for runtime log level changes
			logger.SetupSignalHandler()
		},
		RunE: runServer,
	}

	// Add flags
	rootCmd.Flags().StringVar(&port, "port", "3379", "Port to listen on")
	rootCmd.Flags().StringVar(&pprofPort, "pprof-port", "6060", "Port for pprof server on localhost")
	rootCmd.Flags().StringVar(&namespace, "namespace", "", "Namespace for this dovetail instance (required)")
	rootCmd.Flags().StringVar(&certFile, "cert-file", "", "TLS certificate file")
	rootCmd.Flags().StringVar(&keyFile, "key-file", "", "TLS key file")
	rootCmd.Flags().BoolVar(&clientCertAuth, "client-cert-auth", false, "Enable client certificate authentication")
	rootCmd.Flags().StringVar(&trustedCAFile, "trusted-ca-file", "", "Trusted CA file for client certificates")

	// Backend flags
	rootCmd.Flags().StringVar(&backendType, "backend", "postgres", "Backend type: postgres")
	rootCmd.Flags().StringVar(&postgresDSN, "postgres-dsn", "", "PostgreSQL connection string (insecure: visible in ps)")
	rootCmd.Flags().StringVar(&postgresDSNFile, "postgres-dsn-file", "", "Path to file containing PostgreSQL connection string")

	// Bitcache flags
	rootCmd.Flags().StringVar(&cacheDir, "cache-dir", "/tmp/dovetail-cache", "Directory for bitcache storage")
	rootCmd.Flags().Int64Var(&cacheMemorySize, "cache-memory-size", 0, "Maximum memory size for cache in bytes (0 = unlimited, default)")
	rootCmd.Flags().Int64Var(&cacheSegmentSize, "cache-segment-size", 64*1024*1024, "Segment size for cache in bytes (default: 64MB)")

	// Logging flags
	rootCmd.PersistentFlags().BoolVar(&jsonLogs, "json-logs", false, "Output logs as JSON instead of human-readable format")

	// Request limit flags
	rootCmd.Flags().Int64Var(&maxRequestBytes, "max-request-bytes", defaultMaxRequestBytes, "Maximum size of any request in bytes (default: 1.5 MiB)")
	rootCmd.Flags().Int64Var(&maxDeleteRange, "max-delete-range", defaultMaxDeleteRange, "Maximum keys to delete in a single DeleteRange (0 = unlimited)")

	// Connection pool tuning flags (defaults from postgresbackend.DefaultPoolConfig())
	defaultPool := postgresbackend.DefaultPoolConfig()
	rootCmd.Flags().Int32Var(&writePoolMaxConns, "write-pool-max-conns", defaultPool.WriteMaxConns, "Maximum connections in write pool")
	rootCmd.Flags().Int32Var(&writePoolMinConns, "write-pool-min-conns", defaultPool.WriteMinConns, "Minimum connections in write pool")
	rootCmd.Flags().Int32Var(&readPoolMaxConns, "read-pool-max-conns", defaultPool.ReadMaxConns, "Maximum connections in read pool")
	rootCmd.Flags().Int32Var(&readPoolMinConns, "read-pool-min-conns", defaultPool.ReadMinConns, "Minimum connections in read pool")

	// Batching configuration flags
	rootCmd.Flags().IntVar(&writeBatchSize, "write-batch-size", 1000, "Maximum commands per write batch")
	rootCmd.Flags().IntVar(&writeBatchWaitMs, "write-batch-wait-ms", 10, "Maximum wait time (ms) before flushing write batch")
	rootCmd.Flags().IntVar(&readBatchSize, "read-batch-size", 500, "Maximum queries per read batch")
	rootCmd.Flags().IntVar(&readBatchWaitMs, "read-batch-wait-ms", 5, "Maximum wait time (ms) before flushing read batch")

	// Leader election flags
	rootCmd.Flags().StringVar(&leaderHeartbeatInterval, "leader-heartbeat-interval", "1s", "Interval between leader heartbeats (default: 1s)")
	rootCmd.Flags().StringVar(&leaderLeaseTimeout, "leader-lease-timeout", "5s", "Timeout before leader lease expires (default: 5s)")
	rootCmd.Flags().StringVar(&grpcAddress, "grpc-address", ":50051", "Address for gRPC server (used for leader coordination)")

	// Mark namespace as required
	rootCmd.MarkFlagRequired("namespace")

	if err := rootCmd.Execute(); err != nil {
		logger.Error("command execution failed", "error", err)
		os.Exit(1)
	}
}

// isValidNamespace validates that namespace contains only letters, numbers, and hyphens
func isValidNamespace(namespace string) bool {
	if namespace == "" {
		return false
	}
	for _, ch := range namespace {
		if (ch < 'a' || ch > 'z') && (ch < 'A' || ch > 'Z') && (ch < '0' || ch > '9') && ch != '-' {
			return false
		}
	}
	return true
}

// resolveInt32 returns the env var value if set, otherwise the flag default
func resolveInt32(envVar string, flagValue int32) int32 {
	if v := os.Getenv(envVar); v != "" {
		if n, err := strconv.ParseInt(v, 10, 32); err == nil {
			return int32(n)
		}
	}
	return flagValue
}

// resolveInt returns the env var value if set, otherwise the flag default
func resolveInt(envVar string, flagValue int) int {
	if v := os.Getenv(envVar); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return flagValue
}

// resolvePostgresDSN returns the DSN and its source with precedence: flag > file > env var
func resolvePostgresDSN() (dsn string, source string, err error) {
	// 1. Command-line flag (highest precedence)
	if postgresDSN != "" {
		return postgresDSN, "flag", nil
	}

	// 2. File-based secret
	if postgresDSNFile != "" {
		data, err := os.ReadFile(postgresDSNFile)
		if err != nil {
			return "", "", fmt.Errorf("failed to read postgres DSN file %q: %w", postgresDSNFile, err)
		}
		dsn := strings.TrimSpace(string(data))
		if dsn == "" {
			return "", "", fmt.Errorf("postgres DSN file %q is empty", postgresDSNFile)
		}
		return dsn, "file", nil
	}

	// 3. Environment variable
	if envDSN := os.Getenv("DOVETAIL_POSTGRES_DSN"); envDSN != "" {
		return envDSN, "environment", nil
	}

	return "", "", fmt.Errorf("postgres DSN required: use --postgres-dsn, --postgres-dsn-file, or DOVETAIL_POSTGRES_DSN environment variable")
}

func runServer(cmd *cobra.Command, args []string) error {
	// Validate namespace contains only letters, numbers, and hyphens
	if !isValidNamespace(namespace) {
		return fmt.Errorf("invalid namespace '%s': namespace must contain only letters, numbers, and hyphens", namespace)
	}

	// Configure runtime for better pprof data collection
	// Enable block profiling to see goroutines blocked on synchronization primitives
	runtime.SetBlockProfileRate(defaultProfileRate)

	// Enable mutex profiling to see contention on mutexes
	runtime.SetMutexProfileFraction(defaultProfileRate)

	// Force garbage collection to ensure all goroutines are properly tracked
	runtime.GC()

	// Set a reasonable number of threads for goroutine scheduling
	// This helps ensure goroutines are properly tracked
	runtime.GOMAXPROCS(runtime.NumCPU())

	// Set the CPU profiling rate for better sampling
	runtime.SetCPUProfileRate(defaultProfileRate)

	// Open pprof server on localhost
	var pprofServer *http.Server
	if pprofPort != "" {
		pprofServer = &http.Server{
			Addr:    fmt.Sprintf("localhost:%s", pprofPort),
			Handler: nil, // Use default mux which has pprof handlers registered
		}
		go func() {
			logger.Info("Starting pprof server", "addr", pprofServer.Addr)
			if err := pprofServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("pprof server error", "error", err)
			}
		}()
	}

	var backendImpl backend.Backend

	switch backendType {
	case "postgres":
		// Resolve DSN with precedence: flag > file > env var
		dsn, dsnSource, err := resolvePostgresDSN()
		if err != nil {
			return err
		}

		// Build pool configuration from flags (with env var fallback)
		poolCfg := postgresbackend.PoolConfig{
			WriteMaxConns: resolveInt32("DOVETAIL_WRITE_POOL_MAX_CONNS", writePoolMaxConns),
			WriteMinConns: resolveInt32("DOVETAIL_WRITE_POOL_MIN_CONNS", writePoolMinConns),
			ReadMaxConns:  resolveInt32("DOVETAIL_READ_POOL_MAX_CONNS", readPoolMaxConns),
			ReadMinConns:  resolveInt32("DOVETAIL_READ_POOL_MIN_CONNS", readPoolMinConns),
		}

		pgBackend, err := postgresbackend.NewBackend(dsn, poolCfg)
		if err != nil {
			return fmt.Errorf("failed to create postgres backend: %w", err)
		}
		backendImpl = pgBackend
		logger.Info("Using PostgreSQL backend", "dsn_source", dsnSource,
			"writePoolMaxConns", poolCfg.WriteMaxConns,
			"writePoolMinConns", poolCfg.WriteMinConns,
			"readPoolMaxConns", poolCfg.ReadMaxConns,
			"readPoolMinConns", poolCfg.ReadMinConns)

	default:
		return fmt.Errorf("unsupported backend type: %s (supported: postgres)", backendType)
	}

	// Use namespace as subdirectory within cache directory to support multiple instances
	namespacedCacheDir := fmt.Sprintf("%s/%s", cacheDir, namespace)

	opts := &server.Options{
		Port:              port,
		Backend:           backendImpl,
		MaxWatchBatchSize: defaultMaxWatchBatchSize,
		Namespace:         namespace,
		// TLS configuration
		CertFile:       certFile,
		KeyFile:        keyFile,
		ClientCertAuth: clientCertAuth,
		TrustedCAFile:  trustedCAFile,
		// Cache configuration
		CacheDir:         namespacedCacheDir,
		CacheMemorySize:  cacheMemorySize,
		CacheSegmentSize: cacheSegmentSize,
		// Batching configuration (with env var fallback)
		WriteBatchSize:   resolveInt("DOVETAIL_WRITE_BATCH_SIZE", writeBatchSize),
		WriteBatchWaitMs: resolveInt("DOVETAIL_WRITE_BATCH_WAIT_MS", writeBatchWaitMs),
		ReadBatchSize:    resolveInt("DOVETAIL_READ_BATCH_SIZE", readBatchSize),
		ReadBatchWaitMs:  resolveInt("DOVETAIL_READ_BATCH_WAIT_MS", readBatchWaitMs),
		// Request limits
		MaxRequestBytes: maxRequestBytes,
		MaxDeleteRange:  maxDeleteRange,
	}

	server, err := server.NewServer(opts)
	if err != nil {
		return fmt.Errorf("failed to create server: %w", err)
	}

	if err := server.Open(context.Background()); err != nil {
		return fmt.Errorf("failed to open server: %w", err)
	}
	logger.Info("Server listening", "port", port, "namespace", namespace)

	// Wait for control-c to be pressed
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	<-c

	logger.Info("Interrupt received, shutting down")

	// Shutdown pprof server gracefully
	if pprofServer != nil {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := pprofServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("error shutting down pprof server", "error", err)
		}
		shutdownCancel()
	}

	if err := server.Close(); err != nil {
		logger.Error("error during server shutdown", "error", err)
	}
	logger.Info("Server shutdown complete")
	return nil
}
