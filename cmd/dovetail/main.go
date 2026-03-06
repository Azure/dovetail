package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"time"

	"github.com/Azure/dovetail/backend"
	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/server"
	"github.com/Azure/dovetail/server/admin"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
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
	pprofAddress   string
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
	// Admin UI configuration
	adminEnabled        bool
	adminMetricsDir     string
	adminMetricsMaxDisk int64
	// Worker tuning (promoted from env-only)
	writeExecutors   int
	readWorkers      int
	rangeMuxWorkers  int
	progressInterval string
	syncCommit       string
	logLevel         string
)

// envVarBindings defines the mapping from CLI flag names to environment variables.
// Flags not listed here are handled specially (e.g., postgres-dsn, postgres-dsn-file).
var envVarBindings = []envVarBinding{
	// Network
	{flag: "port", envVar: "DOVETAIL_PORT"},
	{flag: "pprof-port", envVar: "DOVETAIL_PPROF_PORT"},
	{flag: "pprof-address", envVar: "DOVETAIL_PPROF_ADDRESS"},
	{flag: "namespace", envVar: "DOVETAIL_NAMESPACE"},

	// TLS
	{flag: "cert-file", envVar: "DOVETAIL_CERT_FILE"},
	{flag: "key-file", envVar: "DOVETAIL_KEY_FILE"},
	{flag: "client-cert-auth", envVar: "DOVETAIL_CLIENT_CERT_AUTH"},
	{flag: "trusted-ca-file", envVar: "DOVETAIL_TRUSTED_CA_FILE"},

	// Backend
	{flag: "backend", envVar: "DOVETAIL_BACKEND"},

	// Cache
	{flag: "cache-dir", envVar: "DOVETAIL_CACHE_DIR"},
	{flag: "cache-memory-size", envVar: "DOVETAIL_CACHE_MEMORY_SIZE"},
	{flag: "cache-segment-size", envVar: "DOVETAIL_CACHE_SEGMENT_SIZE"},

	// Logging
	{flag: "json-logs", envVar: "DOVETAIL_JSON_LOGS"},

	// Request limits
	{flag: "max-request-bytes", envVar: "DOVETAIL_MAX_REQUEST_BYTES"},
	{flag: "max-delete-range", envVar: "DOVETAIL_MAX_DELETE_RANGE"},

	// Connection pools
	{flag: "write-pool-max-conns", envVar: "DOVETAIL_WRITE_POOL_MAX_CONNS"},
	{flag: "write-pool-min-conns", envVar: "DOVETAIL_WRITE_POOL_MIN_CONNS"},
	{flag: "read-pool-max-conns", envVar: "DOVETAIL_READ_POOL_MAX_CONNS"},
	{flag: "read-pool-min-conns", envVar: "DOVETAIL_READ_POOL_MIN_CONNS"},

	// Batching
	{flag: "write-batch-size", envVar: "DOVETAIL_WRITE_BATCH_SIZE"},
	{flag: "write-batch-wait-ms", envVar: "DOVETAIL_WRITE_BATCH_WAIT_MS"},
	{flag: "read-batch-size", envVar: "DOVETAIL_READ_BATCH_SIZE"},
	{flag: "read-batch-wait-ms", envVar: "DOVETAIL_READ_BATCH_WAIT_MS"},

	// Leader election
	{flag: "leader-heartbeat-interval", envVar: "DOVETAIL_LEADER_HEARTBEAT_INTERVAL"},
	{flag: "leader-lease-timeout", envVar: "DOVETAIL_LEADER_LEASE_TIMEOUT"},
	{flag: "grpc-address", envVar: "DOVETAIL_GRPC_ADDRESS"},

	// Admin UI
	{flag: "admin-ui", envVar: "DOVETAIL_ADMIN_UI"},
	{flag: "admin-metrics-dir", envVar: "DOVETAIL_ADMIN_METRICS_DIR"},
	{flag: "admin-metrics-max-disk", envVar: "DOVETAIL_ADMIN_METRICS_MAX_DISK"},

	// Worker tuning
	{flag: "write-executors", envVar: "DOVETAIL_WRITE_EXECUTORS"},
	{flag: "read-workers", envVar: "DOVETAIL_READ_WORKERS"},
	{flag: "range-mux-workers", envVar: "DOVETAIL_RANGE_MULTIPLEXER_WORKERS"},
	{flag: "progress-interval", envVar: "DOVETAIL_PROGRESS_INTERVAL"},
	{flag: "sync-commit", envVar: "DOVETAIL_SYNC_COMMIT"},
	{flag: "log-level", envVar: "DOVETAIL_LOG_LEVEL"},
}

// envVarBinding maps a cobra flag name to its corresponding environment variable.
type envVarBinding struct {
	flag   string
	envVar string
}

// lookupFlag finds a flag by name, checking both the local and persistent flag
// sets. During Execute(), cobra merges persistent flags into Flags(), but direct
// callers (e.g., tests) may not trigger that merge.
func lookupFlag(cmd *cobra.Command, name string) *pflag.Flag {
	if f := cmd.Flags().Lookup(name); f != nil {
		return f
	}
	return cmd.PersistentFlags().Lookup(name)
}

// resolveEnvVars populates cobra flags from environment variables for any flag
// that was not explicitly set on the command line.
// Precedence: explicit CLI flag > environment variable > compiled default.
func resolveEnvVars(cmd *cobra.Command) error {
	for _, b := range envVarBindings {
		f := lookupFlag(cmd, b.flag)
		if f == nil {
			return fmt.Errorf("bug: flag %q referenced in envVarBindings but not registered", b.flag)
		}
		if f.Changed {
			continue // Explicit CLI flag takes precedence
		}
		v := os.Getenv(b.envVar)
		if v == "" {
			continue // Env var not set, use compiled default
		}
		if err := f.Value.Set(v); err != nil {
			return fmt.Errorf("invalid value %q for environment variable %s: %w", v, b.envVar, err)
		}
	}
	return nil
}

// resolvePostgresDSN resolves the PostgreSQL connection string from all possible
// sources with conflict detection.
//
// Each source is resolved independently via flag > env > default:
//   - DSN string: --postgres-dsn flag > DOVETAIL_POSTGRES_DSN env
//   - DSN file:   --postgres-dsn-file flag > DOVETAIL_POSTGRES_DSN_FILE env
//
// If both a DSN string and DSN file are effectively set, a configuration error
// is returned. Exactly one must be provided.
func resolvePostgresDSN(cmd *cobra.Command) (dsn string, source string, err error) {
	// Resolve effective DSN string: flag > env > empty
	effectiveDSN := postgresDSN
	dsnSource := "flag"
	if effectiveDSN == "" {
		if envDSN := os.Getenv("DOVETAIL_POSTGRES_DSN"); envDSN != "" {
			effectiveDSN = envDSN
			dsnSource = "environment"
		}
	}

	// Resolve effective DSN file: flag > env > empty
	effectiveDSNFile := postgresDSNFile
	dsnFileSource := "flag"
	if effectiveDSNFile == "" {
		if envFile := os.Getenv("DOVETAIL_POSTGRES_DSN_FILE"); envFile != "" {
			effectiveDSNFile = envFile
			dsnFileSource = "environment"
		}
	}

	// Conflict detection: both sources set is an error
	if effectiveDSN != "" && effectiveDSNFile != "" {
		return "", "", fmt.Errorf("conflicting configuration: both postgres DSN (%s) and postgres DSN file (%s) are set; specify exactly one",
			dsnSource, dsnFileSource)
	}

	// Return DSN string if set
	if effectiveDSN != "" {
		return effectiveDSN, dsnSource, nil
	}

	// Read DSN from file if set
	if effectiveDSNFile != "" {
		data, err := os.ReadFile(effectiveDSNFile)
		if err != nil {
			return "", "", fmt.Errorf("failed to read postgres DSN file %q: %w", effectiveDSNFile, err)
		}
		fileDSN := strings.TrimSpace(string(data))
		if fileDSN == "" {
			return "", "", fmt.Errorf("postgres DSN file %q is empty", effectiveDSNFile)
		}
		return fileDSN, "file (" + dsnFileSource + ")", nil
	}

	return "", "", fmt.Errorf("postgres DSN required: use --postgres-dsn, --postgres-dsn-file, DOVETAIL_POSTGRES_DSN, or DOVETAIL_POSTGRES_DSN_FILE")
}

func main() {
	rootCmd := &cobra.Command{
		Use:     "dovetail",
		Short:   "Dovetail etcd-compatible server",
		Long:    "Dovetail is an etcd-compatible server backed by PostgreSQL for distributed key-value storage",
		Version: fmt.Sprintf("%s (commit: %s, built: %s)", version, commit, date),
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			// Resolve environment variables into flags before any processing.
			// Precedence: explicit CLI flag > env var > compiled default.
			if err := resolveEnvVars(cmd); err != nil {
				return err
			}

			// Validate required flags after env-var resolution.
			// We cannot use cobra's MarkFlagRequired because it checks
			// before PreRunE, which is before env vars are resolved.
			if namespace == "" {
				return fmt.Errorf("namespace is required: use --namespace or DOVETAIL_NAMESPACE")
			}

			// Configure logger with request-id as a priority key
			// This runs after flags are parsed so jsonLogs is available
			loggerConfig := &logger.Config{
				Level:        logger.ParseLevel(logLevel),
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

			return nil
		},
		RunE: runServer,
	}

	// Add flags
	rootCmd.Flags().StringVar(&port, "port", "3379", "Port to listen on")
	rootCmd.Flags().StringVar(&pprofPort, "pprof-port", "6060", "Port for pprof server (default: 6060)")
	rootCmd.Flags().StringVar(&pprofAddress, "pprof-address", "localhost", "Address for pprof/admin server to bind to (default: localhost)")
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

	// Admin UI flags
	rootCmd.Flags().BoolVar(&adminEnabled, "admin-ui", true, "Enable the embedded admin dashboard on the pprof port")
	rootCmd.Flags().StringVar(&adminMetricsDir, "admin-metrics-dir", "/tmp/dovetail-admin-metrics", "Directory for admin metrics storage")
	rootCmd.Flags().Int64Var(&adminMetricsMaxDisk, "admin-metrics-max-disk", 64*1024*1024, "Maximum disk usage for admin metrics store in bytes (default: 64MB)")

	// Worker tuning flags (promoted from env-only variables)
	rootCmd.Flags().IntVar(&writeExecutors, "write-executors", 4, "Number of parallel write executors (default: 4)")
	rootCmd.Flags().IntVar(&readWorkers, "read-workers", 4, "Number of read batcher worker goroutines (default: 4)")
	rootCmd.Flags().IntVar(&rangeMuxWorkers, "range-mux-workers", 4, "Number of range query multiplexer workers (default: 4)")
	rootCmd.Flags().StringVar(&progressInterval, "progress-interval", "5s", "Interval for sending watch progress notifications (default: 5s)")
	rootCmd.Flags().StringVar(&syncCommit, "sync-commit", "", "PostgreSQL synchronous_commit setting for writes (on/off/local)")
	rootCmd.PersistentFlags().StringVar(&logLevel, "log-level", "INFO", "Log level: DEBUG, INFO, WARN, ERROR (default: INFO)")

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

	var backendImpl backend.Backend

	switch backendType {
	case "postgres":
		// Resolve DSN with conflict detection
		dsn, dsnSource, err := resolvePostgresDSN(cmd)
		if err != nil {
			return err
		}

		// Build pool configuration from resolved flag values.
		// The PreRunE hook has already applied env var overrides to the flags.
		poolCfg := postgresbackend.PoolConfig{
			WriteMaxConns:   writePoolMaxConns,
			WriteMinConns:   writePoolMinConns,
			ReadMaxConns:    readPoolMaxConns,
			ReadMinConns:    readPoolMinConns,
			SyncCommit:      syncCommit,
			RangeMuxWorkers: rangeMuxWorkers,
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

	// Parse progress interval duration
	progressIntervalDuration, err := time.ParseDuration(progressInterval)
	if err != nil {
		return fmt.Errorf("invalid progress-interval %q: %w", progressInterval, err)
	}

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
		// Batching configuration (resolved by PreRunE hook)
		WriteBatchSize:   writeBatchSize,
		WriteBatchWaitMs: writeBatchWaitMs,
		ReadBatchSize:    readBatchSize,
		ReadBatchWaitMs:  readBatchWaitMs,
		// Request limits
		MaxRequestBytes: maxRequestBytes,
		MaxDeleteRange:  maxDeleteRange,
		// Admin UI configuration
		AdminEnabled:        adminEnabled,
		AdminMetricsDir:     fmt.Sprintf("%s/%s", adminMetricsDir, namespace),
		AdminMetricsMaxDisk: adminMetricsMaxDisk,
		// Worker tuning
		WriteExecutors:   writeExecutors,
		ReadWorkers:      readWorkers,
		RangeMuxWorkers:  rangeMuxWorkers,
		ProgressInterval: progressIntervalDuration,
		SyncCommit:       syncCommit,
	}

	// Build leader election configuration from flags (always-on).
	// Leader election is enabled for all instances; a single instance
	// simply elects itself immediately.
	leConfig := &server.LeaderElectionConfig{
		GRPCAddress: grpcAddress,
	}
	if d, err := time.ParseDuration(leaderHeartbeatInterval); err == nil {
		leConfig.HeartbeatInterval = d
	} else {
		return fmt.Errorf("invalid leader-heartbeat-interval %q: %w", leaderHeartbeatInterval, err)
	}
	if d, err := time.ParseDuration(leaderLeaseTimeout); err == nil {
		leConfig.LeaseTimeout = d
	} else {
		return fmt.Errorf("invalid leader-lease-timeout %q: %w", leaderLeaseTimeout, err)
	}
	opts.LeaderElection = leConfig

	server, err := server.NewServer(opts)
	if err != nil {
		return fmt.Errorf("failed to create server: %w", err)
	}

	if err := server.Open(context.Background()); err != nil {
		return fmt.Errorf("failed to open server: %w", err)
	}
	logger.Info("Server listening", "port", port, "namespace", namespace)

	// Start pprof + admin dashboard server.
	// Must happen after server.Open() so the admin store is initialized.
	// Flag values already include env-var overrides from PersistentPreRunE.
	var pprofServer *http.Server
	if pprofPort != "" {
		mux := http.NewServeMux()

		// Register pprof handlers (normally on DefaultServeMux via net/http/pprof init)
		mux.HandleFunc("/debug/pprof/", http.DefaultServeMux.ServeHTTP)

		// Register admin dashboard handler if enabled
		if opts.AdminEnabled {
			adminHandler := admin.NewHandler(server.GetAdminStore())
			mux.Handle("/admin/", adminHandler)
			// Redirect root to admin dashboard for convenience
			mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/" {
					http.Redirect(w, r, "/admin/", http.StatusFound)
					return
				}
				http.NotFound(w, r)
			})
			logger.Info("Admin dashboard enabled", "url", fmt.Sprintf("http://%s:%s/admin/", pprofAddress, pprofPort))
		}

		pprofServer = &http.Server{
			Addr:    fmt.Sprintf("%s:%s", pprofAddress, pprofPort),
			Handler: mux,
		}
		go func() {
			logger.Info("Starting pprof server", "addr", pprofServer.Addr)
			if err := pprofServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("pprof server error", "error", err)
			}
		}()
	}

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
