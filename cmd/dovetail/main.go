package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"

	"github.com/Azure/dovetail/backend"
	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/server"

	"github.com/spf13/cobra"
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
	backendType string
	postgresDSN string
	// Bitcache configuration
	cacheDir         string
	cacheMemorySize  int64
	cacheSegmentSize int64
	// Logging configuration
	jsonLogs bool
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
	rootCmd.Flags().StringVar(&postgresDSN, "postgres-dsn", "", "PostgreSQL connection string (required if backend is postgres)")

	// Bitcache flags
	rootCmd.Flags().StringVar(&cacheDir, "cache-dir", "/tmp/dovetail-cache", "Directory for bitcache storage")
	rootCmd.Flags().Int64Var(&cacheMemorySize, "cache-memory-size", 0, "Maximum memory size for cache in bytes (0 = unlimited, default)")
	rootCmd.Flags().Int64Var(&cacheSegmentSize, "cache-segment-size", 64*1024*1024, "Segment size for cache in bytes (default: 64MB)")

	// Logging flags
	rootCmd.PersistentFlags().BoolVar(&jsonLogs, "json-logs", false, "Output logs as JSON instead of human-readable format")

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
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-') {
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
	runtime.SetBlockProfileRate(100)

	// Enable mutex profiling to see contention on mutexes
	runtime.SetMutexProfileFraction(100)

	// Force garbage collection to ensure all goroutines are properly tracked
	runtime.GC()

	// Set a reasonable number of threads for goroutine scheduling
	// This helps ensure goroutines are properly tracked
	runtime.GOMAXPROCS(runtime.NumCPU())

	// Set the CPU profiling rate for better sampling
	runtime.SetCPUProfileRate(100)

	// Open pprof server on localhost
	if pprofPort != "" {
		go func() {
			logger.Info("Starting pprof server", "addr", fmt.Sprintf("localhost:%s", pprofPort))
			if err := http.ListenAndServe(fmt.Sprintf("localhost:%s", pprofPort), nil); err != nil {
				logger.Error("pprof server error", "error", err)
			}
		}()
	}

	var backendImpl backend.Backend

	switch backendType {
	case "postgres":
		if postgresDSN == "" {
			return fmt.Errorf("--postgres-dsn is required when using postgres backend")
		}
		pgBackend, err := postgresbackend.NewBackend(postgresDSN)
		if err != nil {
			return fmt.Errorf("failed to create postgres backend: %w", err)
		}
		backendImpl = pgBackend
		logger.Info("Using PostgreSQL backend")

	default:
		return fmt.Errorf("unsupported backend type: %s (supported: postgres)", backendType)
	}

	// Use namespace as subdirectory within cache directory to support multiple instances
	namespacedCacheDir := fmt.Sprintf("%s/%s", cacheDir, namespace)

	opts := &server.Options{
		Port:              port,
		Backend:           backendImpl,
		MaxWatchBatchSize: 1000, // Set a reasonable default batch size for watch events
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
	if err := server.Close(); err != nil {
		logger.Error("error during server shutdown", "error", err)
	}
	logger.Info("Server shutdown complete")
	return nil
}
