package test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Shared postgres instance for all tests
var (
	sharedPostgres     *postgres
	sharedPostgresMu   sync.Mutex
	sharedPostgresOnce sync.Once
)

// container represents a Docker container for testing
type container struct {
	URI  string
	cmd  *exec.Cmd
	name string
}

// Close stops the Docker container
func (c *container) Close() error {
	if c.cmd != nil {
		if err := c.cmd.Process.Kill(); err != nil {
			return err
		}
	}
	if err := exec.Command("docker", "stop", c.name).Run(); err != nil {
		return err
	}
	return nil
}

type postgres struct {
	container *container
	pool      *pgxpool.Pool
	dsn       string
}

// MustStartPostgres starts a PostgreSQL container for testing
func MustStartPostgres(ctx context.Context) *postgres {
	pg, err := StartPostgres(ctx)
	if err != nil {
		panic(err)
	}
	return pg
}

// StartPostgres starts a PostgreSQL container
func StartPostgres(ctx context.Context) (*postgres, error) {
	// Ensure any existing container is fully stopped and removed
	_ = exec.Command("docker", "stop", "postgres-test").Run()
	_ = exec.Command("docker", "rm", "-f", "postgres-test").Run()

	// Small delay to ensure port is released
	time.Sleep(100 * time.Millisecond)

	// Use port mapping for CI compatibility (--network host is not portable)
	// Configure max_connections=500 to handle stress tests and test suite connection pooling
	cmd := exec.CommandContext(ctx, "docker", "run",
		"--name", "postgres-test",
		"-p", "5432:5432",
		"--rm",
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_DB=dovetail",
		"-d", "postgres:15",
		"-c", "max_connections=500")

	if os.Getenv("DEBUG") != "" {
		println(cmd.String())
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("failed to start postgres container: %w, output: %s", err, string(output))
	}

	// Wait for PostgreSQL to be ready
	dsn := "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"

	var pool *pgxpool.Pool
	maxRetries := 60 // Wait up to 60 seconds
	for i := 0; i < maxRetries; i++ {
		pool, err = pgxpool.New(ctx, dsn)
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}

		err = pool.Ping(ctx)
		if err == nil {
			// Successfully connected
			if os.Getenv("DEBUG") != "" {
				println("PostgreSQL is ready to accept connections")
			}
			break
		}

		pool.Close()
		time.Sleep(1 * time.Second)

		if os.Getenv("DEBUG") != "" {
			fmt.Printf("Waiting for PostgreSQL... attempt %d/%d: %v\n", i+1, maxRetries, err)
		}
	}

	if err != nil {
		// Cleanup on failure
		_ = exec.Command("docker", "stop", "postgres-test").Run()
		return nil, fmt.Errorf("postgres did not become ready: %w", err)
	}

	// Create a dummy container struct for cleanup
	c := &container{
		cmd:  nil, // We don't have a cmd since we used -d
		name: "postgres-test",
		URI:  "127.0.0.1:5432",
	}

	return &postgres{
		container: c,
		pool:      pool,
		dsn:       dsn,
	}, nil
}

// Close stops the PostgreSQL container and closes connections
func (p *postgres) Close() {
	if p.pool != nil {
		p.pool.Close()
	}
	_ = exec.Command("docker", "stop", "postgres-test").Run()
	_ = exec.Command("docker", "rm", "-f", "postgres-test").Run()
}

// DSN returns the PostgreSQL connection string
func (p *postgres) DSN() string {
	return p.dsn
}

// Pool returns the pool connection
func (p *postgres) Pool() *pgxpool.Pool {
	return p.pool
}

// ClearData clears all data from the tables and resets sequences
func (p *postgres) ClearData() error {
	ctx := context.Background()

	// Truncate data tables (including event-based storage model tables)
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv")
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE cluster_metadata")
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv_events RESTART IDENTITY CASCADE")
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv_latest")
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv_leases")
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv_key_leases")

	// Reset compaction metadata
	_, _ = p.pool.Exec(ctx, "TRUNCATE TABLE kv_compaction")
	_, _ = p.pool.Exec(ctx, "INSERT INTO kv_compaction (id, compacted_revision, compacted_event_id) VALUES (1, 0, 0) ON CONFLICT (id) DO NOTHING")

	// Reset watermark tables (used by WatermarkManager for revision tracking)
	_, _ = p.pool.Exec(ctx, "SELECT setval('revision_seq', 0)")
	_, _ = p.pool.Exec(ctx, "UPDATE revision_watermark SET visible_revision = 0 WHERE id = true")

	// Drop all dovetail sequences to reset revision counters
	_, _ = p.pool.Exec(ctx, `
		DO $$
		DECLARE
			seq_name TEXT;
		BEGIN
			FOR seq_name IN
				SELECT sequencename FROM pg_sequences
				WHERE sequencename LIKE 'dovetail_seq_%'
			LOOP
				EXECUTE 'DROP SEQUENCE IF EXISTS ' || seq_name;
			END LOOP;
		END $$
	`)

	return nil
}

// GetSharedPostgres returns the shared postgres instance, starting it if necessary.
// This is used by TestMain to start postgres once for all tests.
func GetSharedPostgres(ctx context.Context) *postgres {
	sharedPostgresMu.Lock()
	defer sharedPostgresMu.Unlock()

	if sharedPostgres == nil {
		sharedPostgres = MustStartPostgres(ctx)
	}
	return sharedPostgres
}

// CloseSharedPostgres closes the shared postgres instance.
// This should be called from TestMain after all tests complete.
func CloseSharedPostgres() {
	sharedPostgresMu.Lock()
	defer sharedPostgresMu.Unlock()

	if sharedPostgres != nil {
		sharedPostgres.Close()
		sharedPostgres = nil
	}
}
