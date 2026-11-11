// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	postgresbackend "github.com/Azure/dovetail/backend/postgres"
)

const postgresMaxStartupRetries = 60

// Shared postgres instance for all tests
var (
	sharedPostgres   *postgres
	sharedPostgresMu sync.Mutex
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
	name := testPostgresContainer()
	// Ensure any existing container is fully stopped and removed
	_ = exec.Command("docker", "stop", name).Run()
	_ = exec.Command("docker", "rm", "-f", name).Run()

	// Small delay to ensure port is released
	time.Sleep(100 * time.Millisecond)

	// Use port mapping for CI compatibility (--network host is not portable)
	// Configure max_connections=500 to handle stress tests and test suite connection pooling
	cmd := exec.CommandContext(ctx, "docker", "run",
		"--name", name,
		"-p", testPostgresPort()+":5432",
		"--rm",
		"-e", "POSTGRES_PASSWORD=postgres",
		"-e", "POSTGRES_DB=dovetail",
		"-d", testPostgresImage(),
		"-c", "max_connections=500")

	if os.Getenv("DEBUG") != "" {
		println(cmd.String())
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("failed to start postgres container: %w, output: %s", err, string(output))
	}

	// Wait for PostgreSQL to be ready
	dsn := "host=127.0.0.1 port=" + testPostgresPort() + " user=postgres password=postgres dbname=dovetail sslmode=disable"

	var pool *pgxpool.Pool
	maxRetries := postgresMaxStartupRetries // Wait up to 60 seconds
	for i := range maxRetries {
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
		_ = exec.Command("docker", "stop", name).Run()
		return nil, fmt.Errorf("postgres did not become ready: %w", err)
	}

	// Create a dummy container struct for cleanup
	c := &container{
		cmd:  nil, // We don't have a cmd since we used -d
		name: name,
		URI:  "127.0.0.1:" + testPostgresPort(),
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
	_ = exec.Command("docker", "stop", p.container.name).Run()
	_ = exec.Command("docker", "rm", "-f", p.container.name).Run()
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
	// This fixture owns a disposable database with all its servers stopped.
	// Remove the whole fencing catalog together, never rewind a retained epoch.
	if _, err := p.pool.Exec(ctx, `DROP TABLE IF EXISTS revision_admission,revision_allocator,revision_epoch;
		ALTER TABLE revision_watermark DROP COLUMN IF EXISTS epoch, DROP COLUMN IF EXISTS owner;
		ALTER TABLE cluster_leader DROP COLUMN IF EXISTS epoch, DROP COLUMN IF EXISTS claim_id, DROP COLUMN IF EXISTS ready`); err != nil {
		return err
	}
	p.pool.Reset()

	// Truncate data tables (including event-based storage model tables)
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE cluster_metadata"); err != nil {
		return fmt.Errorf("failed to truncate cluster_metadata: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE kv_events RESTART IDENTITY CASCADE"); err != nil {
		return fmt.Errorf("failed to truncate kv_events: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE kv_latest"); err != nil {
		return fmt.Errorf("failed to truncate kv_latest: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE kv_leases"); err != nil {
		return fmt.Errorf("failed to truncate kv_leases: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE kv_key_leases"); err != nil {
		return fmt.Errorf("failed to truncate kv_key_leases: %w", err)
	}

	// Clear leader election state so new tests start with a clean slate
	if _, err := p.pool.Exec(ctx, "DELETE FROM cluster_leader"); err != nil {
		return fmt.Errorf("failed to clear cluster_leader: %w", err)
	}

	// Reset compaction metadata
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE kv_compaction"); err != nil {
		return fmt.Errorf("failed to truncate kv_compaction: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "INSERT INTO kv_compaction (id, compacted_revision) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET compacted_revision = 0"); err != nil {
		return fmt.Errorf("failed to reset kv_compaction: %w", err)
	}

	// Reset watermark tables (used by WatermarkManager for revision tracking)
	if _, err := p.pool.Exec(ctx, "SELECT setval('revision_seq', 0)"); err != nil {
		return fmt.Errorf("failed to reset revision_seq: %w", err)
	}
	if _, err := p.pool.Exec(ctx, "UPDATE revision_watermark SET visible_revision = 0 WHERE id = true"); err != nil {
		return fmt.Errorf("failed to reset revision_watermark: %w", err)
	}

	// Drop all dovetail sequences to reset revision counters
	if _, err := p.pool.Exec(ctx, `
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
	`); err != nil {
		return fmt.Errorf("failed to drop dovetail sequences: %w", err)
	}

	// Clear compaction ack rows so stale entries from prior tests don't
	// cause peer compaction-ack timeouts in multi-instance tests
	if _, err := p.pool.Exec(ctx, "TRUNCATE TABLE watch_registry_ack"); err != nil {
		return fmt.Errorf("failed to truncate watch_registry_ack: %w", err)
	}

	return p.resetRangeLayout(ctx)
}

// resetRangeLayout recreates a range-partitioned kv_events from scratch.
// Revisions restart at 1 after ClearData, which production never does, and
// the partitions for low revisions may have been retired, so the layout is
// dropped (with any detached leftovers) and schema setup makes it anew.
func (p *postgres) resetRangeLayout(ctx context.Context) error {
	var strategy string
	if err := p.pool.QueryRow(ctx, `SELECT COALESCE((SELECT partstrat::text FROM pg_partitioned_table WHERE partrelid = 'kv_events'::regclass), '')`).Scan(&strategy); err != nil {
		return fmt.Errorf("failed to inspect kv_events: %w", err)
	}
	if strategy != "l" {
		return nil
	}
	if _, err := p.pool.Exec(ctx, `
		DO $$
		DECLARE
			t TEXT;
		BEGIN
			DROP TABLE kv_events, kv_events_partition_state, kv_events_partition_log;
			FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE 'kv\_events\_r%' LOOP
				EXECUTE 'DROP TABLE ' || quote_ident(t);
			END LOOP;
		END $$
	`); err != nil {
		return fmt.Errorf("failed to drop the kv_events range layout: %w", err)
	}
	be, err := postgresbackend.NewBackend(p.dsn, postgresbackend.DefaultPoolConfig())
	if err != nil {
		return fmt.Errorf("failed to recreate the kv_events range layout: %w", err)
	}
	return be.Close()
}

// GetSharedPostgres returns the shared postgres instance, starting it if necessary.
// This is used by TestMain to start postgres once for all tests.
func GetSharedPostgres(ctx context.Context) *postgres {
	sharedPostgresMu.Lock()
	defer sharedPostgresMu.Unlock()

	if sharedPostgres == nil {
		sharedPostgres = MustStartPostgres(ctx)

		// Ensure schema is initialized by creating and closing a backend.
		// This is needed because ClearData() depends on all tables existing.
		be, err := postgresbackend.NewBackend(sharedPostgres.dsn, postgresbackend.DefaultPoolConfig())
		if err != nil {
			panic(fmt.Sprintf("failed to initialize schema: %v", err))
		}
		be.Close()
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

// testPostgresPort is the host port of the test PostgreSQL container:
// DOVETAIL_TEST_PG_PORT, or 5432.
func testPostgresPort() string {
	if port := os.Getenv("DOVETAIL_TEST_PG_PORT"); port != "" {
		return port
	}
	return "5432"
}

// testPostgresImage is the Docker image of the test PostgreSQL container:
// DOVETAIL_TEST_PG_IMAGE, or postgres:16. On PostgreSQL 16 or later the
// shared database gets the range-partitioned kv_events layout, unless
// DOVETAIL_KV_EVENTS_LAYOUT=hash keeps the hash layout.
func testPostgresImage() string {
	if image := os.Getenv("DOVETAIL_TEST_PG_IMAGE"); image != "" {
		return image
	}
	return "postgres:16"
}

// testPostgresContainer is the name of the test PostgreSQL container:
// DOVETAIL_TEST_PG_CONTAINER, or postgres-test.
func testPostgresContainer() string {
	if name := os.Getenv("DOVETAIL_TEST_PG_CONTAINER"); name != "" {
		return name
	}
	return "postgres-test"
}
