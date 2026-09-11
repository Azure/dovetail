// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type timeoutIntegrationKVServer struct {
	etcdserverpb.UnimplementedKVServer
	rangeCall func(context.Context, *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error)
}

func (s *timeoutIntegrationKVServer) Range(ctx context.Context, req *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	return s.rangeCall(ctx, req)
}

// NewBackend initializes a full schema, so never point it at the supplied database.
// Only a freshly created, randomly named database is initialized and later dropped.
func newRequestTimeoutIntegrationBackend(t *testing.T, dsn string) (*postgres.Backend, *pgx.Conn, *pgx.Conn, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.Contains(t, []string{"postgres", "postgresql"}, u.Scheme, "DOVETAIL_TEST_DSN must be a PostgreSQL URL")
	adminConfig, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	adminConfig.ConnectTimeout = 5 * time.Second
	adminConfig.RuntimeParams["statement_timeout"] = "5s"
	admin, err := pgx.ConnectConfig(ctx, adminConfig)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		assert.NoError(t, admin.Close(ctx))
	})
	database := "dovetail_grpc_timeout_" + rand.Text()
	identifier := pgx.Identifier{database}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+identifier+" TEMPLATE template0")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// No FORCE: a leaked connection should fail cleanup, not be hidden by it.
		_, err := admin.Exec(ctx, "DROP DATABASE "+identifier)
		assert.NoError(t, err)
	})
	u.Path = "/" + database
	u.RawPath = ""
	params := u.Query()
	params.Del("dbname")
	params.Set("search_path", "public")
	params.Set("connect_timeout", "5")
	params.Set("statement_timeout", "0")
	params.Set("lock_timeout", "0")
	u.RawQuery = params.Encode()
	fixture, err := pgx.Connect(ctx, u.String())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		assert.NoError(t, fixture.Close(ctx))
	})
	var actualDatabase, schema string
	var tables int
	require.NoError(t, fixture.QueryRow(ctx, `SELECT current_database(), current_schema(),
		(SELECT count(*) FROM pg_tables WHERE schemaname = 'public')`).Scan(&actualDatabase, &schema, &tables))
	require.Equal(t, database, actualDatabase, "schema initialization must stay in the owned database")
	require.Equal(t, "public", schema)
	require.Zero(t, tables, "refuse to initialize an existing application schema")
	b, err := postgres.NewBackend(u.String(), postgres.PoolConfig{
		WriteMaxConns: 1, ReadMaxConns: 1,
		AcquireTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, b.Close()) })
	return b, fixture, admin, database
}

// This intentionally bypasses the shared integration harness and production Range
// routing: generated gRPC transport -> real deadline interceptor -> public SQL API.
func TestRangeRequestTimeoutIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_TEST_DSN to an isolated PostgreSQL instance with CREATEDB permission")
	}
	tests := []struct {
		name       string
		fallback   time.Duration
		maximum    time.Duration
		client     time.Duration
		wantBudget time.Duration
		disconnect bool
	}{
		{name: "disconnect_without_caller_deadline", wantBudget: DefaultRangeRequestTimeout, disconnect: true},
		{name: "server_fallback_without_caller_deadline", fallback: 2 * time.Second, wantBudget: 2 * time.Second},
		{name: "short_caller_deadline", client: 2 * time.Second, maximum: time.Minute, wantBudget: 2 * time.Second},
		{name: "maximum_clamps_long_caller_deadline", client: time.Hour, maximum: 2 * time.Second, wantBudget: 2 * time.Second},
		{name: "maximum_clamps_no_caller_deadline", fallback: time.Hour, maximum: 2 * time.Second, wantBudget: 2 * time.Second},
		{name: "disabled_maximum_preserves_long_deadline", fallback: 2 * time.Second, client: time.Hour, wantBudget: time.Hour, disconnect: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Sequential cases keep connection usage small on the explicitly supplied instance.
			b, fixture, observer, database := newRequestTimeoutIntegrationBackend(t, dsn)
			setupCtx, setupCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer setupCancel()
			lock, err := fixture.Begin(setupCtx)
			require.NoError(t, err)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := lock.Rollback(ctx)
				if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
					assert.NoError(t, err)
				}
			})
			_, err = lock.Exec(setupCtx, "LOCK TABLE public.kv_latest IN ACCESS EXCLUSIVE MODE")
			require.NoError(t, err)

			type handlerStart struct {
				budget time.Duration
				marked bool
			}
			started := make(chan handlerStart, 2)
			finished := make(chan error, 2)
			s := &Server{opts: &Options{RangeRequestTimeout: tt.fallback, RangeRequestMaxTimeout: tt.maximum}}
			grpcServer := grpc.NewServer(
				grpc.ChainUnaryInterceptor(s.rangeRequestTimeoutUnaryInterceptor),
				grpc.WaitForHandlers(true),
			)
			etcdserverpb.RegisterKVServer(grpcServer, &timeoutIntegrationKVServer{
				rangeCall: func(ctx context.Context, req *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
					deadline, _ := ctx.Deadline()
					started <- handlerStart{budget: time.Until(deadline), marked: backend.IsRangeRequest(ctx)}
					_, found, err := b.GetLatestEventDirect(ctx, req.Key)
					finished <- err
					if err != nil {
						return nil, err
					}
					resp := &etcdserverpb.RangeResponse{}
					if found {
						resp.Count = 1
					}
					return resp, nil
				},
			})
			listener := bufconn.Listen(1024 * 1024)
			var wg sync.WaitGroup
			serveResult := make(chan error, 1)
			wg.Add(1)
			// Stop closes the listener/transports; join serving and client workers on failure too.
			t.Cleanup(func() {
				grpcServer.Stop()
				assert.NoError(t, listener.Close())
				wg.Wait()
				assert.NoError(t, <-serveResult)
			})
			go func() {
				defer wg.Done()
				serveResult <- grpcServer.Serve(listener)
			}()
			newClient := func() *grpc.ClientConn {
				conn, err := grpc.NewClient("passthrough:///request-timeout",
					grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
						return listener.DialContext(ctx)
					}),
					grpc.WithTransportCredentials(insecure.NewCredentials()))
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				return conn
			}
			conn := newClient()
			clientCtx, clientCancel := context.WithCancel(context.Background())
			if tt.client != 0 {
				clientCancel()
				clientCtx, clientCancel = context.WithTimeout(context.Background(), tt.client)
			}
			t.Cleanup(clientCancel)
			result := make(chan error, 1)
			wg.Add(1)
			// Client cancellation and connection/server closure terminate this worker.
			go func() {
				defer wg.Done()
				_, err := etcdserverpb.NewKVClient(conn).Range(clientCtx, &etcdserverpb.RangeRequest{Key: []byte("timeout-probe")})
				result <- err
			}()
			select {
			case got := <-started:
				require.True(t, got.marked, "interceptor must activate the database Range timeout path")
				require.InDelta(t, tt.wantBudget.Seconds(), got.budget.Seconds(), 0.5)
			case <-time.After(5 * time.Second):
				t.Fatal("gRPC handler did not start")
			}

			var pid int32
			// A separate connection observes real serving SQL, not merely handler entry.
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				err := observer.QueryRow(ctx, `SELECT pid FROM pg_stat_activity
					WHERE datname = $1 AND application_name = 'dovetail-read'
					AND state = 'active' AND wait_event_type = 'Lock' AND wait_event = 'relation'
					AND query LIKE '%FROM kv_latest l%' AND query LIKE '%JOIN kv_events e%'`, database).Scan(&pid)
				assert.NoError(c, err, "must observe the blocked public backend query before cancellation")
			}, time.Second, 10*time.Millisecond)
			_, readStats := b.PoolStats()
			require.EqualValues(t, 1, readStats.AcquiredConns())
			if tt.disconnect {
				// Close the actual gRPC connection, not the caller context or interceptor context.
				require.NoError(t, conn.Close())
				require.NoError(t, clientCtx.Err())
			}
			select {
			case err := <-result:
				if tt.disconnect {
					require.Equal(t, codes.Canceled, status.Code(err))
				} else {
					require.Equal(t, codes.DeadlineExceeded, status.Code(err))
				}
			case <-time.After(5 * time.Second):
				t.Fatal("gRPC request did not finish after disconnect/deadline")
			}
			select {
			case err := <-finished:
				require.Error(t, err, "handler must return independently of client completion")
				if tt.disconnect {
					require.ErrorIs(t, err, context.Canceled)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("backend handler remained blocked after gRPC completion")
			}
			if tt.client == 0 || tt.client > tt.wantBudget {
				require.NoError(t, clientCtx.Err(), "server enforcement must not rely on a caller deadline")
			}
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				var stopped bool
				err := observer.QueryRow(ctx, `SELECT NOT EXISTS (
					SELECT 1 FROM pg_stat_activity WHERE datname = $1 AND pid = $2
					AND (state IS DISTINCT FROM 'idle' OR xact_start IS NOT NULL)
				)`, database, pid).Scan(&stopped)
				assert.NoError(c, err)
				assert.True(c, stopped, "SQL and transaction must end while the table lock is still held")
				_, stats := b.PoolStats()
				assert.Zero(c, stats.AcquiredConns(), "sole read connection must be released")
			}, 5*time.Second, 10*time.Millisecond)

			recoveryCtx, recoveryCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer recoveryCancel()
			require.NoError(t, lock.Rollback(recoveryCtx))
			if tt.disconnect {
				conn = newClient()
			}
			response, err := etcdserverpb.NewKVClient(conn).Range(recoveryCtx, &etcdserverpb.RangeRequest{Key: []byte("timeout-probe")})
			require.NoError(t, err, "subsequent RPC must work through the same single-connection backend pool")
			require.Zero(t, response.Count)
			_, readStats = b.PoolStats()
			require.Zero(t, readStats.AcquiredConns())
		})
	}
}
