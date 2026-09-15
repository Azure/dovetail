// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

type benchmarkWatchServer struct {
	pb.UnimplementedWatchServer
	rpcs          atomic.Int64
	activeRPCs    atomic.Int64
	logical       atomic.Int64
	activeLogical atomic.Int64
	mu            sync.Mutex
	requests      map[benchmarkWatchRequest]int
	streamClients map[int64]int
	streamWatches map[int64]int
}

func (s *benchmarkWatchServer) Watch(stream pb.Watch_WatchServer) error {
	streamID := s.rpcs.Add(1)
	md, _ := metadata.FromIncomingContext(stream.Context())
	client, err := strconv.Atoi(strings.TrimPrefix(strings.Fields(md.Get("user-agent")[0])[0], "benchmark-client-"))
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.streamClients[streamID] = client
	s.mu.Unlock()
	s.activeRPCs.Add(1)
	defer s.activeRPCs.Add(-1)
	watches := make(map[int64]struct{})
	defer func() { s.activeLogical.Add(-int64(len(watches))) }()
	// Only the receive loop sends, including creation, progress and events.
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if create := req.GetCreateRequest(); create != nil {
			s.mu.Lock()
			s.requests[benchmarkWatchRequest{client, string(create.Key), string(create.RangeEnd)}]++
			s.streamWatches[streamID]++
			s.mu.Unlock()
			id := s.logical.Add(1)
			watches[id] = struct{}{}
			s.activeLogical.Add(1)
			for _, resp := range []*pb.WatchResponse{
				{Header: &pb.ResponseHeader{Revision: 1}, WatchId: id, Created: true},
				{Header: &pb.ResponseHeader{Revision: 1}, WatchId: id},
				{
					Header: &pb.ResponseHeader{Revision: 2}, WatchId: id,
					Events: []*mvccpb.Event{{
						Type: mvccpb.PUT,
						Kv: &mvccpb.KeyValue{
							Key: create.Key, Value: []byte("value"),
							CreateRevision: 2, ModRevision: 2, Version: 1,
						},
					}},
				},
			} {
				if err := stream.Send(resp); err != nil {
					return err
				}
			}
		} else if cancel := req.GetCancelRequest(); cancel != nil {
			if _, ok := watches[cancel.WatchId]; ok {
				delete(watches, cancel.WatchId)
				s.activeLogical.Add(-1)
			}
			if err := stream.Send(&pb.WatchResponse{
				Header: &pb.ResponseHeader{Revision: 2}, WatchId: cancel.WatchId, Canceled: true,
			}); err != nil {
				return err
			}
		}
	}
}

func TestWatcherActualGRPCClient(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		rpcs int64
	}{
		{name: "multiplexed", rpcs: 2},
		{name: "physical", rpcs: 20},
	}
	for _, test := range tests {
		for _, scope := range []string{"namespace", "cluster"} {
			t.Run(test.name+"/"+scope, func(t *testing.T) {
				t.Parallel()
				const timeout = 5 * time.Second
				listener := bufconn.Listen(1024 * 1024)
				server := grpc.NewServer()
				upstream := &benchmarkWatchServer{
					requests:      make(map[benchmarkWatchRequest]int),
					streamClients: make(map[int64]int),
					streamWatches: make(map[int64]int),
				}
				pb.RegisterWatchServer(server, upstream)
				var serving sync.WaitGroup
				served := make(chan error, 1)
				serving.Add(1)
				// Stop closes the listener and cancels all server stream contexts.
				go func() {
					defer serving.Done()
					served <- server.Serve(listener)
				}()
				t.Cleanup(func() {
					server.Stop()
					listener.Close()
					select {
					case err := <-served:
						assert.NoError(t, err)
						serving.Wait()
					case <-time.After(timeout):
						t.Error("gRPC server did not stop")
					}
				})

				var clients []*clientv3.Client
				for i := range 2 {
					cli, err := clientv3.New(clientv3.Config{
						Endpoints:   []string{"http://bufconn"},
						DialTimeout: timeout,
						DialOptions: []grpc.DialOption{
							grpc.WithUserAgent(fmt.Sprintf("benchmark-client-%d", i)),
							grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
								return listener.DialContext(ctx)
							}),
						},
					})
					require.NoError(t, err)
					t.Cleanup(func() { assert.NoError(t, cli.Close()) })
					clients = append(clients, cli)
				}
				cfg := DefaultConfig()
				cfg.WatchCount, cfg.WatchStreamMode = 20, test.name
				cfg.WatchScope, cfg.Namespaces = scope, 3
				cfg.WatchStartupTimeout = timeout
				reporter := NewReporter()
				w := NewWatcher(clients, cfg, reporter)
				ctx, shutdown := context.WithCancel(context.Background())
				var watching sync.WaitGroup
				started := make(chan error, 1)
				stopped := make(chan struct{})
				watching.Add(1)
				// Shutdown cancels startup or the established watches and joins ownership.
				go func() {
					defer watching.Done()
					defer close(stopped)
					cancel, wg, err := w.Start(ctx)
					started <- err
					<-ctx.Done()
					cancel()
					wg.Wait()
				}()
				t.Cleanup(func() {
					shutdown()
					select {
					case <-stopped:
						watching.Wait()
					case <-time.After(timeout):
						t.Error("watcher cleanup did not finish")
					}
				})
				select {
				case err := <-started:
					require.NoError(t, err)
				case <-time.After(2 * timeout):
					t.Fatal("watcher startup did not finish")
				}

				stats := w.Stats(time.Now())
				assert.Equal(t, int64(20), stats.Launched)
				assert.Equal(t, int64(20), stats.Established)
				assert.Equal(t, int64(20), stats.Open)
				assert.Equal(t, test.rpcs, upstream.rpcs.Load())
				assert.Equal(t, test.rpcs, upstream.activeRPCs.Load())
				assert.Equal(t, int64(20), upstream.logical.Load())
				assert.Equal(t, int64(20), upstream.activeLogical.Load())
				upstream.mu.Lock()
				assert.Equal(t, expectedWatchRequests(cfg, len(clients)), upstream.requests)
				streamsPerClient := make(map[int]int)
				for streamID, client := range upstream.streamClients {
					streamsPerClient[client]++
					if test.name == "physical" {
						assert.Equal(t, 1, upstream.streamWatches[streamID])
					} else {
						assert.Equal(t, 10, upstream.streamWatches[streamID])
					}
				}
				assert.Equal(t, map[int]int{0: int(test.rpcs / 2), 1: int(test.rpcs / 2)}, streamsPerClient)
				for request := range upstream.requests {
					prefix := "/registry/pods/"
					if scope == "namespace" {
						prefix += "ns-1/"
					}
					if request.key != prefix {
						continue
					}
					for key, matches := range map[string]bool{
						"/registry/pods/ns-1/pod-1":     true,
						"/registry/pods/ns-10/pod-1":    scope == "cluster",
						"/registry/pods/ns-0/pod-1":     scope == "cluster",
						"/registry/events/ns-1/event-1": false,
						"/registry/pods/ns-1":           scope == "cluster",
					} {
						assert.Equal(t, matches, key >= request.key && key < request.rangeEnd, "scope=%s key=%s", scope, key)
					}
				}
				upstream.mu.Unlock()
				require.Eventually(t, func() bool {
					stats := w.Stats(time.Now())
					return stats.Progress == 20 && stats.Events == 20
				}, timeout, time.Millisecond)
				assert.Equal(t, int64(20), reporter.Count(OpWatch))

				shutdown()
				select {
				case <-stopped:
					watching.Wait()
				case <-time.After(timeout):
					t.Fatal("cancel and Wait did not finish")
				}
				// Verify owned Watchers close streams before clients or server are closed.
				require.Eventually(t, func() bool {
					return upstream.activeRPCs.Load() == 0 && upstream.activeLogical.Load() == 0
				}, timeout, time.Millisecond)
				stats = w.Stats(time.Now())
				assert.Zero(t, stats.Open)
				assert.Equal(t, int64(20), stats.LocalCanceled)
				assert.Zero(t, stats.UnexpectedClosed)
				assert.Zero(t, stats.Compacted)
				assert.Zero(t, stats.Terminal)
				assert.Equal(t, int64(20), reporter.Count(OpWatch))
				assert.Zero(t, reporter.ErrorCount(OpWatch))
			})
		}
	}
}
