// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	pb "github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type rangeStreamTestStore struct {
	Storer
	acquire func(bool) (int64, error)
	open    func() (backend.Snapshot, error)
}

func (s *rangeStreamTestStore) AcquireReadRevision(_ context.Context, serializable bool) (int64, error) {
	return s.acquire(serializable)
}

func (s *rangeStreamTestStore) GetBackendSnapshot(context.Context) (backend.Snapshot, error) {
	return s.open()
}

type rangeStreamTestSnapshot struct {
	backend.Snapshot
	compacted int64
	close     func()
	page      func(int64, *backend.RangeQueryOptions, int, int) ([]*mvccpb.KeyValue, bool, error)
	count     func(int64, *backend.RangeQueryOptions) (int64, error)
}

func (s *rangeStreamTestSnapshot) GetCompactedRevision(context.Context) (int64, error) {
	return s.compacted, nil
}

func (s *rangeStreamTestSnapshot) RangeStreamPage(_ context.Context, rev int64, opts *backend.RangeQueryOptions, targetBytes, maxBytes int) ([]*mvccpb.KeyValue, bool, error) {
	return s.page(rev, opts, targetBytes, maxBytes)
}

func (s *rangeStreamTestSnapshot) RangeAtRevisionWithOptions(_ context.Context, rev int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	n, err := s.count(rev, opts)
	return nil, n, false, err
}

func (s *rangeStreamTestSnapshot) Close() error {
	s.close()
	return nil
}

type rangeStreamTestSender struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*pb.RangeStreamResponse) error
}

func (s *rangeStreamTestSender) Context() context.Context                { return s.ctx }
func (s *rangeStreamTestSender) Send(resp *pb.RangeStreamResponse) error { return s.send(resp) }

func TestRangeStreamPinsRevisionAndReleasesSnapshotBeforeSend(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		requested  int64
		wantRev    int64
		serial     bool
		compaction bool
		sendErr    error
		cancel     bool
	}{
		{name: "latest", wantRev: 100},
		{name: "historical", requested: 80, wantRev: 80, serial: true},
		{name: "compacted after partial delivery", wantRev: 100, compaction: true},
		{name: "send failure", wantRev: 100, sendErr: errors.New("send failure")},
		{name: "client cancellation", wantRev: 100, cancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var acquires, reads, opens, closes int
			visible := int64(100)
			store := &rangeStreamTestStore{
				acquire: func(serial bool) (int64, error) {
					acquires++
					require.Equal(t, tt.serial, serial)
					return visible, nil
				},
				open: func() (backend.Snapshot, error) {
					opens++
					snapshot := &rangeStreamTestSnapshot{
						close: func() { closes++ },
						page: func(rev int64, opts *backend.RangeQueryOptions, targetBytes, maxBytes int) ([]*mvccpb.KeyValue, bool, error) {
							require.Equal(t, tt.wantRev, rev)
							require.Equal(t, []byte("p0"), opts.EndKey)
							require.Positive(t, opts.Limit)
							require.Positive(t, targetBytes)
							require.Greater(t, maxBytes, targetBytes)
							reads++
							if reads == 1 {
								require.Equal(t, []byte("p/"), opts.StartKey)
								return []*mvccpb.KeyValue{{Key: []byte("p/a")}}, true, nil
							}
							require.Equal(t, []byte("p/a\x00"), opts.StartKey)
							return []*mvccpb.KeyValue{{Key: []byte("p/a\x00")}}, false, nil
						},
					}
					if tt.compaction && opens > 1 {
						snapshot.compacted = 101
					}
					return snapshot, nil
				},
			}
			// The unary response limit must not cap a RangeStream page or list.
			s := &Server{opts: &Options{MaxRangeResponseBytes: 1}, store: store, rangeInflightSem: make(chan struct{}, 1)}
			var chunks []*pb.RangeResponse
			sender := &rangeStreamTestSender{ctx: ctx, send: func(resp *pb.RangeStreamResponse) error {
				require.Equal(t, opens, closes, "network send must not hold a snapshot")
				require.Empty(t, s.rangeInflightSem, "network send must not hold page admission")
				chunks = append(chunks, resp.GetRangeResponse())
				visible = 102 // Simulate later visible writes after the first page.
				if tt.cancel {
					cancel()
				}
				return tt.sendErr
			}}
			err := s.RangeStream(&pb.RangeRequest{Key: []byte("p/"), RangeEnd: []byte("p0"), Revision: tt.requested, Serializable: tt.serial}, sender)
			require.Equal(t, 1, acquires)
			require.Equal(t, opens, closes)
			require.NotEmpty(t, chunks)
			require.Nil(t, chunks[0].Header)
			require.Zero(t, chunks[0].Count)
			require.False(t, chunks[0].More)
			switch {
			case tt.compaction:
				require.ErrorIs(t, err, etcderrors.ErrGRPCCompacted)
			case tt.cancel:
				require.ErrorIs(t, err, context.Canceled)
			case tt.sendErr != nil:
				require.ErrorIs(t, err, tt.sendErr)
			default:
				require.NoError(t, err)
				require.Len(t, chunks, 2)
				require.EqualValues(t, 100, chunks[1].Header.Revision)
				require.EqualValues(t, 2, chunks[1].Count)
				return
			}
			require.Len(t, chunks, 1)
			require.Equal(t, 1, reads)
		})
	}
}

func TestRangeStreamRejectsOverloadedAndInvalidRequests(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		req  *pb.RangeRequest
		code codes.Code
	}{
		{name: "invalid before admission", req: &pb.RangeRequest{}, code: codes.InvalidArgument},
		{name: "unsupported before admission", req: &pb.RangeRequest{Key: []byte("x"), MinCreateRevision: 1}, code: codes.Unimplemented},
		{name: "implicit custom sort", req: &pb.RangeRequest{Key: []byte("x"), SortTarget: pb.RangeRequest_VALUE}, code: codes.Unimplemented},
		{name: "overloaded", req: &pb.RangeRequest{Key: []byte("x")}, code: codes.ResourceExhausted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := &Server{rangeStreamInflightSem: make(chan struct{}, 1)}
			s.rangeStreamInflightSem <- struct{}{}
			err := s.RangeStream(tt.req, &rangeStreamTestSender{ctx: t.Context()})
			require.Equal(t, tt.code, status.Code(err), "%v", err)
		})
	}
}

func TestRangeStreamAdmissionAndReadFailures(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		rev       int64
		blockPage bool
		pageErr   error
		wantCode  codes.Code
	}{
		{name: "zero visible prefix"},
		{name: "page admission timeout", rev: 1, blockPage: true},
		{name: "oversized KV", rev: 1, pageErr: backend.ErrRangeStreamKVTooLarge, wantCode: codes.ResourceExhausted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var opened, closed, sent bool
			store := &rangeStreamTestStore{
				acquire: func(bool) (int64, error) { return tt.rev, nil },
				open: func() (backend.Snapshot, error) {
					opened = true
					return &rangeStreamTestSnapshot{
						close: func() { closed = true },
						page: func(int64, *backend.RangeQueryOptions, int, int) ([]*mvccpb.KeyValue, bool, error) {
							return nil, false, tt.pageErr
						},
					}, nil
				},
			}
			s := &Server{
				opts:                   &Options{RangeRequestTimeout: time.Second},
				store:                  store,
				rangeInflightSem:       make(chan struct{}, 1),
				rangeStreamInflightSem: make(chan struct{}, 1),
			}
			if tt.blockPage {
				s.opts.RangeRequestMaxTimeout = 10 * time.Millisecond
				s.rangeInflightSem <- struct{}{}
			}
			err := s.RangeStream(&pb.RangeRequest{Key: []byte("x")}, &rangeStreamTestSender{ctx: t.Context(), send: func(resp *pb.RangeStreamResponse) error {
				sent = true
				require.NotNil(t, resp.RangeResponse.Header)
				require.Empty(t, resp.RangeResponse.Kvs)
				return nil
			}})
			if tt.blockPage {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				<-s.rangeInflightSem
			} else {
				require.Equal(t, tt.wantCode, status.Code(err), "%v", err)
			}
			require.Equal(t, tt.pageErr != nil, opened)
			require.Equal(t, opened, closed)
			require.Equal(t, tt.rev == 0, sent)
			require.Empty(t, s.rangeInflightSem)
			require.Empty(t, s.rangeStreamInflightSem)
		})
	}
}
