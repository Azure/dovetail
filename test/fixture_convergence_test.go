// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func closeFixtureServers[S interface {
	IsLeader() bool
	Close() error
}](servers []S) error {
	leader := -1
	for i, s := range servers {
		if s.IsLeader() {
			leader = i
			break
		}
	}
	var err error
	for i := len(servers) - 1; i >= 0; i-- {
		if i != leader {
			err = errors.Join(err, servers[i].Close())
		}
	}
	if leader >= 0 {
		err = errors.Join(err, servers[leader].Close())
	}
	return err
}

func waitSerializableGet(ctx context.Context, get func(context.Context) (*clientv3.GetResponse, error), key, value string, putRevision int64) (*clientv3.GetResponse, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		resp, err := get(ctx)
		if err != nil {
			return nil, err
		}
		if resp == nil || resp.Header == nil {
			return nil, errors.New("Serializable Get returned no response header")
		}
		if len(resp.Kvs) != 0 {
			if len(resp.Kvs) != 1 || resp.Count != 1 {
				return nil, errors.New("Serializable Get returned unexpected cardinality")
			}
			kv := resp.Kvs[0]
			if kv == nil || string(kv.Key) != key || string(kv.Value) != value || kv.ModRevision != putRevision || kv.CreateRevision != putRevision || kv.Version != 1 || resp.Header.Revision < kv.ModRevision {
				return nil, errors.New("Serializable Get returned inconsistent fresh-key snapshot")
			}
			return resp, nil
		}
		if resp.Count != 0 || resp.Header.Revision >= putRevision {
			return nil, fmt.Errorf("Serializable Get missing key %q at header %d after Put %d (count %d)", key, resp.Header.Revision, putRevision, resp.Count)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

type cleanupFixtureServer struct {
	id     int
	leader bool
	order  *[]int
	err    error
}

func (s *cleanupFixtureServer) IsLeader() bool { return s.leader }
func (s *cleanupFixtureServer) Close() error   { *s.order = append(*s.order, s.id); return s.err }

func TestCloseFixtureServers(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		leader int
		want   []int
	}{
		{"original leader", 0, []int{2, 1, 0}},
		{"replacement leader", 1, []int{2, 0, 1}},
		{"no leader", -1, []int{2, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var order []int
			first, second := errors.New("first close failure"), errors.New("second close failure")
			servers := []*cleanupFixtureServer{{id: 0, order: &order, err: first}, {id: 1, order: &order}, {id: 2, order: &order, err: second}}
			if tc.leader >= 0 {
				servers[tc.leader].leader = true
			}
			err := closeFixtureServers(servers)
			require.ErrorIs(t, err, first)
			require.ErrorIs(t, err, second)
			require.Equal(t, tc.want, order)
		})
	}
}

func TestWaitSerializableGet(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		header  int64
		count   int64
		kvs     []*mvccpb.KeyValue
		failure error
		calls   int
		wantErr bool
	}{
		{"stale then fresh", 9, 0, nil, nil, 2, false},
		{"missing at acknowledged revision", 10, 0, nil, nil, 1, true},
		{"inconsistent count", 9, 1, nil, nil, 1, true},
		{"wrong value rejected without retry", 9, 1, []*mvccpb.KeyValue{{Value: []byte("wrong")}}, nil, 1, true},
		{"transport failure", 9, 0, nil, errors.New("transport"), 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				calls := 0
				_, err := waitSerializableGet(ctx, func(context.Context) (*clientv3.GetResponse, error) {
					calls++
					if calls == 1 {
						return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: tc.header}, Count: tc.count, Kvs: tc.kvs}, tc.failure
					}
					return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 10}, Count: 1, Kvs: []*mvccpb.KeyValue{{Key: []byte("key"), Value: []byte("value"), ModRevision: 10, CreateRevision: 10, Version: 1}}}, nil
				}, "key", "value", 10)
				if tc.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, tc.calls, calls)
			})
		})
	}
}
