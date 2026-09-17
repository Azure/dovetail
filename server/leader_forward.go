// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// forwardMarkerKey stamps forwarded intra-cluster RPCs so a node can detect a
// request that has already been forwarded once. A follower that receives a
// marked request rejects it (rather than forwarding again) to prevent loops
// during rapid leadership flaps.
const forwardMarkerKey = "dovetail-forwarded"
const forwardMarkerVal = "1"

// leaderForwarder maintains a gRPC connection to the current leader's
// intra-cluster listener (cluster_leader.grpc_address, the RevisionService
// address, which the leader also co-hosts KV/Lease on) and forwards mutating
// RPCs to it. It re-dials automatically when leadership changes, mirroring the
// RemoteRevisionClient connection pattern.
//
// Forwarding is typed: the follower dials with the default "proto" codec and
// the leader serves with the process-wide passthroughCodecV2 (also registered
// as "proto"), exactly like a normal etcd client hitting the leader. Range
// responses that the leader produces via its pre-encoding fast path therefore
// arrive as ordinary RangeResponse wire bytes and unmarshal correctly on the
// follower, which returns them verbatim to the original client.
type leaderForwarder struct {
	controller     *RevisionController
	leaderElection *LeaderElection
	tlsConfig      *tls.Config

	mu     sync.RWMutex
	conn   *grpc.ClientConn
	kv     etcdserverpb.KVClient
	lease  etcdserverpb.LeaseClient
	leader string

	forwardedTotal atomic.Uint64
}

// newLeaderForwarder constructs a forwarder and registers for leader-change
// notifications so the connection follows the current leader.
func newLeaderForwarder(leaderElection *LeaderElection, tlsConfig *tls.Config) *leaderForwarder {
	f := &leaderForwarder{
		leaderElection: leaderElection,
		tlsConfig:      tlsConfig,
	}
	leaderElection.OnLeaderChange(func(leader *LeaderInfo) {
		if leader != nil {
			go f.connect(leader.GRPCAddress)
		}
	})
	return f
}

// Start connects to the current leader. A missing leader is not fatal; the RPC
// path returns Unavailable until a leader is discovered via OnLeaderChange.
func (f *leaderForwarder) Start(ctx context.Context) {
	leader, err := f.leaderElection.GetLeader(ctx)
	if err != nil || leader == nil {
		logger.Warn("Leader forwarder: no leader available yet", "error", err)
		return
	}
	if err := f.connect(leader.GRPCAddress); err != nil {
		logger.Warn("Leader forwarder: initial connect failed", "address", leader.GRPCAddress, "error", err)
	}
}

// Stop closes the current connection.
func (f *leaderForwarder) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conn != nil {
		f.conn.Close()
		f.conn = nil
		f.kv = nil
		f.lease = nil
		f.leader = ""
	}
}

func (f *leaderForwarder) connect(address string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if address == "" {
		return errors.New("empty leader address")
	}
	if f.conn != nil && f.leader == address {
		return nil
	}
	if f.conn != nil {
		f.conn.Close()
		f.conn = nil
		f.kv = nil
		f.lease = nil
	}
	var creds credentials.TransportCredentials
	if f.tlsConfig != nil {
		creds = credentials.NewTLS(f.tlsConfig)
	} else {
		creds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	f.conn = conn
	f.kv = etcdserverpb.NewKVClient(conn)
	f.lease = etcdserverpb.NewLeaseClient(conn)
	f.leader = address
	logger.Info("Leader forwarder: connected", "address", address)
	return nil
}

// clients returns the current typed clients, ensuring a connection to the
// current leader exists. It lazily (re)connects when the cached address is
// stale or absent.
func (f *leaderForwarder) clients(ctx context.Context) (etcdserverpb.KVClient, etcdserverpb.LeaseClient, error) {
	if f.controller != nil {
		d, err := f.controller.RoutingInfo(ctx)
		if err != nil || !d.State.Ready || !d.State.Open {
			return nil, nil, status.Error(codes.Unavailable, "no ready revision leader")
		}
		if err := f.connect(d.Address); err != nil {
			return nil, nil, status.Error(codes.Unavailable, "cannot connect to revision leader")
		}
		f.mu.RLock()
		defer f.mu.RUnlock()
		return f.kv, f.lease, nil
	}
	f.mu.RLock()
	kv, lease, have := f.kv, f.lease, f.conn != nil
	f.mu.RUnlock()
	if have {
		return kv, lease, nil
	}
	leader, err := f.leaderElection.GetLeader(ctx)
	if err != nil || leader == nil {
		return nil, nil, status.Error(codes.Unavailable, "no leader available for forwarding")
	}
	if err := f.connect(leader.GRPCAddress); err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "failed to connect to leader: %v", err)
	}
	f.mu.RLock()
	kv, lease = f.kv, f.lease
	f.mu.RUnlock()
	if kv == nil || lease == nil {
		return nil, nil, status.Error(codes.Unavailable, "no leader available for forwarding")
	}
	return kv, lease, nil
}

// outgoingContext propagates the caller's metadata to the leader and stamps the
// anti-loop forward marker.
func outgoingForwardContext(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	md = md.Copy()
	if md == nil {
		md = metadata.MD{}
	}
	md.Set(forwardMarkerKey, forwardMarkerVal)
	return metadata.NewOutgoingContext(ctx, md)
}

// forward dispatches a forwardable unary request to the leader. It returns
// (response, true) when the request was forwarded, or (nil, false) when the
// method/request is not forwardable and must be served locally.
func (f *leaderForwarder) forward(ctx context.Context, fullMethod string, req any) (any, bool, error) {
	kv, lease, err := f.clients(ctx)
	if err != nil {
		// The request is forwardable but no leader is reachable.
		return nil, true, err
	}
	octx := outgoingForwardContext(ctx)
	switch fullMethod {
	case "/etcdserverpb.KV/Put":
		resp, cerr := kv.Put(octx, req.(*etcdserverpb.PutRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	case "/etcdserverpb.KV/DeleteRange":
		resp, cerr := kv.DeleteRange(octx, req.(*etcdserverpb.DeleteRangeRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	case "/etcdserverpb.KV/Txn":
		resp, cerr := kv.Txn(octx, req.(*etcdserverpb.TxnRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	case "/etcdserverpb.KV/Range":
		resp, cerr := kv.Range(octx, req.(*etcdserverpb.RangeRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	case "/etcdserverpb.Lease/LeaseGrant":
		resp, cerr := lease.LeaseGrant(octx, req.(*etcdserverpb.LeaseGrantRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	case "/etcdserverpb.Lease/LeaseRevoke":
		resp, cerr := lease.LeaseRevoke(octx, req.(*etcdserverpb.LeaseRevokeRequest))
		f.forwardedTotal.Add(1)
		return resp, true, cerr
	default:
		return nil, false, nil
	}
}

// shouldForwardRange decides whether a canonical /registry/ Range read should be
// forwarded to the leader so it is answered from the leader's authoritative
// in-memory count shadow. Only CountOnly requests and paginated (Limit>0) list
// requests — whose total Count would otherwise require an exact COUNT(*) — are
// forwarded. Unbounded full LISTs derive their count locally from the returned
// rows and stay local.
func shouldForwardRange(req *etcdserverpb.RangeRequest) bool {
	if req.Revision != 0 {
		return false
	}
	if !isCanonicalKubernetesPrefixRange(req.Key, req.RangeEnd) {
		return false
	}
	return req.CountOnly || req.Limit > 0
}

// isForwardableWrite reports whether a full method is an always-forward mutating
// RPC when this node is a follower.
func isForwardableWrite(fullMethod string) bool {
	switch fullMethod {
	case "/etcdserverpb.KV/Put",
		"/etcdserverpb.KV/DeleteRange",
		"/etcdserverpb.KV/Txn",
		"/etcdserverpb.Lease/LeaseGrant",
		"/etcdserverpb.Lease/LeaseRevoke":
		return true
	default:
		return false
	}
}

// requestIsForwardMarked reports whether the incoming context carries the
// anti-loop forward marker.
func requestIsForwardMarked(ctx context.Context) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	return slices.Contains(md.Get(forwardMarkerKey), forwardMarkerVal)
}

// leaderForwardUnaryInterceptor forwards mutating RPCs (and canonical count
// reads) to the leader when this node is a follower. It is a no-op on the
// leader/single-instance. It rejects an already-forwarded request that lands on
// a follower to break forwarding loops during leadership flaps.
func (s *Server) leaderForwardUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	forwarder := s.leaderForwarder
	if forwarder == nil {
		return handler(ctx, req)
	}

	marked := requestIsForwardMarked(ctx)
	if !s.isFollower() {
		// Leader (or single-instance): serve locally. A marked request is a
		// normal forwarded request arriving at its destination.
		return handler(ctx, req)
	}

	// This node is a follower.
	if marked {
		// Already forwarded once and still landed on a follower: leadership
		// changed mid-flight. Fail closed rather than forward again.
		return nil, status.Error(codes.Unavailable, "forwarded request reached a non-leader; leadership changed")
	}

	forward := isForwardableWrite(info.FullMethod)
	if !forward && info.FullMethod == "/etcdserverpb.KV/Range" {
		if rr, ok := req.(*etcdserverpb.RangeRequest); ok {
			forward = shouldForwardRange(rr)
		}
	}
	if !forward {
		return handler(ctx, req)
	}

	resp, forwarded, err := forwarder.forward(ctx, info.FullMethod, req)
	if forwarded {
		if err == nil && isForwardableWrite(info.FullMethod) {
			// The write committed on the leader at the response header
			// revision. Advance this follower's committed watermark so a
			// subsequent read on this same endpoint observes read-your-writes
			// (Header.Revision >= the write's revision) instead of a header
			// pinned to a stale, asynchronously-propagated watermark. The
			// revision is durably committed on the leader (its data is already
			// in the shared kv_latest that followers read directly), and
			// SetMaxCommittedRevision only ever advances the watermark.
			if rev := forwardedResponseRevision(resp); rev > 0 {
				if st, ok := s.store.(*Store); ok {
					if st.revisionObserver != nil {
						waitCtx, cancel := context.WithTimeout(ctx, revisionOperationTimeout)
						err := st.WaitForRevision(waitCtx, rev)
						cancel()
						if err != nil {
							return nil, status.Error(codes.Unavailable, "forwarded write not yet durably observed")
						}
					} else {
						st.SetMaxCommittedRevision(rev)
					}
				}
			}
		}
		return resp, err
	}
	return handler(ctx, req)
}

// forwardedResponseRevision extracts the response header revision from a
// forwarded etcd response (all mutating responses embed a ResponseHeader).
func forwardedResponseRevision(resp any) int64 {
	type headerer interface {
		GetHeader() *etcdserverpb.ResponseHeader
	}
	if h, ok := resp.(headerer); ok {
		if hdr := h.GetHeader(); hdr != nil {
			return hdr.Revision
		}
	}
	return 0
}
