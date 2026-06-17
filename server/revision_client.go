// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Azure/dovetail/pkg/logger"
	pb "github.com/Azure/dovetail/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	// revisionClientTimeout is the default context timeout for remote revision
	// client RPCs (AllocateRevisions, MarkComplete, GetWatermark) when the
	// caller has not set a deadline.
	revisionClientTimeout = 5 * time.Second
)

// RevisionClient abstracts revision allocation and watermark operations.
// This allows both leader and follower instances to use the same interface,
// with the leader using a local implementation and followers using gRPC.
type RevisionClient interface {
	// AllocateRevisions allocates the requested number of revisions.
	// Returns the start (inclusive) and end (exclusive) of the allocated range.
	AllocateRevisions(ctx context.Context, count int) (start, end int64, err error)

	// MarkComplete marks the given revisions as complete.
	MarkComplete(ctx context.Context, revisions []int64) error

	// GetWatermark returns the current visible revision (watermark).
	GetWatermark(ctx context.Context) (int64, error)

	// Close releases any resources held by the client.
	Close() error
}

// LocalRevisionClient implements RevisionClient using a local RevisionSequencer.
// This is used by the leader instance.
type LocalRevisionClient struct {
	sequencer *RevisionSequencer
}

// NewLocalRevisionClient creates a new LocalRevisionClient.
func NewLocalRevisionClient(sequencer *RevisionSequencer) *LocalRevisionClient {
	return &LocalRevisionClient{sequencer: sequencer}
}

// AllocateRevisions allocates revisions from the local sequencer.
func (c *LocalRevisionClient) AllocateRevisions(ctx context.Context, count int) (start, end int64, err error) {
	start, _, end, err = c.sequencer.AllocateRevisions(ctx, count)
	return start, end, err
}

// MarkComplete marks revisions as complete in the local sequencer.
func (c *LocalRevisionClient) MarkComplete(ctx context.Context, revisions []int64) error {
	for _, rev := range revisions {
		c.sequencer.MarkComplete(rev)
	}
	return nil
}

// GetWatermark returns the current watermark from the local sequencer.
func (c *LocalRevisionClient) GetWatermark(ctx context.Context) (int64, error) {
	return c.sequencer.GetVisibleRevision(), nil
}

// Close is a no-op for the local client.
func (c *LocalRevisionClient) Close() error {
	return nil
}

// RemoteRevisionClient implements RevisionClient using gRPC to connect to the leader.
// This is used by follower instances.
type RemoteRevisionClient struct {
	leaderElection *LeaderElection

	// tlsConfig, when non-nil, causes connectToLeader to dial with mutual
	// TLS using these credentials. When nil, the dial falls back to
	// plaintext (used by single-instance deployments without --client-cert-auth
	// and by unit tests).
	tlsConfig *tls.Config

	mu     sync.RWMutex
	conn   *grpc.ClientConn
	client pb.RevisionServiceClient
	leader string // Current leader address
}

// NewRemoteRevisionClient creates a new RemoteRevisionClient.
// It uses the LeaderElection to discover and connect to the current leader.
// When tlsConfig is non-nil, intra-cluster dials require mutual TLS using
// the supplied configuration; when nil, dials are plaintext.
func NewRemoteRevisionClient(leaderElection *LeaderElection, tlsConfig *tls.Config) *RemoteRevisionClient {
	c := &RemoteRevisionClient{
		leaderElection: leaderElection,
		tlsConfig:      tlsConfig,
	}

	// Register for leader changes to reconnect when leader changes
	leaderElection.OnLeaderChange(func(leader *LeaderInfo) {
		if leader != nil {
			go c.connectToLeader(leader.GRPCAddress)
		}
	})

	return c
}

// Start initializes the client by connecting to the current leader.
func (c *RemoteRevisionClient) Start(ctx context.Context) error {
	leader, err := c.leaderElection.GetLeader(ctx)
	if err != nil {
		return fmt.Errorf("failed to get leader: %w", err)
	}
	if leader == nil {
		return errors.New("no leader available")
	}

	return c.connectToLeader(leader.GRPCAddress)
}

// connectToLeader establishes a gRPC connection to the leader.
func (c *RemoteRevisionClient) connectToLeader(address string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Close existing connection if any
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
		c.client = nil
	}

	// Connect to new leader. Use mTLS when configured, otherwise fall back
	// to plaintext (single-instance deployments without --client-cert-auth).
	var transportCreds credentials.TransportCredentials
	if c.tlsConfig != nil {
		transportCreds = credentials.NewTLS(c.tlsConfig)
	} else {
		transportCreds = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(transportCreds),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to leader at %s: %w", address, err)
	}

	c.conn = conn
	c.client = pb.NewRevisionServiceClient(conn)
	c.leader = address

	logger.Info("Connected to leader for revision service", "address", address)
	return nil
}

// AllocateRevisions allocates revisions from the leader via gRPC.
func (c *RemoteRevisionClient) AllocateRevisions(ctx context.Context, count int) (start, end int64, err error) {
	client := c.getClient()
	if client == nil {
		return 0, 0, errors.New("not connected to leader")
	}

	// Add timeout if not already set
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, revisionClientTimeout)
		defer cancel()
	}

	resp, err := client.AllocateRevisions(ctx, &pb.AllocateRevisionsRequest{
		Count: int32(count),
	})
	if err != nil {
		return 0, 0, fmt.Errorf("failed to allocate revisions: %w", err)
	}

	return resp.Start, resp.End, nil
}

// MarkComplete marks revisions as complete on the leader via gRPC.
func (c *RemoteRevisionClient) MarkComplete(ctx context.Context, revisions []int64) error {
	client := c.getClient()
	if client == nil {
		return errors.New("not connected to leader")
	}

	// Add timeout if not already set
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, revisionClientTimeout)
		defer cancel()
	}

	_, err := client.MarkComplete(ctx, &pb.MarkCompleteRequest{
		Revisions: revisions,
	})
	if err != nil {
		return fmt.Errorf("failed to mark complete: %w", err)
	}

	return nil
}

// GetWatermark returns the current watermark from the leader via gRPC.
func (c *RemoteRevisionClient) GetWatermark(ctx context.Context) (int64, error) {
	client := c.getClient()
	if client == nil {
		return 0, errors.New("not connected to leader")
	}

	// Add timeout if not already set
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, revisionClientTimeout)
		defer cancel()
	}

	resp, err := client.GetWatermark(ctx, &pb.GetWatermarkRequest{})
	if err != nil {
		return 0, fmt.Errorf("failed to get watermark: %w", err)
	}

	return resp.Watermark, nil
}

// Close closes the gRPC connection.
func (c *RemoteRevisionClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		c.client = nil
		return err
	}
	return nil
}

// getClient returns the current gRPC client, or nil if not connected.
func (c *RemoteRevisionClient) getClient() pb.RevisionServiceClient {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.client
}

// LeaderAddress returns the address of the current leader.
func (c *RemoteRevisionClient) LeaderAddress() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.leader
}

// ConnectToAddress connects directly to a specific address.
// This is useful for testing when the leader address is known.
func (c *RemoteRevisionClient) ConnectToAddress(address string) error {
	return c.connectToLeader(address)
}
