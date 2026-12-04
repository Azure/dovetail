// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

func probeRangeStream(ctx context.Context, client *clientv3.Client, key, value string) error {
	connection := client.ActiveConnection()
	if connection == nil {
		return errors.New("RangeStream: no active client connection")
	}
	streamCtx, cancelStream := context.WithTimeout(ctx, 5*time.Second)
	defer cancelStream()
	kv := pb.NewKVClient(connection)
	req := &pb.RangeRequest{Key: []byte(key)}
	var streamPeer peer.Peer
	stream, err := kv.RangeStream(streamCtx, req, grpc.Peer(&streamPeer))
	if err != nil {
		return fmt.Errorf("open RangeStream: %w", err)
	}
	var final *pb.RangeResponse
	var modRevision int64
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("receive RangeStream: %w", err)
		}
		resp := frame.GetRangeResponse()
		if resp == nil || final != nil {
			return errors.New("RangeStream: missing range response or frame after final metadata")
		}
		for _, entry := range resp.Kvs {
			if modRevision != 0 || entry.GetModRevision() <= 0 || string(entry.GetKey()) != key || string(entry.GetValue()) != value {
				return fmt.Errorf("RangeStream: unexpected key-value: %v", entry)
			}
			modRevision = entry.ModRevision
		}
		if resp.Header != nil {
			final = resp
		} else if resp.More || resp.Count != 0 {
			return errors.New("RangeStream: count/more appeared before final metadata")
		}
	}
	cancelStream()
	if final == nil || final.Count != 1 || final.More || modRevision == 0 || final.Header.Revision < modRevision {
		return fmt.Errorf("RangeStream: missing or incorrect final metadata for one key at revision %d: %v", modRevision, final)
	}

	getCtx, cancelGet := context.WithTimeout(ctx, 5*time.Second)
	defer cancelGet()
	var unaryPeer peer.Peer
	unary, err := kv.Range(getCtx, req, grpc.Peer(&unaryPeer))
	if err != nil {
		return fmt.Errorf("unary Range after RangeStream: %w", err)
	}
	if unary.Count != 1 || unary.More || len(unary.Kvs) != 1 || string(unary.Kvs[0].GetKey()) != key || string(unary.Kvs[0].GetValue()) != value || unary.Kvs[0].GetModRevision() != modRevision {
		return fmt.Errorf("unary Range after RangeStream: unexpected response: %v", unary)
	}
	if _, ok := streamPeer.AuthInfo.(credentials.TLSInfo); !ok {
		return errors.New("RangeStream did not use TLS")
	}
	// A ClientConn can reconnect; compare the TCP endpoints of the authenticated peers.
	if _, ok := unaryPeer.AuthInfo.(credentials.TLSInfo); !ok ||
		streamPeer.LocalAddr == nil || unaryPeer.LocalAddr == nil || streamPeer.Addr == nil || unaryPeer.Addr == nil ||
		streamPeer.LocalAddr.String() != unaryPeer.LocalAddr.String() || streamPeer.Addr.String() != unaryPeer.Addr.String() {
		return errors.New("unary Range did not use the same TLS transport as RangeStream")
	}
	return nil
}
