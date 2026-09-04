package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func probeRangeStream(ctx context.Context, client *clientv3.Client, key, value string) error {
	connection := client.ActiveConnection()
	if connection == nil {
		return errors.New("RangeStream: no active client connection")
	}
	streamCtx, cancelStream := context.WithTimeout(ctx, 5*time.Second)
	defer cancelStream()
	stream, err := pb.NewKVClient(connection).RangeStream(streamCtx, &pb.RangeRequest{Key: []byte(key)})
	if err == nil {
		// Server-streaming RPCs commonly report unknown methods on Recv, not creation.
		_, err = stream.Recv()
	}
	cancelStream()
	if status.Code(err) != codes.Unimplemented {
		return fmt.Errorf("RangeStream: got %v (%s), want Unimplemented", err, status.Code(err))
	}
	getCtx, cancelGet := context.WithTimeout(ctx, 5*time.Second)
	defer cancelGet()
	if err := expectGet(getCtx, client, key, value, 0); err != nil {
		return fmt.Errorf("normal get after RangeStream: %w", err)
	}
	if client.ActiveConnection() != connection {
		return errors.New("normal get after RangeStream used a different client connection")
	}
	return nil
}
