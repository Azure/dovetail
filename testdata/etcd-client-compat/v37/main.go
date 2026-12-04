// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
	log.Print("PASS: etcd client compatibility")
}

func run() (retErr error) {
	endpoint := flag.String("endpoints", "https://localhost:3379", "single verified TLS endpoint")
	caFile := flag.String("cacert", "", "trusted CA PEM file (default: system roots)")
	certFile := flag.String("cert", "", "client certificate PEM file")
	keyFile := flag.String("key", "", "client private key PEM file")
	compact := flag.Bool("compact", false, "also compact global history; use only with a disposable server")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flag.Args())
	}
	u, err := url.Parse(*endpoint)
	if err != nil {
		return fmt.Errorf("parse endpoint: %w", err)
	}
	if u.Scheme != "https" || u.Hostname() == "" || strings.Contains(*endpoint, ",") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("--endpoints must be one https://host:port endpoint, got %q", *endpoint)
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if *caFile != "" {
		pem, err := os.ReadFile(*caFile)
		if err != nil {
			return fmt.Errorf("read CA certificate: %w", err)
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return errors.New("CA file contains no valid certificates")
		}
	}
	if (*certFile == "") != (*keyFile == "") {
		return errors.New("--cert and --key must be supplied together")
	}
	if *certFile != "" {
		cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
		if err != nil {
			return fmt.Errorf("load client certificate and key: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}
	if err := probeClosedEndpoint(); err != nil {
		return err
	}

	// Keep the client alive through cleanup even if the assertion budget expires.
	lifetime, cancelLifetime := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancelLifetime()
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{*endpoint}, TLS: tlsConfig,
		Context: lifetime, DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("create TLS client: %w", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close TLS client: %w", err))
		}
	}()
	ctx, cancel := context.WithTimeout(lifetime, 60*time.Second)
	defer cancel()

	serverStatus, err := client.Status(ctx, *endpoint)
	if err != nil {
		return fmt.Errorf("status: %w", err)
	}
	if serverStatus.Version != "3.6.12" {
		return fmt.Errorf("Status.Version = %q, want 3.6.12", serverStatus.Version)
	}
	if len(serverStatus.Errors) != 0 {
		return fmt.Errorf("status reports errors: %v", serverStatus.Errors)
	}
	prefix := "/etcd-client-compat/" + rand.Text() + "/"
	log.Printf("fixture prefix: %s", prefix)
	var leaseID clientv3.LeaseID
	defer func() {
		cleanup, cancelCleanup := context.WithTimeout(lifetime, 10*time.Second)
		defer cancelCleanup()
		if leaseID != 0 {
			revokeCtx, cancelRevoke := context.WithTimeout(cleanup, 5*time.Second)
			_, err := client.Revoke(revokeCtx, leaseID)
			cancelRevoke()
			if err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
				retErr = errors.Join(retErr, fmt.Errorf("cleanup lease: %w", err))
			}
		}
		if _, err := client.Delete(cleanup, prefix, clientv3.WithPrefix()); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("cleanup prefix: %w", err))
		}
	}()

	key := prefix + "kv"
	if _, err := client.Put(ctx, key, "initial"); err != nil {
		return fmt.Errorf("put: %w", err)
	}
	if err := expectGet(ctx, client, key, "initial", 0); err != nil {
		return err
	}
	txn, err := client.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(key), "=", "initial")).
		Then(clientv3.OpPut(key, "transaction")).
		Else(clientv3.OpGet(key)).Commit()
	if err != nil {
		return fmt.Errorf("transaction: %w", err)
	}
	if !txn.Succeeded || len(txn.Responses) != 1 || txn.Responses[0].GetResponsePut() == nil {
		return fmt.Errorf("unexpected transaction response: %v", txn)
	}
	if err := expectGet(ctx, client, key, "transaction", 0); err != nil {
		return err
	}
	deleted, err := client.Delete(ctx, key)
	if err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if deleted.Deleted != 1 {
		return fmt.Errorf("delete count = %d, want 1", deleted.Deleted)
	}
	if err := expectAbsent(ctx, client, key); err != nil {
		return err
	}

	watchKey := prefix + "watch"
	watchCtx, cancelWatch := context.WithTimeout(ctx, 10*time.Second)
	defer cancelWatch()
	watch := client.Watch(watchCtx, watchKey, clientv3.WithCreatedNotify())
	created, err := nextWatch(watchCtx, watch)
	if err != nil {
		return fmt.Errorf("establish live watch: %w", err)
	}
	if !created.Created {
		return errors.New("live watch did not send creation notification")
	}
	livePut, err := client.Put(watchCtx, watchKey, "live")
	if err != nil {
		return fmt.Errorf("live watch mutation: %w", err)
	}
	liveRevision, err := expectWatch(watchCtx, watch, watchKey, "live", livePut.Header.Revision)
	if err != nil {
		return fmt.Errorf("live watch: %w", err)
	}
	cancelWatch()

	// Mutate while no watch is active; reopening must replay this event.
	resumePut, err := client.Put(ctx, watchKey, "offline")
	if err != nil {
		return fmt.Errorf("offline watch mutation: %w", err)
	}
	resumeCtx, cancelResume := context.WithTimeout(ctx, 10*time.Second)
	defer cancelResume()
	resumed := client.Watch(resumeCtx, watchKey, clientv3.WithRev(liveRevision+1), clientv3.WithCreatedNotify())
	if _, err := expectWatch(resumeCtx, resumed, watchKey, "offline", resumePut.Header.Revision); err != nil {
		return fmt.Errorf("resume watch: %w", err)
	}
	cancelResume()

	lease, err := client.Grant(ctx, 30)
	if err != nil {
		return fmt.Errorf("grant lease: %w", err)
	}
	leaseID = lease.ID
	if leaseID == 0 || lease.TTL <= 0 || lease.Error != "" {
		return fmt.Errorf("unexpected lease grant: %v", lease)
	}
	keepAlive, err := client.KeepAliveOnce(ctx, leaseID)
	if err != nil {
		return fmt.Errorf("keep lease alive once: %w", err)
	}
	if keepAlive.ID != leaseID || keepAlive.TTL <= 0 {
		return fmt.Errorf("unexpected lease keepalive: %v", keepAlive)
	}
	leaseKey := prefix + "lease"
	if _, err := client.Put(ctx, leaseKey, "leased", clientv3.WithLease(leaseID)); err != nil {
		return fmt.Errorf("attach key to lease: %w", err)
	}
	if err := expectGet(ctx, client, leaseKey, "leased", leaseID); err != nil {
		return err
	}
	if _, err := client.Revoke(ctx, leaseID); err != nil {
		return fmt.Errorf("revoke lease: %w", err)
	}
	leaseID = 0
	if err := expectAbsent(ctx, client, leaseKey); err != nil {
		return err
	}

	if *compact {
		if _, err := client.Compact(ctx, resumePut.Header.Revision); err != nil {
			return fmt.Errorf("compact: %w", err)
		}
		if _, err := client.Get(ctx, watchKey, clientv3.WithRev(liveRevision)); !errors.Is(err, rpctypes.ErrCompacted) {
			return fmt.Errorf("historical get after compaction: got %v, want %v", err, rpctypes.ErrCompacted)
		}
		if err := expectGet(ctx, client, watchKey, "offline", 0); err != nil {
			return err
		}
	} else {
		log.Print("SKIP: global compaction (enable --compact on a disposable server)")
	}
	if err := probeRangeStream(ctx, client, watchKey, "offline"); err != nil {
		return err
	}
	return nil
}

func expectGet(ctx context.Context, client *clientv3.Client, key, value string, leaseID clientv3.LeaseID) error {
	resp, err := client.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("get %q: %w", key, err)
	}
	if resp.Count != 1 || len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != key || string(resp.Kvs[0].Value) != value || resp.Kvs[0].Lease != int64(leaseID) {
		return fmt.Errorf("get %q: want value %q and lease %d, got %v", key, value, leaseID, resp)
	}
	return nil
}

func expectAbsent(ctx context.Context, client *clientv3.Client, key string) error {
	resp, err := client.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("get absent key %q: %w", key, err)
	}
	if resp.Count != 0 || len(resp.Kvs) != 0 {
		return fmt.Errorf("key %q still exists: %v", key, resp)
	}
	return nil
}

func nextWatch(ctx context.Context, watch clientv3.WatchChan) (clientv3.WatchResponse, error) {
	select {
	case <-ctx.Done():
		return clientv3.WatchResponse{}, fmt.Errorf("wait for watch: %w", ctx.Err())
	case resp, ok := <-watch:
		if !ok {
			return resp, errors.New("watch channel closed unexpectedly")
		}
		if err := resp.Err(); err != nil {
			return resp, fmt.Errorf("watch response: %w", err)
		}
		return resp, nil
	}
}

func expectWatch(ctx context.Context, watch clientv3.WatchChan, key, value string, revision int64) (int64, error) {
	for {
		resp, err := nextWatch(ctx, watch)
		if err != nil {
			return 0, err
		}
		if len(resp.Events) > 1 {
			return 0, fmt.Errorf("unexpected watch event count: got %d, want 1", len(resp.Events))
		}
		for _, event := range resp.Events {
			if event.Type != clientv3.EventTypePut || event.Kv == nil || string(event.Kv.Key) != key || string(event.Kv.Value) != value || event.Kv.ModRevision != revision {
				return 0, fmt.Errorf("unexpected watch event: %v; want PUT %q=%q at revision %d", event, key, value, revision)
			}
			return event.Kv.ModRevision, nil
		}
	}
}

func probeClosedEndpoint() (retErr error) {
	started := time.Now()
	budget, cancelBudget := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelBudget()
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{"http://127.0.0.1:1"},
		Context:   budget, DialTimeout: 2 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("create closed-endpoint client: %w", err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close closed-endpoint client: %w", err))
		}
		if elapsed := time.Since(started); elapsed > 10*time.Second {
			retErr = errors.Join(retErr, fmt.Errorf("closed-endpoint probe exceeded 10-second budget: %s", elapsed))
		}
	}()
	// New can be nonblocking. Only an RPC with its own deadline tests connectivity.
	ctx, cancel := context.WithTimeout(budget, 2*time.Second)
	defer cancel()
	_, err = client.Get(ctx, "/etcd-client-compat/closed-endpoint")
	code := status.Code(err)
	if errors.Is(err, context.DeadlineExceeded) {
		code = codes.DeadlineExceeded
	}
	if code != codes.Unavailable && code != codes.DeadlineExceeded {
		return fmt.Errorf("closed-endpoint get: got %v (%s), want Unavailable or DeadlineExceeded", err, code)
	}
	log.Printf("closed-endpoint probe: %s", code)
	return nil
}
