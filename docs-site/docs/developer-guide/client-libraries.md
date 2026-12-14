---
sidebar_position: 3
title: "Client Libraries"
---

# Client Libraries

Dovetail supports a [subset of the etcd v3 gRPC API](/developer-guide/etcd-api). Use a client that calls these RPCs directly. The public HTTP endpoints provide health and version information, not an etcd JSON gateway.

## Overview

Configure endpoints explicitly (port `3379` by default). Disable member-based discovery: `MemberList` advertises only `http://localhost:<port>`, which can replace the address and scheme you configured. In Go, leave `AutoSyncInterval` unset and don't call `cli.Sync(ctx)`.

## Go (official etcd client)

The repository's standalone compatibility checks use `go.etcd.io/etcd/client/v3` versions `v3.6.14` and `v3.7.1` over mTLS. Both can use unary `Range`; the v3.7 API also provides [RangeStream](/developer-guide/etcd-api#rangestream).

### Put, get and delete

For a local plaintext server, save this as `main.go` in a Go module with the client dependency installed. For mTLS, use the configuration below.

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
    cli, err := clientv3.New(clientv3.Config{
        Endpoints:   []string{"localhost:3379"},
        DialTimeout: 5 * time.Second,
    })
    if err != nil {
        log.Fatal(err)
    }
    defer cli.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    const key = "/example/client"
    if _, err := cli.Put(ctx, key, "value"); err != nil {
        log.Print(err)
        return
    }
    resp, err := cli.Get(ctx, key)
    if err != nil {
        log.Print(err)
        return
    }
    for _, kv := range resp.Kvs {
        fmt.Printf("%s: %s (revision %d)\n", kv.Key, kv.Value, kv.ModRevision)
    }
    if _, err := cli.Delete(ctx, key); err != nil {
        log.Print(err)
    }
}
```

### Watch Example

Use a long-lived, cancelable `ctx` and an initialized `cli`. After processing a current read, watch from the next revision to include changes made while the watch was opening. On compaction, [re-list and restart](/concepts/watches#resuming-watches).

```go
func watch(ctx context.Context, cli *clientv3.Client) error {
    resp, err := cli.Get(ctx, "/key")
    if err != nil {
        return err
    }
    for _, kv := range resp.Kvs {
        fmt.Printf("initial: %s\n", kv.Value)
    }
    for wr := range cli.Watch(ctx, "/key", clientv3.WithRev(resp.Header.Revision+1)) {
        if err := wr.Err(); err != nil {
            return err
        }
        for _, ev := range wr.Events {
            fmt.Printf("%s %s at %d\n", ev.Type, ev.Kv.Key, ev.Kv.ModRevision)
        }
    }
    return ctx.Err()
}
```

### Transaction Example
```go
result, err := cli.Txn(ctx).
    If(clientv3.Compare(clientv3.Value("/key"), "=", "expected_value")).
    Then(clientv3.OpPut("/key", "new_value")).
    Else(clientv3.OpGet("/key")).
    Commit()
if err != nil {
    log.Print(err)
} else {
    fmt.Println("comparison matched:", result.Succeeded)
}
```

## TLS Configuration

For production environments, you should use TLS to secure communication between your application and Dovetail.

### Go Example with mTLS

Use `cli, err := connectWithTLS()` in place of the plaintext `clientv3.New` call. This helper uses the repository's certificate paths relative to the working directory.

```go
import (
    "crypto/tls"
    "crypto/x509"
    "fmt"
    "os"
    "time"

    clientv3 "go.etcd.io/etcd/client/v3"
)

func connectWithTLS() (*clientv3.Client, error) {
    caCert, err := os.ReadFile("certs/ca.crt")
    if err != nil {
        return nil, err
    }
    caCertPool := x509.NewCertPool()
    if !caCertPool.AppendCertsFromPEM(caCert) {
        return nil, fmt.Errorf("no CA certificates in certs/ca.crt")
    }

    cert, err := tls.LoadX509KeyPair("certs/client.crt", "certs/client.key")
    if err != nil {
        return nil, err
    }

    tlsConfig := &tls.Config{
        RootCAs:      caCertPool,
        Certificates: []tls.Certificate{cert},
    }

    return clientv3.New(clientv3.Config{
        Endpoints:   []string{"https://localhost:3379"},
        DialTimeout: 5 * time.Second,
        TLS:         tlsConfig,
    })
}
```
