---
sidebar_position: 3
title: "Client Libraries"
---

# Client Libraries

Dovetail implements the standard etcd v3 gRPC API, which means that any etcd v3-compatible client library will work with it. You can easily integrate Dovetail into your existing applications without rewriting your code.

## Overview

Any etcd v3 client library can connect to Dovetail. The primary difference from a standard etcd setup is the default port, which is `3379` in Dovetail.

## Go (official etcd client)

The official etcd client for Go is `go.etcd.io/etcd/client/v3`.

### Initialization
```go
import (
    "context"
    "time"
    "go.etcd.io/etcd/client/v3"
)

func main() {
    cli, err := clientv3.New(clientv3.Config{
        Endpoints:   []string{"localhost:3379"},
        DialTimeout: 5 * time.Second,
    })
    if err != nil {
        // Handle error
    }
    defer cli.Close()
}
```

Leave `AutoSyncInterval` unset (`0`) and don't call `cli.Sync()`. Dovetail's `MemberList` always reports `http://localhost:<port>` as the client URL, so syncing would replace your endpoints with `localhost`. The same applies to any client library that syncs endpoints from the member list.

### Put/Get/Delete Examples
```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

// Put
cli.Put(ctx, "/key", "value")

// Get
resp, err := cli.Get(ctx, "/key")

// Delete
cli.Delete(ctx, "/key")
```

### Watch Example
```go
rch := cli.Watch(context.Background(), "/key")
for wresp := range rch {
    for _, ev := range wresp.Events {
        // Handle events
    }
}
```

### Transaction Example
```go
_, err := cli.Txn(ctx).
    If(clientv3.Compare(clientv3.Value("/key"), "=", "expected_value")).
    Then(clientv3.OpPut("/key", "new_value")).
    Else(clientv3.OpGet("/key")).
    Commit()
```

## Python (etcd3 package)

The `etcd3` library is a popular choice for Python developers.

### Installation
```bash
pip install etcd3
```

### Basic Usage
```python
import etcd3

# Connect to Dovetail
etcd = etcd3.client(host='localhost', port=3379)

# Put and Get
etcd.put('/key', 'value')
value, metadata = etcd.get('/key')
print(value)
```

## Java/Spring

Java applications typically use the `jetcd` library. It is compatible with Spring Boot through various community-supported starters.

*   **Library**: [jetcd](https://github.com/etcd-io/jetcd)
*   **Maven**: `io.etcd:jetcd-core:0.8.0`

## JavaScript/Node.js

Node.js developers can use the `etcd3` npm package, which provides a high-level API for interacting with the etcd v3 protocol.

*   **Package**: `etcd3`
*   **Install**: `npm install etcd3`

## TLS Configuration

For production environments, you should use TLS to secure communication between your application and Dovetail.

### Go Example with TLS
```go
import (
    "crypto/tls"
    "crypto/x509"
    "io/ioutil"
    "go.etcd.io/etcd/client/v3"
)

func connectWithTLS() (*clientv3.Client, error) {
    caCert, _ := ioutil.ReadFile("ca.crt")
    caCertPool := x509.NewCertPool()
    caCertPool.AppendCertsFromPEM(caCert)

    cert, _ := tls.LoadX509KeyPair("client.crt", "client.key")

    tlsConfig := &tls.Config{
        RootCAs:      caCertPool,
        Certificates: []tls.Certificate{cert},
    }

    return clientv3.New(clientv3.Config{
        Endpoints: []string{"localhost:3379"},
        TLS:       tlsConfig,
    })
}
```

## Connection to Dovetail

By default, Dovetail listens on port `3379`, which is different from the standard etcd port of `2379`. Make sure to update your connection strings to reflect this when switching to Dovetail.
