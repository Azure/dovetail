# Overview

Dovetail implements [selected etcd v3 APIs](../docs-site/docs/developer-guide/etcd-api.md)
over PostgreSQL. Clients such as the Kubernetes API server and `etcdctl` talk
to Dovetail over gRPC. HTTP health and version requests share the public port.
Dovetail does not implement etcd's Raft membership or Auth service.

```text
                         etcd clients
                              │
                     public RPC handlers
                      │              │
                local operations     └── forwarded RPCs → ready leader
                      │                                      │
              reads and watches                 command and lease workers
                      │                                      │
                      └───────────── PostgreSQL ─────────────┘
                                 events, latest index,
                              leases and revision state
```

## Multiple instances

Instances serving the same namespace share PostgreSQL tables. Each runs a
revision controller. One ready leader allocates revisions; followers forward
KV mutations, transactions, selected lease calls and certain count or paginated
reads to it. Other reads and watch streams can run on the receiving instance.
The internal gRPC listener is distinct from the client endpoint.

A writer records events and updates the latest-key index in a database
transaction. Revision publication determines when readers and watchers can
observe those changes. Each instance tails the shared event log for live
watches; historical replay also reads PostgreSQL. Compaction sets a lower
bound on available history before background workers reclaim storage.

- [Server internals](server.md) follows requests from routing to response.
- [Data model](data-model.md) describes the tables and retention layouts.
- [Consistency](consistency.md) explains how publication and takeover interact.
