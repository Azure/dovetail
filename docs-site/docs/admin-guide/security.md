# Security Hardening Guide

This guide covers recommended security measures for production Dovetail
deployments.

## Mutual TLS (mTLS)

Enable mutual TLS to authenticate all clients (including Kubernetes
control-plane components) connecting to Dovetail's etcd-compatible API:

```bash
dovetail \
  --cert-file=/etc/dovetail/certs/server.crt \
  --key-file=/etc/dovetail/certs/server.key \
  --trusted-ca-file=/etc/dovetail/certs/ca.crt \
  --client-cert-auth
```

When `--client-cert-auth` is enabled:

- The TLS listener requires clients to present a certificate signed by the
  trusted CA.
- A gRPC interceptor rejects requests that lack a verified peer certificate
  (defense-in-depth).
- A startup warning is emitted if the flag is **not** set.

These checks apply to the client port (`--port`). The internal listener
between instances works differently; see below.

Generate certificates using `dovetail-ctl`:

```bash
dovetail-ctl tls create-ca --output-dir=./certs
dovetail-ctl tls create-server-cert --output-dir=./certs \
  --ca-file=./certs/ca.crt --ca-key-file=./certs/ca.key \
  --hostnames=localhost,dovetail-server
dovetail-ctl tls create-client-cert --output-dir=./certs \
  --ca-file=./certs/ca.crt --ca-key-file=./certs/ca.key
```

See [TLS Security](tls-security.md) for detailed flag reference and
intra-cluster TLS documentation.

## Internal Listener (`--grpc-address`)

Dovetail instances talk to each other on `--grpc-address` (default
`127.0.0.1:50051`). Followers send writes to the leader there. This listener
serves the internal revision service and also the etcd KV, Lease, and Watch
APIs.

- It uses mutual TLS only when both `--client-cert-auth` and
  `--trusted-ca-key` are set. Each instance then issues itself a short-lived
  peer certificate (RSA-2048, 24-hour lifetime, renewed automatically), so no
  per-node certificates are needed.
- Otherwise it is plain text with no authentication.
- `--client-cert-expected-uri-san` is not checked here. Any certificate signed
  by the trusted CA is accepted.

Only let other Dovetail instances reach this port. Block it from everything
else with a firewall or network policy.

## Restore

The running server rejects online restore requests with `revision-fenced
restore requires offline maintenance with all writers stopped`. Restores are
offline only. Stop every Dovetail process, then run:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  dovetail-ctl snapshot restore snapshot.db --dsn="postgres://..." --force --confirm-offline
```

See [Revision Fencing](../operations/revision-fencing.md) for why `dovetail-ctl` needs that environment variable.

## Debug / Admin Endpoints

The pprof and admin dashboard listener (`--pprof-address`, `--pprof-port`)
defaults to `localhost:6060`. A warning is emitted at startup if the bind
address is non-loopback.

**Recommendations:**

- Never expose pprof or admin endpoints to untrusted networks.
- In container deployments, bind host ports to `127.0.0.1` (e.g.,
  `127.0.0.1:6060:6060`).
- The admin API (`/admin/api/*`) does not require authentication; restrict
  access at the network level.

## Kubernetes Integration

When Kubernetes control-plane components (kube-apiserver, k3s-server)
connect to Dovetail as their etcd backend over mTLS, configure:

- **kube-apiserver**: `--etcd-servers=https://...`, `--etcd-cafile`,
  `--etcd-certfile`, `--etcd-keyfile`.
- **k3s**: `--datastore-endpoint=https://...`, `--datastore-cafile`,
  `--datastore-certfile`, `--datastore-keyfile`.

See `docker-compose.k8s.yml` and `docker-compose.k3s.yml` for working
examples.

## Network Architecture

```
┌─────────────────┐       mTLS        ┌─────────────────┐
│  kube-apiserver │ ─────────────────▶ │    Dovetail     │
│     (client)    │                    │   :3379 (KV)    │
└─────────────────┘                    └─────────────────┘

┌─────────────────┐  writes forwarded  ┌─────────────────┐
│ Dovetail        │ ─────────────────▶ │ Dovetail leader │
│ (follower)      │  mTLS only if set  │  :50051 (peer)  │
└─────────────────┘                    └─────────────────┘
```

## Future Considerations

- **Separate intra-cluster CA**: currently the same CA signs both client and
  peer certificates. A dedicated peer CA can further limit blast radius.
- **CRL / OCSP**: certificate revocation checking is not yet implemented.
- **etcd Auth API**: the etcd authentication and authorization RPCs are not
  implemented; access control relies entirely on mTLS identity.
