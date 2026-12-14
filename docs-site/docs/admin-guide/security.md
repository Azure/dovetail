# Security Hardening Guide

This guide covers recommended security measures for production Dovetail
deployments.

## Mutual TLS (mTLS)

First [initialize the database](deployment.md#initialize-the-database) and put its DSN in `/etc/dovetail/dsn`. Enable mutual TLS for clients of the etcd-compatible API, including Kubernetes control-plane components:

```bash
dovetail \
  --postgres-dsn-file=/etc/dovetail/dsn \
  --cert-file=/etc/dovetail/certs/server.crt \
  --key-file=/etc/dovetail/certs/server.key \
  --trusted-ca-file=/etc/dovetail/certs/ca.crt \
  --client-cert-auth
```

With all four TLS options set:

- The TLS listener requires clients to present a certificate signed by the
  trusted CA.
- A gRPC interceptor rejects requests that lack a verified peer certificate
  (defense-in-depth).

Dovetail warns at startup if `--client-cert-auth` is disabled. Supply both server certificate and key: the flag alone does not enable a TLS listener.

These checks apply to the client port (`--port`). The internal listener
between instances works differently; see below.

For a local Compose environment, generate certificates in a fresh directory using `dovetail-ctl`. The command above instead expects the files installed under `/etc/dovetail/certs`.

```bash
umask 077
mkdir -p ./certs
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
dovetail-ctl tls create-ca --output-dir=./certs
dovetail-ctl tls create-server-cert --output-dir=./certs \
  --ca-file=./certs/ca.crt --ca-key-file=./certs/ca.key \
  --hostnames=localhost,dovetail,dovetail-server,dovetail-1,dovetail-2
dovetail-ctl tls create-client-cert --client-name=client --output-dir=./certs \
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
- `--client-cert-expected-uri-san` is not checked here. It verifies the client certificate against the trusted CA without requiring a particular peer identity.

Only let other Dovetail instances reach this port. Block it from everything
else with a firewall or network policy.

## Restore

The running server rejects online restore requests with `revision-fenced
restore requires offline maintenance with all writers stopped`. Restores are
offline only. Stop every Dovetail process and all other writers. Set `DOVETAIL_POSTGRES_DSN` to the target database. Use `--force` only when replacing existing data:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  dovetail-ctl snapshot restore snapshot.db --dsn="$DOVETAIL_POSTGRES_DSN" --force --confirm-offline
```

See [Revision Fencing](../operations/revision-fencing.md) for why `dovetail-ctl` needs that environment variable.

## Debug / Admin Endpoints

The pprof and admin dashboard listener (`--pprof-address`, `--pprof-port`)
defaults to `localhost:6060`. A warning is emitted at startup if the bind
address is non-loopback.

**Recommendations:**

- Never expose pprof or admin endpoints to untrusted networks.
- In container deployments, bind host ports to `127.0.0.1` (e.g.,
  `127.0.0.1:6060:6060`) and restrict access on the container network. The quickstart publishes `6060:6060` on all host interfaces by default.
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

## Access control limits

- **Peer certificates**: the peer issuer uses the client trust configuration. Protect the signing key on every instance that uses it.
- **CRL / OCSP**: certificate revocation checking is not yet implemented.
- **etcd Auth API**: the etcd authentication and authorization RPCs are not
  registered. mTLS authenticates clients but does not grant per-key permissions. Restrict network access and separate independent stores.
