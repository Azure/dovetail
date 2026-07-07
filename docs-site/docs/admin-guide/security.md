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

## Intra-Cluster Peer Certificates

When running multiple Dovetail instances with `--client-cert-auth` and
`--trusted-ca-key`, each instance automatically issues itself a short-lived
peer certificate (RSA-2048, 24-hour lifetime, auto-renewed). This secures:

- The **RevisionService** gRPC listener (bound to `127.0.0.1:50051` by
  default).
- The **RemoteRevisionClient** dial from non-leader instances to the leader.

No manual per-node certificate provisioning is required.

## Restore RPC Hardening

The Restore RPC includes multiple safeguards:

| Protection | Behavior |
|---|---|
| Concurrent request rejection | Only one restore may execute at a time; concurrent callers receive `FailedPrecondition`. |
| Upload size cap | `--max-restore-bytes` (default 100 GiB) aborts uploads exceeding the limit with `ResourceExhausted`. |
| Isolated temp directory | Snapshot uploads are staged as a mode-0600 temp file created via the OS temp directory, then atomically applied. |

## RevisionService Rate Limiting

`AllocateRevisions` rejects requests for more than 1024 revisions in a single
call, preventing resource exhaustion from malformed or malicious clients.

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
└─────────────────┘                    └────────┬────────┘
                                                │ mTLS (peer cert)
                                       ┌────────▼────────┐
                                       │ RevisionService  │
                                       │ 127.0.0.1:50051  │
                                       └─────────────────┘
```

## Future Considerations

- **Separate intra-cluster CA**: currently the same CA signs both client and
  peer certificates. A dedicated peer CA can further limit blast radius.
- **CRL / OCSP**: certificate revocation checking is not yet implemented.
- **etcd Auth API**: the etcd authentication and authorization RPCs are not
  implemented; access control relies entirely on mTLS identity.
