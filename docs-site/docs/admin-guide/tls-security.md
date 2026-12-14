---
sidebar_position: 4
title: TLS & Security
---

# TLS & Security

Dovetail supports industry-standard TLS to encrypt traffic between clients and the server. You can also use Mutual TLS (mTLS) to require clients to present a valid certificate for authentication.

## TLS Configuration Flags

The client listener uses TLS 1.2 or later when **both** `--cert-file` and `--key-file` are supplied. If either is absent, the listener does not enable TLS. For mTLS also set `--trusted-ca-file` and `--client-cert-auth`.

| Flag | Default | Description |
|:---|:---|:---|
| `--cert-file` | | Path to the TLS certificate file. |
| `--key-file` | | Path to the TLS private key file. |
| `--trusted-ca-file` | | Path to the CA certificate for client verification. |
| `--trusted-ca-key` | | Path to the trusted CA private key (PEM, PKCS8) used to issue intra-cluster peer certificates. |
| `--client-cert-auth` | `false` | Enable client certificate authentication (mTLS). |
| `--client-cert-expected-uri-san` | | Require this exact URI SAN in verified client certificates. |

## Deployment Modes

These examples assume an [initialized database](deployment.md#initialize-the-database) with its DSN in `/etc/dovetail/dsn`. The server certificate must cover the hostname clients use (`dovetail` here).

### Server TLS Only

This mode encrypts the connection but doesn't require client certificates.

```bash
dovetail \
  --postgres-dsn-file=/etc/dovetail/dsn \
  --cert-file=/etc/dovetail/pki/server.crt \
  --key-file=/etc/dovetail/pki/server.key
```

Clients connect using the CA certificate to verify the server.

```bash
etcdctl --endpoints=https://dovetail:3379 --cacert=/path/to/ca.crt get /key
```

### Mutual TLS (mTLS)

This mode requires both the server and the client to present certificates signed by a trusted CA.

```bash
dovetail \
  --postgres-dsn-file=/etc/dovetail/dsn \
  --cert-file=/etc/dovetail/pki/server.crt \
  --key-file=/etc/dovetail/pki/server.key \
  --trusted-ca-file=/etc/dovetail/pki/ca.crt \
  --client-cert-auth
```

Clients must provide their certificate and key to connect.

```bash
etcdctl \
  --endpoints=https://dovetail:3379 \
  --cacert=/path/to/ca.crt \
  --cert=/path/to/client.crt \
  --key=/path/to/client.key \
  get /key
```

### Restrict Clients by URI SAN

To admit only clients with a specific URI identity, set
`--client-cert-expected-uri-san` in addition to the normal mTLS flags:

```bash
dovetail \
  --postgres-dsn-file=/etc/dovetail/dsn \
  --cert-file=/etc/dovetail/pki/server.crt \
  --key-file=/etc/dovetail/pki/server.key \
  --trusted-ca-file=/etc/dovetail/pki/ca.crt \
  --client-cert-auth \
  --client-cert-expected-uri-san=spiffe://example.org/ns/default/sa/dovetail
```

The option is disabled by default. When set, Dovetail first performs normal
client certificate verification and then requires an exact, case-sensitive
match in a URI SAN on the verified leaf certificate. DNS SANs, common names,
and SANs on intermediate certificates do not satisfy the requirement. This
check applies to the client port only, not to the internal `--grpc-address`
listener (see [Intra-Cluster TLS](#intra-cluster-tls)).

The URI must be an absolute ASCII URI, such as a SPIFFE ID. The current
`dovetail-ctl tls create-client-cert` command does not add URI SANs; use a
client certificate issued by an external PKI when enabling this restriction.

## Intra-Cluster TLS

The `--grpc-address` flag sets the internal listener between Dovetail
instances. Followers send writes to the leader on this address. Besides the
internal revision service, this listener also serves the etcd KV, Lease, and
Watch APIs. It defaults to `127.0.0.1:50051`, reachable only within the same network namespace. With more than one instance, set it on each one to a unique `host:port`
the other instances can reach.

This listener uses mutual TLS only when both `--client-cert-auth` and
`--trusted-ca-key` are set. Dovetail then issues itself a short-lived peer
certificate from the trusted CA, so you do not have to create one per
instance. In every other case the listener is plain text with no
authentication, even if `--cert-file` and `--key-file` are set.

`--client-cert-expected-uri-san` is checked only on the client port
(`--port`). Peer mTLS verifies client certificates against the trusted CA without requiring a specific URI.

Because of this, only let other Dovetail instances reach port 50051. Block it
from everything else with a firewall or Kubernetes network policy.

### Local Compose stacks

`docker-compose.dovetail.yml` and `docker-compose.multi.yml` require mTLS on the client and peer ports. Their PostgreSQL DSNs use `sslmode=disable`. Both mount `./certs` read-only, including the CA private key for peer issuance. From a repository checkout with Make and Go 1.27.2 or later, run `make _e2e-certs` or use the [local certificate commands](security.md#mutual-tls-mtls). The Make target skips generation if `ca.crt` exists. Include `dovetail-server` for the single instance and `dovetail-1,dovetail-2` for the two-instance stack in the server DNS SANs.

The single-instance stack includes a `fencing-init` service. The multi-instance stack requires an explicit offline initialization for a new database. Run only one stack at a time. With both Dovetail instances and all other writers stopped:

```bash
docker compose -f docker-compose.multi.yml up -d --wait postgres
docker compose -f docker-compose.multi.yml run --rm --build \
  -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn --entrypoint /dovetail-ctl \
  dovetail-1 db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"
docker compose -f docker-compose.multi.yml up -d --build
```

## Generating Certificates

Run these commands on a trusted machine with write access to a new output directory. Protect `ca.key`; clients need only their own key, certificate and the CA certificate. The environment variable works around the [CLI registration conflict](../developer-guide/dovetail-ctl.md#installation).

### 1. Generate a CA

```bash
umask 077
mkdir -p /etc/dovetail/pki
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
dovetail-ctl tls create-ca --output-dir=/etc/dovetail/pki
```

Additional options:

| Flag | Default | Description |
|:---|:---|:---|
| `--ca-name` | `dovetail-ca` | Common Name for the CA certificate. |
| `--organization` | `Dovetail` | Organization name. |
| `--country` | `US` | Country code. |
| `--valid-days` | `3650` | Certificate validity in days (default 10 years). |

### 2. Generate a Server Certificate

```bash
dovetail-ctl tls create-server-cert \
  --ca-file=/etc/dovetail/pki/ca.crt \
  --ca-key-file=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki \
  --hostnames=dovetail,dovetail.example.com,localhost
```

Additional options:

| Flag | Default | Description |
|:---|:---|:---|
| `--server-name` | `dovetail-server` | Common Name for the server certificate. |
| `--hostnames` | `localhost,dovetail` | DNS SANs for the certificate. |
| `--ips` | `127.0.0.1,::1` | IP SANs for the certificate. |
| `--valid-days` | `365` | Certificate validity in days. |

### 3. Generate a Client Certificate

```bash
dovetail-ctl tls create-client-cert \
  --ca-file=/etc/dovetail/pki/ca.crt \
  --ca-key-file=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki \
  --client-name=client
```

Additional options:

| Flag | Default | Description |
|:---|:---|:---|
| `--client-name` | `dovetail-client` | Common Name for the client certificate (also used in output filenames). |
| `--organization` | `Dovetail Client` | Organization name. |
| `--valid-days` | `365` | Certificate validity in days. |

## Certificate Rotation

For leaf certificates, issue replacements with the existing CA, install the new files and restart Dovetail to load the server certificate. Update mTLS clients before their certificates expire. Plan for reconnects during restarts.

For a CA change, coordinate server and client trust updates. The client-facing listener can load multiple CA certificates from a PEM bundle, but the peer issuer reads the **first** certificate from `--trusted-ca-file` and needs its matching PKCS8 key. Do not assume that adding a second CA to the bundle is sufficient for a rolling peer CA change.

## PostgreSQL Security

Secure the connection between Dovetail and your database using SSL parameters in the DSN.

| Parameter | Description |
|:---|:---|
| `sslmode` | SSL mode: `disable`, `require`, `verify-ca`, or `verify-full`. |
| `sslrootcert` | Path to the database CA certificate. |
| `sslcert` | Path to the client certificate for database auth. |
| `sslkey` | Path to the client private key for database auth. |

Example DSN with full verification:

```
postgres://user:pass@db.internal:5432/dovetail?sslmode=verify-full&sslrootcert=/etc/dovetail/db-ca.crt
```
