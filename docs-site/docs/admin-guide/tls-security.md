---
sidebar_position: 4
title: TLS & Security
---

# TLS & Security

Dovetail supports industry-standard TLS to encrypt traffic between clients and the server. You can also use Mutual TLS (mTLS) to require clients to present a valid certificate for authentication.

## TLS Configuration Flags

Use these flags to configure TLS on the Dovetail server.

| Flag | Default | Description |
|:---|:---|:---|
| `--cert-file` | | Path to the TLS certificate file. |
| `--key-file` | | Path to the TLS private key file. |
| `--trusted-ca-file` | | Path to the CA certificate for client verification. |
| `--trusted-ca-key` | | Path to the trusted CA private key (PEM, PKCS8) used to issue intra-cluster peer certificates. |
| `--client-cert-auth` | `false` | Enable client certificate authentication (mTLS). |
| `--client-cert-expected-uri-san` | | Require this exact URI SAN in verified client certificates. |

## Deployment Modes

### Server TLS Only

This mode encrypts the connection but doesn't require client certificates.

```bash
dovetail \
  --postgres-dsn="..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key
```

Clients connect using the CA certificate to verify the server.

```bash
etcdctl --endpoints=https://dovetail:3379 --cacert=/path/to/ca.crt get /key
```

### Mutual TLS (mTLS)

This mode requires both the server and the client to present certificates signed by a trusted CA.

```bash
dovetail \
  --postgres-dsn="..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --trusted-ca-file=/etc/dovetail/ca.crt \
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
  --postgres-dsn="..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --trusted-ca-file=/etc/dovetail/ca.crt \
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
Watch APIs. It defaults to `127.0.0.1:50051`, which only works for a single
instance. With more than one instance, set it on each one to a `host:port`
the other instances can reach.

This listener uses mutual TLS only when both `--client-cert-auth` and
`--trusted-ca-key` are set. Dovetail then issues itself a short-lived peer
certificate from the trusted CA, so you do not have to create one per
instance. In every other case the listener is plain text with no
authentication, even if `--cert-file` and `--key-file` are set.

`--client-cert-expected-uri-san` is checked only on the client port
(`--port`). The internal listener accepts any certificate signed by the
trusted CA.

Because of this, only let other Dovetail instances reach port 50051. Block it
from everything else with a firewall or Kubernetes network policy.

The shipped `docker-compose.dovetail.yml` and `docker-compose.multi.yml`
stacks are configured to require mTLS end-to-end. Generate the required
material with `dovetail-ctl tls create-ca` / `create-server-cert` /
`create-client-cert` into a local `./certs` directory before bringing them
up; both compose files mount that directory read-only into the containers.

## Generating Certificates

You can use `dovetail-ctl` to manage your Public Key Infrastructure (PKI).

### 1. Generate a CA

```bash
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
  --hostnames=dovetail.example.com,localhost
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
  --client-name=my-client
```

Additional options:

| Flag | Default | Description |
|:---|:---|:---|
| `--client-name` | `dovetail-client` | Common Name for the client certificate (also used in output filenames). |
| `--organization` | `Dovetail Client` | Organization name. |
| `--valid-days` | `365` | Certificate validity in days. |

## Certificate Rotation

### Standard Rotation Process

1.  **Generate new certificates** using the existing CA.
2.  **Deploy the certificates** to your Dovetail instances.
3.  **Perform a rolling restart** of the Dovetail instances.
4.  **Update clients** if you're using mTLS.

### Zero-Downtime Rotation

Follow these steps to rotate certificates without dropping mTLS connections.

1.  **Update the CA**: Add the new CA certificate to the `--trusted-ca-file` so Dovetail accepts both old and new certificates.
2.  **Restart Dovetail**: Perform a rolling restart of all instances.
3.  **Update Clients**: Switch your clients to use certificates signed by the new CA.
4.  **Cleanup**: Once all clients are updated, remove the old CA certificate from `--trusted-ca-file`.
5.  **Final Restart**: Perform another rolling restart of Dovetail instances.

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
