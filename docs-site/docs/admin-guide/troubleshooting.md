---
sidebar_position: 10
title: Troubleshooting
---

# Troubleshooting Guide

This guide helps you diagnose and resolve common issues with Dovetail.

## Connection Issues

### Connection Refused

**Symptom**: `Error: dial tcp 127.0.0.1:3379: connect: connection refused`

| Cause | Solution |
|:---|:---|
| Dovetail is not running | Start the process: `systemctl start dovetail` |
| Wrong port | Verify the `--port` flag in your configuration. |
| Firewall blocking traffic | Check your firewall rules with `iptables -L`. |
| Binding to wrong interface | Check that Dovetail is listening on the correct IP. |

### TLS and Certificate Errors

**Symptom**: `Error: transport: authentication handshake failed: x509: certificate ...`

| Cause | Solution |
|:---|:---|
| Certificate expired | Generate and deploy new certificates. |
| Wrong CA | Check that the client uses the correct `--cacert`. |
| Hostname mismatch | Check that the certificate SAN includes the server's hostname. |
| Missing client cert | Provide `--cert` and `--key` if mTLS is enabled. |

### PostgreSQL Connection Failed

**Symptom**: Dovetail exits at startup with `Error: failed to create postgres backend: ...`. The rest of the message names the cause, such as a failed host lookup or a password error. For example: `failed to create postgres backend: failed to prewarm write pool: ...`

| Cause | Solution |
|:---|:---|
| Database is down | Start PostgreSQL. |
| Incorrect DSN | Verify the `--postgres-dsn` format and credentials. |
| Network isolation | Check that the Dovetail host can reach the database host. |
| SSL mismatch | Add `sslmode=require` to your DSN if the database requires SSL. |

## Performance Issues

### Slow Read Operations

**Symptom**: Range queries or gets taking more than 1 second.

| Cause | Solution |
|:---|:---|
| Large result sets | Use limits in your queries to reduce the data returned. |
| Missing database indexes | Run `EXPLAIN ANALYZE` on the PostgreSQL query. |
| High database load | Scale your PostgreSQL instance or optimize queries. |

### Slow Write Operations

**Symptom**: Put operations taking more than 500ms.

| Cause | Solution |
|:---|:---|
| Disk I/O bottleneck | Make sure PostgreSQL is on SSDs. |
| Connection pool empty | Raise `--postgres-max-connections`, or set the pool flags such as `--write-pool-max-conns`. Pool settings in the DSN are ignored. See the [Configuration Reference](configuration.md). |

### Watch Lag

**Symptom**: Clients receive watch events with a noticeable delay.

| Cause | Solution |
|:---|:---|
| Watermark not advancing | Check for stuck range commits in the database. |
| Slow client | The watcher client isn't reading events fast enough. |
| Overloaded workers | Check if the broadcaster goroutines are saturated. |

## Data Issues

### ErrCompacted

**Symptom**: `rpc error: code = OutOfRange desc = required revision has been compacted`

This happens when you request a revision that has been removed during a compaction.
*   **Solution**: Use a more recent revision, or keep more history by raising `--compaction-gap` (default 100,000 revisions).

### Key Not Found

**Symptom**: A Get request returns no result for a key you expect to exist.

*   **Wrong DSN**: Verify that the Dovetail instance is using the correct `--postgres-dsn`.
*   **Expired Lease**: Check if the key was attached to a lease that expired.
*   **Old Revision**: Make sure you aren't reading from an old revision where the key didn't exist yet.

## Resource Issues

### Out of Memory (OOM)

**Symptom**: The Dovetail process is killed by the operating system.

*   **Increase Limits**: Give the container or instance more RAM.
*   **Check Leaks**: Use `pprof` to analyze heap usage and find potential leaks.

### High CPU Usage

**Symptom**: CPU usage is consistently near 100%.

*   **Scale Out**: Deploy more Dovetail instances to handle high request rates.
*   **Optimize**: Identify expensive queries or high GC pressure using CPU profiles.

## Startup Issues

### Port Already in Use

**Symptom**: `Error: listen tcp :3379: bind: address already in use`

Another process is already using the port.
*   **Solution**: Find the process with `lsof -i :3379` or change Dovetail's port with `--port=3380`.

### Revision Fencing Not Initialized

**Symptom**: Startup fails with `revision fencing startup requires offline initialization with dovetail-ctl db fencing-init --confirm-offline`.

Dovetail will not start until the database has been set up for revision fencing. This applies to new, empty databases too.
*   **Solution**: Stop all Dovetail instances, then run:

    ```bash
    GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init --dsn="..." --confirm-offline
    ```

    See [Revision Fencing](../operations/revision-fencing.md#offline-initialization).

## Debugging Techniques

### Enable Debug Logging
You can toggle logging verbosity between INFO and DEBUG while the server is running.

```bash
# Toggle between INFO and DEBUG
kill -USR1 $(pidof dovetail)
```

### Trigger Compaction
You usually don't need to. Dovetail compacts on its own in the background (see [Maintenance](maintenance.md#compaction)). To compact up to a revision now, use `etcdctl`:

```bash
etcdctl compact <revision>
```

Don't send `SIGUSR2` to Dovetail. It has no handler for that signal, so the process exits.

### Capture Diagnostics
If you need to report an issue, capture these diagnostics:

```bash
# CPU profile
curl -o cpu.pprof 'http://localhost:6060/debug/pprof/profile?seconds=30'

# Heap profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap

# Goroutine dump
curl -o goroutines.txt 'http://localhost:6060/debug/pprof/goroutine?debug=2'
```

## Common Error Messages

| Error | Meaning |
|:---|:---|
| `context deadline exceeded` | The operation took too long. Check database performance. |
| `rpc error: code = Unavailable` | The server is down or unreachable. |
| `etcdserver: range response exceeds maximum size of N bytes` | A Range response is larger than `--max-range-response-bytes`. Use a limit or a smaller range, or raise the flag. |
| `revision-fenced restore requires offline maintenance with all writers stopped` | You tried to restore through a running server. Stop Dovetail and restore with `dovetail-ctl snapshot restore --dsn ... --confirm-offline`. See [Backup & Recovery](backup-recovery.md#restoring-a-snapshot). |
| `watch request backlog during fragmented revision` | A watch stream sent too many requests while a fragmented revision was being sent. The stream is closed; the client should reconnect. |
| `watch revision exceeds maximum unfragmented response size; recreate with fragment enabled` | One revision has too many events for a single watch response. Recreate the watch with fragmenting turned on. |
| `too many retries due to write conflicts` | A lease request kept conflicting with other writes. Retry it. |
| Repeated `pgNotifier: failed to LISTEN` / `pg_notify` warnings | The Postgres-wire backend does not support `LISTEN` / `NOTIFY`. Set `--notify-mode=poll` (env `DOVETAIL_NOTIFY_MODE=poll`) to suppress the warnings and use the polling fallback. See [PostgreSQL > Optional Features and Fallbacks](postgresql.md#optional-features-and-fallbacks). |

## Getting Help

If you can't resolve an issue:
1.  Check the logs for detailed error messages.
2.  Capture pprof profiles during the period of failure.
3.  File an issue on GitHub with your Dovetail and PostgreSQL versions, your configuration (redacting secrets), and steps to reproduce the problem.
