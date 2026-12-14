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
| Dovetail is not running | Check startup logs. For a systemd installation, use `systemctl status dovetail`. |
| Wrong port | Verify the `--port` flag in your configuration. |
| Firewall blocking traffic | Check your firewall rules with `iptables -L`. |
| Wrong listener | The public listener binds `:3379` by default. Check container port publishing or Service routing. `--grpc-address` sets the internal peer listener, not the public address. |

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
| Incorrect DSN | Check the [DSN or DSN file](configuration.md#required-flags), credentials, database, and role's `search_path`. Unset conflicting environment variables. |
| Network isolation | Check that the Dovetail host can reach the database host. |
| SSL mismatch | Add `sslmode=require` to your DSN if the database requires SSL. |
| Connection slots exhausted | Compare `PostgreSQL connection pools resolved` in each instance's log with the server's usable capacity. Reserve up to two extra slots per instance on range-partitioned databases. |

If startup fails with `connection pool sizing failed`, review the per-instance [pool budget](postgresql.md#connection-pool-sizing). Explicit maxima do not rebalance other pools. The read envelope must cover watch and replay capacity plus eight connections of headroom.

## Performance Issues

### Slow Read Operations

**Symptom**: Range queries or gets taking more than 1 second.

| Cause | Solution |
|:---|:---|
| Large result sets | Use limits in your queries to reduce the data returned. |
| Missing database indexes | Run `EXPLAIN ANALYZE` on the PostgreSQL query. |
| High database load | Scale your PostgreSQL instance or optimize queries. |
| `DeadlineExceeded` | Compare the client deadline with `--range-request-timeout` (fallback `30s`) and `--range-request-max-timeout` (default uncapped). Check pool waits and [SQL statement timeouts](postgresql.md#statement-timeout). |

### Slow Write Operations

**Symptom**: Put operations taking more than 500ms.

| Cause | Solution |
|:---|:---|
| Disk I/O bottleneck | Make sure PostgreSQL is on SSDs. |
| Write pool saturated | Compare acquired connections with the write maximum and check database latency. Reduce concurrent batches or reallocate pool capacity within the [connection budget](configuration.md#connection-pool-flags). |
| Writes fail only on followers | Check that peers can reach the leader's advertised `--grpc-address` (default `127.0.0.1:50051`). Loopback cannot connect hosts. |

### Watch Lag

**Symptom**: Clients receive watch events with a noticeable delay.

| Cause | Solution |
|:---|:---|
| Watermark not advancing | Compare `revision.visible_revision` across instances during writes. Check leader changes, PostgreSQL latency, and revision recovery logs. |
| Slow client | Inspect `watch.blocked_watchers` and changes in `delivery_stalls` and stream failure counters. Check that the client continuously drains responses. |
| Replay delay | Check `replay_errors`, `replay_delivery_timeouts`, and pool pressure in the [admin metrics](monitoring.md#watch-metrics). |

## Data Issues

### ErrCompacted

**Symptom**: `rpc error: code = OutOfRange desc = etcdserver: mvcc: required revision has been compacted`

The requested history is no longer available, even if physical deletion is still pending. Read the current state again and resume watching from the returned revision plus one. Raising `--compaction-gap` (default 100,000 revisions) can retain more history for future automatic compactions. It cannot recover compacted history or prevent explicit compaction.

### Key Not Found

**Symptom**: A Get request returns no result for a key you expect to exist.

*   **Wrong DSN**: Verify that the Dovetail instance is using the correct `--postgres-dsn`.
*   **Expired Lease**: Check if the key was attached to a lease that expired.
*   **Old Revision**: Make sure you aren't reading from an old revision where the key didn't exist yet.

## Resource Issues

### Out of Memory (OOM)

**Symptom**: The Dovetail process is killed by the operating system.

*   **Check runtime sizing**: The automatic soft memory limit has a 6 GiB floor. In small containers or on a shared host, set `--mem-limit` explicitly in bytes with headroom for other memory use. Review [runtime tuning](configuration.md#runtime-tuning-flags).
*   **Check Leaks**: Use `pprof` to analyze heap usage and find potential leaks.

### High CPU Usage

**Symptom**: CPU usage is consistently near 100%.

*   **Profile the process**: Look for expensive handlers, watch fan-out, or high GC pressure in a CPU profile. Check PostgreSQL separately for expensive queries.
*   **Check the leader**: Followers forward mutations to the leader. Adding instances does not add independent write executors on the leader.

## Startup Issues

### Port Already in Use

**Symptom**: `listen tcp :3379: bind: address already in use`

Another process is already using the port.
*   **Solution**: Find the process with `lsof -i :3379` or change Dovetail's port with `--port=3380`.

For `listen for fenced revision RPCs`, check `--grpc-address`. If only the dashboard or profiling is unavailable, look for `pprof server error` and check `--pprof-address` and `--pprof-port`. A bind failure on this separate listener does not stop the public server.

### Revision Fencing Not Initialized

**Symptom**: Startup fails with `revision fencing startup requires offline initialization with dovetail-ctl db fencing-init --confirm-offline`.

This message wraps the fencing startup check. Read the underlying error and verify the database, schema, permissions, and connectivity first. New, empty databases also require initialization.
*   **Solution for an uninitialized schema**: Stop all writers and Dovetail instances using it, then run:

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
You usually don't need to. Dovetail compacts on its own in the background (see [Maintenance](maintenance.md#compaction-management)). To compact up to a chosen revision now, use `etcdctl`:

```bash
etcdctl --endpoints=localhost:3379 compact "${COMPACT_TO:?Set COMPACT_TO to the desired revision}"
```

`SIGUSR2` is not a Dovetail compaction trigger.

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
| `rpc error: code = Unavailable` | Check endpoint reachability, leader transitions, and forwarding errors. |
| `etcdserver: range response exceeds maximum size of N bytes` | A Range response is larger than `--max-range-response-bytes`. Use a limit or a smaller range, or raise the flag. |
| `revision-fenced restore requires offline maintenance with all writers stopped` | You tried to restore through a running server. Stop Dovetail and restore with `dovetail-ctl snapshot restore --dsn ... --confirm-offline`. See [Backup & Recovery](backup-recovery.md#restoring-a-snapshot). |
| `watch request backlog during fragmented revision` | A watch stream sent too many requests while a fragmented revision was being sent. The stream is closed; the client should reconnect. |
| `watch revision exceeds maximum unfragmented response size; recreate with fragment enabled` | One revision has too many events for a single watch response. Recreate the watch with fragmenting turned on. |
| `too many retries due to write conflicts` | A lease request kept conflicting with other writes. Retry it. |
| Repeated `pgNotifier: failed to LISTEN` / `pg_notify` warnings | Check connection errors, proxy session handling, and database support. If notifications are unavailable, use `--notify-mode=poll` or `DOVETAIL_NOTIFY_MODE=poll`. See [notification fallback](postgresql.md#optional-features-and-fallbacks). |

## Getting Help

If you can't resolve an issue:
1.  Check the logs for detailed error messages.
2.  Capture pprof profiles during the period of failure.
3.  File an issue on GitHub with your Dovetail and PostgreSQL versions, your configuration (redacting secrets), and steps to reproduce the problem.
