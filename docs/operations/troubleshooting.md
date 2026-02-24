# Troubleshooting

This guide covers common issues and their solutions.

## Connection Issues

### Connection Refused

**Symptom:**
```
Error: dial tcp 127.0.0.1:3379: connect: connection refused
```

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| Dovetail not running | Start Dovetail: `systemctl start dovetail` |
| Wrong port | Verify port: `--port` flag or check configuration |
| Firewall blocking | Check firewall rules: `iptables -L` |
| Binding to wrong interface | Check bind address (default: all interfaces) |

**Diagnosis:**
```bash
# Check if Dovetail is running
ps aux | grep dovetail

# Check listening ports
netstat -tlnp | grep 3379
ss -tlnp | grep 3379

# Check Docker container
docker ps | grep dovetail
docker logs dovetail
```

### TLS/Certificate Errors

**Symptom:**
```
Error: transport: authentication handshake failed: x509: certificate
```

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| Certificate expired | Generate new certificates |
| Wrong CA | Use correct `--cacert` on client |
| Hostname mismatch | Ensure certificate SAN includes server hostname |
| Missing client cert (mTLS) | Provide `--cert` and `--key` on client |

**Diagnosis:**
```bash
# Check certificate expiration
openssl x509 -in server.crt -noout -dates

# Check certificate SANs
openssl x509 -in server.crt -noout -text | grep -A1 "Subject Alternative Name"

# Test TLS connection
openssl s_client -connect localhost:3379 -CAfile ca.crt
```

### PostgreSQL Connection Failed

**Symptom:**
```
Error: failed to connect to postgres: dial tcp: lookup postgres: no such host
```

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| PostgreSQL not running | Start PostgreSQL |
| Wrong DSN | Verify `--postgres-dsn` format |
| Network issue | Check connectivity to PostgreSQL host |
| Authentication failed | Verify username/password |
| SSL required | Add `sslmode=require` to DSN |

**Diagnosis:**
```bash
# Test PostgreSQL connectivity
pg_isready -h localhost -p 5432

# Test connection with psql
psql "postgres://user:pass@host:5432/dovetail?sslmode=disable"

# Check PostgreSQL logs
tail -f /var/log/postgresql/postgresql-15-main.log
```

## Performance Issues

### Slow Read Operations

**Symptom:** Range queries taking more than 1 second

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| Cold cache | Allow cache to warm up |
| Large result set | Add limit to queries |
| Missing indexes | Check PostgreSQL EXPLAIN |
| High database load | Scale PostgreSQL resources |

**Diagnosis:**
```bash
# Check slow queries in logs
grep "slow operation" /var/log/dovetail/server.log

# Analyze query in PostgreSQL
EXPLAIN ANALYZE SELECT * FROM kv_events WHERE revision > 1000000 LIMIT 100;

# Check cache hit rate (via pprof or metrics)
```

### Slow Write Operations

**Symptom:** Put operations taking more than 500ms

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| PostgreSQL bottleneck | Increase `shared_buffers`, use SSD |
| Synchronous commit | Disable with `synchronous_commit=off` |
| Connection pool exhausted | Increase pool size |
| Large values | Consider value size limits |

**Diagnosis:**
```bash
# Check PostgreSQL activity
SELECT pid, state, query, now() - query_start as duration
FROM pg_stat_activity
WHERE state != 'idle';

# Check for locks
SELECT * FROM pg_locks WHERE NOT granted;

# Check write executor metrics
curl http://localhost:6060/debug/pprof/goroutine?debug=2
```

### Watch Lag

**Symptom:** Watch events delayed

**Causes and Solutions:**

| Cause | Solution |
|-------|----------|
| Watermark not advancing | Check for stuck range commits |
| Slow watcher client | Client not reading fast enough |
| Pattern worker overloaded | Check broadcaster goroutines |

**Diagnosis:**
```bash
# Check watermark status in database
psql -c "SELECT * FROM revision_watermark;"

# Check RevisionSequencer state via debug logs
# Enable debug logging and look for:
#   - "Watermark advanced" messages showing watermark progression
#   - "Cleaned up stale revision ranges" for abandoned ranges
#   - RevisionSequencer stats via pprof or metrics endpoint

# Check goroutine count for stuck workers
curl http://localhost:6060/debug/pprof/goroutine?debug=2 | head -20

# Note: Range tracking is now in-memory via RevisionSequencer.
# Stuck ranges are cleaned up automatically after 30s timeout.
```

## Data Issues

### ErrCompacted

**Symptom:**
```
Error: rpc error: code = OutOfRange desc = required revision has been compacted
```

**Cause:** Requested revision has been compacted.

**Solutions:**
1. Use a more recent revision
2. Increase compaction retention
3. For watches, restart from current revision

### Key Not Found

**Symptom:** Get returns empty result for existing key

**Possible Causes:**

| Cause | Solution |
|-------|----------|
| Key doesn't exist | Verify key spelling/encoding |
| Wrong namespace | Check Dovetail `--namespace` |
| Lease expired | Key was deleted with lease |
| Read at old revision | Use current revision |

**Diagnosis:**
```bash
# Check key exists
etcdctl get /your/key --print-value-only

# Check with specific revision
etcdctl get /your/key --rev=<revision>

# List keys with prefix
etcdctl get --prefix /your/ --keys-only
```

### Inconsistent Reads

**Symptom:** Read returns different values than expected

**Possible Causes:**

| Cause | Solution |
|-------|----------|
| Reading stale snapshot | Check SafeRevision |
| Concurrent writes | Use transactions for consistency |
| Lease expired between read/write | Re-check lease status |

## Resource Issues

### Out of Memory

**Symptom:** Dovetail process killed (OOM)

**Solutions:**
1. Increase container/instance memory
2. Limit cache memory: `--cache-memory-size`
3. Reduce batch sizes
4. Check for memory leaks via pprof

**Diagnosis:**
```bash
# Check memory usage
ps aux | grep dovetail
cat /proc/$(pidof dovetail)/status | grep Vm

# Check for memory issues in pprof
go tool pprof http://localhost:6060/debug/pprof/heap
```

### High CPU Usage

**Symptom:** CPU consistently at 100%

**Possible Causes:**

| Cause | Solution |
|-------|----------|
| High request rate | Scale horizontally |
| Inefficient queries | Optimize queries |
| GC pressure | Increase `GOGC` |

**Diagnosis:**
```bash
# CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30

# Check goroutine count
curl http://localhost:6060/debug/pprof/goroutine?debug=1 | head -5
```

### Disk Full

**Symptom:** Write failures, cache errors

**Solutions:**
1. Run compaction to remove old data
2. Vacuum PostgreSQL
3. Clean old cache segments
4. Increase disk space

**Diagnosis:**
```bash
# Check disk usage
df -h

# Check PostgreSQL table sizes
psql -c "SELECT relname, pg_size_pretty(pg_total_relation_size(relid))
         FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC;"

# Check cache directory
du -sh /var/lib/dovetail/cache/*
```

## Startup Issues

### Invalid Namespace

**Symptom:**
```
Error: invalid namespace 'my_ns': namespace must contain only letters, numbers, and hyphens
```

**Solution:** Use valid namespace format (letters, numbers, hyphens only).

Valid: `my-namespace`, `prod`, `cluster-1`
Invalid: `my_namespace`, `my.ns`, `ns:1`

### Schema Migration Failed

**Symptom:** Startup fails with schema error

**Solutions:**
1. Check PostgreSQL user has CREATE privileges
2. Verify database exists
3. Check PostgreSQL logs for errors

### Port Already in Use

**Symptom:**
```
Error: listen tcp :3379: bind: address already in use
```

**Solutions:**
1. Check for other processes: `lsof -i :3379`
2. Use different port: `--port=3380`
3. Kill conflicting process

## Debugging Techniques

### Enable Debug Logging

```bash
# Set debug level at startup
LOG_LEVEL=DEBUG dovetail ...

# Change level at runtime
kill -USR1 $(pidof dovetail)  # Increase verbosity
kill -USR2 $(pidof dovetail)  # Decrease verbosity
```

### Capture pprof Profiles

```bash
# CPU profile
curl -o cpu.pprof 'http://localhost:6060/debug/pprof/profile?seconds=30'

# Heap profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap

# Goroutine dump
curl -o goroutine.txt 'http://localhost:6060/debug/pprof/goroutine?debug=2'

# Block profile
curl -o block.pprof http://localhost:6060/debug/pprof/block

# Analyze
go tool pprof cpu.pprof
```

### PostgreSQL Debugging

```sql
-- Check active queries
SELECT pid, state, query, now() - query_start as duration
FROM pg_stat_activity
WHERE datname = 'dovetail' AND state != 'idle';

-- Check locks
SELECT l.*, a.query
FROM pg_locks l
JOIN pg_stat_activity a ON l.pid = a.pid
WHERE NOT l.granted;

-- Enable query logging
ALTER SYSTEM SET log_min_duration_statement = '100ms';
SELECT pg_reload_conf();
```

### etcdctl Debugging

```bash
# Verbose output
etcdctl --debug get /key

# Check endpoint status
etcdctl endpoint status --write-out=table

# Check cluster health
etcdctl endpoint health --cluster
```

## Common Error Messages

| Error | Meaning | Solution |
|-------|---------|----------|
| `context deadline exceeded` | Operation timeout | Check PostgreSQL performance |
| `rpc error: code = Unavailable` | Server unavailable | Check Dovetail status |
| `rpc error: code = OutOfRange` | Revision compacted | Use newer revision |
| `transport: Error while dialing` | Connection failed | Check network/TLS |
| `too many requests` | Rate limited | Reduce request rate |

## Getting Help

If you can't resolve an issue:

1. **Check logs** for detailed error messages
2. **Capture diagnostics**: pprof profiles, PostgreSQL logs
3. **Reproduce** in a test environment if possible
4. **File an issue** with:
   - Dovetail version
   - PostgreSQL version
   - Configuration (redact secrets)
   - Steps to reproduce
   - Relevant logs and profiles

## Next Steps

- [Monitoring](monitoring.md) - Set up observability
- [Configuration](configuration.md) - Review settings
- [PostgreSQL Requirements](postgresql.md) - Database tuning
