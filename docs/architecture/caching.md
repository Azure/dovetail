# Caching

This document describes Dovetail's multi-layer caching architecture.

## Overview

Dovetail uses a two-layer caching strategy to reduce database load and improve read
performance. The in-memory **MemCache** provides nanosecond-latency access for hot
data, while the on-disk **DiskCache** (backed by Pebble, CockroachDB's LSM engine)
serves as a persistent second tier. Both layers are managed by a single
`CacheManager` in the server package.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Cache Architecture                               │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                     Read Request                                  │  │
│  └────────────────────────────┬──────────────────────────────────────┘  │
│                               │                                         │
│                               ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                   MemCache (in-memory)                            │  │
│  │                                                                   │  │
│  │  • 128 shards (configurable, must be power of 2)                  │  │
│  │  • LFU eviction with A/B page swap                                │  │
│  │  • Write-behind flush to DiskCache                                │  │
│  │  • Fastest access (~nanoseconds)                                  │  │
│  │  • Bounded by --cache-memory-size (default: 1 GB)                 │  │
│  └────────────────────────────┬──────────────────────────────────────┘  │
│                               │ miss                                    │
│                               ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                   DiskCache (Pebble LSM)                          │  │
│  │                                                                   │  │
│  │  • Pebble (CockroachDB LSM engine)                                │  │
│  │  • Configurable memtable, compaction, and block cache             │  │
│  │  • Fast access (~microseconds)                                    │  │
│  │  • Bounded by --cache-max-disk-usage (default: 10 GB)             │  │
│  │  • Can be disabled with --cache-disk-enabled=false                │  │
│  └────────────────────────────┬──────────────────────────────────────┘  │
│                               │ miss                                    │
│                               ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                     PostgreSQL                                    │  │
│  │                                                                   │  │
│  │  • Source of truth                                                │  │
│  │  • kv_events table                                                │  │
│  │  • Slowest access (~milliseconds)                                 │  │
│  └───────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

## MemCache (In-Memory Layer)

The MemCache is a sharded, write-behind in-memory cache that wraps the DiskCache.
Each shard uses an A/B page-swap design for lock-free reads during flush.

### Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                           MemCache                                       │
│                                                                          │
│  Shards (default 128, configurable via --cache-shard-count)              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐       ┌──────────┐            │
│  │ Shard 0  │  │ Shard 1  │  │ Shard 2  │  ...  │ Shard N  │            │
│  │          │  │          │  │          │       │          │            │
│  │ ┌──────┐ │  │ ┌──────┐ │  │ ┌──────┐ │       │ ┌──────┐ │            │
│  │ │Page A│ │  │ │Page A│ │  │ │Page A│ │       │ │Page A│ │            │
│  │ ├──────┤ │  │ ├──────┤ │  │ ├──────┤ │       │ ├──────┤ │            │
│  │ │Page B│ │  │ │Page B│ │  │ │Page B│ │       │ │Page B│ │            │
│  │ └──────┘ │  │ └──────┘ │  │ └──────┘ │       │ └──────┘ │            │
│  └──────────┘  └──────────┘  └──────────┘       └──────────┘            │
│                                                                          │
│  Key = event_id (int64)  →  shard = key & (shardCount - 1)              │
│                                                                          │
│  Flush Pool                                                              │
│  ┌───────────────────────────────────────────────────────────────────┐   │
│  │  4 Coordinators (scan shards every 10ms for dirty pages)          │   │
│  │  4 Workers (BatchSet dirty entries to DiskCache)                  │   │
│  │  Job queue capacity: 512                                          │   │
│  └───────────────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────┘
```

### Shard Design

Each `cacheShard` contains:

| Component | Description |
|-----------|-------------|
| `pages [2]*shardPage` | A/B page buffers — one active (receiving writes), one inactive (being flushed or serving stale reads) |
| `activeIdx atomic.Uint32` | Index (0 or 1) of the currently active page, swapped atomically |
| `mu sync.RWMutex` | Protects page access; held as write lock only during O(1) swap |
| `flushMu sync.Mutex` | Serializes swap operations on this shard |
| `dirty atomic.Bool` | True if the active page has unflushed writes |
| `memorySize atomic.Int64` | Byte count in the active page (triggers flush when threshold reached) |

Each `shardPage` contains a `map[int64]*cacheEntry` and an LRU list.

### A/B Page Swap (O(1) Lock Hold)

The `swapAndCollect()` method minimizes writer stalls:

1. **Acquire `flushMu`** — prevents concurrent swaps on this shard.
2. **Acquire `shard.mu` (write lock)** — swap `activeIdx` and install a fresh page at the old index. This is O(1).
3. **Release `shard.mu`** — writers resume immediately on the new active page.
4. **Walk old page outside lock** — collect entries for the flush workers and batch-decrement `memoryUsed`.
5. **Release `flushMu`**.

Readers (via `get()`) check **both** pages — active first, then inactive — so entries remain accessible during flush.

### Eviction

- **Policy**: LFU (Least Frequently Used) — access counters tracked per entry.
- **Trigger**: When `memoryUsed` exceeds `MaxMemoryBytes` (default 1 GB).
- **Scope**: Per-shard eviction from the active page's LRU/LFU list.

### Write-Behind Flush Pool

The flush pool asynchronously persists dirty MemCache pages to DiskCache:

- **4 coordinator goroutines** scan shard subsets every 10ms, looking for dirty shards whose `memorySize` exceeds the flush threshold (default 1 MB).
- **4 flush workers** consume jobs from a buffered channel (capacity 512) and call `DiskCache.BatchSet()`.
- Pebble serializes commits internally, so more than 4 workers provide diminishing returns.

### Value Copying

MemCache is configured with a `CopyValue` function (`append([]byte(nil), v...)`) that
copies byte slices on write. This allows callers to return serialization buffers to
pools after `Set()`/`BatchSet()` returns.

## DiskCache (Pebble Layer)

The DiskCache uses [Pebble](https://github.com/cockroachdb/pebble), CockroachDB's
LSM-tree storage engine, for persistent on-disk caching.

### Characteristics

| Property | Value |
|----------|-------|
| **Engine** | Pebble (LSM-tree) |
| **Key** | Event ID (int64, big-endian encoded) |
| **Value** | Serialized event bytes |
| **WAL** | Disabled (`DisableWAL: true`, all writes use `pebble.NoSync`) |
| **Max Disk** | Configurable via `--cache-max-disk-usage` (default: 10 GB) |
| **Block Cache** | Configurable via `--cache-disk-cache-size` (default: 256 MB) |

### Pebble Tuning

The following parameters control Pebble's internal behavior and are exposed as
CLI flags for production tuning:

| Parameter | Default | Flag | Description |
|-----------|---------|------|-------------|
| MemTable Size | 32 MB | `--cache-disk-memtable-size` | Bytes buffered in memory before flushing to L0 |
| MemTable Stop Writes | 4 | `--cache-disk-memtable-stop-writes-threshold` | Max memtables before write stall (must be ≥ 2) |
| Max Concurrent Compactions | 2 | `--cache-disk-max-concurrent-compactions` | Parallel compaction goroutines |
| L0 Compaction Threshold | 8 | `--cache-disk-l0-compaction-threshold` | L0 file count triggering compaction |
| L0 Stop Writes Threshold | 24 | `--cache-disk-l0-stop-writes-threshold` | L0 file count triggering write stall (default: L0CompactionThreshold × 3) |
| Block Cache Size | 256 MB | `--cache-disk-cache-size` | In-memory block cache for SSTable reads |

> **Why MemTableStopWritesThreshold = 4?** Pebble defaults to 2 (1 active + 1 frozen),
> which causes write stalls when flush workers cannot drain the frozen memtable fast
> enough. Setting to 4 allows 1 active + 3 queued memtables, matching the AdminStore
> configuration.

### Disk Usage Enforcement

A background goroutine checks disk usage every minute. When usage exceeds
`--cache-max-disk-usage`, it evicts the oldest entries (by revision key order)
until usage drops below 80% of the limit.

### Disabling Disk Cache

Set `--cache-disk-enabled=false` to replace Pebble with a no-op backing store.
MemCache still operates normally but entries are lost on restart. This is useful for:

- Environments where disk I/O is expensive or unavailable
- Testing and development
- Deployments where the working set fits entirely in memory

When disabled, a `noOpCache` is used as the backing store — it discards all writes
and returns `ErrKeyNotFound` for all reads.

## Cache Population

### Write Path

Events are cached asynchronously after transaction commit via the cache write channel:

```
┌─────────────┐     ┌─────────────┐     ┌──────────────┐
│ Transaction │────►│   Commit    │────►│  Cache Write  │
│   Commit    │     │  Success    │     │   Channel     │
└─────────────┘     └─────────────┘     └──────┬───────┘
                                               │
                                               ▼
                                        ┌────────────┐
                                        │  MemCache   │
                                        │  (sharded)  │
                                        └──────┬─────┘
                                               │ write-behind flush
                                               ▼
                                        ┌────────────┐
                                        │  DiskCache  │
                                        │  (Pebble)   │
                                        └────────────┘
```

### Prefetch Path

The Command Queue prefetches event data during batch execution:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Prefetch Flow                                     │
│                                                                         │
│  1. Collect all keys from batch                                         │
│                                                                         │
│  2. Query kv_latest for event_ids                                       │
│     SELECT key, event_id FROM kv_latest WHERE key IN (...)              │
│                                                                         │
│  3. Check MemCache for each event_id                                    │
│     ┌─────────────────────────────────────────────┐                     │
│     │  found → use cached data (active or inactive │                     │
│     │          page, both checked)                 │                     │
│     │  miss  → falls through to DiskCache          │                     │
│     └─────────────────────────────────────────────┘                     │
│                                                                         │
│  4. MemCache miss triggers DiskCache lookup (transparent)               │
│     ┌─────────────────────────────────────────────┐                     │
│     │  found → returned via MemCache (promoted)    │                     │
│     │  miss  → add to database fetch list          │                     │
│     └─────────────────────────────────────────────┘                     │
│                                                                         │
│  5. Fetch remaining from kv_events                                      │
│     SELECT * FROM kv_events WHERE event_id IN (...)                     │
│                                                                         │
│  6. Populate cache with fetched data                                    │
└─────────────────────────────────────────────────────────────────────────┘
```

## Cache Invalidation

Dovetail uses an **append-only** event model, so traditional cache invalidation is not needed:

- Events are immutable once written
- Event IDs are unique and never reused
- New writes create new events with new IDs
- Old events remain valid (for historical queries)

### Compaction Considerations

When compaction removes old events:

1. Compacted events become unreachable via normal queries
2. Cache entries for compacted events are not explicitly removed
3. LFU eviction naturally removes stale entries over time
4. Queries for compacted revisions return `ErrCompacted`

## Performance Characteristics

### Access Latency

| Layer | Typical Latency | Notes |
|-------|-----------------|-------|
| MemCache (active page) | ~100 ns | In-memory, sharded map lookup |
| MemCache (inactive page) | ~100-200 ns | Second map lookup under same RLock |
| DiskCache (block cache hit) | ~1-10 μs | Pebble block cache (256 MB default) |
| DiskCache (disk read) | ~10-100 μs | SSD read through LSM tree |
| PostgreSQL | ~1-10 ms | Network + query execution |

### Cache Hit Rates

Typical cache hit rates depend on workload:

| Workload | Expected MemCache Hit | Expected DiskCache Hit |
|----------|-----------------------|------------------------|
| Read-heavy, recent data | 80-95% | 95-99% |
| Read-heavy, historical | 10-30% | 50-80% |
| Write-heavy | 30-50% | 70-90% |
| Mixed | 40-60% | 80-95% |

## Configuration Flags

### General Cache Flags

| Flag | Env Var | Default | Description |
|------|---------|---------|-------------|
| `--cache-dir` | `DOVETAIL_CACHE_DIR` | `/tmp/dovetail-cache` | Directory for disk cache storage |
| `--cache-memory-size` | `DOVETAIL_CACHE_MEMORY_SIZE` | `0` | Max memory for MemCache (0 = 1 GB default) |
| `--cache-shard-count` | `DOVETAIL_CACHE_SHARD_COUNT` | `128` | MemCache shards (must be power of 2) |
| `--cache-max-disk-usage` | `DOVETAIL_CACHE_MAX_DISK_USAGE` | `10737418240` | Max disk for DiskCache (10 GB) |
| `--cache-channel-buffer-size` | `DOVETAIL_CACHE_CHANNEL_BUFFER_SIZE` | `10000` | Async cache write channel capacity |
| `--cache-disk-enabled` | `DOVETAIL_CACHE_DISK_ENABLED` | `true` | Enable Pebble disk cache layer |

### Pebble Disk Cache Tuning Flags

| Flag | Env Var | Default | Description |
|------|---------|---------|-------------|
| `--cache-disk-memtable-size` | `DOVETAIL_CACHE_DISK_MEMTABLE_SIZE` | `33554432` | Pebble memtable size in bytes (32 MB) |
| `--cache-disk-memtable-stop-writes-threshold` | `DOVETAIL_CACHE_DISK_MEMTABLE_STOP_WRITES_THRESHOLD` | `4` | Memtables before write stall |
| `--cache-disk-max-concurrent-compactions` | `DOVETAIL_CACHE_DISK_MAX_CONCURRENT_COMPACTIONS` | `2` | Max parallel compactions |
| `--cache-disk-l0-compaction-threshold` | `DOVETAIL_CACHE_DISK_L0_COMPACTION_THRESHOLD` | `8` | L0 files triggering compaction |
| `--cache-disk-l0-stop-writes-threshold` | `DOVETAIL_CACHE_DISK_L0_STOP_WRITES_THRESHOLD` | `0` | L0 files triggering write stall (0 = auto: L0CompactionThreshold × 3) |
| `--cache-disk-cache-size` | `DOVETAIL_CACHE_DISK_CACHE_SIZE` | `268435456` | Pebble block cache size in bytes (256 MB) |

## Monitoring

### Cache Metrics

Key metrics available via the admin dashboard:

- **MemCache hit rate**: `hits / (hits + misses)`
- **MemCache memory used**: Bytes consumed by in-memory entries
- **Flush rate**: Pages flushed to DiskCache per second
- **Flush errors**: Failed flush operations
- **Forced evictions**: Entries evicted due to memory pressure
- **DiskCache size**: Disk usage of Pebble data directory

### Troubleshooting

| Symptom | Possible Cause | Solution |
|---------|----------------|----------|
| Low hit rate | Working set exceeds memory limit | Increase `--cache-memory-size` |
| Write stalls in logs | Memtable threshold too low | Increase `--cache-disk-memtable-stop-writes-threshold` |
| High disk I/O | Block cache too small | Increase `--cache-disk-cache-size` |
| Slow reads after restart | Cold DiskCache | Pre-warm with read traffic; DiskCache persists across restarts |
| Memory growth | MemCache unbounded | Set explicit `--cache-memory-size` limit |
| High L0 file count | Compaction falling behind | Increase `--cache-disk-max-concurrent-compactions` or `--cache-disk-l0-compaction-threshold` |

## Source Code References

| Component | Source File |
|-----------|-------------|
| Cache interface + noOpCache | `pkg/bitcache/cache.go` |
| MemCache (sharded, LFU, A/B swap, flush pool) | `pkg/bitcache/memcache.go` |
| DiskCache (Pebble) | `pkg/bitcache/disk.go` |
| CacheManager (server integration) | `server/cache_manager.go` |
| Cache population (write path) | `server/store.go` |
| Prefetch logic (command queue) | `server/command.go` |
