# Caching

This document describes Dovetail's multi-layer caching architecture.

## Overview

Dovetail uses a two-layer caching strategy to reduce database load and improve read performance:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Cache Architecture                              │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                     Read Request                                  │  │
│  └────────────────────────────┬──────────────────────────────────────┘  │
│                               │                                         │
│                               ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                   L1 Cache (partmap)                              │  │
│  │                                                                   │  │
│  │  • In-memory hash map                                             │  │
│  │  • Stores hot event data                                          │  │
│  │  • Fastest access (~nanoseconds)                                  │  │
│  │  • Limited by available memory                                    │  │
│  └────────────────────────────┬──────────────────────────────────────┘  │
│                               │ miss                                    │
│                               ▼                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                   L2 Cache (bitcache)                             │  │
│  │                                                                   │  │
│  │  • Disk-backed cache                                              │  │
│  │  • Stores serialized events                                       │  │
│  │  • Fast access (~microseconds)                                    │  │
│  │  • Much larger capacity (configurable)                            │  │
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

## L1 Cache (In-Memory)

The L1 cache uses `partmap`, a partitioned concurrent map implementation.

### Characteristics

| Property | Value |
|----------|-------|
| **Type** | In-memory hash map |
| **Key** | Event ID (int64) |
| **Value** | Serialized event bytes |
| **Concurrency** | Partitioned for lock contention |
| **Eviction** | None (entries persist until restart) |

### Usage Pattern

The L1 cache primarily serves:
- Recently written events (cached on commit)
- Frequently accessed keys
- Watch event lookups

### Implementation

```go
type Store struct {
    cache *partmap.Map[[]byte]  // event_id → serialized event
}

// Write path: cache after commit
func (s *Store) cacheEvent(eventID int64, data []byte) {
    s.cache.Store(eventID, data)
}

// Read path: check cache first
func (s *Store) getEvent(eventID int64) ([]byte, bool) {
    return s.cache.Load(eventID)
}
```

## L2 Cache (Disk-Backed)

The L2 cache uses `bitcache`, a disk-backed LRU cache implementation.

### Characteristics

| Property | Value |
|----------|-------|
| **Type** | Disk-backed segment files |
| **Key** | Event ID (int64) |
| **Value** | Serialized event bytes |
| **Eviction** | LFU (Least Frequently Used) |
| **Max Size** | Configurable (default: 10GB) |
| **Segment Size** | Configurable (default: 64MB) |

### Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Bitcache Structure                              │
│                                                                         │
│  Cache Directory: /var/lib/dovetail/cache/                              │
│                                                                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐         │
│  │   Segment 001   │  │   Segment 002   │  │   Segment 003   │  ...    │
│  │                 │  │                 │  │                 │         │
│  │  ┌───────────┐  │  │  ┌───────────┐  │  │  ┌───────────┐  │         │
│  │  │ Entry 1   │  │  │  │ Entry N   │  │  │  │ Entry M   │  │         │
│  │  ├───────────┤  │  │  ├───────────┤  │  │  ├───────────┤  │         │
│  │  │ Entry 2   │  │  │  │ Entry N+1 │  │  │  │ Entry M+1 │  │         │
│  │  ├───────────┤  │  │  ├───────────┤  │  │  ├───────────┤  │         │
│  │  │    ...    │  │  │  │    ...    │  │  │  │    ...    │  │         │
│  │  └───────────┘  │  │  └───────────┘  │  │  └───────────┘  │         │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘         │
│                                                                         │
│  Index (in-memory): event_id → (segment, offset)                        │
└─────────────────────────────────────────────────────────────────────────┘
```

### Eviction Policy

Bitcache uses LFU eviction with segment-level granularity:

1. **Age Protection**: Segments younger than 15 minutes are protected
2. **Frequency Tracking**: Access counts tracked per entry
3. **Segment Eviction**: Entire segments evicted when space needed
4. **Priority**: Lowest frequency segments evicted first

### Configuration

```bash
# Cache directory location
--cache-dir /var/lib/dovetail/cache

# Maximum memory for in-memory index (0 = unlimited)
--cache-memory-size 0

# Segment file size
--cache-segment-size 67108864  # 64MB
```

## Cache Population

### Write Path

Events are cached immediately after transaction commit:

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│ Transaction │────►│   Commit    │────►│    Cache    │
│   Commit    │     │  Success    │     │   Populate  │
└─────────────┘     └─────────────┘     └─────────────┘
                                              │
                                              ▼
                                        ┌───────────┐
                                        │ L1 Cache  │
                                        │ (partmap) │
                                        └─────┬─────┘
                                              │
                                              ▼
                                        ┌───────────┐
                                        │ L2 Cache  │
                                        │ (bitcache)│
                                        └───────────┘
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
│  3. Check L1 cache for each event_id                                    │
│     ┌─────────────────────────────────────────────┐                     │
│     │  found → use cached data                    │                     │
│     │  miss  → add to fetch list                  │                     │
│     └─────────────────────────────────────────────┘                     │
│                                                                         │
│  4. Check L2 cache for remaining event_ids                              │
│     ┌─────────────────────────────────────────────┐                     │
│     │  found → use cached data, populate L1       │                     │
│     │  miss  → add to database fetch list         │                     │
│     └─────────────────────────────────────────────┘                     │
│                                                                         │
│  5. Fetch remaining from kv_events                                      │
│     SELECT * FROM kv_events WHERE event_id IN (...)                     │
│                                                                         │
│  6. Populate both caches with fetched data                              │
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
| L1 Cache | ~100 ns | In-memory, partitioned map |
| L2 Cache | ~10-100 μs | Disk read, memory-mapped |
| PostgreSQL | ~1-10 ms | Network + query execution |

### Cache Hit Rates

Typical cache hit rates depend on workload:

| Workload | Expected L1 Hit | Expected L2 Hit |
|----------|-----------------|-----------------|
| Read-heavy, recent data | 80-95% | 95-99% |
| Read-heavy, historical | 10-30% | 50-80% |
| Write-heavy | 30-50% | 70-90% |
| Mixed | 40-60% | 80-95% |

## Configuration Options

### Command-Line Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--cache-dir` | `/tmp/dovetail` | Directory for bitcache segments |
| `--cache-memory-size` | `0` | Max memory for cache index (0 = unlimited) |
| `--cache-segment-size` | `67108864` | Segment file size (64MB) |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `DOVETAIL_CACHE_DIR` | Override cache directory |

### Sizing Guidelines

| Deployment Size | Recommended Cache Dir Size | Notes |
|-----------------|---------------------------|-------|
| Small (<1M keys) | 1-5 GB | Can run with defaults |
| Medium (1-10M keys) | 5-20 GB | Consider SSD storage |
| Large (>10M keys) | 20-100 GB | SSD required, tune segment size |

## Monitoring

### Cache Metrics

Key metrics to monitor:

- **L1 hit rate**: `cache_l1_hits / (cache_l1_hits + cache_l1_misses)`
- **L2 hit rate**: `cache_l2_hits / (cache_l2_hits + cache_l2_misses)`
- **Cache size**: Disk usage of cache directory
- **Eviction rate**: Segments evicted per minute

### Troubleshooting

| Symptom | Possible Cause | Solution |
|---------|----------------|----------|
| Low hit rate | Working set exceeds cache | Increase cache size |
| High disk I/O | Cache too small | Increase cache size or use SSD |
| Slow reads | Cache misses | Check PostgreSQL query performance |
| Memory growth | L1 cache unbounded | Restart periodically or add eviction |

## Source Code References

| Component | Source File |
|-----------|-------------|
| L1 Cache (partmap) | `internal/partmap/partmap.go` |
| L2 Cache (bitcache) | `internal/bitcache/` |
| Cache Integration | `server/store.go` |
| Prefetch Logic | `server/command.go` |
