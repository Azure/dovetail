# Caching

Dovetail uses a two-tier cache to absorb read traffic and minimize PostgreSQL round-trips. The memory cache provides sub-microsecond lookups for hot data, while the disk cache extends capacity beyond available RAM using an embedded key-value store.

```
  Read Request
       │
       ▼
  ┌──────────┐    miss    ┌───────────┐    miss    ┌────────────┐
  │ MemCache  │──────────►│ DiskCache  │──────────►│ PostgreSQL  │
  │ (memory)  │           │ (Pebble)   │           │            │
  └──────────┘           └───────────┘           └────────────┘
       ▲                       ▲
       │     populate          │     populate
       └───────────────────────┴──── on write + prefetch
```

## Memory Cache

The memory cache is a sharded, concurrent structure designed for high-throughput access without lock contention. Each shard uses a double-buffered page design: an active page serves reads and accepts writes, while a background page absorbs overflow. Periodically, a set of coordinator goroutines scan for pages that need flushing, swap the active and background pages, and hand dirty entries off to a pool of flush workers.

Eviction follows a least-frequently-used (LFU) policy. Each entry tracks an access counter that is incremented on reads and decayed over time, so recently popular keys are retained while stale entries are evicted as the cache fills.

## Disk Cache

The disk cache uses Pebble — the same storage engine used by CockroachDB — as an embedded key-value store on local disk. It extends cache capacity well beyond available RAM at the cost of slightly higher latency. Pebble runs with its write-ahead log disabled because the cache is purely a performance optimization; if the process crashes, the cache is simply rebuilt from PostgreSQL on restart.

A background goroutine monitors total disk usage and triggers compaction or eviction when the cache approaches its configured size limit.

## Cache Population

The cache is populated through two paths. On the write path, newly committed events are inserted into the memory cache immediately after the PostgreSQL transaction commits. This ensures that a client reading its own writes will always hit the cache.

On the read path, cache misses trigger a prefetch: the data loaded from PostgreSQL is written back into both cache tiers so that subsequent reads for the same revision are served from memory or disk.

## Why the Cache Never Goes Stale

Because revisions are append-only and immutable, a cached entry for a given key at a given revision is permanently valid. There is no cache invalidation problem in the traditional sense — entries are only evicted to reclaim space, never because the underlying data changed. This property is fundamental to Dovetail's design and greatly simplifies the caching layer.

## Disabling the Cache

The entire caching layer can be disabled, causing all reads to go directly to PostgreSQL. This is useful for debugging, benchmarking against the database directly, or deployments where PostgreSQL has sufficient read capacity and the additional complexity of the cache is not warranted.
