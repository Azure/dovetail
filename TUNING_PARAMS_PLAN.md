# Tuning Parameters Plan — Expose All Hardcoded Constants as CLI Flags

**Branch:** `build-agent/expose-all-tuning-params`  
**Status:** Complete  
**Last Updated:** 2026-03-09

---

## Goal

Audit all hardcoded constants/magic numbers in the Dovetail codebase and make every tuning-relevant parameter configurable via CLI flags (`--kebab-case`) + environment variables (`DOVETAIL_SCREAMING_SNAKE`), with defaults matching current hardcoded values (zero behavioral change).

Also fix gaps in the systemd environment file (`/etc/default/dovetail`) and promote existing env-only variables to proper CLI flags.

---

## Design Principles

- **All tuning parameters get both a CLI flag AND a `DOVETAIL_*` env var** — no env-only variables.
- **Include everything** from the audit — only truly internal implementation details are excluded.
- **No hidden flags** — all flags are visible in `--help`.
- **Invalid values are rejected at startup** with clear error messages (not clamped).
- **Cross-field validations required:**
  - `--sequence-bump-threshold` < `--sequence-bump-size`
  - `--partition-headroom` >= `--partition-size`
  - `--registry-ttl` > `--registry-heartbeat-interval`
  - `--cache-shard-count` must be power of 2
  - `--partition-size` >= 100000 (safety minimum)
- Defaults must exactly match current hardcoded values — zero behavioral change on upgrade.
- The `envVarBindings` pattern in `cmd/dovetail/main.go` is the canonical mechanism for flag<->env var binding.
- Use the existing naming conventions (`--kebab-case` flags, `DOVETAIL_SCREAMING_SNAKE` env vars).

---

## Implementation Steps

### Step 1: Fix systemd env file gaps — COMPLETED

- [x] Audit `packaging/default/dovetail` for missing `DOVETAIL_*` entries
- [x] Add all missing env var entries with documented defaults
- [x] Committed in `8fa64ec`

### Step 2: Promote env-only variables to CLI flags — COMPLETED

- [x] Identify all env-only variables that lack a corresponding CLI flag
- [x] Add CLI flags for all promoted variables
- [x] Update `envVarBindings` table
- [x] Update `main_test.go` (`newTestCmd` + `resetFlags`)
- [x] Committed in `8fa64ec` (combined with Step 1)

### Step 3: Expose gRPC & server tuning — COMPLETED

~35 new flags covering C1-C8, C16/C17 categories.

- [x] Add global vars, envVarBindings, flag registrations in `main.go`
- [x] Add fields to `server.Options` struct
- [x] Wire in `runServer()` with duration parsing
- [x] Add cross-field validations
- [x] Thread options through to sub-components:
  - [x] `logRPC` — dual approach (package-level + Server method)
  - [x] `watchFlushTickerInterval` in `stream()`
  - [x] Compaction interval/gap on Store struct
  - [x] `slowOperationThreshold` via helper method
  - [x] Broadcaster fields via type assertion
  - [x] CommandQueue `batchTimeout`
  - [x] RevisionSequencer watermark/stuck fields
  - [x] Lease TTL and expired lease cycle limit
  - [x] Put/Txn timeouts
- [x] Fix `newTestRevisionSequencer()` bug (missing field init)
- [x] Update `main_test.go` (`newTestCmd` + `resetFlags`)
- [x] Update `packaging/default/dovetail`
- [x] All tests pass (`make fmt`, `make vet`, `make test`)
- [x] Committed in `bfb18d6`

### Step 4: Expose backend & write path tuning — COMPLETED

~20 new flags covering backend pool, range mux, key lookup, sequencer batch, cache, maintenance, and partitions.

- [x] Extend `PoolConfig` struct in `backend/postgres/backend.go` with ~14 new fields
- [x] Modify `NewBackend()` to read from config with zero-value fallback
- [x] Store `PartitionSize`/`PartitionHeadroom` on Backend struct
- [x] Replace all `PartitionSize`/`PartitionHeadroom` constant references (~30 sites):
  - [x] `backend/postgres/partitions.go` (7 refs)
  - [x] `backend/postgres/schema.go` (5 refs)
  - [x] `server/compact.go` (8 refs)
  - [x] `server/transaction.go` (8 refs)
- [x] Thread range mux config from `PoolConfig` -> `NewBackend()` -> `rmConfig`
- [x] Thread key lookup config from `PoolConfig` -> `NewBackend()` -> key lookup batcher
- [x] Thread sequencer batch size from Store config -> `NewBatchingSequencer()`
- [x] Add config fields to `CacheManager` for `maxDiskUsage` and `shardCount`
- [x] Add config fields to `maintenanceHandler` for `snapshotChunkSize` and `dbSizeQuota`
- [x] Add ~20 new fields to `server.Options` struct
- [x] `main.go`: global vars, envVarBindings, flag registrations, duration parsing, validations, wiring
- [x] Cross-field validations:
  - [x] `--partition-headroom` >= `--partition-size`
  - [x] `--cache-shard-count` must be power of 2
  - [x] `--partition-size` >= 100000
- [x] Update `main_test.go` (`newTestCmd` + `resetFlags`)
- [x] Update `packaging/default/dovetail`
- [x] Run `make fmt`, `make vet`, `make test` — all green

#### Step 4 Flag Table

| Flag | Env Var | Default | Source |
|------|---------|---------|--------|
| `--pool-max-conn-lifetime` | `DOVETAIL_POOL_MAX_CONN_LIFETIME` | `30m` | `backend/postgres/backend.go:52` |
| `--pool-max-conn-lifetime-jitter` | `DOVETAIL_POOL_MAX_CONN_LIFETIME_JITTER` | `5m` | `backend/postgres/backend.go:56` |
| `--pool-max-conn-idle-time` | `DOVETAIL_POOL_MAX_CONN_IDLE_TIME` | `10m` | `backend/postgres/backend.go:60` |
| `--pool-health-check-period` | `DOVETAIL_POOL_HEALTH_CHECK_PERIOD` | `30s` | `backend/postgres/backend.go:64` |
| `--write-pool-statement-cache` | `DOVETAIL_WRITE_POOL_STATEMENT_CACHE` | `256` | `backend/postgres/backend.go:68` |
| `--read-pool-statement-cache` | `DOVETAIL_READ_POOL_STATEMENT_CACHE` | `512` | `backend/postgres/backend.go:73` |
| `--range-mux-batch-size` | `DOVETAIL_RANGE_MUX_BATCH_SIZE` | `500` | `backend/postgres/range_multiplexer.go:29` |
| `--range-mux-batch-wait` | `DOVETAIL_RANGE_MUX_BATCH_WAIT` | `2ms` | `backend/postgres/range_multiplexer.go:30` |
| `--range-mux-input-buffer` | `DOVETAIL_RANGE_MUX_INPUT_BUFFER` | `1000` | `backend/postgres/range_multiplexer.go:31` |
| `--key-lookup-workers` | `DOVETAIL_KEY_LOOKUP_WORKERS` | `4` | `backend/postgres/key_lookup_batcher.go:25` |
| `--key-lookup-batch-size` | `DOVETAIL_KEY_LOOKUP_BATCH_SIZE` | `100` | `backend/postgres/key_lookup_batcher.go:26` |
| `--key-lookup-batch-wait` | `DOVETAIL_KEY_LOOKUP_BATCH_WAIT` | `1ms` | `backend/postgres/key_lookup_batcher.go:27` |
| `--key-lookup-input-buffer` | `DOVETAIL_KEY_LOOKUP_INPUT_BUFFER` | `5000` | `backend/postgres/key_lookup_batcher.go:28` |
| `--sequencer-batch-size` | `DOVETAIL_SEQUENCER_BATCH_SIZE` | `1000` | `backend/postgres/batching_sequencer.go:20` |
| `--cache-max-disk-usage` | `DOVETAIL_CACHE_MAX_DISK_USAGE` | `10737418240` (10GB) | `server/cache_manager.go:16` |
| `--cache-shard-count` | `DOVETAIL_CACHE_SHARD_COUNT` | `128` | `server/cache_manager.go:21` |
| `--db-size-quota` | `DOVETAIL_DB_SIZE_QUOTA` | `8589934592` (8GB) | `server/maintenance.go:58` |
| `--snapshot-chunk-size` | `DOVETAIL_SNAPSHOT_CHUNK_SIZE` | `65536` (64KB) | `server/maintenance.go:22` |
| `--partition-size` | `DOVETAIL_PARTITION_SIZE` | `1000000` | `backend/postgres/backend.go:23` |
| `--partition-headroom` | `DOVETAIL_PARTITION_HEADROOM` | `10000000` | `backend/postgres/backend.go:27` |

### Step 5: Expose watch & cache tuning — COMPLETED (FOLDED INTO STEPS 3-4)

Watch and cache flags were handled as part of Steps 3 and 4 respectively.

- [x] Verify all watch-related flags landed in Step 3
- [x] Verify all cache-related flags landed in Step 4

### Step 6: Update documentation — COMPLETED

- [x] Update `docs/operations/configuration.md` with all ~93 flags, cross-field validations, and examples
- [x] Update `docs-site/docs/admin-guide/configuration.md` to match (Docusaurus formatting)
- [x] All flags documented with flag name, env var, default, and description

---

## Architecture Notes

### Flag Binding System

`cmd/dovetail/main.go` defines CLI flags via cobra/pflag, with an `envVarBindings` table that maps flag names to `DOVETAIL_*` env vars. `resolveEnvVars()` in `PersistentPreRunE` applies env var overrides.

**Precedence:** CLI flag > env var > compiled default.

### Adding a New Flag — Checklist (4+2 places)

1. Global var in `main.go` (~line 51-142)
2. `envVarBindings` entry in `main.go` (~line 146-256)
3. Flag registration in `main()` (~line 399-508)
4. Wiring into `server.Options` in `runServer()` (~line 689-764)
5. Field on `server.Options` struct in `server/server.go`
6. Update `newTestCmd()` + `resetFlags()` in `cmd/dovetail/main_test.go`

### How Options Flows to Sub-Components

- `Server` stores `opts *Options`, accessible via `s.opts`.
- `NewCommandQueue(s, opts.WriteBatchSize, opts.WriteBatchWaitMs)` — receives Server + individual values.
- `NewReadBatcher(pool, batchSize, batchWaitMs, readWorkers)` — receives individual values.
- `NewBroadcaster(store)` — configurable fields set via type assertion in `Server.Open()`.
- `Store` created via `NewStore(backend, namespace, cacheDir, memSize, segSize)` — does NOT hold opts reference. Config fields added to Store struct, set from Server in `NewServer()` via type assertion.
- `WatchRegistry` accessed via `store.watchRegistry`, stores interval/TTL fields.
- `RevisionSequencer` stores tuning fields as struct fields, overridden from Store config.
- `Backend` created via `postgresbackend.NewBackend(dsn, poolCfg)` BEFORE `server.Options` is constructed. `PoolConfig` is the struct passed.

### Backend Config Threading (Key for Step 4)

- `PoolConfig` is passed to `NewBackend()`. Currently holds `WriteMaxConns`, `WriteMinConns`, `ReadMaxConns`, `ReadMinConns`, `SyncCommit`, `RangeMuxWorkers`.
- **Step 4 extends** `PoolConfig` with new fields. `NewBackend()` uses those with zero-value fallback to package defaults.
- `RangeMultiplexerConfig`, `KeyLookupBatcherConfig`, `BatchingSequencerConfig` all have `DefaultXxxConfig()` functions with zero-value fallback.
- `CacheManager.Open()` uses `defaultCacheMaxDiskUsage` and `defaultMemCacheShardCount` — needs to accept from Store config fields.
- `maintenance.go` uses `snapshotChunkSize` (64KB) and `dbSizeQuota` (8GB) as inline constants.
- `PartitionSize` (1M) and `PartitionHeadroom` (10M) are exported constants in `backend/postgres/backend.go` used in ~30+ locations across `partitions.go`, `schema.go`, `compact.go`, `transaction.go`.

### PartitionSize/PartitionHeadroom Usage (~30 references)

- `backend/postgres/partitions.go` (7 refs) — partition gap detection, creation loops
- `backend/postgres/schema.go` (5 refs) — initial partition creation, sequence INCREMENT BY
- `server/compact.go` (8 refs) — maintainPartitions, partition management, safety buffer
- `server/transaction.go` (8 refs) — partition error recovery, auto-creation

Making these runtime-configurable requires storing them on the `Backend` struct and passing through to all consumers. `schema.go` usage (initial partition creation + sequence INCREMENT BY) is particularly tricky since it runs at `NewBackend()` time.

---

## Constants Explicitly Excluded

These are internal implementation details that do not warrant external configuration:

`eventSerializeBufferCap`, `maxPoolBufferSizeThreshold`, `goSchedThreshold`, `seenMapPreSize`, `serializeEventHeaderSize`, `pendingLatestMapPreSize`, `queuedEntriesPreAllocCapacity`, `maxCASRetries`, `casContentionSleepThreshold`, `ringBufferSize`/`ringBufferMask`, `histogramBoundariesNs`, `RevisionEntrySchemaVersion`, `seqPrefix`/`prefixLen`, `commandQueueMetricsIntervalSec`, `watchIndexBatchBufferCapacity`, `watchIndexFlushTickerInterval`, `broadcastTickerInterval`, `sequencerRetryDelay`, `broadcastChannelBufferSize`, `scanLatestEntriesInitialCapacity`, `expiredLeasesInitialCapacity`, `defaultCleanupChannelBufferSize`, `defaultCleanupWorkers`, `defaultCloseTimeout`, `httpShutdownTimeout`, `maxLen` (watch registry), `pollEventsSnapshotTimeout`, `historicalEventsWatermarkTimeout`, `leaseGrantTimeout`/`leaseSnapshotTimeout`, `compactionTimeout`, `watchIndexCleanupTimeout`, `watchIndexFallbackTimeout`, `nextRevisionTimeout`, `registryBackendTimeout`, `maxLeaseRetries`, `leaseExpiredCheckTimeout`, `defaultRefillThreshold`, `backgroundRefillTimeout`, `initialLatestEntryCapacity`, Pebble internals, admin store internals, `defaultWriteBatchSize`/`defaultWriteBatchWaitMs` (pool pre-alloc sizing).

---

## Git History

| Commit | Description | Step |
|--------|-------------|------|
| `8fa64ec` | feat: promote env-only tuning variables to CLI flags and fix systemd env file gaps | 1 & 2 |
| `bfb18d6` | feat: expose gRPC, server, write-path, watch, sequencer, compaction, and lease tuning as CLI flags | 3 |
| _(Step 4)_ | feat: expose backend pool, partition, cache, and maintenance tuning as CLI flags | 4 |
| _(Step 6)_ | docs: update configuration reference with all ~93 CLI flags | 6 |

Branch is ahead of `origin/main` by 4 commits. Has NOT been pushed yet.

---

## Other Branch Work (Separate)

Branch `build-agent/fix-read-pool-exhaustion` has uncommitted changes for a separate fix (read pool exhaustion: adding `GetExpiredLeases` limit parameter, bumping `DefaultReadMaxConns` 30->50, refactoring `ExpireLeaseKeys`). This is on a DIFFERENT branch and was NOT merged. It was stashed/left when switching to this tuning params branch.
