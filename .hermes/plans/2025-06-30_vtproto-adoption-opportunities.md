# vtprotobuf Adoption Opportunities

Tracked in branch `build-agent/etcd-proto-vendoring`.

Generated vtproto features for `mvccpb.Event` and `mvccpb.KeyValue`:
- `CloneVT()` — efficient deep clone (no reflection)
- `MarshalVT()` / `MarshalToSizedBufferVT()` — fast marshal
- `UnmarshalVT()` — fast unmarshal
- `SizeVT()` — fast size
- `ResetVT()` — zero struct for reuse (field-aware, no reflection)
- `EventFromVTPool()` / `KeyValueFromVTPool()` — get from sync.Pool
- `ReturnToVTPool()` — return to sync.Pool

All `etcdserverpb` types also have `CloneVT`, `MarshalVT`, `UnmarshalVT`, `SizeVT` (no pool).

---

## Current Usage (as of initial commit)

- `processWatchEvent` uses `CloneVT()` for safe per-watcher event copies
- `watch_encode.go` uses `MarshalVT()` for event/header framing
- `pkg/snapshot/` uses `MarshalVT()` / `UnmarshalVT()` for bbolt I/O

Everything else still uses `&Type{}` allocations and the existing `sync.Pool` patterns.

---

## 🔴 High Priority — Hot Path (Watch Delivery)

| Location | Current | Opportunity |
|----------|---------|-------------|
| `watch.go:635` | `hdr := &etcdserverpb.ResponseHeader{}` fresh alloc per pre-encoded send | Use existing `responseHeaderPool.Get()` (pool at line 78, unused here) |
| `watch.go:87-88` | `*resp = etcdserverpb.WatchResponse{...}` struct-copy reset in `acquireWatchResponse` | `resp.ResetVT()` + set fields (avoids zeroing unknown proto internals) |
| `broadcaster.go:1534` | `ev.Kv = &mvccpb.KeyValue{Key:..., Lease:..., ModRevision:...}` heap alloc, used only for one `MarshalVT()`, then discarded | `KeyValueFromVTPool()` → populate → marshal → `ReturnToVTPool()` |
| `broadcaster.go:1986-2038` | `event := &mvccpb.Event{...}` + `Kv: &mvccpb.KeyValue{...}` per live event in `buildEventFromWatchIndexEntry` | `EventFromVTPool()` + `KeyValueFromVTPool()` — callers must `ReturnToVTPool()` after consumption |

## 🟠 Medium Priority — Warm Paths

| Location | Current | Opportunity |
|----------|---------|-------------|
| `range_query.go:177,250` | `&mvccpb.KeyValue{}` per result in range loops (O(N) allocs per query) | `KeyValueFromVTPool()` if pool return can happen after gRPC serialization completes |
| `broadcaster.go:1785-1816` | `&Event{}`/`&KeyValue{}` in historical backfill loop (replay) | `EventFromVTPool()` + `KeyValueFromVTPool()` |
| `txn_handlers.go:92,164` | `&KeyValue{}` for compare clause evaluation | Pool if short-lived (used only for field reads, not returned to caller) |

## 🟡 Low Priority — Cold Paths

| Location | Current | Opportunity |
|----------|---------|-------------|
| `snapshot.go:510-525` | `eventPool.Get()` + `event.Reset()` — **pool drain bug** (Get without matching Put, event escapes to caller) | Replace entire `eventPool` with `EventFromVTPool()`; callers responsible for `ReturnToVTPool()`, or just remove the pool and allocate directly |
| `snapshot.go:511` | `event.Reset()` | `event.ResetVT()` |
| `watch_codec.go:50` | `proto.Size(vv)` on `proto.Message` interface (reflection-based) | Type-switch for known hot types → `SizeVT()` |
| `watch_codec.go:82` | `proto.Unmarshal(buf, vv)` on interface | Type-switch → `UnmarshalVT()` |

---

## Pool Lifecycle Considerations

The main challenge with `EventFromVTPool()` / `ReturnToVTPool()` is **ownership tracking**:

1. **Pre-encoded path (hot, common):** Framed bytes are copied from the event at marshal time. The `*Event` is dead immediately after `buildFramedEventVariant()` or `appendEventFrame()` returns. Pool return is safe here.

2. **Fallback codec path (warm, uncommon):** gRPC's `SendMsg()` holds a reference to `*Event` in the `WatchResponse.Events` slice until serialization completes. Pool return must happen AFTER `SendMsg` returns — requires a callback or post-send cleanup.

3. **Range query results:** `*KeyValue` pointers are placed in `RangeResponse.Kvs` and serialized by gRPC. Same constraint as #2.

**Strategy:** Start with cases where the object is marshal-then-discard (broadcaster frame building, pre-encoded header at `watch.go:635`). Defer cases where objects cross goroutine boundaries or live inside gRPC response structs until we can measure with benchmarks.

---

## Measurement Plan

Before implementing, establish baselines with:
```bash
# Allocation profile for watch delivery
go test -bench=BenchmarkWatch -benchmem -memprofile=mem.prof ./server/

# CPU profile for event fan-out
go test -bench=BenchmarkBroadcast -cpuprofile=cpu.prof ./server/

# Integration benchmark
bin/etcdbench -endpoints=localhost:3379 -clients=100 -total=10000 -type=watch
```

After each change, compare `allocs/op` and `B/op` to confirm improvement without regression.
