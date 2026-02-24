# Data Model

This document describes Dovetail's PostgreSQL schema and data encoding formats.

## PostgreSQL Schema

Dovetail uses several PostgreSQL tables to store key-value data, track revisions, and manage leases.

### Core Tables

#### kv_events (Event Log)

Stores all key-value events (puts and deletes) as an append-only log. This table is partitioned by revision range for efficient compaction and query performance.

```sql
CREATE TABLE kv_events (
    event_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    key BYTEA NOT NULL,
    value BYTEA,
    event_type SMALLINT NOT NULL,
    lease_id BIGINT,
    create_revision BIGINT NOT NULL DEFAULT 0,
    mod_revision BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    prev_event_id BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id)
) PARTITION BY RANGE (event_id);

-- Explicit sequence for event_id generation. Values are assigned via
-- nextval('kv_events_event_id_seq') in INSERT statements rather than using
-- GENERATED ALWAYS AS IDENTITY, which has partition routing issues under
-- PostgreSQL's extended query protocol.
CREATE SEQUENCE IF NOT EXISTS kv_events_event_id_seq;
```

| Column | Description |
|--------|-------------|
| `event_id` | Unique identifier generated via `nextval('kv_events_event_id_seq')` (primary key) |
| `revision` | Global revision number for ordering |
| `key` | The key bytes |
| `value` | The value bytes (NULL for deletes) |
| `event_type` | 0 = PUT, 1 = DELETE (SMALLINT for storage efficiency) |
| `lease_id` | Associated lease ID (NULL if none) |
| `create_revision` | Revision when key was first created (defaults to 0) |
| `mod_revision` | Revision of this modification (defaults to 0) |
| `version` | Number of modifications to this key (defaults to 1) |
| `created_at` | Timestamp when the event was created |

Partitions are created automatically as data grows, with each partition covering a range of event IDs:

```sql
CREATE TABLE kv_events_0001
    PARTITION OF kv_events
    FOR VALUES FROM (1) TO (10000001);
```

#### kv_latest (Latest Key Index)

Maps each key to its latest event. This table enables fast point lookups without scanning the event log.

```sql
CREATE TABLE kv_latest (
    key BYTEA PRIMARY KEY,
    event_id BIGINT NOT NULL,
    revision BIGINT NOT NULL
);
```

| Column | Description |
|--------|-------------|
| `key` | The key bytes (primary key) |
| `event_id` | Points to latest event in kv_events |
| `revision` | Revision of the latest event |

This table is optimized for HOT (Heap-Only Tuple) updates since rows are small and frequently updated.

### Lease Tables

#### kv_leases (Lease Tracking)

Stores lease metadata including TTL and expiration time.

```sql
CREATE TABLE kv_leases (
    lease_id BIGINT PRIMARY KEY,
    ttl_seconds INTEGER NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

| Column | Description |
|--------|-------------|
| `lease_id` | Unique lease identifier |
| `ttl_seconds` | Time-to-live in seconds |
| `expires_at` | Absolute expiration timestamp |
| `created_at` | Timestamp when the lease was created |

#### kv_key_leases (Key-Lease Mapping)

Tracks which keys are associated with each lease for efficient lease revocation.

```sql
CREATE TABLE kv_key_leases (
    lease_id BIGINT NOT NULL,
    key BYTEA NOT NULL,
    PRIMARY KEY (lease_id, key)
);
```

### Revision Management

#### revision_seq (PostgreSQL Sequence)

A PostgreSQL sequence used for block-based revision allocation. Each `nextval()` reserves a block of 100,000 revisions for a server instance to sub-allocate.

```sql
CREATE SEQUENCE revision_seq
    START WITH 100000
    INCREMENT BY 100000
    NO MAXVALUE
    NO CYCLE;
```

Block allocation happens infrequently (once per ~100,000 writes). Within a block, the RevisionSequencer performs lock-free sub-allocation using atomic operations.

#### revision_watermark (Visibility Watermark)

Single-row table tracking the highest contiguously committed revision. Events at or below this revision are safe to deliver to watchers.

```sql
CREATE TABLE revision_watermark (
    id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
    visible_revision BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Metadata Tables

#### kv_compaction (Compaction State)

Tracks the compaction point—events at or below this revision can be safely deleted.

```sql
CREATE TABLE kv_compaction (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    compacted_revision BIGINT NOT NULL DEFAULT 0,
    compacted_event_id BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

#### kv_partitions (Partition Metadata)

Tracks event log partitions for management and cleanup.

```sql
CREATE TABLE kv_partitions (
    partition_name TEXT PRIMARY KEY,
    min_event_id BIGINT NOT NULL,
    max_event_id BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

#### cluster_metadata (Cluster Identity)

Stores the cluster ID for compatibility with etcd clients.

```sql
CREATE TABLE cluster_metadata (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    cluster_id BIGINT NOT NULL
);
```

#### kv (Watch Index Storage)

A simple key-value table used for storing watch index entries. This table uses a high fillfactor for efficient updates.

```sql
CREATE TABLE kv (
    key BYTEA PRIMARY KEY,
    value BYTEA NOT NULL
) WITH (fillfactor = 90);
```

| Column | Description |
|--------|-------------|
| `key` | Watch index key (see Key Encoding Schemes below) |
| `value` | Packed revision entry data |

## Table Relationships

```
┌─────────────────┐
│   kv_events     │◀──────────────────────┐
│  (event log)    │                       │
└────────┬────────┘                       │
         │                                │
         │ event_id                       │
         ▼                                │
┌─────────────────┐                       │
│   kv_latest     │                       │
│ (latest index)  │                       │
└─────────────────┘                       │
                                          │
┌─────────────────┐     ┌─────────────────┤
│   kv_leases     │◀────│ kv_key_leases   │
│  (lease data)   │     │ (key→lease map) │
└─────────────────┘     └─────────────────┘
                                 │
                                 │ key reference
                                 ▼
                          (keys in kv_events)

┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  revision_seq   │────▶│RevisionSequencer│────▶│revision_watermark│
│  (DB sequence)  │     │  (in-memory)    │     │(visibility mark)│
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

## Binary Encoding Format

Dovetail uses a compact binary format (`PackedRevisionEntry`) for efficiently storing and transmitting revision entries. This format provides zero-copy access to fields.

### PackedRevisionEntry Layout

```
Offset   Size    Field
─────────────────────────────────────────────
0        1       Schema Version (uint8)
1        1       Event Type (uint8: 0=PUT, 1=DELETE)
2        2       Key Length (uint16, little-endian)
4        2       EventKey Length (uint16)
6        2       PrevEventKey Length (uint16)
8        4       Value Length (uint32)
12       8       Revision (int64, little-endian)
20       8       CreateRevision (int64)
28       8       ModRevision (int64)
36       8       Version (int64)
44       8       Lease (int64)
─────────────────────────────────────────────
52       var     Key bytes
         var     EventKey bytes
         var     PrevEventKey bytes
         var     Value bytes
```

Total size: 52 bytes header + variable-length data

### Field Descriptions

| Field | Type | Description |
|-------|------|-------------|
| Schema Version | uint8 | Format version (currently 1) |
| Event Type | uint8 | 0 for PUT, 1 for DELETE |
| Key Length | uint16 | Length of Key bytes |
| EventKey Length | uint16 | Length of EventKey bytes |
| PrevEventKey Length | uint16 | Length of PrevEventKey bytes |
| Value Length | uint32 | Length of Value bytes |
| Revision | int64 | Global ordering revision |
| CreateRevision | int64 | When key was first created |
| ModRevision | int64 | When key was last modified |
| Version | int64 | Number of modifications to key |
| Lease | int64 | Associated lease ID (0 if none) |
| Key | []byte | The key bytes |
| EventKey | []byte | Storage key for retrieving value |
| PrevEventKey | []byte | Storage key for previous version |
| Value | []byte | The value bytes |

### Zero-Copy Design

The `PackedRevisionEntry` type provides accessor methods that return slices directly into the packed buffer, avoiding memory allocations:

```go
type PackedRevisionEntry []byte

func (p PackedRevisionEntry) Revision() int64 { ... }
func (p PackedRevisionEntry) Key() []byte { ... }
func (p PackedRevisionEntry) Value() []byte { ... }
// etc.
```

This design enables efficient iteration over large result sets without copying data.

## Key Encoding Schemes

### Watch Index Keys

Watch indexes use a pattern-based key format stored in the `kv` table:

```
/watch/<pattern-type>/<namespace>/<pattern>/<revision>/<seq>
```

Where:
- `pattern-type`: "exact", "prefix", or "range"
- `namespace`: Namespace identifier
- `pattern`: The watch pattern (key, prefix, or range)
- `revision`: Event revision (padded for lexicographic ordering)
- `seq`: Sequence number within revision

### Metadata Keys

Internal metadata uses the `/meta/` prefix:

```
/meta/<key>
```

For example: `/meta/compacted` stores compaction state.

## Revision Entry Semantics

Each revision entry captures the complete state of a key at a point in time:

| Field | Semantics |
|-------|-----------|
| **Revision** | Global ordering number, always increases |
| **CreateRevision** | Set once when key is first created, never changes |
| **ModRevision** | Updated on every modification (equals Revision for that event) |
| **Version** | Starts at 1 for new keys, increments on each update |
| **Lease** | Lease ID (0 = no lease), key deleted when lease expires |

### Example Sequence

```
Operation: Put("foo", "bar")
  → Revision=1, CreateRevision=1, ModRevision=1, Version=1

Operation: Put("foo", "baz")
  → Revision=2, CreateRevision=1, ModRevision=2, Version=2

Operation: Delete("foo")
  → Revision=3, CreateRevision=1, ModRevision=3, Version=3, Type=DELETE

Operation: Put("foo", "qux")  // Re-creating the key
  → Revision=4, CreateRevision=4, ModRevision=4, Version=1
```

## Source Code References

| Component | Source File |
|-----------|-------------|
| Schema Definitions | `backend/postgres/backend.go:310-570` |
| Revision Encoding | `server/revision_encoding.go` |
| Watch Index Format | `server/watch_registry.go` |
