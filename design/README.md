# Design Documentation

Internal design documents for Dovetail. These describe the architecture and key design decisions at a narrative level — for configuration and usage, see the [docs site](../docs-site/).

| Document | Description |
|----------|-------------|
| [Overview](overview.md) | High-level architecture and how Dovetail replaces etcd |
| [Server Internals](server.md) | Write path, read path, watch delivery, and request flow |
| [Data Model](data-model.md) | PostgreSQL schema, revision sequence, and binary encoding |
| [Consistency](consistency.md) | Watermark protocol and multi-instance coordination |
| [Caching](caching.md) | Two-tier cache design and eviction strategy |
