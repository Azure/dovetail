# Design Documentation

Internal design documents for Dovetail. These describe the architecture and key design decisions at a narrative level — for configuration and usage, see the [docs site](../docs-site/).

| Document | Description |
|----------|-------------|
| [Overview](overview.md) | Public interfaces, request routing, and shared storage |
| [Server Internals](server.md) | Write path, read path, watch delivery, and request flow |
| [Data Model](data-model.md) | PostgreSQL tables, revision metadata, and retention |
| [Consistency](consistency.md) | Epoch fencing, visibility, and recovery |
