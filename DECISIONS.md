# Architecture Decisions

Index of Architecture Decision Records. Each ADR states:

- context,
- decision,
- alternatives,
- consequences.

| ADR | Title | Status |
|---|---|---|
| [0001](docs/adr/0001-storage-architecture.md) | Columnar segments with a Loom-style write path (Candidate D) | Accepted |
| [0002](docs/adr/0002-wal-and-durability.md) | WAL format, group commit, acknowledgement contract | Accepted |
| [0003](docs/adr/0003-segment-format-and-sort-keys.md) | Parquet segments and per-signal sort keys | Accepted |
| [0004](docs/adr/0004-trace-id-index.md) | Trace-id lookup via per-segment binary fuse filters | Accepted (revisit after benchmarks) |
| [0005](docs/adr/0005-metrics-layout.md) | Metrics in the columnar engine with series ids | Accepted (revisit after benchmarks) |
| [0006](docs/adr/0006-tenancy-and-auth.md) | Tenancy as a storage dimension; API keys bound to tenants | Accepted |
| [0007](docs/adr/0007-query-engine.md) | Apache DataFusion as query engine | Accepted |
| [0008](docs/adr/0008-typed-attributes.md) | Typed attribute values as sibling type-code maps | Accepted |
| [0009](docs/adr/0009-segment-format-evidence.md) | Keep Parquet as the segment format (benchmark against Arrow IPC) | Accepted (revisit conditions listed) |

Supporting analysis:

- [`docs/architecture-evaluation.md`](docs/architecture-evaluation.md)
- [`docs/requirements.md`](docs/requirements.md)
- [`docs/research/`](docs/research/)

## Project licence

**Apache-2.0** (decided 2026-11-14 by the project owner).

Rationale:

- same licence as Arrow, Parquet, and DataFusion;
- patent grant;
- permits embedding/OEM use.

See `LICENSE` and `NOTICE`.
