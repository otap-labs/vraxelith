# Architecture Decisions

Index of Architecture Decision Records. Each ADR states context, decision,
alternatives, and consequences.

| ADR | Title | Status |
|---|---|---|
| [0001](docs/adr/0001-storage-architecture.md) | Columnar segments with a Loom-style write path (Candidate D) | Accepted |
| [0002](docs/adr/0002-wal-and-durability.md) | WAL format, group commit, acknowledgement contract | Accepted |
| [0003](docs/adr/0003-segment-format-and-sort-keys.md) | Parquet segments and per-signal sort keys | Accepted |
| [0004](docs/adr/0004-trace-id-index.md) | Trace-id lookup via per-segment binary fuse filters | Accepted (revisit after benchmarks) |
| [0005](docs/adr/0005-metrics-layout.md) | Metrics in the columnar engine with series ids | Accepted (revisit after benchmarks) |
| [0006](docs/adr/0006-tenancy-and-auth.md) | Tenancy as a storage dimension; API keys bound to tenants | Accepted |
| [0007](docs/adr/0007-query-engine.md) | Apache DataFusion as query engine | Accepted |

Supporting analysis: [`docs/architecture-evaluation.md`](docs/architecture-evaluation.md),
[`docs/requirements.md`](docs/requirements.md), [`docs/research/`](docs/research/).

## Decisions pending an external owner

* **Project licence** (Apache-2.0 vs AGPL-3.0 vs source-available such as
  BSL/FSL/ELv2). This is a business decision; options and trade-offs are in
  `docs/research/competitive-analysis.md` Part 3. Until decided, crates are
  marked `license = "UNLICENSED"` and `publish = false`.
