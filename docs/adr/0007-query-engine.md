# ADR-0007: Apache DataFusion as the query engine

* Status: Accepted (Phase 2)

## Decision

Use DataFusion (Apache-2.0) for SQL parsing, planning, and vectorized
execution. We implement a `TableProvider` per (tenant, signal) that performs
our own pruning (time range from the manifest, trace-id filters) and
delegates Parquet scanning to DataFusion's `ParquetSource` with predicate
pushdown, page index, bloom filters, and late materialization.

## Rationale

The research (storage-engine-tradeoffs) verifies the integration points:
filter pushdown classification, memory pools with spilling, cooperative
cancellation. Writing a SQL engine is out of scope and not a differentiator.

## Consequences

* Large dependency surface and upgrade cadence (DataFusion ships monthly).
* Memory accounting covers operators, not Parquet decode buffers or our
  memtable snapshot (RISKS R-06).
