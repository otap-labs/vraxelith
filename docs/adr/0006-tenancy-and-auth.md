# ADR-0006: Tenancy as a storage dimension; API keys bound to tenants

* Status: Accepted (Phase 6 baseline)

## Decision

* Every stream is keyed by `(tenant, signal)`; tenant ids are restricted to
  `[A-Za-z0-9_-]{1,64}` and appear in segment paths.
* Query sessions are constructed per tenant and only register that tenant's
  tables; there is no SQL-level tenant filter to forget.
* API keys are configured by SHA-256 hash (or read from an environment
  variable) and carry a tenant and roles (`ingest`, `query`, `admin`). The
  tenant is taken from the key; a conflicting `x-tenant-id` is rejected.
* SQL is read-only (no DDL/DML/`SET`/`COPY`, no file-path table functions).
* Per-query memory, concurrency, time, and result-size limits.

## Not yet

Per-tenant ingest quotas and fair scheduling, per-tenant memory pools,
mTLS/OIDC, encryption at rest (RISKS R-10, R-11).
