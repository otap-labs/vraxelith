# ADR-0006: Tenancy as a storage dimension; API keys bound to tenants

* Status: Accepted (Phase 6 baseline)

## Decision

### Storage

* Every stream is keyed by `(tenant, signal)`.
* Tenant ids are restricted to `[A-Za-z0-9_-]{1,64}` and appear in segment paths.

### Query isolation

* Query sessions are constructed per tenant and only register that tenant's tables.
  There is no SQL-level tenant filter to forget.
* SQL is read-only: no DDL/DML/`SET`/`COPY`, no file-path table functions.
* Per-query limits on memory, concurrency, time, and result size.

### API keys

* Configured by SHA-256 hash (or read from an environment variable).
* Each key carries a tenant and roles (`ingest`, `query`, `admin`).
* The tenant is taken from the key; a conflicting `x-tenant-id` is rejected.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  R["Request + API key"] --> K["Key gives tenant +<br/>roles"]
  K --> H{"Conflicting<br/>x-tenant-id?"}
  H -->|"yes"| X["Rejected"]
  H -->|"no"| T["Tenant from key"]
  T --> I["Ingest: stream key<br/>tenant, signal"]
  T --> Q["Query: session with<br/>only<br/>this tenant's tables"]
```

## Not yet

* Per-tenant ingest quotas and fair scheduling.
* Per-tenant memory pools.
* mTLS/OIDC.
* Encryption at rest.

See RISKS R-10, R-11.
