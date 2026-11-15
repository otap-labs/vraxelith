# Status

_Last updated: 2026-11-14._ Checkpoint for continuing work in a new session.

## Where things stand

Milestones as in `PLAN.md` (reordered after the 2026-11-14 external
review):

| Milestone | State | Notes |
|---|---|---|
| 0-2 Research, requirements, vertical slice | Complete | |
| 3A Storage correctness | In progress | Crash safety, recovery, compaction, retention built; WAL watermark (R-02), disk-full, fuzzing, schema versions open |
| 3B OTel correctness | In progress | Coverage per field in the preservation matrix; typed values, scope/schema_url, series identity, no-recorded-value, HTTP error bodies open |
| 4 Resource safety and performance | Started | Time pruning, trace filters, Parquet pushdown, per-component limits; no global budget |
| 5 Signal usability | Not started | SQL and trace-by-id only |
| 6 Operational release | Partial | TLS, API keys, tenancy, audit log, metrics, backup, verify; no soak, power-loss, runbooks |
| 7 Competitive validation | Not started | In-process harness and internal results only |
| 8+ Expansion | Not started | |

- `PLAN.md` is the authoritative priority order; evidence per capability
  is in `PRODUCTION_READINESS.md`; exact OTLP field coverage is in
  `docs/design/otlp-preservation.md`.
- **Not production-ready.** Open release gates are listed in
  `PRODUCTION_READINESS.md`.

## Verified in this checkpoint

| Check | Result |
|---|---|
| `cargo test --workspace` | All suites pass (~ 60 tests, see below) |
| `cargo clippy --workspace --all-targets` | No warnings |
| Benchmarks | Three in-process runs recorded in `BENCHMARKS.md` / `bench-results/` |

The ~ 60 tests include:

- property tests,
- fault injection at 11 points,
- a reference-model test across 6 crash/restart cycles,
- a `kill -9` test of the real binary that passed 4 separate runs.

## Bugs found and fixed by testing

1. **Relative `data_dir` broke queries on flushed segments** (object store
   needs absolute paths).
   - Fix: canonicalize at open.
   - Regression test: `relative_data_dir_is_queryable`.
   - Found by the benchmark harness.
2. **Failpoint tests leaked into parallel tests.**
   - Fix: isolated into their own test binaries.

## Most important next steps

In `PLAN.md` order:

1. **3A, PLAN step 1:** R-02 WAL synced watermark, with crash ordering for
   watermark corruption, failed sync and rotation, so corruption of
   acknowledged records is reported.
2. **3A, PLAN steps 2-4:** disk-full / EIO tests, fuzzing, explicit schema
   versions (release gates).
3. **3B, PLAN steps 5-11:** OTLP fidelity: conformance fixtures, typed
   attributes, scope/resource/schema_url, series identity,
   no-recorded-value, metrics semantics, `google.rpc.Status` HTTP errors.
4. **4, PLAN steps 12-21:** benchmark methodology, global memory budget,
   then flush parallelization (bottleneck above ~250k records/s;
   BENCHMARKS.md) and trace-by-id scaling at 10^3-10^4 segments (ADR-0004
   revisit).
5. Make the repository public once ready (licence: Apache-2.0).

## How to resume

```bash
cd vraxelith && source scripts/env.sh   # repo-local CARGO_HOME, TMPDIR
cargo test --workspace
```

- All build artifacts, caches, and temp files stay inside the repository
  (`target/`, `.cargo-home/`, `.tmp/`, git-ignored).
- Git is local only (no remote configured).
