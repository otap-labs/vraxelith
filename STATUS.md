# Status

_Last updated: 2026-11-14._ Checkpoint for continuing work in a new session.

## Where things stand

* Phases 0–2 complete; Phase 3 mostly complete; Phases 4–7 started; 8–9 not
  started. Details in `PLAN.md`; evidence per capability in
  `PRODUCTION_READINESS.md`.
* **Not production-ready.** Open release gates are listed in
  `PRODUCTION_READINESS.md`.

## Verified in this checkpoint

* `cargo test --workspace`: all suites pass (≈ 60 tests, including property
  tests, fault injection at 11 points, a reference-model test across 6
  crash/restart cycles, and a `kill -9` test of the real binary that
  passed 4 separate runs).
* `cargo clippy --workspace --all-targets`: no warnings.
* Benchmarks: three in-process runs recorded in `BENCHMARKS.md` /
  `bench-results/`.

## Bugs found and fixed by testing

1. Relative `data_dir` broke queries on flushed segments (object store needs
   absolute paths). Fixed by canonicalizing at open; regression test
   `relative_data_dir_is_queryable`. Found by the benchmark harness.
2. Failpoint tests leaked into parallel tests; isolated into their own test
   binaries.

## Most important next steps

1. Parallelize flush (bottleneck above ~250k records/s; BENCHMARKS.md).
2. R-02: track WAL synced offset so in-region corruption is reported.
3. Disk-full tests, fuzzing, soak test (release gates).
4. Trace-by-id scaling at 10³–10⁴ segments (ADR-0004 revisit).
5. Make the repository public once ready (licence: Apache-2.0).

## How to resume

```bash
cd vraxelith && source scripts/env.sh   # repo-local CARGO_HOME, TMPDIR
cargo test --workspace
```

All build artifacts, caches, and temp files stay inside the repository
(`target/`, `.cargo-home/`, `.tmp/`, git-ignored). Git is local only (no
remote configured).
