# Final memtable admission check, 50k A/B (PARTIAL: 1 of 6 runs)

**Status: partial, no comparison.** Planned: three alternating pairs of
`aa02cc9` (base) and `b04c0e1` (new, final capacity check under the
ingest-order lock). Only `base-1` ran. The remaining five runs (`new-1`,
`base-2`, `new-2`, `base-3`, `new-3`) were skipped when work was paused for
a recovery bug (RISKS R-37). Whether the final check adds a measurable
ingest cost at 50k is **not answered** by this data.

## Question

Does the final capacity check (b04c0e1) add a measurable ingest cost at
50,000 records/s? Correctness is covered by `tests/admission.rs`.

## Setup

- Production configuration in both arms (defaults: streaming logs
  compaction, flush priority between merges, trim after compaction,
  `sync = always`, glibc defaults), separate generator `loadgen`
  (ad4647b, sha256 `60eae05c...`), 480 s load at 50,000 records/s, 120 s
  idle. Guards: start only with 22 GiB available; stop at 16 GiB server
  RSS or a 6 GiB reserve; quiet host (load1 < 2); disk free sampled every
  5 s, start only with 8 GiB, stop the server below 3 GiB.
- Same diagnostics in both builds (`diag-aa02cc9.patch`,
  `diag-b04c0e1.patch`, identical apart from the base commit):
  - flush, compaction and trim events (`diag-events-f657e85.patch` from
    `../2026-11-24-flush-priority-50k/`);
  - ingest timers (`timing.py`), R-33 definitions: order wait (waiting to
    acquire `ingest_order`), order hold (acquired until the memtable insert
    is done; includes the new final check), commit wait (after release
    until the WAL commit is acknowledged). Per-second sparse histograms
    (about 19% resolution) plus an event for every sample >= 50 ms.
- Build (`build.sh`): two worktrees, shared target directory. A first
  attempt produced identical binaries (cargo saw the second worktree's
  sources as up to date); `build.sh` now touches the sources and checks the
  compile log names the worktree. Server sha256: base `750cc13940c91b8e`,
  new `e15a635f02aad7e8`. `raw/runs.log` records the hash per run.
  loadgen's `git_commit` field is the HEAD of the main checkout it ran in,
  not the server build.

## Result (base-1 only)

See `analysis.md`. Load phase: 50,000 / 50,000 records/s accepted, 0
retries, ingest p99 41.0 ms, longest acknowledgement gap 155 ms (no gap >=
250 ms), order wait p99 0.025 ms (max 1.2 ms), order hold p99 0.131 ms
(max 11.7 ms), commit wait p99 29.4 ms (max 148 ms; 37 samples >= 50 ms),
peak memtable 457 MB, peak RSS 4.4 GB, no guard stop, disk never below
12 GiB. About 100 requests/s (500 records each), so the lock is lightly
contended at this rate.

## To finish

Run `run.sh new-1 new`, then the remaining pairs, and `analyze.py`. The
binaries in `.tmp/adm50/bin/` match the hashes above.
