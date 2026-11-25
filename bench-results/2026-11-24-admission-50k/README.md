# Final memtable admission check, 50k A/B

**Result: no measurable ingest cost.** Three alternating pairs of
`aa02cc9` (base) and `b04c0e1` (new: final capacity check under the
ingest-order lock), run in one session on a quiet host (20:10-21:10,
2026-11-24). The check sits inside the ingest-order critical section; that
section's exact mean time per request is 40.90 us (base, runs 40.56-41.56)
and 40.69 us (new, runs 39.61-41.63). The difference (-0.2 us) is smaller
than the run-to-run spread (about 1-2 us), and the median is in the same
histogram bucket in every run. `hist-base-1` is an earlier run of the base
build (08:12, another session, disk 99% full); it is reported separately
and not used in the comparison.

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

## Results

Per run (load phase, 480 s; `analysis.md` has every column). Timer
quantiles are histogram bucket upper bounds (4 buckets per power of two:
adjacent values differ by about 12-25%, e.g. 0.115 vs 0.131 ms); means are
exact sums over every timed request (48,024 per run, about 100 requests
per second of 500 records).

| Run | Accepted rec/s | Retries | Query mismatches | Ingest p99 ms | Longest ack gap ms | Order wait mean us / p99 ms | Order hold mean us / p50 us / p99 ms | Commit wait mean ms / p99 ms |
|---|---|---|---|---|---|---|---|---|
| base-1 | 49,992 | 0 | 0 | 26.6 | 108 | 1.53 / 0.029 | 41.56 / 49.2 / 0.115 | 4.33 / 14.7 |
| new-1 | 49,995 | 0 | 0 | 30.5 | 101 | 1.37 / 0.033 | 39.61 / 49.2 / 0.115 | 4.16 / 16.8 |
| base-2 | 49,997 | 0 | 0 | 27.5 | 813 | 1.39 / 0.033 | 40.59 / 49.2 / 0.115 | 4.97 / 14.7 |
| new-2 | 49,991 | 0 | 0 | 27.1 | 105 | 1.41 / 0.025 | 41.63 / 49.2 / 0.131 | 4.24 / 14.7 |
| base-3 | 49,996 | 0 | 0 | 25.6 | below 100 | 1.47 / 0.029 | 40.56 / 49.2 / 0.115 | 4.27 / 14.7 |
| new-3 | 49,997 | 0 | 0 | 29.6 | 824 | 1.41 / 0.025 | 40.83 / 49.2 / 0.131 | 5.20 / 16.8 |
| *hist-base-1* | *50,000* | *0* | *0* | *41.0* | *155* | *1.75 / 0.025* | *43.27 / 49.2 / 0.131* | *4.51 / 29.4* |

Spread per arm (this session, min-max, mean):

| Measure | base (aa02cc9) | new (b04c0e1) |
|---|---|---|
| Order wait mean | 1.39-1.53 us (1.47) | 1.37-1.41 us (1.40) |
| Order hold mean | 40.56-41.56 us (40.90) | 39.61-41.63 us (40.69) |
| Order hold p50 / p99 | 49.2 us / 0.115 ms in all runs | 49.2 us / 0.115-0.131 ms |
| Commit wait mean / p99 | 4.27-4.97 ms (4.52) / 14.7 ms | 4.16-5.20 ms (4.53) / 14.7-16.8 ms |
| Ingest p99 | 25.6-27.5 ms (26.6) | 27.1-30.5 ms (29.1) |
| Longest ack gap | below 100-813 ms | 101-824 ms |
| Accepted | 49,992-49,997 rec/s | 49,991-49,997 rec/s |
| Retries, query mismatches, guard stops | 0, 0, none | 0, 0, none |
| Server CPU per M acked | 22.7-23.6 s | 22.6-24.1 s |

Reading:

- **Lock section (where the check is):** means differ by -0.2 us, within
  the 1-2 us spread; medians are in the same bucket. The p99 moved one
  bucket (0.115 to 0.131 ms) in two of three new runs. That is within the
  histogram's resolution (one step is about 16 us at that point), and the
  means show no shift. The check itself is one read-locked comparison,
  far below what this method resolves. Order wait (lock contention) is
  about 1.4 us in both.
- **Ingest p99:** 2.5 ms higher on average in the new arm, but the ranges
  overlap (27.1 vs 27.5) and the lock section did not change. The p99 is
  dominated by the WAL commit wait (group-commit `fdatasync`), which the
  change does not touch; commit wait p99 differs by one bucket in two new
  runs. Not attributable to the check with three pairs.
- **Acknowledgement gaps:** one 813-824 ms gap in base-2 and in new-3,
  made entirely of commit waits (every slow sample overlapping it is
  `commit_wait`; order wait and hold stay below 0.4 ms). A storage stall
  on this host, seen in both arms. One gap overlapped a logs merge, the
  other nothing.
- **hist-base-1** (earlier session, disk nearly full): commit wait p99 29.4
  ms and ingest p99 41 ms against 14.7 and 26.6 ms in this session's
  base-1. Host conditions move these numbers more than the change does.

## Runs

`raw/runs.log` records each start (host load, memory, disk, server binary
hash) and end. Order base-1, new-1, ..., new-3; every run started with load
below 2, 27 GiB available and 66 GiB of disk; no guard stopped a run. Server
sha256: base `750cc13940c91b8e`, new `e15a635f02aad7e8` (checked before the
session); loadgen `60eae05cef2ef3e3`. `analyze.py` gained exact means
(timer sums / counts) for this session.
