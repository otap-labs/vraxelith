# Trim fallback A/B at 75k

**Question.** Does a 10 s fallback trim during long compaction rounds
materially lower peak server RSS at sustained 75k, at an acceptable CPU and
latency cost?

Background: [`../2026-11-29-r28-peak-rss/`](../2026-11-29-r28-peak-rss/README.md)
showed that the 10-12 GB peaks are freed glibc memory that stays resident
between trims. The production trim runs only after a compaction round that
merged, and the peaks fell in the longest rounds (up to 139.5 s).

Rules below were written and committed before any measured run. Results
are appended after the runs; the rules are not edited afterwards. This is
a benchmark branch: production defaults are unchanged, and promotion is a
separate decision.

## Arms and binary

**One binary for both arms:** `vraxelith-trimfb-26de082`.
- sha256 prefix `74bc3440291132a7`, release `-p vraxelith-server`.
- Built from `26de082` (this branch) + [`diag-trimfb.patch`](diag-trimfb.patch)
  (sha256 prefix `08c382b97469ec84`).

**The arm is one config line.**
- **A:** no fallback; the round-end trim only (today's default path).
- **B:** `storage.compaction_malloc_trim_fallback = "10s"`.

**Policy in B (`26de082`):**
- **Trigger.** A third maintenance worker calls `malloc_trim(0)` once
  10 s have passed since the last trim ended (or, before any trim, since
  the round started merging). It fires only while a compaction round is
  merging, including during one long merge. Rounds that merge nothing, so
  an idle server, never arm it.
- **Coalescing.** Trims never overlap. A round-end trim is skipped,
  counted as coalesced, while a fallback trim runs or within 2 s after one
  ends. The fallback's own deadline restarts after every trim.
- **No locks or slots.** The worker holds no engine lock or maintenance
  slot across the trim; shutdown wakes and joins it.
- **Unchanged:** the round-end trim, the disable switch
  (`compaction_malloc_trim = false` disables both), Linux/glibc-only
  support, and the default (no fallback).

**Focused tests (`crates/vraxelith-storage/tests/maintenance.rs`)**, before
any run:
- `the_fallback_trims_during_a_paused_merge_and_holds_nothing`:
  - the fallback fires while a merge is paused in its round;
  - while the fallback trim is itself paused, ingest, an explicit flush
    and `compact()` complete, and the released merge finishes its round;
  - the round's trim is coalesced;
  - once the round ends, no further trim runs while idle;
  - shutdown joins the workers.
- `shutdown_joins_the_fallback_worker_during_a_merge`: an armed fallback
  with a deadline 1 h away; shutdown waits for the merge, then joins all
  three workers within 1 s.

Both tests passed 20 of 20 repeats. Storage and server suites,
`cargo fmt` and Clippy (`-D warnings`) pass.

**Diagnostics (record-only, the same in both arms).**
- [`diag-trimfb.patch`](diag-trimfb.patch) is the published event patch
  (`diag-de1afdc.patch`: flush, merge, publication-lock and merge-memory
  events), plus:
  - a `trim` event: start, end, fallback or round-end, and VmRSS and
    RssAnon from `/proc/self/status` before and after;
  - `trim_coalesced` and `round` events.
- It has no counting allocator, no `mallinfo2` and no 200 ms sampler;
  those high-overhead R-28 diagnostics are left out.
- RSS comes from `loadgen`, as in the published runs (1 s, smaps every
  5 s).

## Setup

**Harness:** [`run.sh`](run.sh) is the published early-release `run.sh`
with only the binary, the arm's config line, the output directory and
the scratch paths changed. Unchanged:
- pinned Collector v0.166.0 and `collector-grpc.yaml`;
- `loadgen`, the mixed gRPC workload at 75,000 records/s;
- 1800 s load plus 300 s idle (drain);
- glibc defaults, `sync = always`, server defaults;
- the same guards: 16 GiB server RSS, 4 GiB Collector RSS, a 6 GiB
  reserve, start only with at least 8 GiB of disk free, stop below 3 GiB,
  quiet host.

**Order:** `tfb-a-1`, `tfb-b-1`, `tfb-b-2`, `tfb-a-2` (ABBA), each in a
fresh data directory. Every attempt is kept; there are no reruns.

**Instrumentation check (`check/`, not evidence):** one 120 s run per arm
(`tchk-a-1`, `tchk-b-1`) to confirm that every input is recorded.

## Rules (fixed before the runs; `analyze.py` implements them)

- **R1 Material peak-RSS reduction (primary).**
  - Peak server RSS over load and idle, from loadgen's 1 s VmRSS.
  - Each B run's peak must be at most **70%** of the lower A peak, a
    reduction of at least 30%.
- **R2 Maximum CPU cost.**
  - The mean of server CPU seconds per million acknowledged records (load
    phase) must be at most **105%** of the A mean.
  - Run-to-run spread in this measure has exceeded 5% before (23.2 and
    20.4 in the two published B runs), so the direct cost is reported too:
    total trim time and trim count. Only the means are judged.
- **R3 No latency regression.**
  - For each metric, the worse B run must not exceed
    **max(worse A x 1.2, worse A + floor)**:

    | Metric | Floor |
    |---|---|
    | ingest request p99 | 2 ms |
    | trace query p99 | 10 ms |
    | window query p99 | 10 ms |
    | longest flush due -> publication | 1 s |
    | p99 flush due -> publication | 0.5 s |
    | longest acknowledgement gap (loadgen gaps > 100 ms) | 100 ms |

  - The count of acknowledgement gaps is reported, not judged.
- **R4 Integrity (B runs).** Each B run must:
  - complete 1800 s of load and the drain, with no guard stop;
  - have 0 generator retries and 0 Collector retries;
  - reconcile exactly per signal (logs, spans, metric points);
  - have 0 query mismatches.
- **Incomplete.** If either A run fails to complete, there is no verdict.
  An incomplete B run fails R4.
- **Verdict.** The fallback **earned its cost** only if R1, R2, R3 and R4
  all pass.
- **Prediction (recorded, not a criterion):** B peak RSS of about **4 GB**.
  - Derivation: live high-water about 1.2 GB, plus 10 s at the p90
    accumulation rate of 184 MB/s, plus about 1.1 GB that trims do not
    return.

**Reported, not judged:**
- actual trim gaps (p50, p99, max, and gaps over 30 s);
- trim count by source, coalesced count and durations;
- RSS released;
- load-end and post-idle RSS;
- request maximum;
- flush delay p50;
- rejections.

## Results

All four attempts completed 1800 s of load and the 300 s drain, with no
guard stop: `tfb-a-1`, `tfb-b-1`, `tfb-b-2`, `tfb-a-2`.
- They are kept in `raw/`, with `runs.log`.
- [`analysis.md`](analysis.md) is generated by `analyze.py`. There are no
  reruns.

### Decision: **the fallback earned its cost.** R1, R2, R3 and R4 all pass.

| Rule | A runs | B runs | Limit | Result |
|---|---|---|---|---|
| R1 peak RSS | 10,877 and 11,428 MB | **4,393 and 4,176 MB** (-60% and -62% against the lower A peak) | 7,614 MB | pass |
| R2 CPU s per M acked | 24.44, 24.25 (mean 24.35) | 23.80, 22.36 (mean 23.08, -5.2%) | +5% | pass |
| R3 latency | worse of ingest p99 5.71 ms, trace p99 69.7 ms, window p99 82.6 ms, flush max 2.08 s, flush p99 1.63 s, ack gap 0 | 5.31 ms, 63.6 ms, 78.7 ms, 1.91 s, 1.43 s, 0 | x1.2 or + floor | pass |
| R4 integrity | complete, exact | complete, exact, 0 retries, 0 mismatches | - | pass |

**Prediction:** about 4 GB. Measured: 4.39 and 4.18 GB (4,393 and
4,176 MiB).

### Reported, not judged

| Run | Trims (fallback) | Coalesced | Trim ms p50 / p99 / max | Trim total s | Longest gap after the first trim | Gaps > 30 s | Load-end RSS | Post-idle RSS |
|---|---|---|---|---|---|---|---|---|
| tfb-a-1 | 221 (0) | 0 | 253 / 696 / 1,253 | 60.9 | 133.1 s (from 1099 s) | 6 | 3,393 MB | 592 MB |
| tfb-b-1 | 209 (101) | 42 | 306 / 544 / 1,006 | 65.1 | 15.9 s | 0 | 2,578 MB | 804 MB |
| tfb-b-2 | 266 (71) | 18 | 261 / 493 / 594 | 73.1 | 15.7 s | 0 | 1,214 MB | 566 MB |
| tfb-a-2 | 149 (0) | 0 | 297 / 1,031 / 1,519 | 49.7 | 152.9 s (from 1100 s) | 8 | 2,544 MB | 727 MB |

- **The fallback fired where intended.**
  - Every fallback trim in load started while a merge was running: 101
    and 71.
  - 5 and 3 fired inside the longest single merge of the run (logs L4,
    57.9 and 35.1 s).
  - The longest rounds were similar in both arms (120-138 s), but in B
    no gap between trims exceeded 16 s after the first trim.
  - The first trim came at about 19 s in every run (warm-up); the 19 s
    "max gap" in `analysis.md` is that interval.
- **Coalescing.**
  - 42 and 18 round-end trims were skipped as coalesced.
  - Engine counters match the events (the only difference is a trim
    after the last `/metrics` scrape).
  - No trims overlapped (one gate).
- **Idle.** After load stopped, A ran 3 and 1 round-end trims, and B 1
  each. B's was a fallback, during a drain-time merge; no fallback fired
  without a merging round.
- **Direct cost.**
  - Trim time totalled 65 and 73 s in B, against 61 and 50 s in A: about
    +14 s per 1800 s run, about 0.1 CPU-s per million records.
  - That is within the run-to-run spread of total CPU: B's total CPU was
    lower than A's in both runs.
  - Individual trims were shorter in B: p99 0.49-0.54 s against
    0.70-1.03 s; max 1.0 s against 1.5 s.
- **Latency and delivery.**
  - No acknowledgement gap over 100 ms in any run; request max 30-49 ms.
  - 0 generator or Collector retries and 0 rejections.
  - Delivery was exact for every signal in every run: 67,500,000 logs,
    40,500,384 spans, 27,000,000 metric points.
- **Post-idle RSS** was mixed (566 and 804 MB in B, against 592 and
  727 MB in A). The fallback is not meant to change idle; this is not
  judged.

### Limits

- Two runs per arm, one host (WSL2), one rate, synthetic and
  compressible data.
- The benchmark build is `26de082` plus record-only events (the same
  binary for both arms).
- RSS is sampled at 1 s, so a sub-second peak could be missed in either
  arm.
- glibc defaults only; no allocator alternative was tried.
- The R2 pass reflects no measurable cost at this noise level (the B mean
  was lower). It is not evidence that the fallback saves CPU.
- Not tested: other rates, other `merge` sizes, or query-heavy load.

**Not done (separate decisions):**
- promotion to the production default;
- allocator swaps;
- per-arena attribution;
- a higher ingest rate.
