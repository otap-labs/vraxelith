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

(Appended after the runs.)
