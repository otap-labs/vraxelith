# Compaction backlog at 75k: does work waiting for compaction keep growing?

## Result

**Eligible compaction work did not keep growing at 75k in the one complete
run. The pre-registered overall answer is not reached: the second 75k run
hit the 16 GiB server RSS guard at 926 s of 1800 s.**

The failures are elsewhere:
- **Flush latency.** Flushes wait behind long merges that hold the
  manifest lock. Memtables reach the 1 GiB hard limit at 75k, with
  memtable-budget rejections and Collector retries.
- **Merge memory.** Span and metric merges at level 3 add 8-11 GB of RSS
  within 20 s.

Both also appear in the 30-minute 50k control, more mildly. The 8-minute
ramp runs were too short to show them.

| Run | C1 drain | C2 W growth | C3 flush delay growth | C4 headroom | C5 delivery | C6 large merges | Answer |
|---|---|---|---|---|---|---|---|
| c50k-1 | pass | not growing | not growing | FAIL (959 MB peak, 115 MB headroom) | pass | 15 | does not keep growing |
| s75k-1 | pass | not growing | not growing | FAIL (at the limit; 164 rejections) | FAIL (40 Collector retries) | 28 | does not keep growing |
| s75k-2 | pass in w2-w3 | n/a (cut short) | n/a (cut short) | FAIL (at the limit; 151 rejections) | FAIL (RSS guard at 926 s; 30 Collector retries) | 7 | incomplete |

Overall at 75k, by the pre-registered rule: **not established**. One
complete run says "does not keep growing", and the other did not complete.
s75k-2 was not rerun: the plan was three runs, and rerunning until a 75k
run completes would select the outcome.

- **Eligible waiting work (W) drains repeatedly during load.**
  - It reached zero picks:
    - 19-35 times per 5-minute window at 50k;
    - 2-34 times at 75k (s75k-1). The lowest count was w5: 2 drains, mean
      28 MB, peak 95 MB, then 17 drains in w6;
    - 25-35 times in s75k-2's windows.
  - Longest stretch with W > 0:
    - 74 s at 50k;
    - 168 s and 102 s at 75k.
  - W was at zero at the end of the s75k-1 load (eligible work, excluding
    the merge in progress). Both completed runs drained during idle; the 50k
    control drained 53 s after its load ended.
  - Peak W is small: 95 MB at most, against a 512 MiB merge cap.
  - Total live segments, measured separately, rose to 148-166 in s75k-1
    (59-66 at 50k), while W kept returning to zero. Live segments include
    groups below `min_segments` (late data in older partitions) that the
    picker never selects. That is why the ramp's criterion E overstated
    the backlog.
- **Due-to-flush-start delay does not trend, but it is long.**

  | Run | p50 | p99 | max |
  |---|---|---|---|
  | 50k | 0.00 s | 33 s | 41 s |
  | 75k (s75k-1) | 0.94 s | 34 s | 46 s |
  | 75k (s75k-2) | 0.81 s | 41 s | 48 s |

  Of flushes that waited more than 10 s, the share that overlapped a merge
  in progress, and the share of their waiting time that fell inside
  merges (mostly level-3 and level-4 merges of 6-24 MB compressed input
  running 25-55 s):

  | Run | Long waits overlapping a merge | Waiting time inside merges |
  |---|---|---|
  | c50k-1 | 40 of 40 | 87% |
  | s75k-1 | 104 of 107 | 81% |
  | s75k-2 | 29 of 32 | 83% |

  `compact_round` holds the manifest lock for each whole merge, and a
  flush needs that lock.
- **Memtable headroom.**
  - At 75k, memtables sat at the 1 GiB hard limit:
    - s75k-1: from w4 to the end of the load;
    - s75k-2: in w2.
  - The server refused 164 and 151 exports with `resource exhausted`. The
    Collector retried them (40 and 30 retry log lines) and grew to
    1.1-1.3 GB RSS, against about 230 MB at 50k.
  - The 50k control came within 115 MB of the limit but never refused.
- **Merge memory (R-28).**
  - The largest 20 s RSS rises in every run (+8 to +11 GB) occurred during
    level-3 span or metric merges, which still concatenate all decoded
    input in memory; only logs use the streaming merge.
  - Peak server RSS:
    - 13.4 GB in the 50k control;
    - 11.1 GB in s75k-1;
    - s75k-2 crossed 16 GiB 37 s into a level-3 metrics merge, and the
      guard stopped it.
- **Delivery and queries.**
  - c50k-1 and s75k-1 reconciled every signal exactly: 90.0 M and
    135.0 M records.
  - There were no generator retries.
  - Query mismatches:
    - c50k-1 and s75k-1: 0;
    - s75k-2: 2, both `None` (no response), consistent with queries in
      flight when the guard killed the server. No query returned a wrong
      result.
  - s75k-2 could not be reconciled because the server was stopped.
  - Acknowledgement to queryable: p50 238-247 ms, p99 290-641 ms (641 ms
    in s75k-1).

`analysis.md` has every window. Raw files: `raw/NAME.json.gz` (generator),
`raw/NAME-events.jsonl.gz` (server events), and the server, Collector and
disk logs. `raw/runs.log` has the hashes and host state per run.

### Caveats

- One 50k control and one complete 75k run, 30 minutes each.
- The diagnostic build writes about 6,000 JSON lines per run; its overhead
  was not measured separately. The storage tests pass with and without
  events enabled.
- W counts work the picker would select, excluding the inputs of the
  merge in progress. A long merge therefore shows as in-progress work, not
  as W.

## Question

At 75,000 records/s through the Collector (gRPC export), does work waiting
for compaction keep growing while ingestion continues?

The rate ramp (`../2026-11-24-collector-rate-ramp/`) judged this with
total live segments, which also counts segments that will never be
merged under the picker's rules. For example, about 10% of records are
late, and their small segments in older hour partitions can sit below
`min_segments`. That proxy split the two 75k runs 1/2. This run measures
the eligible work directly.

It does not choose a compaction optimization or publish 75k as sustained
capacity.

## Setup

- **Workload and guards:** the same pinned gRPC workload as the rate ramp:
  - Collector v0.166.0 (sha256 `992df5f4a45c1cda`), `collector-grpc.yaml`
    byte-identical (`1d1636c5ceaab883`);
  - `loadgen` (`491028506147c173`);
  - mix 50% logs, 30% spans, 20% metric points, with concurrent queries
    and probes;
  - production defaults with `sync = always`;
  - the same guards.
- **Runs:** load 1800 s, then 300 s idle (to see the post-load drain).
  Fresh data directory per run.
- **Order:** `c50k-1` (control), `s75k-1`, `s75k-2`.
- **Server:** `vraxelith-diag-fd9eadf`, a diagnostic build of `fd9eadf`
  (`diag-fd9eadf.patch`, `build.sh`). The patch only reads engine state
  and appends JSON lines to `VRAXELITH_DIAG_EVENTS`; production code is
  unchanged. Events:
  - `flush_start` / `flush_end` per memtable. The due time is set where
    the memtable becomes due:
    - size: when `insert_mem` freezes it at `memtable_flush_bytes`;
    - age: `created + memtable_max_age`, recorded when a flush pass
      freezes it.

    Forced (shutdown) flushes are excluded.
  - `merge_start` / `merge_end` with output level, inputs and bytes.
  - `eligible`, after every flush publish and every merge start and end
    (the only points where it can change).

## Measures

- **Eligible waiting work W(t):** the segments and bytes that
  `pick_compaction`'s rules would select now. Rules:
  - group by stream, partition and level; a group needs `min_segments`
    (4);
  - inputs are taken oldest first, up to `max_input_bytes` (512 MiB), and
    a pick needs at least 2 inputs;
  - picks repeat within a group while at least 4 remain.

  The inputs of the merge in progress are excluded and reported
  separately as in-progress bytes. W is a step function between events.
- **Due-to-flush-start delay:** per memtable, from becoming due to its
  flush starting (`flush_memtable` entered, manifest lock held).
- **Memtable headroom:** `memtable_hard_limit_bytes` (1 GiB) minus
  buffered memtable bytes, from the generator's 1 s samples.
- **Total live segments:** reported separately. It is not used to answer
  the question.
- **Large merge:** a merge whose output level is at least 3 (every input
  has been through at least two merge rounds).

## Criteria (written before any run)

The load phase is split into six 5-minute windows, w1 to w6. w1 is warm-up.

| | Criterion |
|---|---|
| C1 drain | In every window w2-w6, W reaches zero picks at least once |
| C2 no growth in W | Not growing. Growing means mean W bytes in both w5 and w6 exceeds 1.5x the larger of w2 and w3 (and exceeds 16 MiB) |
| C3 no growth in flush delay | Not growing. Growing means the p99 due-to-flush-start delay in both w5 and w6 exceeds 1.5x the larger of w2 and w3 (and exceeds 2 s) |
| C4 headroom | Memtables never at or above 80% of the hard limit; 0 memtable-budget rejections |
| C5 delivery | 0 generator retries, 0 Collector export retries, exact per-signal reconciliation, 0 query mismatches, no safety stop, not generator-limited |
| C6 sufficiency | At least 5 large merges during load; otherwise the run is inconclusive |

- **Answer per run:**
  - "does not keep growing" if C1 and C2 hold;
  - "keeps growing" if C1 fails (from some window on, W never returns to
    zero) or C2 fails.
- **C3 and C4** report whether flush latency and memory headroom stay
  bounded. They do not change the answer to the question.
- **Overall at 75k:** "does not keep growing" only if both 75k runs say
  so; "keeps growing" if both say so; otherwise mixed.
- **The control** is evaluated the same way. If the control itself fails
  C1 or C2, the measure does not separate the rates, and the README says
  so.
