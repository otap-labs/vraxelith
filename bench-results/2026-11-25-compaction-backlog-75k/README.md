# Compaction backlog at 75k: does work waiting for compaction keep growing?

RESULTS_PLACEHOLDER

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
