# Benchmarks: a three-minute guide

This page explains the latest measured result, what it does and does not
show, and how to check it against the raw data. The full history, including
older in-process engine benchmarks, is in [`BENCHMARKS.md`](../BENCHMARKS.md).

> Vraxelith is pre-release and **not production-ready**
> ([`PRODUCTION_READINESS.md`](../PRODUCTION_READINESS.md)). No comparison
> with other systems has been run.

## The result

**On one node, the concurrent maintenance build (`de1afdc`, the storage
code on `main`) sustained 75,000 records/s for 30 minutes of load in both
of its runs:**

- no refused writes and no retries;
- post-drain row counts matched the offered counts for each signal;
- every predeclared sustained-load criterion passed.

Scope:

| Aspect | What was measured |
|---|---|
| Node | One server process. The load generator, OpenTelemetry Collector v0.166.0 and server ran on the same machine over loopback. |
| Workload | Synthetic mixed OTLP: 50% logs, 30% spans, 20% metric points, with concurrent queries, sent through the Collector over OTLP/gRPC. |
| Settings | Durable: `sync = always` (a write is acknowledged only after `fsync`), otherwise server defaults. |
| Rate and duration | 75,000 records/s offered. Each run: 30 minutes of load, then 5 minutes idle (the drain), so about 135 million records per run. |
| Builds | Each build under test plus a record-only diagnostic patch that logs timing and memory events. |
| Runs | Four per experiment, in the order A, B, B, A. Every attempt was kept; nothing was rerun. |

Host and setup details are in the
[report](../bench-results/2026-11-28-concurrency-ab-75k-early-release/README.md#setup);
[`raw/runs.log`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/raw/runs.log)
records host load, free memory, disk and binary hashes for each run. The
2026-11-28 reports do not restate the hardware. Earlier Collector runs in
the same series describe 16 vCPUs under WSL2
([transport report](../bench-results/2026-11-24-collector-transport-50k/README.md#limits)),
where `fsync` latency is not representative of bare metal ([R-01](../RISKS.md#r-01)).

## The two completed comparisons

Both experiments compare **A**, the older build in which flushes and merges
take turns (`d4fc6ad`), with **B**, a concurrent build. The table shows B's
two runs; A's runs are in the last rows.

| | Concurrency A/B, results in `cc0b92d` | With early batch release, results in `6d55b63` |
|---|---|---|
| Report | [`2026-11-28-concurrency-ab-75k/`](../bench-results/2026-11-28-concurrency-ab-75k/README.md) | [`2026-11-28-concurrency-ab-75k-early-release/`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/README.md) |
| Build B | `f852202`: memory reservations, flush and merge preparation outside the publication lock, two background workers | `de1afdc`: the same, plus releasing each finished input batch before its replacement loads |
| Sustained 75k (C1-C6) | **Met** in both runs | **Met** in both runs |
| Refused writes / retries | 0 / 0 | 0 / 0 |
| Post-drain row counts against offered counts, per signal | Matched | Matched |
| Longest time from flush due to file publication | 2.0 and 1.9 s (A: 70.4 and 47.7 s) | 1.8 and 1.8 s (A: 46.8 and 66.2 s) |
| Flush waiting while a merge ran | 232 and 236 s, 82% below the lower A run | 223 and 231 s, 83% below the lower A run |
| Merge memory checkpoints over the allowed margin | 95 of 6,903 and 184 of 6,809; largest excess over the reservation 288.8 MB | 0 of 12,767 and 0 of 13,360; largest excess over the reservation 19.1 MB, within its batch |
| Peak maintenance reservations (budget 1,611 MB) | 953 and 1,034 MB | 885 and 975 MB |
| Peak whole-server RSS | 12.0 and 12.6 GB | 10.5 and 11.3 GB |
| **Verdict** | Question A **no**: the predeclared merge memory-accounting criterion (part 4) failed. Question B **met**. | Question A **yes**: every part passed. Question B **met**. |
| A runs: refused writes / Collector retries | 163 / 50 and 83 / 20 | 97 / 22 and 161 / 50 |
| A runs: peak whole-server RSS | 6.9 and 5.3 GB | 5.0 and 7.1 GB |

What this means:

- **The first experiment's verdict stands.** The later result is
  reported alongside it, not as a correction.
- Question A asked whether concurrent preparation removed the flush waits
  behind merges **and** kept merge memory within its accounting. Question B
  asked whether 75k was sustained. They are answered separately.
- **Memory is not solved.** The whole server still used about 1.5 to 2
  times the RSS of the serialized A runs. This is reported, not judged.
  [R-28](../RISKS.md#r-28) (no process-wide memory budget) stays open, and
  the earlier 2.0 GB bound on RSS growth during a span merge
  ([2026-11-26](../bench-results/2026-11-26-spans-stream-ab/README.md))
  stays recorded as failed.
- **Limits:** two runs per build, diagnostic builds, one host, synthetic
  data, and no tuning or higher rates. The second experiment ran at a
  different time from the first, so the difference between the two B
  builds is reported, not a controlled comparison.

## Three distinctions

**A flush wait is not the time until a query finds a record.** A record
can be queried as soon as its write is acknowledged, while it is still in
memory. In the early-release B runs, the time from the Collector's
acknowledgement until a query returned a probe record was 240 to 251 ms at
the median and at most 358 ms at p99. The Collector's 200 ms batch timeout
accounts for most of that
([transport report](../bench-results/2026-11-24-collector-transport-50k/README.md)). A *flush* later writes a full in-memory table to a Parquet
file. In the A runs, flushes waited up to 70 s behind merges.
Those waits delayed no queries, but in-memory data reached its 1 GiB limit
and the server refused writes.

**Delivery after retries is not delivery without retries.** In every run
of both experiments, A runs included, post-drain row counts matched the
offered counts for each signal (fixture and probe rows excluded). A count
shows that nothing went missing in total; it does not check each row's
identity. In the A runs, matching counts needed the Collector to resend
writes the server had refused, which the runs counted as Collector retries.
The sustained-load criteria (C4 and C5) require zero refusals and zero
retries. So the A runs' counts matched but they did not sustain 75k; the
B runs did both.

**Reserved maintenance memory is not the server's resident memory.** Before
a flush or merge runs, the server reserves an estimate of the memory it
needs from a 1,611 MB (1.5 GiB) maintenance budget. While a merge runs, it
compares measured use with that reservation after every output batch. The
allowed margin at each checkpoint is the size of that batch (zero when the
inputs are first decoded and when the output file is closed). In the second
experiment no checkpoint exceeded it, and peak reservations stayed within
the budget. *Resident memory* (RSS) is everything the operating system
counts for the process: in-memory tables, queries, and memory the allocator
keeps after use. That reached 10.5 and 11.3 GB. The accounting criterion
passing does not bound RSS.

## From a headline to the evidence

Take "1.8 s, the longest time from flush due to file publication" in the
early-release experiment:

1. **Criteria.** Question A, part 1, requires at most 10 s in both B runs.
   The definitions and both questions are in
   [Definitions](../bench-results/2026-11-28-concurrency-ab-75k/README.md#definitions-implemented-in-section10py)
   and
   [Question A](../bench-results/2026-11-28-concurrency-ab-75k/README.md#question-a-did-concurrent-preparation-remove-flush-waits-behind-merges)
   of the first report. They were committed before any run and reused
   unchanged. C1-C6 come from the
   [compaction backlog report](../bench-results/2026-11-25-compaction-backlog-75k/README.md#criteria-written-before-any-run).
2. **Result.** The
   [results](../bench-results/2026-11-28-concurrency-ab-75k-early-release/README.md#results)
   of the early-release report give each verdict.
   [`analysis.md`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/analysis.md)
   gives every number, generated by
   [`analyze.py`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/analyze.py).
   For this one, see "Flush timing, full load", column "Due -> publication
   max".
3. **Raw data.**
   [`raw/`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/raw/)
   holds, per run, the generator report (`NAME.json.gz`), the server's
   timing and memory events (`NAME-events.jsonl.gz`), and the server,
   Collector and disk logs.
4. **Check the analysis yourself.** This needs only Python 3, takes about
   30 seconds, and writes nothing into the repository:

   ```bash
   B=bench-results/2026-11-28-concurrency-ab-75k-early-release
   PYTHONDONTWRITEBYTECODE=1 python3 $B/analyze.py $B/raw rab-a-1 rab-b-1 rab-b-2 rab-a-2 > /tmp/analysis.md
   diff /tmp/analysis.md $B/analysis.md && echo identical
   ```

   With arguments, `analyze.py` writes to standard output. Without them,
   it overwrites the committed `analysis.md`.
5. **Rerun the experiment.** Four attempts take about two and a half hours
   on a quiet machine.
   [`run.sh`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/run.sh)
   runs one 35-minute attempt (`run.sh NAME 75000 a|b`). Before using it:
   - Build each arm from its commit plus its patch: B is `de1afdc` +
     [`diag-de1afdc.patch`](../bench-results/2026-11-28-concurrency-ab-75k-early-release/diag-de1afdc.patch);
     A is `d4fc6ad` +
     [`diag-d4fc6ad.patch`](../bench-results/2026-11-28-concurrency-ab-75k/diag-d4fc6ad.patch).
   - Build `loadgen` from
     [`crates/vraxelith-bench/src/bin/loadgen.rs`](../crates/vraxelith-bench/src/bin/loadgen.rs)
     and download the OpenTelemetry Collector v0.166.0 core release.
   - The script expects all three binaries under `.tmp/` and the
     repository at a fixed absolute path (`R=` on its first lines). Edit
     `R=` for your machine.
   - The guards expect about 22 GiB of available memory and at least
     8 GiB of free disk.
