# Tenant memtable admission under the two-tenant burst

Compare [design §6](../../docs/design/memory-budget.md#6-recommendation-the-first-enforceable-change)
against the [original experiment](../2026-12-05-memory-baseline/README.md).

## Results

| Three runs, in run order | Fresh control | Candidate |
|---|---|---|
| Steady burst refusals / completed | 0/901, 0/900, 0/901 | 0/901, 0/901, 0/901 |
| Noisy burst refusals / completed | 0/53,470, 0/53,450, 0/53,471 | 3,574/53,463 (6.68%), 582/53,476 (1.09%), 0/53,473 |
| Flushes by end of idle (= new L0 segments here) | 194, 194, 194 | 183, 192, 194 |
| Flushes per million acknowledged rows | 6.45, 6.46, 6.45 | 6.48, 6.45, 6.45 |
| Live segments by end of idle | 15, 5, 10 | 4, 17, 15 |
| Compactions by end of idle | 26, 25, 25 | 29, 25, 26 |
| Compaction input + output bytes per ack row, post-driver | 19.47, 20.52, 21.15 | 21.72, 19.17, 19.47 |
| Separate probe: first 503 to successful retry (seconds) | 12.066, 12.060, 12.042 | 1.013, 1.018, 1.015 |

**Measured workload, not a fairness proof.** The original control refused
7.0–8.8% of steady and 7.1–8.7% of noisy burst requests. The repeat controls
never reached the global limit and refused neither tenant. In the candidate,
all refusals were temporary capacity refusals from noisy; credit from already
frozen data sufficed, so the burst caused **zero additional pressure freezes**.
There was no consistent increase in flushes, segments, or compaction per
acknowledged row. These runs do not establish that pressure freezes are free.
The separate probe did cause one pressure freeze per candidate trial and the
first retry succeeded; the control had to wait for its 12 s age deadline.

After reopening each store, the noisy/steady SQL row counts matched that run's
acknowledgements exactly: **27,412,500 / 825,000**, **28,941,000 / 825,000**,
and **29,250,000 / 825,000** on the candidate. All controls also reconciled.
The deterministic admission and one-pass progress guarantees are exercised in
[`admission.rs`](../../crates/vraxelith-storage/tests/admission.rs); they do
not depend on reproducing the baseline's refusal rates.

## What stays the same

- The exact `tenant_load` executable from the measured baseline (SHA-256
  `d72c5b83b2cf6a5596d2aa79d723867366f2cf28c2fcb13d711a2b3e7ca49f01`).
  Two tenants (`noisy`, `steady`); open-loop OTLP/HTTP logs; 500 valid records per request,
  512 in-flight cap **per tenant**. It counts refusals and **does not retry**.
- Phases `(seconds, noisy rows/s, steady rows/s)`: warm `(30,30000,5000)`,
  burst `(90,300000,5000)`, recover `(45,30000,5000)`, idle `(15,0,0)`.
  The original three query shapes run throughout: grouped service counts for both,
  heavy aggregation for noisy, and a 50,000-row result for steady. Client outcomes use
  the original reporter's phase label (the phase at reporting time, not an exact
  request arrival boundary).
- Production defaults except loopback listeners, fresh private store, and `auth = none`.
  WAL `sync = always`; 1 GiB memtable limit, 64 MiB flush threshold, 5 min age.
  Candidate defaults: floor 256 MiB, demand window 60 s, pressure-freeze minimum 1 MiB.
- Both arms carry the **same historical diagnostic patch** (SHA-256
  `106d88e01d8900b5a068325278e90d4d37264898ae39c0076bede4db56fd5ffe`).
  It runs the counting allocator, snapshot-retained sweep and 250 ms sampler. This
  matters: running a production candidate against the diagnostic baseline would change
  the workload's allocation cost. No profile capture, raw-WAL shortcut or other
  diagnostic settings are enabled.

## What's new

- `base-1..3` are the original saved runs, not the pilot. `control-1..3` rerun the
  **same** archived diagnostic server (SHA-256
  `324b2cad1ab39d977d1cfd00bd1e11495721bcda9105b00a1586412feeca7641`).
  `candidate-1..3` use `d99dc2d8243ee76c971efc6c78d953da2ecf8885` with the unmodified
  diagnostic patch on a private source copy (candidate server SHA-256
  `db22666c97f72fbdd50788d65ae06cca41591477d440ee78105ae7ff76aa61ef`).
  Both are release binaries; same
  AMD EPYC 7763 / 16 logical CPUs. Compare fresh control to candidate for costs.
- Fresh stores and processes for every arm/run. Guard start: load1 <2, MemAvailable
  ≥22 GiB and free disk ≥8 GiB. Guard during workload and restart: abort at server RSS
  ≥16 GiB, system reserve <6 GiB or free disk <2 GiB. Only an observed listener owned
  by the spawned process is contacted. A failed trial is not silently discarded.
  Keep the driver's synthetic one-minute timestamp range in a single hourly partition
  (as in the saved runs); do not start a load trial near an hour boundary.
- Capture engine counters at two boundaries: the final 250 ms sample at/before
  `idle_start + 15s` (directly comparable with archived data), and `/admin/stats`
  immediately after the driver exits (includes its query tail; byte/reason counters).
  Compare published flushes, pressure-triggered freezes, live and sampled-peak segment
  counts, compactions, and compaction input+output bytes per acknowledged row. A pressure
  freeze is **not** necessarily one *extra* flush; compare flushes per million rows.
- The all-valid driver counts HTTP 200s × 500 per tenant. Check engine accepted
  and rejected rows, per-tenant live `SELECT COUNT(*) AS n FROM logs`, **SIGTERM and
  wait for a clean exit**, start a **different server process on the same data**,
  and check both SQL counts again. Nothing is re-sent. The archived runs deleted their
  data; they cannot retrospectively supply this or exact compaction bytes.
- Separate returning-tenant latency fixture: one real server, `L = flush threshold =
  4 MiB`, age **12 s** so the control is not a five-minute timeout. Fill with identical
  500-row logs requests from `noisy` to within one request of `L`, without crossing a
  size threshold or generating a refusal. `steady` then sends that identical body
  and, after each 503, retries the **same bytes**, honoring `Retry-After: 1`. Nothing
  else ingests or forces a flush. Time is monotonic, from receipt of the initial 503
  to receipt of the successful 200. This is **client-observed time at 1 s resolution**,
  not internal flush latency or a percentile of the open-loop workload. Each probe
  independently reconciles its 200s across restart.

## Interpretation limits

The offered load is fixed; achieved pressure is not. Use actual refusal counts and
peak combined memtable bytes, not the offered rate alone, to tell whether a control
hit capacity. A diagnostic server on a shared host with generated, repeated logs is
not a production throughput or latency guarantee. Client ack latency is the **maximum
of per-second p99s**, not the p99 over a pooled set of individual requests.

Maintenance continues during the 15 s idle phase and during shutdown. The fixed-end
and post-driver counts describe work completed by their stated cutoffs, not a fully
compacted store or lifetime write amplification. With this workload all rows fall in
one hourly partition, so each flush publishes one L0 segment; live segments also
reflect completed merges. A clean reopen tests persisted row *cardinality*, not each
row's identity or crash recovery after a power failure.

## Reproduce

Python 3.11+, Linux `/proc`, GNU `patch`, release Rust toolchain/dependencies as in
`scripts/env.sh`; no network, Collector or external service needed. Work outside the
checkout, in a **fresh** scratch directory on the same host/filesystem. Only the tiny
evidence output belongs in this folder.

```bash
# From the worktree root. Set SCRATCH to a private repo-local disposable path.
D=bench-results/2026-12-14-tenant-admission
# CACHED_CARGO_HOME and CACHED_SERVER_TARGET point to prepopulated release caches;
# build.sh copies them instead of writing to shared locations.
bash "$D/build.sh" d99dc2d "$SCRATCH/candidate-build" "$CACHED_CARGO_HOME" "$CACHED_SERVER_TARGET"
# Use the archived vraxelith-memdiag and tenant_load above. If not available,
# build the control with the same build.sh at 8877fbb (production code identical
# to original base 1a7eda9), and cargo build --release --frozen -p vraxelith-bench
# --bin tenant_load from the unpatched baseline checkout, with private caches.
bash "$D/series.sh" "$CONTROL" "$SCRATCH/candidate-build/target/release/vraxelith" \
  "$DRIVER" "$SCRATCH/runs" "$SCRATCH/raw"
python3 "$D/analyze.py" --raw "$SCRATCH/raw"  # tables and cross-checks
```

`series.sh` refuses to overwrite an existing trial. `python3 analyze.py` with no
arguments analyzes the included evidence. `raw/*-client.jsonl.gz`
is the original unmodified client output (gzip for space). Each line of
`raw/*-samples.jsonl.gz` is `[unix_s, ingested_rows, flushes, compactions, segments,
noisy_memtable_bytes, steady_memtable_bytes]`, projected from the diagnostic sampler.
Per-trial JSON preserves exact counter snapshots, server/driver digests, host guard
data, acknowledgement/reopen counts, and (separate probe only) each HTTP attempt.
