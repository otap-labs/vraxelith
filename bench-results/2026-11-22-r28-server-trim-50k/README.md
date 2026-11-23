# R-28: server malloc_trim(0) after compaction at 50,000 records/s

Question: does trimming at the end of compaction still reduce retained
server memory at 50,000 records/s, without a repeatable latency or flush
penalty? This repeats the matched 25k experiment
([`../2026-11-22-r28-server-trim/`](../2026-11-22-r28-server-trim/README.md))
at twice the rate. Diagnostic build only; the production default is
unchanged. PLAN step 12, R-28 (and R-36).

Generated tables: [`analysis.md`](analysis.md) (from `analyze.py`,
including every trim). Raw: `raw/NAME.json` (loadgen report and 1 s
timeline), `raw/NAME-events.jsonl` (server flush, compaction and trim
events), `raw/NAME-server.log`, `raw/NAME.log`, `raw/runs.log`.

## Build and method

- **Same binaries as the 25k experiment.** Server: `ad4647b` plus
  [`../2026-11-22-r28-server-trim/diag-trim.patch`](../2026-11-22-r28-server-trim/diag-trim.patch),
  sha256 `ae4f0ab57943c04a120bdbe65390c2f9e284cbf2da8570a788d6164d8e39cffe`.
  Generator: `loadgen` at `ad4647b`, sha256
  `60eae05cef2ef3e32705accf70c68f85bfaa4d18553f03971e3b546ab87fbb11`.
  Both were checked before the runs.
- **Trim placement.** The trim runs after `compact()` returns at least one
  merge, so the manifest lock is already released. It runs on a blocking
  thread, and the maintenance loop awaits it before the next flush check.
  Both arms use the same binary; only `VRAXELITH_DIAG_TRIM` differs.
- **Runs.** `run.sh` (the 25k script with `--rate 50000`; see
  `diff ../2026-11-22-r28-server-trim/run.sh run.sh`):
  ```
  for i in 1 2 3; do
    bench-results/2026-11-22-r28-server-trim-50k/run.sh off-$i off;  sleep 60
    bench-results/2026-11-22-r28-server-trim-50k/run.sh trim-$i trim; sleep 60
  done
  python3 -B bench-results/2026-11-22-r28-server-trim-50k/analyze.py
  ```
  Each run starts a fresh server process on an empty data directory.
- **Workload.** Same as 25k except the rate:
  - 50,000 records/s offered, open loop, for 480 s, then 120 s idle with
    no ingest and no queries.
  - Same signal mix and fixtures, with fixture-checked trace and window
    queries over HTTP.
  - glibc defaults, engine defaults (sync=always, synced watermark,
    current scheduler), `auth.mode = "none"`.
- **Quiet host.** Each run starts only once the 1-minute load average is
  below 2; it was 0.82-1.99 at start (`raw/runs.log`).
- **Guards.** Start only with 22 GiB available; stop at 16 GiB server RSS
  or below a 6 GiB reserve. On a stop, `loadgen` SIGKILLs the server and
  skips the idle period.
- **Host.** WSL2, 16 vCPUs, glibc 2.43, shared machine.
- **Known logging bug.** The `server ... exit=0` lines in `raw/runs.log`
  are wrong in both experiments: the script logged `$?` after `$(date)`.
  `run.sh` is fixed for future runs. The guard kills are recorded in each
  JSON's `safety_stop` and in the shell output: the three off servers were
  `Killed`.

## Safety stops

All three trimming-off runs hit the 16 GiB RSS guard at 303.4-304.3 s, so
they have no end-of-load or idle values. All three trim runs completed the
full 480 s and the idle period. The arms are compared over the common
interval, load start to 304 s, and the trim arm's remaining 176 s is
reported separately.

## Results over the common interval (0-304 s)

Computed from the 1 s timeline. Per-request latencies are not
timestamped, so "per-second max p99" is the 99th percentile of each
second's maximum request latency, not the p99 of all requests.

| Run | RSS at 304 s / max MB | Acked rec/s | Retries | Server CPU s per M acked | Per-second max p99 / max request ms | Longest ack gap ms |
|---|---|---|---|---|---|---|
| off-1 | 16,312 / 16,312 (guard) | 49,999 | 0 | 23.7 | 114 / 123 | 110 |
| off-2 | 16,045 / 16,045 (guard) | 49,999 | 0 | 23.7 | 142 / 803 | 728 |
| off-3 | 16,524 / 16,524 (guard) | 50,000 | 0 | 23.0 | 142 / 203 | 154 |
| trim-1 | 4,303 / 5,072 | 49,999 | 0 | 23.1 | 134 / 198 | 138 |
| trim-2 | 4,290 / 5,313 | 49,998 | 0 | 23.3 | 121 / 126 | 124 |
| trim-3 | 3,666 / 4,652 | 50,000 | 0 | 22.9 | 133 / 154 | 151 |

Query p99 is available only for each run's full load phase. The off
runs' phases are this same interval:

| | off-1 | off-2 | off-3 |
|---|---|---|---|
| Ingest p99 ms | 33.7 | 61.2 | 41.3 |
| Trace p99 ms | 72.2 | 84.3 | 64.4 |
| Window p99 ms | 23.8 | 24.6 | 19.2 |

The trim runs' full-phase p99 values, below, include the late stall.

Maintenance in the same interval:

| Run | Rounds that merged (longest s) | Flushes | Flush wait s p50 / p90 / max | Trims, ms p50 / max | Trims a waiting memtable overlapped (became due during the trim) | Most a trim added to one wait, s |
|---|---|---|---|---|---|---|
| off-1 | 22 (11.7) | 91 | 0.00 / 3.72 / 11.39 | - | - | - |
| off-2 | 22 (12.4) | 93 | 0.00 / 5.07 / 12.67 | - | - | - |
| off-3 | 23 (11.9) | 94 | 0.00 / 3.67 / 12.36 | - | - | - |
| trim-1 | 23 (9.8) | 99 | 0.00 / 4.35 / 9.92 | 23, 257 / 332 | 16 (1) | 0.33 |
| trim-2 | 23 (11.0) | 97 | 0.00 / 3.27 / 12.68 | 23, 242 / 370 | 16 (0) | 0.37 |
| trim-3 | 23 (9.5) | 99 | 0.00 / 4.00 / 9.63 | 23, 250 / 398 | 16 (1) | 0.40 |

Flush wait = memtable due (size threshold) to that stream's flush work
starting. All runs: off p90 / p99 / max 3.88 / 11.86 / 12.67 s, trim
4.34 / 9.92 / 12.68 s.

## Trim arm after 304 s (no off-arm counterpart)

| Run | Ingest p99 ms (full load) | Trace / window p99 ms (full load) | Retries | Request max ms | Server CPU s per M acked (full load) | Peak RSS MB (at s) | End of load MB | End of idle MB | Query mismatches |
|---|---|---|---|---|---|---|---|---|---|
| trim-1 | 15,499 | 305 / 136 | 40,790 | 29,975 | 35.0 | 15,304 (455) | 5,042 | 637 | 0 |
| trim-2 | 8,048 | 282 / 82 | 30,293 | 17,866 | 31.8 | 15,604 (450) | 2,069 | 652 | 0 |
| trim-3 | 61.5 | 137 / 45 | 2,358 | 1,499 | 26.0 | 11,049 (443) | 3,314 | 369 | 0 |

All three trim runs accepted 49,992-49,998 of 50,000 records/s over the
full load phase. Generator lag p99 was at most 1.8 ms.

- **What happened.** In each run, a compaction round starting at 401 s
  lasted 42.7-55.6 s; in trim-1, a single logs merge took 44 s.
  - The rounds held the manifest lock, so flushes waited up to 50-64 s.
  - Memtables reached their limit, and backpressure started at 445 s in
    all three runs.
  - Retries and stalls followed. The longest acknowledgement gaps were
    14.9 s, 10.4 s and 1.4 s, overlapping the end of the round and its
    trim.
  - RSS peaked at 11.0-15.6 GB inside these rounds. trim-1 and trim-2
    came within 1.1 and 0.8 GiB of the guard.
- **Cause: R-36 compaction blocking flush.** The trims after these rounds
  took 0.76-1.06 s and added that much to flush waits that totalled
  39-64 s; the rest of each wait was the compaction round.
- **No off-arm comparison is possible.** The off arm was stopped by the
  memory guard at 304 s, before these rounds. Without the trim, the
  server did not survive long enough to reach them.

## Every trim

`analysis.md` lists every trim with its start, duration, whether glibc
released memory, the RSS released, and each memtable waiting across it.
For each waiting memtable it gives when it became due relative to the
trim and how long it waited. It also lists the longest ack gap over
100 ms and the per-second request max within 1 s. Summary:

- 103 trims (34, 34, 35); all released memory.
  - Up to 304 s: 242-257 ms median, 398 ms max.
  - After the long rounds: up to 1,058 ms.
  - Total 10.2-10.8 s per run.
- **Waiting memtables.** 67 trims (22, 23, 22) started while a memtable
  was already waiting, 15-16 per run up to 304 s. Each such memtable had
  become due before the trim, during or before the compaction round that
  preceded it.
  - Each such trim added its full duration to that wait: at most
    0.33-0.40 s up to 304 s, and 0.80-1.06 s after the long rounds.
  - In 6 trims (2, 1, 3 per run) a memtable became due during the trim
    itself. Those memtables waited 0.08-0.59 s in total.
- **Acknowledgement gaps over 100 ms within 1 s of a trim:**
  - Up to 304 s: none in trim-1 or trim-2; three of 110-151 ms in
    trim-3. The off arm had gaps of 110-728 ms over the same interval.
  - After 304 s: the three R-36 stall gaps above, one per run.

## RSS over time (server, MB)

| t s | off-1 | off-2 | off-3 | trim-1 | trim-2 | trim-3 |
|---|---|---|---|---|---|---|
| 60 | 4,541 | 4,646 | 5,078 | 602 | 670 | 618 |
| 120 | 8,164 | 7,499 | 8,469 | 1,143 | 1,069 | 1,051 |
| 180 | 10,906 | 10,520 | 11,171 | 1,060 | 1,050 | 1,062 |
| 240 | 14,208 | 14,429 | 14,324 | 1,069 | 1,184 | 1,131 |
| 300 | 15,150 | 14,877 | 15,296 | 3,259 | 2,627 | 2,996 |
| 360 | stopped | stopped | stopped | 1,169 | 1,116 | 1,047 |
| 420 | | | | 7,145 | 7,976 | 9,054 |
| 450 | | | | 15,295 | 15,604 | 3,051 |
| 480 (end of load) | | | | 5,198 | 2,374 | 3,314 |
| 600 (end of idle) | | | | 637 | 652 | 369 |

## Decision

**Memory: yes.** At 50,000 records/s, end-of-compaction trimming still
removes the retained-memory growth.
- Over the common 304 s, server RSS ended at 3.7-4.3 GB with trimming
  (max 4.7-5.3 GB), against 16.0-16.5 GB and a guard stop in all three
  off runs.
- With trimming, the server finished all three runs and returned to
  0.37-0.65 GB after idle.

**Latency: no repeatable penalty measured in the matched interval.**
- Server CPU per acknowledged record: 22.9-23.3 vs 23.0-23.7 s per M.
- Per-second max p99: 121-134 vs 114-142 ms.
- Retries: none in either arm.
- Acknowledgement gaps over 100 ms near trims: in one of three runs only,
  at 110-151 ms, the same size as off-arm gaps.
- Resolution: gaps under 100 ms and query latency around individual
  trims were not measured.

**Flush: a repeatable but bounded penalty, so not "without a flush
penalty".**
- In every run, about two thirds of trims (15-16 of 23 up to 304 s)
  started with a memtable already waiting on its flush. The
  trim added its full duration to that flush's wait: up to 0.33-0.40 s
  at that point, and 0.80-1.06 s after the 42-56 s rounds.
- In 6 of 103 trims a memtable became due during the trim; those waited
  0.08-0.59 s in total.
- The added time is small next to the compaction wait it follows. The
  flush-wait distributions over the common interval are similar (max
  12.68 vs 12.67 s).
- The penalty exists because the maintenance loop awaits the trim before
  the next flush. Running the trim without blocking the next flush check
  would avoid it; that was not tested.

The trim runs' severe late stalls (8-15 s ingest p99 in two of three
runs) come from 42-56 s compaction rounds blocking flush (R-36), not from
trimming. The off arm cannot show whether it would stall the same way,
because it ran out of memory first. R-28 (no process-wide budget; merges
still peak at 11-15.6 GB here) and R-36 stay open. The policy is not
enabled, and no timer variant was tried.
