# Fallback trim default: server smoke (#16)

Two checks before promoting the 10 s fallback trim (#16):
1. A normal server with the trim settings omitted advances
   `malloc_trim_fallbacks` during a long compaction round.
2. What happens at the transition from idle to active.

This is a short smoke on one host (WSL2, Linux/glibc), not a benchmark.

## Build and settings

- Server: `vraxelith-4273b9e`, sha256 prefix `406874512a4f0134`.
  - Release `-p vraxelith-server`, built from `4273b9e`: the promotion
    commit `8b0c3f2` merged with main `07a0280`.
  - No diagnostic patch. The counters come from `/metrics`.
- Config [`normal.toml`](normal.toml): `data_dir`, listen addresses and
  `auth.mode = "none"` only. **No `[storage]` keys.**
- Effective settings, printed from the server's own parser
  (`Config::load` + `engine_config()`, [`effcfg/`](effcfg/src/main.rs);
  output in [`out/effective-config.txt`](out/effective-config.txt)):

  ```
  storage.compaction_malloc_trim = true; storage.compaction_malloc_trim_fallback = "10s"
  engine: compaction.enabled = true, malloc_trim = true, malloc_trim_fallback = Some(10s)
  ```

## Procedure ([`smoke.sh`](smoke.sh))

1. **Backlog.** Server with [`backlog.toml`](backlog.toml): the same
   config plus `storage.compaction = false`. `loadgen` sends the mixed
   workload directly to the server's gRPC port at 75,000 records/s for
   200 s (acked 74,968/s, 0 retries, 0 mismatches). Shutdown flushes: 122
   segments.
2. **Normal server.** Restart on the same data with `normal.toml`.
   [`poll.py`](poll.py) records `/metrics` and VmRSS every 0.5 s
   ([`out/poll.csv`](out/poll.csv)). The first compaction round merges the
   backlog. The script then waits until there has been no merge for 40 s.
3. **Fresh ingest.** `loadgen` runs for 25 s more; new segments make new
   merges. Then 30 s of idle.

`compaction_rounds` counts rounds started. A round runs as long as the
counter stays unchanged while `compactions` advances.

## 1. Fallback during a long round

| t s | rounds | merges | trims | fallbacks | coalesced | RSS MB |
|---|---|---|---|---|---|---|
| 0.0 | 1 | 0 | 0 | 0 | 0 | 180 |
| 10.0 | 1 | 0 | 1 | **1** | 0 | 886 |
| 18.6 | 1 | 1 | 1 | 1 | 0 | 785 |
| 20.1 | 1 | 1 | 2 | **2** | 0 | 655 |
| 30.1 | 1 | 2 | 3 | **3** | 0 | 455 |
| 36.1 | 1 | 3 | 3 | 3 | 0 | 692 |
| 36.6 | 1 | 4 | 4 | 3 | 0 | 33 |

- Round 1 merged from 0 to 36.6 s: four high-fan-in merges, 122 -> 4
  segments.
- `malloc_trim_fallbacks` advanced at about 10, 20 and 30 s, while the
  round counter stayed at 1. The first fallback fired during the first
  merge, before any merge had finished.
- The round ended at 36.6 s with its own trim (trims 4, of which 3 were
  fallbacks).

## 2. Idle to active

| t s | rounds | merges | trims | fallbacks | coalesced | RSS MB |
|---|---|---|---|---|---|---|
| 36.6 | 1 | 4 | 4 | 3 | 0 | 33 |
| 40.7 -> 93.5 | 5 -> 61 | 4 | 4 | 3 | 0 | 33 -> 1,546 (ingest from about 77 s) |
| 94.0 | 61 | 4 | 4 | 3 | 0 | 1,685 |
| 94.5 | 62 | 4 | 5 | **4** | 0 | 590 |
| 95.0 | 62 | 5 | 5 | 4 | 0 | 870 |
| 96.0 | 62 | 6 | 5 | 4 | **1** | 978 |
| 130.3 | 99 | 6 | 5 | 4 | 1 | 1,004 |

- **Flat while idle.** From the last trim (36.6 s) to 94.0 s, about 57 s
  and well over the 10 s interval, 60 rounds ran without merging, and the
  trim counters did not move.
- **Fires at once.** Round 62 started between 94.0 and 94.5 s and began
  merging. By 94.5 s a fallback trim had already completed (RSS 1,685 ->
  590 MB). That is 58 s after the last trim, at the round's start, not
  10 s into it.
- **Then coalesced.** The round ended at 96.0 s, within 2 s of that
  fallback trim, so its round-end trim was skipped (coalesced 1). No trim
  followed: no merge came later. RSS stayed about 1.0 GB in the final
  idle. This includes memtables (96 MB unflushed) and ingest churn up to
  about 102 s, so the share left by the merges was not measured.

**Intended behaviour (the measured policy, unchanged):**
- The interval counts from the end of the last trim.
- While nothing merges, no trim runs.
- The first merge after an idle period longer than the interval triggers
  the fallback at once.
- A round that ends within 2 s of a fallback trim has its own trim
  coalesced. Memory freed after that fallback started then stays resident
  until the next trim, which comes with the next merging round.
- In the 75k B runs (`../2026-11-29-trim-fallback-75k/`), 41 and 17 of
  the 102 and 72 fallback trims fired within 0.5 s of their round's first
  merge.
- Every coalesced round-end trim (42 and 19) followed a fallback that
  started before the round's last merge ended. Under load, the next trim
  came within 13.4 s; once, at the end of a run, no later trim came.

**Test:**
`crates/vraxelith-storage/tests/maintenance.rs::after_idle_the_fallback_fires_as_soon_as_a_merge_starts`
(2 s interval) pins this sequence:
- trims stay flat over an idle period longer than twice the interval;
- the fallback fires while the next merge is paused, within half an
  interval of the merge reaching its pause point;
- that round's trim is coalesced;
- no trim runs in the following idle period.

It passed 10 of 10 repeats, and 10 of 10 with 16 busy-loop processes
loading the CPU. No earlier test covered this sequence:
`the_fallback_trims_during_a_paused_merge_and_holds_nothing` starts with
no earlier trim, so its deadline counts from the round's start.

## Limits

- One short smoke, synthetic data, and the gRPC load sent directly to the
  server (no Collector).
- Counters were polled every 0.5 s, so trim times are known only to within
  0.5 s.
- The memory left resident by a coalesced short round before an idle
  period was not isolated from memtables and ingest churn.
