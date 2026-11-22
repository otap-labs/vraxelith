# R-28 at a fixed 25,000 records/s: server vs in-process, and what the RSS is

Question: does the production server show the same RSS growth as the
in-process sustained harness, and which memory category explains most of
it? Fixed offered rate only (no ramp). Measurement only: no production code
changed. PLAN step 12, R-28.

Generated tables: [`analysis.md`](analysis.md) (from `analyze.py`). Raw
results: `raw/*.json` (full 1 s timelines), `raw/*.log`, `raw/runs.log`
(start/end times, host load, MemAvailable).

## Builds

- Production code: `2cf6a66` (engine, server, query unchanged since).
- Harness commit `8105427`: `crates/vraxelith-bench/src/memstats.rs`
  (`/proc` and smaps sampling, `mallinfo2`), new sampling in
  `bin/sustained.rs`, new out-of-process generator `bin/loadgen.rs`.
  Release binaries copied to `.tmp/r28/bin/{vraxelith,sustained,loadgen}`.
- The two `trim10` runs used `sustained-trim`: `8105427` plus the
  diagnostic `--malloc-trim-every-s` flag committed with these results (the
  JSON records `8105427` because the tree was dirty at build time). The
  flag calls glibc `malloc_trim(0)` from a harness thread; it is not a
  production setting.
- Host: WSL2, 16 vCPUs, glibc 2.43, shared machine. Load average before
  each run is in `raw/runs.log`.

## Commands

```
bench-results/2026-11-22-r28/run.sh inproc-default  inproc default
bench-results/2026-11-22-r28/run.sh server-default  server default
bench-results/2026-11-22-r28/run.sh inproc-arena2   inproc arena2
bench-results/2026-11-22-r28/run.sh server-arena2   server arena2
bench-results/2026-11-22-r28/run.sh inproc-trim10   inproc trim10
bench-results/2026-11-22-r28/run.sh inproc-trim10-b inproc trim10
python3 -B bench-results/2026-11-22-r28/analyze.py
```

`run.sh` holds the exact harness, server and generator arguments and the
server config. The first four ran back to back with 60 s pauses.

## Workload (all runs)

- Offered 25,000 records/s, open loop, for 480 s, then 120 s idle: no
  ingest and no queries.
- Same request pool, signal mix, timestamps and fixtures as the sustained
  harness: logs 500, spans 496 (62 traces x 8) and metrics 500 records per
  request, one third each. The 64-request pool is cycled, so data is
  synthetic and highly compressible. Mostly current-hour timestamps; 5%
  late (5-55 minutes old).
- Queries back to back, 250 ms between pairs: trace-ID lookup expecting
  8 spans, and a service/time-window log count expecting 200. Both are
  checked against fixture records.
- Engine defaults: sync=always, synced watermark, current maintenance
  scheduler (`run_maintenance` every 1 s).
- `default` means glibc defaults. `arena2` means `MALLOC_ARENA_MAX=2` on
  the process that runs the engine. The generator always uses defaults.

## Unavoidable differences: server vs in-process

| | In-process (`sustained`) | Server (`vraxelith serve` + `loadgen`) |
|---|---|---|
| Ingest path | Decoded OTLP structs, cloned per send, passed straight to the engine | Generator encodes protobuf; OTLP/gRPC (tonic, HTTP/2, no compression); server decodes, then same engine path |
| Queries | `QueryEngine` calls | HTTP API, JSON responses (window query uses an `AS n` alias) |
| Auth / tenant | Direct tenant argument | `auth.mode = "none"`, `x-tenant-id` header |
| Logging | Harness stderr only | Server `info` logging to a file |
| CPU accounting | One process: engine plus generator, clones, queries and the counting allocator | Server process alone; generator CPU reported separately |
| Live allocated bytes | Counting global allocator plus `mallinfo2` | Not available: the server has no counter, and `mallinfo2` only covers the calling process |
| Load to idle transition | Immediate | Generator waits up to 30 s for in-flight requests (none were left) |
| Retry on backpressure | 5 ms | gRPC `UNAVAILABLE`, 5 ms (none occurred) |

## Safety guards

- A run starts only with at least 22 GiB MemAvailable. It stops at once if
  the engine process exceeds 16 GiB RSS, or if MemAvailable or cgroup
  headroom falls below 6 GiB.
- `loadgen` SIGKILLs the server on a breach.
- No run hit a guard. The peak was 14.6 GB RSS, in `inproc-default`.

## Results

### Load and cost (load phase)

| Run | Accepted / offered rec/s | Retries | Ingest p99 ms | Trace p99 ms | Window p99 ms | Request max ms | CPU s per M acked |
|---|---|---|---|---|---|---|---|
| inproc-default | 24,999 / 25,000 | 0 | 39.1 | 64.2 | 16.6 | 787 | 35.1 (whole process) |
| server-default | 24,996 / 25,000 | 0 | 42.9 | 55.6 | 17.2 | 90 | server 29.5; generator 6.5 |
| inproc-arena2 | 24,998 / 25,000 | 0 | 54.0 | 137.8 | 64.4 | 176 | 72.2 (whole process) |
| server-arena2 | 24,998 / 25,000 | 0 | 67.9 | 130.4 | 57.7 | 787 | server 70.2; generator 6.2 |
| inproc-trim10 | 24,999 / 25,000 | 0 | 51.6 | 69.5 | 28.2 | 3,226 | 36.5 (whole process) |
| inproc-trim10-b | 24,999 / 25,000 | 0 | 26.4 | 76.4 | 21.9 | 790 | 36.6 (whole process) |

Every run kept up, with no retries and no query mismatches. Each run flushed
78 times and compacted 46 times.

### RSS (process running the engine, MB)

| Run | At 60 s | Max | End of load | End of idle | Slope 60 s to end of load | Generator RSS max |
|---|---|---|---|---|---|---|
| inproc-default | 2,387 | 14,556 | 13,910 | 5,232 | 26.4 MB/s | - |
| server-default | 1,998 | 12,162 | 11,322 | 5,335 | 21.0 MB/s | 73 |
| inproc-arena2 | 951 | 4,774 | 3,568 | 3,424 | 6.7 MB/s | - |
| server-arena2 | 842 | 3,950 | 3,354 | 3,354 | 5.8 MB/s | 85 |
| inproc-trim10 | 1,304 | 3,612 | 1,442 | 351 | 1.3 MB/s | - |
| inproc-trim10-b | 1,257 | 3,445 | 594 | 356 | 1.1 MB/s | - |

### What grows

Growth from 60 s to the end of load, by smaps class (MB):

| Run | RSS | Main heap `[heap]` | glibc arena heaps (count at 60 s to end) | Other anonymous | File |
|---|---|---|---|---|---|
| inproc-default | +11,483 | -8 | +11,359 (75 to 245) | +131 | 0 |
| server-default | +9,325 | -2 | +9,325 (62 to 203) | +1 | 0 |
| inproc-arena2 | +2,616 | +854 | +1,761 (7 to 38) | +1 | 0 |
| server-arena2 | +2,513 | +819 | +1,690 (7 to 36) | +3 | 0 |

glibc's own totals, `mallinfo2`, in-process only (MB):

| Run | Point | RSS | In use | Free inside arenas | Live heap (counter) |
|---|---|---|---|---|---|
| inproc-default | 60 s | 2,387 | 439 | 2,098 | 399 |
| inproc-default | end of load | 13,910 | 285 | 14,564 | 250 |
| inproc-default | end of idle | 5,232 | 151 | 5,321 | 145 |
| inproc-trim10-b | end of load | 594 | 284 | 13,861 | 240 |
| inproc-trim10-b | end of idle | 356 | 151 | 4,241 | 145 |

### When RSS grows

With glibc defaults, RSS rises in steps. In-process, 24 one-second
increases of more than 300 MB account for 9,961 MB of the run's upward
movement. Each lies 0-8.4 s before a compaction completes, with no flush
completing in between, which places it during a merge. At those moments
the live heap peaks at 0.45-2.4 GB.

The largest increases come in multi-second runs at 201-206, 321-324,
399-401 and 463-466 s. These are larger merges, where live heap reaches
1.7-2.4 GB. RSS does not fall back between compactions.

The arena2 run shows the same pattern, but the increases end up in the
main heap and a few arenas. See `analysis.md` for the full list.

### malloc_trim(0) every 10 s (diagnostic)

- 60 calls per run. Median call time 130-137 ms, longest 387-414 ms, about
  8 s in total. Calls run on a harness thread, not on the ingest path.
- RSS stays between 0.35 and 3.6 GB. The peaks track compaction live-heap
  peaks of about 2.5 GB, and RSS falls back after each trim. A single call
  released up to 2.6 GB, and 34-35 GB in total over each run.
- `mallinfo2` still reports 13.9-14.7 GB free inside arenas at the end of
  load. The arenas keep their address space and the pages are returned
  with `madvise`. The arena heap count still grows from about 70 to
  240-252, but those heaps are mostly not resident.
- Cost compared with defaults:
  - CPU per acknowledged record is 4% higher (36.5-36.6 vs 35.1 s per M).
  - Trace p99 is 69-76 ms vs 64 ms, and window p99 is 22-28 ms vs 17 ms.
  - Ingest p99 differs in both directions: 51.6 and 26.4 ms vs 39.1 ms.
  - Request max is 790 ms vs 787 ms in the repeat. The first run's 3.2 s
    stall happened at 20-23 s, before any compaction, and the nearest
    trim call took 27 ms. That run started at load average 11.7, left
    over from the harness build. The stall did not recur on a quiet host
    (`inproc-trim10-b`), so it is not attributed to trimming. With only
    two runs, small p99 differences are within run-to-run noise.

## Conclusion

**Which process grows.** The production server grows in the same way as
the in-process harness: 21 MB/s, reaching 11.3 GB after 480 s at
25,000 records/s, with 5.3 GB still resident after 120 s idle. The
in-process harness grows 26 MB/s. The separate generator stays at
73-85 MB, so the generator is not the source.

**What accounts for it.** Essentially all of the growth, in both
processes, is resident memory in glibc arenas: 100% of the server's growth
and 99% of the in-process growth are in secondary-arena heaps. In-process,
`mallinfo2` shows that this memory is free chunks inside the arenas, not
live data. At the end of load, 14.6 GB was free and 0.29 GB in use, while
the counting allocator showed 0.25 GB live.

The growth happens in compaction-driven steps of transient live heap
(peaks of about 2.4 GB). glibc returns only the top of each heap
automatically, so freed memory elsewhere in a heap stays resident.

`malloc_trim(0)` returns that memory: RSS at the end of load fell from
13.9 GB to 0.6-1.4 GB, at about 4% CPU. This shows the retained memory
is reclaimable, not leaked.

`MALLOC_ARENA_MAX=2` slows the growth (about 6 MB/s) but does not stop
it and releases nothing at idle. It costs about twice the CPU per record,
and trace p99 is about twice as high. These numbers match the earlier runs.

**What remains unexplained.**

- *Server live bytes.* They were not measured. The server's growth is
  attributed to free arena memory by its smaps class and by matching the
  in-process pattern, not by a direct count.
- *Trim in the server.* `malloc_trim` was not tested in the server
  process. That would need a production change, or a preload shim that
  these runs did not use.
- *Why glibc keeps adding heaps.* It adds new arena heaps (75 to 245)
  instead of reusing free space; with arena2, the main heap grows instead.
  - *Untested hypothesis:* flush, compaction and verification run on
    short-lived Tokio blocking threads that attach to varying arenas, so
    successive compaction peaks land in different arenas.
  - The arena assignment of threads was not measured.
- *The idle residue.* Idle releases part of the memory with defaults
  (13.9 to 5.2 GB) and none with arena2.
- *Scope limits.* These results come from one rate and synthetic,
  compressible data. There were one or two runs per configuration, on WSL2.

## Recommendation (not implemented)

Smallest production change the evidence supports: on Linux with glibc,
call `malloc_trim(0)` from the maintenance loop on a blocking thread after
a round that compacted (or at most every N seconds). Record its duration
as a metric, and add a config switch to disable it.

- Unlike `mallopt` or `MALLOC_ARENA_MAX`, this does not change allocator
  settings.
- In these runs it removed the unbounded RSS growth at a 4% CPU cost,
  far less than arena2's doubling.
- It must then be measured in the server process, with this same
  `run.sh server` setup, before it is relied on.

It does not bound peak memory. Peak RSS still follows compaction's decoded
working set: about 2.5 GB here, and 8.8-13 GB for the larger isolated merge
in `bench-results/2026-11-22-compaction/`. R-28 therefore stays open for
the process-wide budget and decoded-compaction bound (PLAN step 13).
Allocator defaults and flush scheduling (R-36) are unchanged by this task.
