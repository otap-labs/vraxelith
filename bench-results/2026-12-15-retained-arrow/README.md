# Snapshot retention after tenant admission

Parent `6797e80` (after #27) vs `c800595`. This is the
[saved in-process probe](../2026-12-05-memory-baseline/README.md), not a
server load test. Both builds use the same probe source with final-release
and elapsed-time measurements. Six pairs, alternating which arm ran first,
fresh directories, release profile, Rust 1.95.0, default engine configuration,
no maintenance workers. Each process runs 20, 80 and 160 requests of
500 logs each, first without and then with one snapshot held across a forced
flush. [Parent raw data](parent.jsonl) and [candidate raw data](candidate.jsonl).

## Reproduction and charges

Before changing production code, a **two-snapshot** test on the parent
reported 0 buffered bytes after flushing one 12,342-byte batch. Both readers
still held 16 rows, yet another equal-sized batch was acknowledged at WAL
sequence 2 under a 12,342-byte limit. A separate `SELECT body FROM logs
LIMIT 3` returned a view with the same values pointer as the input. With
only the result still holding input, the parent again acknowledged sequence
2. Both now refuse until the last shared buffer drops.

The saved probe reports **bytes charged to admission**. All six repetitions
agree. Before flush both arms charge the same amount; without a reader both
release it all at publication. With a reader:

| Rows | Before flush | Parent after flush | Candidate after flush | After final release, both |
|---:|---:|---:|---:|---:|
| 10,000 | 4,363,806 | 0 | 4,363,806 | 0 |
| 40,000 | 17,487,091 | 0 | 17,487,091 | 0 |
| 80,000 | 34,972,434 | 0 | 34,972,434 | 0 |

The parent still freed 36,258,515 live heap bytes on dropping the largest
snapshot **after** reporting the charge gone. The candidate freed 37,653,356
at that point. Heap deltas include structures and allocator requests; the
charge uses `get_array_memory_size()` once per original converted batch,
not a heap measurement. Views may keep that full charge even when they
reference only one column.

## Cost

No-reader wall times, medians in ms. Ingest includes synthetic generation,
conversion, WAL acknowledgement and insertion; flush includes publication.
The last column is the difference in median live heap bytes freed at flush
(candidate minus parent), not a peak RSS measurement.

| Rows | Parent ingest | Candidate ingest | Parent flush | Candidate flush | Extra bytes freed |
|---:|---:|---:|---:|---:|---:|
| 10,000 | 112.59 | 107.95 | 72.08 | 69.87 | 756 |
| 40,000 | 421.65 | 423.59 | 173.74 | 176.96 | 3,060 |
| 80,000 | 890.47 | 842.20 | 311.52 | 309.82 | 6,132 |

No consistent slowdown in this sample; not a claim of speedup. At 80,000
rows, no-reader flush ranged from 289 to 368 ms on the parent and 288 to
348 ms on the candidate. The shared host and filesystem affect timing.

**Readers do pay for metadata.** At 80,000 rows the snapshot's live heap
increment rose from 71,681 to 2,545,401 bytes. The views rebuild Arrow
metadata and attach owners to shared buffers, not copies of the input data.
This extra metadata is not part of the memtable charge.

## Repeat

Use two clean worktrees. In the parent tree, bring over only the updated
`crates/vraxelith-bench/src/bin/snapshot_retention_probe.rs` from this PR.
Build each with `source scripts/env.sh` and
`cargo build --locked --release -p vraxelith-bench --bin snapshot_retention_probe`.
Save each executable separately before switching builds. Run each six times
in alternating pairs, appending stdout to the corresponding JSONL file.
Pass a fresh, disposable data directory as the only argument: the probe
removes that directory. Group by `requests` and `hold_snapshot`.

The probe reads `memtable_charged_bytes` when present, otherwise the
parent's `memtable_bytes`. SHA-256 of the release executables:

- Parent: `30c24bd55d882f5a416564cc1bc22e26005c2991ea8e43255a7870708158e935`
- Candidate: `96409c0075531a290ca7f3ad5d47eeb042cbe073f1c3e4c970141d2e8c778573`
