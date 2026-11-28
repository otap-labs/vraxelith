# Offline merge with batch shrinking (2026-11-27)

One saved compaction merge replayed in fresh processes: the level-3
metrics merge captured in `bench-results/2026-11-25-metrics-merge-offline/`
(4 inputs, 9,366,628 compressed bytes, 10,662,505 rows; capture kept
locally in `.tmp/mmerge/capture`). Offline only, scheduling serialized; no
server run.

## Arms

| Arm | Binary | Merge | Budget |
|---|---|---|---|
| P (previous path) | `merge_probe` built from `d5a2468` (before the reservation slice) | `--arm production`: `merge_segment_files`, 64K-row batches | none |
| D | this commit | `--arm engine`: inputs registered in a fresh data dir, `Engine::compact` | engine default (1.5 GiB; merge share 1 GiB) |
| S | this commit | `--arm engine` | `--maintenance-memory-bytes 746586112 --max-input-bytes 67108864`: merge share 200 MiB |

Order P1 D1 S1 S2 D2 P2, one process each, nothing else running (16 CPUs).
D and S compare their output with P1's (`--reference`). Note: the
`git_commit` field in the P JSONs is read from the working directory and
shows the newer commit; their binary was built from `d5a2468`.

## Results

| Run | Batch rows chosen | Row groups (rows each) | Output bytes | Elapsed (s) | Peak live heap (MB) | Peak RSS (MB) | Reserved peak (bytes) | Measured peak (bytes) |
|---|---|---|---|---|---|---|---|---|
| P1 | 65,536 | 163 (65,536) | 8,302,331 | 16.97 | 359 | 397 | - | - |
| D1 | 65,536 | 163 (65,536) | 8,302,331 | 17.02 | 361 | 401 | 501,149,696 | 296,569,828 |
| S1 | 16,384 | 651 (16,384; last 12,905) | 12,946,502 | 18.17 | 133 | 204 | 132,313,088 | 82,283,492 |
| S2 | 16,384 | 651 | 12,946,502 | 18.27 | 133 | 201 | 132,313,088 | 82,283,492 |
| D2 | 65,536 | 163 | 8,302,331 | 16.99 | 361 | 396 | 501,149,696 | 296,569,828 |
| P2 | 65,536 | 163 | 8,302,331 | 16.81 | 359 | 391 | - | - |

- Every run: length and CRC match, 10,662,505 rows, declared sort order
  holds, full-row multiset equal to the inputs.
- D is byte-identical to P (default budget: no shrinking).
- S: admission shrank the batch to 16K rows (the decoded estimate at the
  default 1 KiB per row did not fit 200 MiB at 64K or 32K); no abandons,
  no overshoots. Output differs from P only in layout: sort keys equal row
  by row, 0 rows at different positions.
- S against P: elapsed +7.5% (18.2 vs 16.9 s), output +56% (smaller row
  groups compress worse), peak live heap -63%, peak RSS -49%.

The reservation counts claims; the measured peak is what checkpoints saw.
Neither is RSS (R-28).

## Commands

```
merge_probe --capture .tmp/mmerge/capture --out <run>.json --scratch <dir> \
  --rss-limit-gib 8 --reserve-gib 4 \
  [--arm production | --arm engine [--maintenance-memory-bytes 746586112 --max-input-bytes 67108864]] \
  [--reference <P1 output>]
```
