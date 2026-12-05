## 50 records per request

| Run | Arm | Accepted rows | Server CPU s / M rows | Allocs / row | Alloc bytes / row | WAL payload B / row | Prost decode us/req | Convert us/req | WAL re-encode us/req | WAL envelope us/req | Request free us/req | Ack p50 / p99 / max ms | fdatasync mean ms | Statuses |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| s50-b1-1A | A | 2,999,800 | 22.62 | 20.8 | 10,542 | 180.0 | 106.3 | 123.2 | 29.5 | 4.9 | 91.7 | 4.87 / 17.60 / 126.3 | 1.92 | {'200': 70000} |
| s50-b1-2B | B | 3,000,100 | 21.71 | 20.8 | 10,361 | 180.0 | 102.6 | 127.3 | 0.0 | 5.0 | 82.0 | 4.48 / 17.80 / 128.7 | 1.83 | {'200': 70000} |
| s50-b1-3B | B | 3,000,000 | 21.02 | 20.8 | 10,361 | 180.0 | 98.3 | 121.7 | 0.0 | 4.8 | 74.1 | 4.41 / 13.75 / 99.4 | 1.81 | {'200': 70000} |
| s50-b1-4A | A | 3,000,400 | 22.33 | 20.8 | 10,541 | 180.0 | 104.7 | 122.6 | 29.5 | 4.9 | 89.9 | 4.91 / 17.66 / 97.9 | 1.91 | {'200': 70000} |
| s50-b2-1A | A | 3,000,050 | 22.14 | 20.8 | 10,540 | 180.0 | 101.7 | 123.8 | 29.9 | 5.1 | 80.4 | 4.59 / 15.69 / 135.7 | 1.85 | {'200': 70000} |
| s50-b2-2B | B | 3,000,200 | 21.30 | 20.8 | 10,361 | 180.0 | 100.1 | 125.6 | 0.0 | 5.1 | 78.0 | 4.49 / 17.73 / 100.2 | 1.83 | {'200': 70000} |
| s50-b2-3B | B | 2,999,950 | 21.85 | 20.8 | 10,362 | 180.0 | 103.0 | 124.8 | 0.0 | 4.9 | 90.5 | 4.86 / 19.09 / 100.0 | 1.93 | {'200': 70000} |
| s50-b2-4A | A | 3,000,000 | 22.56 | 20.8 | 10,543 | 180.0 | 104.0 | 123.5 | 29.6 | 5.0 | 91.2 | 4.88 / 16.63 / 103.6 | 1.92 | {'200': 70000} |

| Per arm (median, min-max) | A (current) | B (reused bytes) | B vs A |
|---|---|---|---|
| Server CPU s / M rows | 22.45 (22.14-22.62) | 21.51 (21.02-21.85) | -4.2% |
| Allocation calls / row | 20.80 (20.80-20.81) | 20.78 (20.78-20.79) | -0.1% |
| Allocated bytes / row | 10,541.50 (10,540.29-10,542.59) | 10,361.11 (10,360.71-10,361.92) | -1.7% |
| WAL payload bytes / row | 180.00 (180.00-180.00) | 180.00 (180.00-180.00) | +0.0% |
| WAL re-encode CPU s / M rows | 0.59 (0.59-0.60) | 0.00 (0.00-0.00) | -100.0% |
| WAL envelope CPU s / M rows | 0.10 (0.10-0.10) | 0.10 (0.10-0.10) | +0.2% |
| Ack p50 ms | 4.87 (4.59-4.91) | 4.49 (4.41-4.86) | -7.9% |
| Ack p99 ms | 17.12 (15.69-17.66) | 17.76 (13.75-19.09) | +3.8% |

Request-path stages, current path (A), exact thread CPU: median s per million rows and share of server CPU.

| Stage | s / M rows | Share of server CPU |
|---|---|---|
| HTTP body (identity copy) | 0.100 | 0.4% |
| Prost decode | 2.087 | 9.3% |
| Arrow conversion | 2.467 | 11.0% |
| WAL re-encode | 0.591 | 2.6% |
| WAL envelope | 0.099 | 0.4% |
| request free | 1.811 | 8.1% |
| Prost decode + request free | | 17.4% |

Criteria: (1) B median CPU <= 95% of A: **not met** (-4.2%); (2) every B below both A runs of its block: met; (3) ack p99 within A's range: met; (4) WAL bytes not larger: met.

## 500 records per request

| Run | Arm | Accepted rows | Server CPU s / M rows | Allocs / row | Alloc bytes / row | WAL payload B / row | Prost decode us/req | Convert us/req | WAL re-encode us/req | WAL envelope us/req | Request free us/req | Ack p50 / p99 / max ms | fdatasync mean ms | Statuses |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| s500-b1-1A | A | 2,999,500 | 13.10 | 13.7 | 8,828 | 177.1 | 570.7 | 444.9 | 302.0 | 44.2 | 272.0 | 4.77 / 13.68 / 85.9 | 2.13 | {'200': 7000} |
| s500-b1-2B | B | 2,999,500 | 12.50 | 13.7 | 8,654 | 177.1 | 597.0 | 459.5 | 0.0 | 42.5 | 279.3 | 4.56 / 13.93 / 81.3 | 2.14 | {'200': 7000} |
| s500-b1-3B | B | 2,999,500 | 12.55 | 13.7 | 8,665 | 177.1 | 575.0 | 458.8 | 0.0 | 39.6 | 275.8 | 4.67 / 16.23 / 68.9 | 2.21 | {'200': 7000} |
| s500-b1-4A | A | 2,999,500 | 13.06 | 13.7 | 8,854 | 177.1 | 595.3 | 436.4 | 292.3 | 45.3 | 267.9 | 4.82 / 17.48 / 86.3 | 2.14 | {'200': 7000} |
| s500-b2-1A | A | 2,999,500 | 13.11 | 13.7 | 8,833 | 177.1 | 573.7 | 429.2 | 297.6 | 44.1 | 278.2 | 4.82 / 15.35 / 43.4 | 2.15 | {'200': 7000} |
| s500-b2-2B | B | 2,999,500 | 12.55 | 13.7 | 8,653 | 177.1 | 589.3 | 472.2 | 0.0 | 46.3 | 286.9 | 4.61 / 18.70 / 97.6 | 2.21 | {'200': 7000} |
| s500-b2-3B | B | 2,999,500 | 12.51 | 13.7 | 8,656 | 177.1 | 591.8 | 469.5 | 0.0 | 43.0 | 274.0 | 4.62 / 18.03 / 72.7 | 2.20 | {'200': 7000} |
| s500-b2-4A | A | 2,999,500 | 13.06 | 13.7 | 8,830 | 177.1 | 571.2 | 428.5 | 293.0 | 44.6 | 274.9 | 4.83 / 23.79 / 101.1 | 2.26 | {'200': 7000} |

| Per arm (median, min-max) | A (current) | B (reused bytes) | B vs A |
|---|---|---|---|
| Server CPU s / M rows | 13.08 (13.06-13.11) | 12.53 (12.50-12.55) | -4.2% |
| Allocation calls / row | 13.69 (13.69-13.69) | 13.69 (13.69-13.69) | -0.0% |
| Allocated bytes / row | 8,831.80 (8,827.95-8,854.33) | 8,654.93 (8,653.38-8,665.02) | -2.0% |
| WAL payload bytes / row | 177.06 (177.06-177.06) | 177.06 (177.06-177.06) | +0.0% |
| WAL re-encode CPU s / M rows | 0.59 (0.58-0.60) | 0.00 (0.00-0.00) | -100.0% |
| WAL envelope CPU s / M rows | 0.09 (0.09-0.09) | 0.09 (0.08-0.09) | -3.7% |
| Ack p50 ms | 4.82 (4.77-4.83) | 4.61 (4.56-4.67) | -4.3% |
| Ack p99 ms | 16.41 (13.68-23.79) | 17.13 (13.93-18.70) | +4.4% |

Request-path stages, current path (A), exact thread CPU: median s per million rows and share of server CPU.

| Stage | s / M rows | Share of server CPU |
|---|---|---|
| HTTP body (identity copy) | 0.022 | 0.2% |
| Prost decode | 1.145 | 8.8% |
| Arrow conversion | 0.866 | 6.6% |
| WAL re-encode | 0.591 | 4.5% |
| WAL envelope | 0.089 | 0.7% |
| request free | 0.547 | 4.2% |
| Prost decode + request free | | 12.9% |

Criteria: (1) B median CPU <= 95% of A: **not met** (-4.2%); (2) every B below both A runs of its block: met; (3) ack p99 within A's range: met; (4) WAL bytes not larger: met.

