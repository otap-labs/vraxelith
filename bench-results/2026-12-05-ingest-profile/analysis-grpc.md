Runs: grpc-1, grpc-2, grpc-3. Window: 180 s from 60 s into the 300 s load.

## Server CPU in the window

| Run | Accepted rows | Requests | Rows / request | Process CPU s | CPU s / M rows | worker threads s | WAL writer thread s | pprof samples (x 1/99 s) |
|---|---|---|---|---|---|---|---|---|
| grpc-1 | 13,499,836 | 2,681 | 5,035 | 152.4 | 11.29 | 148.1 | 4.0 | 14,684 (148.3 s, 97% of process CPU) |
| grpc-2 | 13,502,812 | 2,683 | 5,033 | 146.4 | 10.85 | 142.4 | 3.8 | 14,247 (143.9 s, 98% of process CPU) |
| grpc-3 | 13,510,312 | 2,684 | 5,034 | 142.9 | 10.58 | 138.8 | 3.8 | 13,871 (140.1 s, 98% of process CPU) |

## Where the CPU goes (profile shares scaled to process CPU; s per million accepted rows)

Profile bucket CPU = bucket share of samples x process CPU in the window. Exact = thread-CPU timers summed over the same window (no sampling).

| Bucket | grpc-1 share | grpc-2 share | grpc-3 share | median share | median s / M rows | exact s / M rows (median) |
|---|---|---|---|---|---|---|
| compaction (background) | 36.3% | 36.5% | 37.1% | 36.5% | 3.962 |  |
| flush (background) | 30.7% | 29.8% | 29.7% | 29.8% | 3.230 |  |
| malloc_trim | 1.4% | 1.5% | 1.3% | 1.4% | 0.158 |  |
| WAL payload encode | 5.6% | 5.2% | 4.9% | 5.2% | 0.567 | 0.552 |
| request free | 3.4% | 3.9% | 3.8% | 3.8% | 0.407 | 0.417 |
| Arrow conversion | 8.0% | 7.5% | 7.5% | 7.5% | 0.817 | 0.852 |
| Prost decode | 8.9% | 9.4% | 9.7% | 9.4% | 1.023 |  |
| gzip decompress | 2.1% | 2.4% | 2.4% | 2.4% | 0.257 |  |
| WAL writer thread | 1.7% | 1.6% | 1.6% | 1.6% | 0.173 |  |
| Engine::ingest, rest | 0.1% | 0.2% | 0.2% | 0.2% | 0.017 |  |
| gRPC transport (tonic, h2, hyper) | 1.4% | 1.4% | 1.3% | 1.4% | 0.154 |  |
| tokio runtime | 0.3% | 0.4% | 0.4% | 0.4% | 0.040 |  |
| unattributed (no rule matched) | 0.1% | 0.1% | 0.1% | 0.1% | 0.008 |  |

- grpc-1: the four named stages 25.9% of process CPU; Prost decode + request free 12.3%.
- grpc-2: the four named stages 26.1% of process CPU; Prost decode + request free 13.3%.
- grpc-3: the four named stages 25.9% of process CPU; Prost decode + request free 13.5%.

Exact timers against profile buckets (s in the window):

| Run | Bucket | Profile-scaled s | Exact thread CPU s | Profile / exact |
|---|---|---|---|---|
| grpc-1 | Arrow conversion | 12.18 | 12.66 | 0.96 |
| grpc-1 | WAL payload encode | 8.50 | 8.37 | 1.02 |
| grpc-1 | request free | 5.23 | 5.52 | 0.95 |
| grpc-2 | Arrow conversion | 11.03 | 11.51 | 0.96 |
| grpc-2 | WAL payload encode | 7.66 | 7.45 | 1.03 |
| grpc-2 | request free | 5.67 | 5.63 | 1.01 |
| grpc-3 | Arrow conversion | 10.69 | 11.45 | 0.93 |
| grpc-3 | WAL payload encode | 7.03 | 7.33 | 0.96 |
| grpc-3 | request free | 5.49 | 5.76 | 0.95 |

## WAL and ingest-order waits (elapsed, not CPU)

Quantiles are histogram bucket upper bounds (about 19% resolution).

| Run | Timer | Count | Mean | p50 | p99 |
|---|---|---|---|---|---|
| grpc-1 | WAL queue wait (per record) | 2,682 | 0.229 ms | 0.082 ms | 3.670 ms |
| grpc-1 | WAL write (per batch) | 2,679 | 0.818 ms | 0.655 ms | 2.621 ms |
| grpc-1 | fdatasync (per batch) | 2,678 | 3.824 ms | 3.670 ms | 12.583 ms |
| grpc-1 | sync incl. watermark (per batch) | 2,678 | 5.066 ms | 5.243 ms | 14.680 ms |
| grpc-1 | record handover -> committed | 2,681 | 6.246 ms | 6.291 ms | 20.972 ms |
| grpc-1 | ingest-order wait | 2,682 | 0.001 ms | 0.002 ms | 0.003 ms |
| grpc-1 | ingest-order hold | 2,682 | 0.063 ms | 0.057 ms | 0.197 ms |
| grpc-1 | caller commit wait | 2,681 | 6.321 ms | 6.291 ms | 20.972 ms |
| grpc-1 | records per WAL batch (count, not time) | 2,679 | 1.001 | - | - |
| grpc-2 | WAL queue wait (per record) | 2,683 | 0.141 ms | 0.082 ms | 2.621 ms |
| grpc-2 | WAL write (per batch) | 2,682 | 0.779 ms | 0.655 ms | 2.621 ms |
| grpc-2 | fdatasync (per batch) | 2,682 | 3.526 ms | 3.670 ms | 10.486 ms |
| grpc-2 | sync incl. watermark (per batch) | 2,682 | 4.673 ms | 4.194 ms | 12.583 ms |
| grpc-2 | record handover -> committed | 2,683 | 5.721 ms | 5.243 ms | 14.680 ms |
| grpc-2 | ingest-order wait | 2,683 | 0.001 ms | 0.001 ms | 0.002 ms |
| grpc-2 | ingest-order hold | 2,683 | 0.057 ms | 0.057 ms | 0.164 ms |
| grpc-2 | caller commit wait | 2,683 | 5.788 ms | 5.243 ms | 14.680 ms |
| grpc-2 | records per WAL batch (count, not time) | 2,682 | 1.000 | - | - |
| grpc-3 | WAL queue wait (per record) | 2,683 | 0.159 ms | 0.082 ms | 3.146 ms |
| grpc-3 | WAL write (per batch) | 2,682 | 0.772 ms | 0.655 ms | 2.621 ms |
| grpc-3 | fdatasync (per batch) | 2,683 | 3.478 ms | 3.670 ms | 8.389 ms |
| grpc-3 | sync incl. watermark (per batch) | 2,683 | 4.656 ms | 4.194 ms | 12.583 ms |
| grpc-3 | record handover -> committed | 2,684 | 5.712 ms | 5.243 ms | 12.583 ms |
| grpc-3 | ingest-order wait | 2,683 | 0.001 ms | 0.001 ms | 0.002 ms |
| grpc-3 | ingest-order hold | 2,683 | 0.059 ms | 0.057 ms | 0.164 ms |
| grpc-3 | caller commit wait | 2,684 | 5.777 ms | 5.243 ms | 14.680 ms |
| grpc-3 | records per WAL batch (count, not time) | 2,682 | 1.000 | - | - |

## Counts per signal (whole run)

Offered and acked exclude loadgen's fixtures (200 log records, 32 spans); the Collector's sent counter (records the server acknowledged) and the stored counts include them.

| Run | Signal | Offered | Acked by Collector | Sent by Collector = acked by server | Stored after idle | Stored - fixtures = offered |
|---|---|---|---|---|---|---|
| grpc-1 | logs | 11,250,000 | 11,250,000 | 11,250,200 | 11,250,200 | yes |
| grpc-1 | spans | 6,750,064 | 6,750,064 | 6,750,096 | 6,750,096 | yes |
| grpc-1 | metrics | 4,500,000 | 4,500,000 | 4,500,000 | 4,500,000 | yes |
| grpc-2 | logs | 11,250,000 | 11,250,000 | 11,250,200 | 11,250,200 | yes |
| grpc-2 | spans | 6,750,064 | 6,750,064 | 6,750,096 | 6,750,096 | yes |
| grpc-2 | metrics | 4,500,000 | 4,500,000 | 4,500,000 | 4,500,000 | yes |
| grpc-3 | logs | 11,250,000 | 11,250,000 | 11,250,200 | 11,250,200 | yes |
| grpc-3 | spans | 6,750,064 | 6,750,064 | 6,750,096 | 6,750,096 | yes |
| grpc-3 | metrics | 4,500,000 | 4,500,000 | 4,500,000 | 4,500,000 | yes |

- grpc-1: retries 0, failed 0, ack p99 4.4 ms (generator to Collector), server RSS max 1434 MB, whole-load server CPU 12.10 s / M acked.
- grpc-2: retries 0, failed 0, ack p99 3.4 ms (generator to Collector), server RSS max 1734 MB, whole-load server CPU 10.97 s / M acked.
- grpc-3: retries 0, failed 0, ack p99 3.3 ms (generator to Collector), server RSS max 1684 MB, whole-load server CPU 10.71 s / M acked.
