| run | seconds | overshoots | above_batch | overshoot_max_mb | measured_peak_mb | reserved_peak_mb | peak_live_heap_mb | peak_rss_mb | checkpoints | max_held_batches | max_finished_held_mb | min_out_rows | per_batch_max_bytes_per_row | stored_hint | row_groups | output_bytes | rows | checks_ok | keys_equal_to_base_row_by_row | rows_moved_vs_base |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| pr-base-1 | 4.59 | 2 | 2 | 169.1 | 895.3 | 895.3 | 1020.1 | 898.8 | 33 | 24 | 337.8 | 22059 | 446 | 446 | 33 | 2910426 | 2119211 | True | None | None |
| pr-new-1 | 4.37 | 0 | 0 | 0.0 | 589.7 | 593.2 | 715.6 | 689.7 | 72 | 14 | 35.7 | 4 | 1714 | 446 | 33 | 2880806 | 2119211 | True | True | 0 |
| pr-base-2 | 4.36 | 2 | 2 | 169.1 | 895.3 | 895.3 | 1020.1 | 881.7 | 33 | 24 | 337.8 | 22059 | 446 | 446 | 33 | 2910426 | 2119211 | True | None | None |
| pr-new-2 | 4.36 | 0 | 0 | 0.0 | 589.7 | 593.2 | 715.6 | 689.4 | 72 | 14 | 35.7 | 4 | 1714 | 446 | 33 | 2880806 | 2119211 | True | True | 0 |
| pr-base-3 | 4.41 | 2 | 2 | 169.1 | 895.3 | 895.3 | 1020.1 | 893.3 | 33 | 24 | 337.8 | 22059 | 446 | 446 | 33 | 2910426 | 2119211 | True | None | None |
| pr-new-3 | 4.3 | 0 | 0 | 0.0 | 589.7 | 593.2 | 715.6 | 689.2 | 72 | 14 | 35.7 | 4 | 1714 | 446 | 33 | 2880806 | 2119211 | True | True | 0 |
