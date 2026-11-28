#!/usr/bin/env python3
"""Table of the release-on-refill promotion probe (pr-{base,new}-{1,2,3})."""
import gzip
import json
from pathlib import Path

HERE = Path(__file__).parent


def run(name):
    d = json.loads((HERE / f"{name}.json").read_text())
    ev = [json.loads(l) for l in gzip.open(HERE / f"{name}-events.jsonl.gz", "rt")]
    cps = [e for e in ev if e["kind"] == "probe_checkpoint"]
    hint = [e for e in ev if e["kind"] == "probe_hint"][0]
    e, c = d["engine_stats"], d["checks"]
    rg = d["output_row_group_rows"]
    return {
        "run": name,
        "seconds": round(d["total_seconds"], 2),
        "overshoots": e["merge_memory_overshoots"],
        "above_batch": e["merge_memory_overshoots_above_output_batch"],
        "overshoot_max_mb": round(e["merge_memory_overshoot_max_bytes"] / 1e6, 1),
        "measured_peak_mb": round(e["maintenance_measured_peak_bytes"] / 1e6, 1),
        "reserved_peak_mb": round(e["maintenance_reserved_peak_bytes"] / 1e6, 1),
        "peak_live_heap_mb": round(d["peak_live_heap_mb"], 1),
        "peak_rss_mb": round(d["peak_rss_mb"], 1),
        "checkpoints": len(cps),
        "max_held_batches": max(x["held_batches"] for x in cps),
        "max_finished_held_mb": round(max(x["held_consumed_bytes"] for x in cps) / 1e6, 1),
        "min_out_rows": min(x["out_rows"] for x in cps),
        "per_batch_max_bytes_per_row": max(x["out_bytes"] // x["out_rows"] for x in cps),
        "stored_hint": hint["measured_bytes_per_row"],
        "row_groups": len(rg),
        "output_bytes": d["output_file_bytes"],
        "rows": d["output_rows"],
        "checks_ok": all(c[k] for k in ("length_and_crc_match", "rows_equal_input",
                                        "full_rows_equal_inputs", "sort_order_holds",
                                        "trace_filter_has_all_ids")),
        "keys_equal_to_base_row_by_row": c.get("sort_keys_equal_to_reference_row_by_row"),
        "rows_moved_vs_base": c.get("rows_at_different_positions_than_reference"),
    }


rows = [run(f"pr-{a}-{i}") for i in (1, 2, 3) for a in ("base", "new")]
cols = list(rows[0])
print("| " + " | ".join(cols) + " |")
print("|" + "---|" * len(cols))
for r in rows:
    print("| " + " | ".join(str(r[k]) for k in cols) + " |")
