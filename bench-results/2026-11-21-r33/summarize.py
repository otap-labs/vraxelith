#!/usr/bin/env python3
"""Summarize the R-33 benchmark runs in raw/ as Markdown tables.

Usage: summarize.py [RAW_DIR]   (default: raw/ next to this script)
"""

import collections
import gzip
import glob
import json
import os
import re
import statistics
import sys

RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "raw")
NAME = re.compile(r"(?P<set>reduced|full)-(?P<build>[a-z-]+)-b(?P<batch>\d+)-(?P<run>\d+)\.json$")
SIGNALS = ["spans", "logs", "metrics"]


def load():
    runs = collections.defaultdict(list)  # (set, build, batch) -> [report]
    for path in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        m = NAME.search(os.path.basename(path))
        if not m:
            continue
        with open(path) as f:
            runs[(m["set"], m["build"], int(m["batch"]))].append(json.load(f))
    return runs


def rng(values, fmt="{:,.0f}"):
    if not values:
        return "-"
    lo, hi, med = min(values), max(values), statistics.median(values)
    return f"{fmt.format(lo)}-{fmt.format(hi)} ({fmt.format(med)})"


def phase(report, signal):
    return next(r for r in report["ingest"] if r["signal"] == signal)


def compare(runs, dataset, a, b):
    print(f"\n### {dataset}: {a} vs {b}\n")
    print("Ranges are min-max across runs, median in parentheses; change compares medians.\n")
    print(f"| Batch | Signal | {a} rec/s | {b} rec/s | Change | {a} CPU s/M | {b} CPU s/M | Change |")
    print("|---|---|---|---|---|---|---|---|")
    for batch in (500, 50):
        ra, rb = runs.get((dataset, a, batch), []), runs.get((dataset, b, batch), [])
        if not ra or not rb:
            continue
        for s in SIGNALS:
            ta = [phase(r, s)["records_per_second"] for r in ra]
            tb = [phase(r, s)["records_per_second"] for r in rb]
            ca = [phase(r, s)["cpu_seconds_per_million_records"] for r in ra]
            cb = [phase(r, s)["cpu_seconds_per_million_records"] for r in rb]
            dt = statistics.median(tb) / statistics.median(ta) - 1
            dc = statistics.median(cb) / statistics.median(ca) - 1
            print(
                f"| {batch} | {s} | {rng(ta)} | {rng(tb)} | {dt:+.0%} | "
                f"{rng(ca, '{:.2f}')} | {rng(cb, '{:.2f}')} | {dc:+.0%} |"
            )
    print(f"\nRuns: {a} {len(runs.get((dataset, a, 500), []))}+{len(runs.get((dataset, a, 50), []))}, "
          f"{b} {len(runs.get((dataset, b, 500), []))}+{len(runs.get((dataset, b, 50), []))} (batch 500 + 50).")


def flush(runs, dataset, builds):
    print(f"\n### {dataset}: flush behaviour per phase\n")
    print("Flushes and retries are per run (min-max); memtable MB at the phase end and the")
    print("highest timeline sample in the phase (min-max across runs).\n")
    print("| Build | Batch | Signal | Wall s | Flushes | Retries | Memtable MB at end | Memtable MB max |")
    print("|---|---|---|---|---|---|---|---|")
    for build in builds:
        for batch in (500, 50):
            rs = runs.get((dataset, build, batch), [])
            if not rs:
                continue
            for s in SIGNALS:
                ps = [phase(r, s) for r in rs]
                print(
                    f"| {build} | {batch} | {s} | {rng([p['wall_seconds'] for p in ps], '{:.1f}')} | "
                    f"{rng([p['flushes'] for p in ps])} | {rng([p['retries'] for p in ps])} | "
                    f"{rng([p['memtable_bytes_end'] / 1e6 for p in ps])} | "
                    f"{rng([p['memtable_bytes_max'] / 1e6 for p in ps])} |"
                )


def us(ns):
    return ns / 1e3


def diag(runs, dataset, builds):
    rows = []
    for build in builds:
        for batch in (500, 50):
            rs = runs.get((dataset, build, batch), [])
            if not rs or "wal_diag" not in rs[0]["ingest"][0]:
                continue
            for s in SIGNALS:
                ps = [phase(r, s) for r in rs]
                d = [p["wal_diag"] for p in ps]
                rec = [p["records"] for p in ps]
                req = [p["requests"] for p in ps]

                def per(key, field="p50", f=us):
                    return [f(x[key][field]) for x in d]

                def cpu_per_m(key):
                    return [x[key]["sum"] / 1e9 / (n / 1e6) for x, n in zip(d, rec)]

                rows.append((build, batch, s, {
                    "syncs/request": [x["data_sync_ns"]["count"] / n for x, n in zip(d, req)],
                    "records/batch": [x["batch_records"]["mean"] for x in d],
                    "queue wait p50 ms": per("queue_wait_ns", "p50", lambda v: v / 1e6),
                    "queue wait p99 ms": per("queue_wait_ns", "p99", lambda v: v / 1e6),
                    "data sync mean ms": per("data_sync_ns", "mean", lambda v: v / 1e6),
                    "data sync p99 ms": per("data_sync_ns", "p99", lambda v: v / 1e6),
                    "watermark mean ms": per("watermark_ns", "mean", lambda v: v / 1e6),
                    "watermark p99 ms": per("watermark_ns", "p99", lambda v: v / 1e6),
                    "write mean ms": per("write_ns", "mean", lambda v: v / 1e6),
                    "commit p50 ms": per("commit_ns", "p50", lambda v: v / 1e6),
                    "commit p99 ms": per("commit_ns", "p99", lambda v: v / 1e6),
                    "order lock wait p50 ms": per("order_lock_wait_ns", "p50", lambda v: v / 1e6),
                    "order lock wait p99 ms": per("order_lock_wait_ns", "p99", lambda v: v / 1e6),
                    "order lock hold p99 ms": per("order_lock_hold_ns", "p99", lambda v: v / 1e6),
                    "convert CPU s/M": cpu_per_m("convert_cpu_ns"),
                    "encode CPU s/M": cpu_per_m("encode_cpu_ns"),
                    "flush CPU s/M": cpu_per_m("flush_cpu_ns"),
                    "flush sort CPU s/M": cpu_per_m("flush_sort_cpu_ns"),
                    "flush parquet CPU s/M": cpu_per_m("flush_parquet_cpu_ns"),
                    "flush concat+split CPU s/M": cpu_per_m("flush_concat_split_cpu_ns"),
                    "total CPU s/M": [p["cpu_seconds_per_million_records"] for p in ps],
                    "rec/s": [p["records_per_second"] for p in ps],
                }))
    if not rows:
        return
    keys = list(rows[0][3].keys())
    print(f"\n### {dataset}: WAL and engine timers (diagnostic builds)\n")
    print("Each cell: min-max across runs (median). Elapsed times are bucketed (about 19%")
    print("resolution for p50/p99); CPU times are exact thread CPU (`CLOCK_THREAD_CPUTIME_ID`).\n")
    head = [f"{b} b{batch} {s}" for b, batch, s, _ in rows]
    print("| Metric | " + " | ".join(head) + " |")
    print("|---|" + "---|" * len(rows))
    for k in keys:
        fmt = "{:,.0f}" if k == "rec/s" else "{:.2f}"
        print(f"| {k} | " + " | ".join(rng(r[3][k], fmt) for r in rows) + " |")


CATEGORIES = [
    ("flush: zstd", lambda st: "flush" in st and "zstd" in st),
    ("flush: parquet encode", lambda st: "flush" in st and "parquet::" in st),
    ("flush: sort", lambda st: "flush" in st and ("sort" in st or "lexsort" in st)),
    ("flush: other", lambda st: "flush" in st or "write_segment" in st),
    ("compaction", lambda st: "compact" in st),
    ("conversion", lambda st: "vraxelith_model::convert" in st or "OtlpRequest::convert" in st),
    ("WAL payload encode", lambda st: "OtlpRequest::encode" in st or "IngestPayload" in st),
    ("WAL writer thread", lambda st: st.startswith("vraxelith-wal")),
    ("WAL submit", lambda st: "vraxelith_wal" in st),
    ("harness: request clone", lambda st: "OtlpRequest as core::clone::Clone" in st),
    ("request drop (decoded OTLP freed)", lambda st: "drop_in_place<vraxelith_storage::engine::OtlpRequest>" in st),
    ("engine ingest other", lambda st: "vraxelith_storage" in st),
    ("harness other", lambda st: "vraxelith_bench" in st),
]


def profiles(raw):
    files = sorted(glob.glob(os.path.join(raw, "*.folded.gz")))
    if not files:
        return
    print("\n### CPU profile shares (sampled, `new-profile` build)\n")
    print("Shares of samples per phase; coverage = samples / (CPU s x Hz). Samples are lost")
    print("when SIGPROF signals coalesce, so only proportions are meaningful.\n")
    table = collections.OrderedDict()
    for path in files:
        base = os.path.basename(path)
        m = re.match(r"(.*)\.(spans|logs|metrics)\.folded\.gz$", base)
        if not m:
            continue
        with open(os.path.join(raw, m[1] + ".json")) as f:
            rep = json.load(f)
        hz = rep["args"]["profile_hz"]
        cpu = phase(rep, m[2])["cpu_seconds"]
        counts = collections.Counter()
        total = 0
        for line in gzip.open(path, "rt"):
            stack, n = line.rsplit(" ", 1)
            n = int(n)
            total += n
            for name, test in CATEGORIES:
                if test(stack):
                    counts[name] += n
                    break
            else:
                counts["other (runtime, allocator, ...)"] += n
        table[f"{m[1]} {m[2]}"] = (counts, total, total / (cpu * hz) if cpu else 0)
    cats = [c for c, _ in CATEGORIES] + ["other (runtime, allocator, ...)"]
    print("| Category | " + " | ".join(table) + " |")
    print("|---|" + "---|" * len(table))
    for c in cats:
        print(f"| {c} | " + " | ".join(f"{v[0][c] / v[1]:.0%}" if v[1] else "-" for v in table.values()) + " |")
    print("| samples (coverage) | " + " | ".join(f"{v[1]} ({v[2]:.0%})" for v in table.values()) + " |")


def main():
    runs = load()
    for dataset in ("reduced", "full"):
        if any(k[0] == dataset for k in runs):
            compare(runs, dataset, "base", "new")
            flush(runs, dataset, ["base", "new", "diag", "nowm"])
    if any(k[1] in ("diag", "nowm") for k in runs):
        compare(runs, "full", "diag", "nowm")
        diag(runs, "full", ["diag", "nowm"])
    profiles(RAW)


if __name__ == "__main__":
    main()
