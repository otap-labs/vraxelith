#!/usr/bin/env python3
"""Compare sustained mixed-load runs on 2cf6a66 with the saved baseline
(bench-results/2026-11-21-sustained, engine as at 495edac).

Usage: compare.py   (writes comparison.md next to this script)
"""

import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.join(HERE, "..", "2026-11-21-sustained", "raw")
NEW = os.path.join(HERE, "raw")

PAIRS = [
    ("glibc defaults, plain build", "default.json", "default.json"),
    ("MALLOC_ARENA_MAX=2, plain build", "arena2.json", "arena2.json"),
    ("MALLOC_ARENA_MAX=2, events build", "events-arena2.json", "events-arena2.json"),
    ("glibc defaults, events build (no baseline)", None, "events-default.json"),
]


def load(d, name):
    if name is None:
        return None
    p = os.path.join(d, name)
    if not os.path.exists(p):
        return None
    with open(p) as f:
        return json.load(f)


def flush_delays(d):
    """(due time, due -> flush work start) per flushed memtable, from engine
    events; None for builds without them."""
    ev = d.get("engine_events")
    if not ev:
        return None
    ev = sorted(ev, key=lambda e: e["t_s"])
    due, out = {}, []
    for e in ev:
        if e["kind"].startswith("memtable_due"):
            due.setdefault(e["stream"], e["t_s"])
        elif e["kind"] == "flush_work_start" and e["stream"] in due:
            t = due.pop(e["stream"])
            out.append((t, e["t_s"] - t))
    return out


def rounds(d):
    ev = d.get("engine_events")
    if not ev:
        return None
    ev = sorted(ev, key=lambda e: e["t_s"])
    out, start = [], None
    for e in ev:
        if e["kind"] == "compaction_lock_acquired":
            start = e["t_s"]
        elif e["kind"] == "compaction_round_end" and start is not None:
            out.append((start, e["t_s"] - start, e["value"]))
            start = None
    return out


def zero_ack_seconds(d, s):
    tl = [x for x in d["timeline"] if s["start_s"] <= x["t_s"] <= s["end_s"]]
    n = 0
    for a, b in zip(tl, tl[1:]):
        if b["acked_records"] == a["acked_records"] and b["offered_records_per_s"] > 0:
            n += 1
    return n


def step_row(d, s):
    fd = flush_delays(d)
    rd = rounds(d)

    def in_step(t):
        return s["start_s"] <= t <= s["end_s"]

    longest_flush = None if fd is None else max((x for t, x in fd if in_step(t)), default=0.0)
    longest_round = None if rd is None else max((x for t, x, _ in rd if in_step(t)), default=0.0)
    return {
        "acked": s["acked_records_per_s"],
        "frac": s["acked_fraction_of_offered"],
        "retries": s["retries"],
        "req_p99": s["request_ms_p99"],
        "trace_p99": s["trace_query_ms_p99"],
        "window_p99": s["window_query_ms_p99"],
        "rss": s["rss_mb_max"],
        "heap": s["heap_live_mb_max"],
        "mem": s["memtable_mb_max"],
        "flush_delay": longest_flush,
        "round": longest_round,
        "zero_ack_s": zero_ack_seconds(d, s),
        "stable": s["verdict"]["stable"],
        "stop": s.get("safety_stop"),
    }


def fmt(v, f="{:,.0f}"):
    return "n/a" if v is None else f.format(v)


def table(label, b, n):
    out = [f"### {label}", ""]
    out.append("| Rate | Run | Accepted / offered | Retries | Request p99 ms | Trace p99 ms | Window p99 ms | Peak RSS MB | Peak live heap MB | Peak memtable MB | Longest due -> flush start s | Longest compaction round s | Seconds with no acks | Verdict |")
    out.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    rates = []
    for d in (b, n):
        if d:
            for s in d["steps"]:
                if s["offered_records_per_s"] not in rates:
                    rates.append(s["offered_records_per_s"])
    for r in rates:
        for name, d in (("baseline", b), ("2cf6a66", n)):
            if not d:
                continue
            s = next((x for x in d["steps"] if x["offered_records_per_s"] == r), None)
            if s is None:
                out.append(f"| {r:,} | {name} | not reached | | | | | | | | | | | |")
                continue
            x = step_row(d, s)
            verdict = "stable" if x["stable"] else ("safety stop: " + x["stop"] if x["stop"] else "failed")
            out.append(
                f"| {r:,} | {name} | {x['acked']:,.0f} / {r:,} ({x['frac']:.0%}) | {x['retries']:,} | "
                f"{fmt(x['req_p99'])} | {fmt(x['trace_p99'])} | {fmt(x['window_p99'])} | "
                f"{fmt(x['rss'])} | {fmt(x['heap'])} | {fmt(x['mem'])} | "
                f"{fmt(x['flush_delay'], '{:.1f}')} | {fmt(x['round'], '{:.1f}')} | {x['zero_ack_s']} | {verdict} |"
            )
    out.append("")
    for name, d in (("baseline", b), ("2cf6a66", n)):
        if d:
            out.append(f"- {name}: safety stop {d.get('safety_stop') or 'none'}; "
                       f"allocator {d['workload'].get('allocator')}; commit {d['git_commit']}; "
                       f"headroom before start {json.dumps(d['headroom_before_start'])}.")
    out.append("")
    return out


def rss_through_step0(label, d):
    if not d:
        return []
    s = d["steps"][0]
    tl = [x for x in d["timeline"] if s["start_s"] <= x["t_s"] <= s["end_s"]]
    pts = []
    for k in (15, 60, 120, 180, 235):
        x = min(tl, key=lambda x: abs(x["t_s"] - s["start_s"] - k))
        pts.append(f"{k} s: RSS {x['rss_mb']:,.0f} MB, live heap {x['heap_live_mb']:,.0f} MB")
    return [f"- {label}: " + "; ".join(pts)]


def main():
    out = ["# Sustained mixed load: 2cf6a66 vs baseline (generated by compare.py)", ""]
    runs = {}
    for label, bname, nname in PAIRS:
        b, n = load(BASE, bname), load(NEW, nname)
        runs[label] = (b, n)
        out += table(label, b, n)
    out += ["## Default-allocator RSS through the 25k step", ""]
    for label in ("glibc defaults, plain build", "glibc defaults, events build (no baseline)"):
        b, n = runs[label]
        out += rss_through_step0(f"{label}, baseline", b)
        out += rss_through_step0(f"{label}, 2cf6a66", n)
    out += ["", "## Compaction rounds of 10 s or more (events builds)", ""]
    for label in ("MALLOC_ARENA_MAX=2, events build", "glibc defaults, events build (no baseline)"):
        for name, d in zip(("baseline", "2cf6a66"), runs[label]):
            if not d:
                continue
            rd = rounds(d) or []
            long = [f"{t:.0f}-{t + x:.0f} s ({x:.1f} s, {m} merges)" for t, x, m in rd if x >= 10]
            out.append(f"- {label}, {name}: " + (", ".join(long) if long else "none"))
    with open(os.path.join(HERE, "comparison.md"), "w") as f:
        f.write("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
