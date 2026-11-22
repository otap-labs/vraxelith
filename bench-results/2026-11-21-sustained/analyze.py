#!/usr/bin/env python3
"""Summarize sustained-run JSON files: per-step tables, a 15 s time series,
and an SVG chart per run.

Usage: analyze.py [RAW_DIR]   (default: raw/ next to this script)
Writes summary.md and RUN.svg next to this script.
"""

import glob
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "raw")


def per_second_rate(tl, key):
    out = []
    for a, b in zip(tl, tl[1:]):
        dt = b["t_s"] - a["t_s"]
        out.append((b["t_s"], (b[key] - a[key]) / dt if dt > 0 else 0.0))
    return out


def event_intervals(d):
    """Flush and compaction intervals from a diagnostic build's engine events."""
    ev = sorted(d.get("engine_events", []), key=lambda e: e["t_s"])
    flushes, rounds, merges = [], [], []
    last_due = {}
    wait = acquired = None
    round_start = None
    merge_open = {}
    for e in ev:
        k, t = e["kind"], e["t_s"]
        if k.startswith("memtable_due"):
            last_due.setdefault(e["stream"], t)
        elif k == "flush_lock_wait":
            wait, acquired = t, None
        elif k == "flush_lock_acquired":
            acquired = t
        elif k == "flush_work_start":
            due = last_due.pop(e["stream"], None)
            flushes.append({"stream": e["stream"], "due": due, "lock_wait": wait,
                            "lock_acquired": acquired, "work_start": t, "bytes": e["value"]})
        elif k == "flush_work_end":
            for f in reversed(flushes):
                if f["stream"] == e["stream"] and "work_end" not in f:
                    f["work_end"] = t
                    break
        elif k == "compaction_lock_wait":
            round_start = {"lock_wait": t}
        elif k == "compaction_lock_acquired" and round_start is not None:
            round_start["lock_acquired"] = t
        elif k == "compaction_round_end" and round_start is not None:
            round_start["end"] = t
            round_start["merges"] = e["value"]
            rounds.append(round_start)
            round_start = None
        elif k == "merge_start":
            merge_open[e["stream"]] = (t, e["value"])
        elif k == "merge_end" and e["stream"] in merge_open:
            t0, b = merge_open.pop(e["stream"])
            merges.append({"stream": e["stream"], "start": t0, "end": t, "bytes_in": b})
    return flushes, rounds, merges


def events_section(run, d):
    flushes, rounds, merges = event_intervals(d)
    if not flushes and not rounds:
        return []
    out = [f"### {run}: flush and compaction intervals (diagnostic build)", "",
           "Seconds on the timeline's monotonic clock. Due = the stream's memtable",
           "froze (size at ingest, or age/size in the flush round); lock = the manifest",
           "lock, shared by flush and compaction.", ""]

    def stats(vals):
        vals = sorted(v for v in vals if v is not None)
        if not vals:
            return "-"
        return f"median {vals[len(vals) // 2]:.2f}, max {vals[-1]:.2f} (n={len(vals)})"

    def d_(a, b):
        return None if a is None or b is None else b - a

    out.append("| Interval | Seconds |")
    out.append("|---|---|")
    out.append(f"| Memtable due -> flush lock wait starts | {stats(d_(f['due'], f['lock_wait']) for f in flushes)} |")
    out.append(f"| Flush lock wait -> lock acquired | {stats(d_(f['lock_wait'], f['lock_acquired']) for f in flushes)} |")
    out.append(f"| Lock acquired -> this memtable's work starts | {stats(d_(f['lock_acquired'], f['work_start']) for f in flushes)} |")
    out.append(f"| Flush work (one memtable) | {stats(d_(f['work_start'], f.get('work_end')) for f in flushes)} |")
    out.append(f"| Memtable due -> flush work ends | {stats(d_(f['due'], f.get('work_end')) for f in flushes)} |")
    out.append(f"| Compaction round (lock acquired -> round end) | {stats(d_(r.get('lock_acquired'), r.get('end')) for r in rounds)} |")
    out.append(f"| One merge | {stats(m['end'] - m['start'] for m in merges)} |")
    out.append("")
    longest = sorted(rounds, key=lambda r: -(r.get("end", 0) - r.get("lock_acquired", 0)))[:8]
    out.append("Longest compaction rounds (they hold the manifest lock, so no flush can start):")
    out.append("")
    out.append("| Lock acquired at s | Round end at s | Seconds | Merges |")
    out.append("|---|---|---|---|")
    for r in sorted(longest, key=lambda r: r.get("lock_acquired", 0)):
        out.append(f"| {r.get('lock_acquired', 0):.1f} | {r.get('end', 0):.1f} | {r.get('end', 0) - r.get('lock_acquired', 0):.1f} | {r.get('merges')} |")
    out.append("")
    big = sorted(merges, key=lambda m: -(m["end"] - m["start"]))[:8]
    out.append("Longest merges:")
    out.append("")
    out.append("| Stream | Start s | Seconds | Input MB |")
    out.append("|---|---|---|---|")
    for m in sorted(big, key=lambda m: m["start"]):
        out.append(f"| {m['stream']} | {m['start']:.1f} | {m['end'] - m['start']:.1f} | {m['bytes_in'] / 1e6:.0f} |")
    out.append("")
    slow = sorted(flushes, key=lambda f: -(d_(f["due"], f.get("work_end")) or 0))[:8]
    out.append("Slowest flushes from memtable due to work end:")
    out.append("")
    out.append("| Stream | Due s | Lock wait s | Acquired s | Work start s | Work end s | MB |")
    out.append("|---|---|---|---|---|---|---|")
    fmt = lambda v: "-" if v is None else f"{v:.1f}"
    for f in sorted(slow, key=lambda f: f["work_start"]):
        out.append(f"| {f['stream']} | {fmt(f['due'])} | {fmt(f['lock_wait'])} | {fmt(f['lock_acquired'])} | "
                   f"{fmt(f['work_start'])} | {fmt(f.get('work_end'))} | {f['bytes'] / 1e6:.0f} |")
    out.append("")
    return out


def svg(run, d, path):
    tl = d["timeline"]
    W, H, L, P = 900, 170, 70, 12
    t_max = max(x["t_s"] for x in tl)
    panels = [
        ("records/s (offered dashed, acknowledged)", [
            ([(x["t_s"], x["offered_records_per_s"]) for x in tl], "#888", True),
            (per_second_rate(tl, "acked_records"), "#1f77b4", False),
        ]),
        ("MB: RSS (red), live heap (green), memtable (blue)", [
            ([(x["t_s"], x["rss_mb"]) for x in tl], "#d62728", False),
            ([(x["t_s"], x["heap_live_mb"]) for x in tl], "#2ca02c", False),
            ([(x["t_s"], x["memtable_bytes"] / 1e6) for x in tl], "#1f77b4", False),
        ]),
        ("ms: max acknowledgement (blue), max query (orange) per second", [
            ([(x["t_s"], x["ack_ms_max"]) for x in tl], "#1f77b4", False),
            ([(x["t_s"], x["query_ms_max"]) for x in tl], "#ff7f0e", False),
        ]),
        ("live segments (black); ticks: flush (blue), compaction (purple)", [
            ([(x["t_s"], x["segments"]) for x in tl], "#000", False),
        ]),
    ]
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{len(panels) * (H + 30) + 40}" font-family="sans-serif" font-size="11">',
             f'<text x="{L}" y="16" font-size="13">{run}: offered-rate steps (grey lines), time in seconds (monotonic); purple bands: compaction rounds of 1 s or more</text>']
    for i, (title, series) in enumerate(panels):
        y0 = 30 + i * (H + 30)
        y_max = max((v for s, _, _ in series for _, v in s), default=1) or 1
        parts.append(f'<text x="{L}" y="{y0 + 12}">{title}</text>')
        parts.append(f'<rect x="{L}" y="{y0 + P + 4}" width="{W - L - 10}" height="{H - P}" fill="none" stroke="#ccc"/>')
        parts.append(f'<text x="{L - 6}" y="{y0 + P + 12}" text-anchor="end">{y_max:,.0f}</text>')
        parts.append(f'<text x="{L - 6}" y="{y0 + H + 4}" text-anchor="end">0</text>')

        def xy(t, v):
            return (L + (W - L - 10) * t / t_max, y0 + H + 4 - (H - P) * v / y_max)

        for s in d["steps"]:
            x, _ = xy(s["start_s"], 0)
            parts.append(f'<line x1="{x:.1f}" y1="{y0 + P + 4}" x2="{x:.1f}" y2="{y0 + H + 4}" stroke="#eee"/>')
        for r in event_intervals(d)[1]:
            if "lock_acquired" in r and "end" in r and r["end"] - r["lock_acquired"] >= 1.0:
                xa, _ = xy(r["lock_acquired"], 0)
                xb, _ = xy(r["end"], 0)
                parts.append(f'<rect x="{xa:.1f}" y="{y0 + P + 4}" width="{max(xb - xa, 1):.1f}" height="{H - P}" fill="#9467bd" opacity="0.15"/>')
        for pts, color, dashed in series:
            path_d = " ".join(f"{a:.1f},{b:.1f}" for a, b in (xy(t, v) for t, v in pts))
            dash = ' stroke-dasharray="4 3"' if dashed else ""
            parts.append(f'<polyline fill="none" stroke="{color}" stroke-width="1.2"{dash} points="{path_d}"/>')
        if i == 3:
            for a, b in zip(tl, tl[1:]):
                x, _ = xy(b["t_s"], 0)
                if b["flushes"] > a["flushes"]:
                    parts.append(f'<line x1="{x:.1f}" y1="{y0 + H + 4}" x2="{x:.1f}" y2="{y0 + H - 6}" stroke="#1f77b4"/>')
                if b["compactions"] > a["compactions"]:
                    parts.append(f'<line x1="{x:.1f}" y1="{y0 + H - 8}" x2="{x:.1f}" y2="{y0 + H - 18}" stroke="#9467bd"/>')
    t_axis = 30 + len(panels) * (H + 30)
    for k in range(0, int(t_max) + 1, 60):
        x = L + (W - L - 10) * k / t_max
        parts.append(f'<text x="{x:.1f}" y="{t_axis}" text-anchor="middle">{k}</text>')
    parts.append("</svg>")
    with open(path, "w") as f:
        f.write("\n".join(parts))


def main():
    out = ["# Sustained mixed-load runs: generated tables", "",
           "Generated by `analyze.py` from `raw/*.json`. See README.md for the method.", ""]
    for path in sorted(glob.glob(os.path.join(RAW, "*.json"))):
        run = os.path.splitext(os.path.basename(path))[0]
        with open(path) as f:
            d = json.load(f)
        alloc = d["workload"].get("allocator", "?")
        out += [f"## {run} ({alloc}, commit {d['git_commit']})", ""]
        out.append(f"Headroom before start: {json.dumps(d['headroom_before_start'])}. "
                   f"Safety stop: {d['safety_stop'] or 'none'}.")
        out.append("")
        out.append("| Step | Offered rec/s | Acked rec/s | Acked/offered | Retries | Not sent | Gen. lag p99 ms | Request p50 / p99 / max ms | Trace query p50 / p99 ms | Window query p50 / p99 ms | RSS max MB | Live heap max MB | Memtable MB start / end / max | Late slope MB/s | Flushes | Compactions | Segments start / end | CPU s per M | Stable |")
        out.append("|---|" + "---|" * 18)
        for s in d["steps"]:
            v = s["verdict"]
            why = [k for k in ("generator_kept_up", "acknowledged_offered", "no_backpressure",
                               "memtable_not_growing", "compaction_keeping_up", "queries_correct") if not v[k]]
            if s["safety_stop"]:
                why.append("safety stop: " + s["safety_stop"])
            out.append(
                f"| {s['step']} | {s['offered_records_per_s']:,} | {s['acked_records_per_s']:,.0f} | "
                f"{s['acked_fraction_of_offered']:.3f} | {s['retries']} | {s['not_sent_requests']} | "
                f"{s['generator_lag_ms_p99']:.1f} | {s['request_ms_p50']:.1f} / {s['request_ms_p99']:.1f} / {s['request_ms_max']:.0f} | "
                f"{s['trace_query_ms_p50']:.1f} / {s['trace_query_ms_p99']:.1f} | {s['window_query_ms_p50']:.1f} / {s['window_query_ms_p99']:.1f} | "
                f"{s['rss_mb_max']:,.0f} | {s['heap_live_mb_max']:,.0f} | "
                f"{s['memtable_mb_start']:.0f} / {s['memtable_mb_end']:.0f} / {s['memtable_mb_max']:.0f} | "
                f"{s['memtable_mb_per_s_late']:+.2f} | {s['flushes']} | {s['compactions']} | "
                f"{s['segments_start']} / {s['segments_end']} | {s['cpu_seconds_per_million_acked']:.1f} | "
                f"{'yes' if v['stable'] else 'no (' + '; '.join(why) + ')'} |"
            )
        drain = d["workload"].get("drain", {})
        out += ["", f"Drain: {json.dumps(drain)}", ""]
        mism = [m for s in d["steps"] for m in s["query_mismatches"]]
        out.append(f"Query mismatches: {len(mism)}" + (f" ({mism[:3]})" if mism else ""))
        out += ["", f"Time series every 15 s (chart: [`{run}.svg`]({run}.svg)):", "",
                "| t s | Step | Offered | Acked/s | In flight | Max ack ms | Max query ms | Memtable MB | Live heap MB | RSS MB | Flushes | Compactions | Segments | MemAvailable GiB |",
                "|---|" + "---|" * 13]
        tl = d["timeline"]
        rates = dict(per_second_rate(tl, "acked_records"))
        last = -15.0
        for x in tl:
            if x["t_s"] - last < 15.0:
                continue
            last = x["t_s"]
            out.append(
                f"| {x['t_s']:.0f} | {x['step']} | {x['offered_records_per_s']:,} | {rates.get(x['t_s'], 0):,.0f} | "
                f"{x['inflight_requests']} | {x['ack_ms_max']:.0f} | {x['query_ms_max']:.0f} | "
                f"{x['memtable_bytes'] / 1e6:.0f} | {x['heap_live_mb']:.0f} | {x['rss_mb']:.0f} | "
                f"{x['flushes']} | {x['compactions']} | {x['segments']} | {x['mem_available_gib']:.1f} |"
            )
        out.append("")
        out += events_section(run, d)
        svg(run, d, os.path.join(HERE, f"{run}.svg"))
    with open(os.path.join(HERE, "summary.md"), "w") as f:
        f.write("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
