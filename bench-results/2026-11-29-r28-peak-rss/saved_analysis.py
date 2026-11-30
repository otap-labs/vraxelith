#!/usr/bin/env python3
"""R-28 step 1: what the saved evidence of the two latest concurrent 75k runs
(rab-b-1, rab-b-2 in ../2026-11-28-concurrency-ab-75k-early-release/raw,
binary de1afdc + diag patch) shows around each RSS peak and steepest rise.

Uses only saved data:
- loadgen 1 s timeline: server VmRSS/RssAnon/RssFile, engine /metrics
  (memtable bytes, maintenance reservations, cumulative malloc_trim count),
  per-second max query latency; smaps classes every 5 s;
- server events on the same monotonic clock: flush_start/flush_end,
  merge_start/merge_memory/merge_end.

Live heap was not recorded in these runs and is not inferred here.

Usage: saved_analysis.py [RAW_DIR]   writes saved_analysis.md beside it.
"""
import gzip
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    HERE, "../2026-11-28-concurrency-ab-75k-early-release/raw")
RUNS = ["rab-b-1", "rab-b-2"]
RISE_S = 30
CTX_S = 30
M = "vraxelith_engine_"


def load(name):
    with gzip.open(os.path.join(RAW, name + ".json.gz"), "rt") as f:
        d = json.load(f)
    with gzip.open(os.path.join(RAW, name + "-events.jsonl.gz"), "rt") as f:
        ev = [json.loads(line) for line in f]
    t0 = d["t0_monotonic_s"]
    for e in ev:
        e["t"] -= t0
        for k in ("start_t", "published_t", "due_t"):
            if k in e and e[k] is not None:
                e[k] -= t0
    return d, ev


def merges(ev):
    """Merges in event order (one compaction round at a time, so one merge
    at a time), each with its merge_memory record."""
    mm = [e for e in ev if e["kind"] == "merge_memory"]
    out, cur = [], None
    for e in ev:
        if e["kind"] == "merge_start":
            cur = dict(t0=e["t"], stream=e["stream"].split("/")[-1], level=e["level"],
                       inputs=e["inputs"], bytes_in=e["bytes_in"])
        elif e["kind"] == "merge_end" and cur is not None:
            cur.update(t1=e["t"], outcome=e.get("outcome"))
            out.append(cur)
            cur = None
    for m in out:
        rec = next((r for r in mm if abs(r["start_t"] - m["t0"]) < 0.01), None)
        if rec:
            m["reserved"] = rec["final_reserved"]
            m["decode_measured"] = rec["decode"]["measured"]
            m["rows"] = rec["rows_merged"]
    return out


def flushes(ev):
    out, open_ = [], {}
    for e in ev:
        if e["kind"] == "flush_start":
            open_[e["stream"]] = e
        elif e["kind"] == "flush_end" and e["stream"] in open_:
            s = open_.pop(e["stream"])
            out.append(dict(t0=s["t"], t1=e["t"], stream=e["stream"].split("/")[-1],
                            bytes=s["bytes"], rows=s["rows"]))
    return out


def series(d):
    rows = []
    for x in d["timeline"]:
        if not x.get("server") or x["server"]["rss_mb"] <= 0:
            continue
        sm = x.get("server_metrics") or {}
        rows.append(dict(
            t=x["t_s"], phase=x["phase"], rss=x["server"]["rss_mb"],
            anon=x["server"]["rss_anon_mb"], file=x["server"]["rss_file_mb"],
            smaps=dict(x["server_smaps"]) if x.get("server_smaps") else None,
            mem=sm.get(M + "memtable_bytes", 0) / 1e6,
            reserved=sm.get(M + "maintenance_reserved_bytes", 0) / 1e6,
            trims=sm.get(M + "malloc_trims"),
            q=x.get("query_ms_max"), ack=x.get("ack_ms_max")))
    return rows


def steepest_rise(rows, w):
    """Largest RSS(t + w) - RSS(t) inside the load phase."""
    load = [r for r in rows if r["phase"] == "load"]
    best, j = None, 0
    for r in load:
        while j < len(load) and load[j]["t"] - r["t"] < w:
            j += 1
        if j >= len(load):
            break
        rise = load[j]["rss"] - r["rss"]
        if best is None or rise > best[0]:
            best = (rise, r["t"], load[j]["t"])
    return best


def trim_times(rows):
    """Samples at which the cumulative trim count increased (the trim ended
    within the preceding second): (t, count, RSS before, RSS after)."""
    out = []
    for a, b in zip(rows, rows[1:]):
        if a["trims"] is not None and b["trims"] is not None and b["trims"] > a["trims"]:
            out.append((b["t"], int(b["trims"] - a["trims"]), a["rss"], b["rss"]))
    return out


def window_summary(rows, ms, fl, trims, lo, hi):
    w = [r for r in rows if lo <= r["t"] <= hi]
    sm = [r["smaps"] for r in w if r["smaps"]]
    return dict(
        rss_first=w[0]["rss"], rss_last=w[-1]["rss"], rss_max=max(r["rss"] for r in w),
        anon_max=max(r["anon"] for r in w), file_min=min(r["file"] for r in w),
        file_max=max(r["file"] for r in w),
        arena_mb=(min(s["arena_heaps_mb"] for s in sm), max(s["arena_heaps_mb"] for s in sm)) if sm else None,
        arenas=(min(s["arena_heaps"] for s in sm), max(s["arena_heaps"] for s in sm)) if sm else None,
        other_anon=max(s["other_anon_mb"] for s in sm) if sm else None,
        main_heap=max(s["main_heap_mb"] for s in sm) if sm else None,
        mem=(min(r["mem"] for r in w), max(r["mem"] for r in w)),
        reserved_max=max(r["reserved"] for r in w),
        flushes=[f for f in fl if f["t0"] < hi and f["t1"] > lo],
        merges=[m for m in ms if m["t0"] < hi and m.get("t1", 1e18) > lo],
        trims=[t for t in trims if lo <= t[0] <= hi],
        q_max=max((r["q"] or 0) for r in w), ack_max=max((r["ack"] or 0) for r in w))


def fmt_merge(m):
    return (f"{m['stream']} L{m['level']} x{m['inputs']}, {m['bytes_in']/1e6:.0f} MB in, "
            f"{m['t0']:.1f}-{m.get('t1', float('nan')):.1f} s"
            + (f", {m['rows']:,} rows, reserved {m['reserved']/1e6:.0f} MB, decode measured {m['decode_measured']/1e6:.0f} MB"
               if "reserved" in m else ""))


def trim_gaps(rows, trims, ms, fl):
    load = [r for r in rows if r["phase"] == "load"]
    ts = [t[0] for t in trims if load[0]["t"] <= t[0] <= load[-1]["t"]]
    out = []
    for a, b in zip(ts, ts[1:]):
        w = [r for r in rows if a <= r["t"] < b]
        if not w:
            continue
        longest = max((min(m.get("t1", b), b) - max(m["t0"], a) for m in ms
                       if m["t0"] < b and m.get("t1", 1e18) > a), default=0.0)
        out.append(dict(a=a, b=b, dur=b - a, rss_start=w[0]["rss"], rss_max=max(r["rss"] for r in w),
                        flushes=sum(1 for f in fl if a <= f["t1"] < b),
                        merges=sum(1 for m in ms if a <= m.get("t1", 1e18) < b),
                        longest_merge=longest))
    return out


def spearman(x, y):
    def rank(v):
        r = [0] * len(v)
        for k, i in enumerate(sorted(range(len(v)), key=lambda i: v[i])):
            r[i] = k
        return r
    rx, ry = rank(x), rank(y)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    den = (sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry)) ** 0.5
    return num / den if den else float("nan")


def per_second(rows, ms, fl, trims, lo, hi, step=3):
    out = ["| t s | RSS MB | anon | file | arena heaps MB (count) | memtables MB | reserved MB | trims | flush active | merge active | query max ms |",
           "|---|---|---|---|---|---|---|---|---|---|---|"]
    tset = {t[0] for t in trims}
    for r in rows:
        if not (lo <= r["t"] <= hi):
            continue
        trimmed = r["t"] in tset
        if int(r["t"]) % step and not r["smaps"] and not trimmed:
            continue
        fa = ",".join(f["stream"] for f in fl if f["t0"] <= r["t"] <= f["t1"]) or "-"
        ma = ",".join(f"{m['stream']} L{m['level']}" for m in ms if m["t0"] <= r["t"] <= m.get("t1", 1e18)) or "-"
        sm = f"{r['smaps']['arena_heaps_mb']:,.0f} ({r['smaps']['arena_heaps']})" if r["smaps"] else ""
        out.append(f"| {r['t']:.0f} | {r['rss']:,.0f} | {r['anon']:,.0f} | {r['file']:.0f} | {sm} | {r['mem']:.0f} | "
                   f"{r['reserved']:.0f} | {int(r['trims'])}{' (+)' if trimmed else ''} | {fa} | {ma} | {r['q'] or 0:.0f} |")
    return out


def main():
    md = ["# Saved evidence around the RSS peaks of rab-b-1 and rab-b-2", "",
          "Generated by `saved_analysis.py` from `../2026-11-28-concurrency-ab-75k-early-release/raw/`.",
          "",
          "- Times are seconds from load start (loadgen `t_s`; server events converted from the same monotonic clock).",
          "- RSS, anon and file are `/proc/PID/status` VmRSS, RssAnon and RssFile, sampled by loadgen at 1 s.",
          "- Arena heaps are the smaps class (glibc secondary-arena heaps), sampled every 5 s.",
          "- `trims` is the cumulative `malloc_trims` counter from `/metrics`; `(+)` marks the first sample after",
          "  it increased (that trim ended within the preceding second). Trims run only after a compaction round",
          "  that merged (`after_round`).",
          "- Reserved is `maintenance_reserved_bytes` (claims, not allocations). Live heap was not recorded and",
          "  is not inferred.", ""]
    for name in RUNS:
        d, ev = load(name)
        rows = series(d)
        ms, fl, trims = merges(ev), flushes(ev), trim_times(rows)
        load_rows = [r for r in rows if r["phase"] == "load"]
        peak = max(load_rows, key=lambda r: r["rss"])
        rise = steepest_rise(rows, RISE_S)
        rise10 = steepest_rise(rows, 10)
        wins = []
        for s in range(120, int(load_rows[-1]["t"]) - 60, 60):
            w = [r["rss"] for r in rows if s <= r["t"] < s + 60]
            if w:
                wins.append((max(w), s))
        med = sorted(wins)[len(wins) // 2]
        before_peak = max((t for t in trims if t[0] <= peak["t"]), key=lambda t: t[0])
        after_peak = min((t for t in trims if t[0] > peak["t"]), key=lambda t: t[0])
        md += [f"## {name}", "",
               f"- Load {load_rows[0]['t']:.0f}-{load_rows[-1]['t']:.0f} s; trims ended in load: "
               f"{sum(t[1] for t in trims if t[0] <= load_rows[-1]['t'])}.",
               f"- **Peak:** {peak['rss']:,.0f} MB at {peak['t']:.0f} s (anon {peak['anon']:,.0f}, file {peak['file']:.0f}).",
               f"- **Steepest {RISE_S} s rise:** +{rise[0]:,.0f} MB, {rise[1]:.0f}-{rise[2]:.0f} s; "
               f"steepest 10 s: +{rise10[0]:,.0f} MB, {rise10[1]:.0f}-{rise10[2]:.0f} s.",
               f"- **Ordinary interval:** {med[1]}-{med[1]+60} s (its max RSS, {med[0]:,.0f} MB, is the median of "
               "the run's 60 s maxima after 120 s).",
               f"- **Trim gap containing the peak:** last trim before it ended by {before_peak[0]:.0f} s, the next by "
               f"{after_peak[0]:.0f} s ({after_peak[0]-before_peak[0]:.0f} s without a trim). Across that trim (the 3 s "
               f"up to its counter increment; a long trim starts before the second it is counted in): RSS "
               f"{max(r['rss'] for r in rows if after_peak[0] - 3 <= r['t'] < after_peak[0]):,.0f} -> "
               f"{min(r['rss'] for r in rows if after_peak[0] - 3 <= r['t'] <= after_peak[0]):,.0f} MB.", ""]
        for label, lo, hi in (("Peak", before_peak[0] - 5, after_peak[0] + 10),
                              (f"Steepest {RISE_S} s rise", rise[1] - 15, rise[2] + 15),
                              ("Ordinary", med[1], med[1] + 60)):
            s = window_summary(rows, ms, fl, trims, lo, hi)
            md += [f"### {label}: {lo:.0f}-{hi:.0f} s", "",
                   f"- RSS {s['rss_first']:,.0f} -> max {s['rss_max']:,.0f} -> {s['rss_last']:,.0f} MB; anon max "
                   f"{s['anon_max']:,.0f}; file {s['file_min']:.0f}-{s['file_max']:.0f} MB.",
                   (f"- smaps: arena heaps {s['arena_mb'][0]:,.0f}-{s['arena_mb'][1]:,.0f} MB in {s['arenas'][0]}-"
                    f"{s['arenas'][1]} heaps; main heap max {s['main_heap']:.0f} MB; other anon max {s['other_anon']:.0f} MB.")
                   if s["arena_mb"] else "- smaps: none in window.",
                   f"- Memtables {s['mem'][0]:.0f}-{s['mem'][1]:.0f} MB; maintenance reservations max {s['reserved_max']:.0f} MB.",
                   f"- Flushes overlapping: {len(s['flushes'])} ({sum(f['bytes'] for f in s['flushes'])/1e6:,.0f} MB of memtable).",
                   "- Trims ended (s: RSS before -> after): "
                   + (", ".join(f"{t[0]:.0f}: {t[2]:,.0f} -> {t[3]:,.0f}" for t in s["trims"]) or "none") + ".",
                   f"- Query max {s['q_max']:.0f} ms; ack max {s['ack_max']:.0f} ms.",
                   "- Merges overlapping:" + ("" if s["merges"] else " none.")]
            md += [f"  - {fmt_merge(m)}" for m in s["merges"]]
            md.append("")
            md += per_second(rows, ms, fl, trims, lo, hi)
            md.append("")
        tg = trim_gaps(rows, trims, ms, fl)
        big = sorted(tg, key=lambda g: g["rss_max"] - g["rss_start"], reverse=True)
        md += [f"### Trim gaps in load ({len(tg)}), largest RSS rise first", "",
               "| From s | To s | Length s | RSS after previous trim MB | Max RSS in gap MB | Rise MB | Flushes published | Merges ended | Longest merge in gap s |",
               "|---|---|---|---|---|---|---|---|---|"]
        for g in big[:10]:
            md.append(f"| {g['a']:.0f} | {g['b']:.0f} | {g['dur']:.0f} | {g['rss_start']:,.0f} | {g['rss_max']:,.0f} | "
                      f"{g['rss_max']-g['rss_start']:,.0f} | {g['flushes']} | {g['merges']} | {g['longest_merge']:.0f} |")
        rises = [g["rss_max"] - g["rss_start"] for g in tg]
        md += ["", f"Across all {len(tg)} gaps, Spearman rank correlation of the rise with: gap length "
               f"{spearman(rises, [g['dur'] for g in tg]):.2f}; flushes published in the gap "
               f"{spearman(rises, [g['flushes'] for g in tg]):.2f}; longest merge in the gap "
               f"{spearman(rises, [g['longest_merge'] for g in tg]):.2f}. Median gap "
               f"{statistics.median(g['dur'] for g in tg):.0f} s; gaps over 60 s: {sum(1 for g in tg if g['dur'] > 60)}.", ""]
    md += ["## Measurements missing from the saved runs", "",
           "- Live heap inside the server (no counting allocator, no `mallinfo2`).",
           "- glibc free bytes inside arenas, and how much of them is resident.",
           "- Exact trim start and end times, and the RSS each trim released (only a 1 s counter).",
           "- Compaction round boundaries (the trim follows a round, not each merge).",
           "- RSS faster than 1 s; smaps only every 5 s.",
           "- Query and ingest memory (only per-second latency maxima).",
           "- Which thread or arena allocated the retained pages.", ""]
    with open(os.path.join(HERE, "saved_analysis.md"), "w") as f:
        f.write("\n".join(md))


if __name__ == "__main__":
    main()
