#!/usr/bin/env python3
"""R-28 peak RSS: analysis of the instrumented runs (diag-r28.patch).

One timebase: CLOCK_MONOTONIC seconds, shown relative to load start
(loadgen t0). Sources, per run NAME in a directory:
- NAME-events.jsonl.gz (server, diag-r28.patch):
  - mem (every 200 ms): /proc/self/status VmRSS, RssAnon, RssFile, RssShmem;
    `live` (counting wrapper around glibc malloc: requested bytes of
    allocations not yet freed); `live_hwm` (highest `live` since the
    previous sample); per-tag allocated and freed bytes; every fifth sample
    also glibc mallinfo2 (uordblks, hblkhd, fordblks, arena) and its cost;
  - trim: request, start and end of each malloc_trim(0) after a compaction
    round, with mem readings (and mallinfo2) before and after;
  - round: end of each compaction round (start time, merges);
  - flush_start/flush_end, merge_start/merge_memory/merge_end, as before.
- NAME.json.gz (loadgen): 1 s timeline with engine /metrics (memtables,
  maintenance reservations), query latency maxima, smaps classes every 5 s.

Usage: analyze.py DIR NAME [NAME...]   (markdown to stdout)
"""
import gzip
import json
import os
import statistics
import sys

MB = 1 << 20


def load(dirname, name):
    with gzip.open(os.path.join(dirname, name + ".json.gz"), "rt") as f:
        d = json.load(f)
    with gzip.open(os.path.join(dirname, name + "-events.jsonl.gz"), "rt") as f:
        ev = [json.loads(line) for line in f]
    t0 = d["t0_monotonic_s"]
    for e in ev:
        for k in ("t", "start_t", "end_t", "requested_t", "published_t", "due_t"):
            if e.get(k) is not None:
                e[k] -= t0
    return d, ev


def mem_samples(ev):
    out = []
    for e in ev:
        if e["kind"] != "mem":
            continue
        s = dict(t=e["t"], rss=e["rss_kib"] / 1024, anon=e["anon_kib"] / 1024,
                 file=e["file_kib"] / 1024, shmem=e["shmem_kib"] / 1024,
                 live=e["live"] / MB, hwm=e["live_hwm"] / MB,
                 tag_alloc=e["tag_alloc"], tag_free=e["tag_free"])
        if "mallinfo" in e:
            m = e["mallinfo"]
            s.update(inuse=(m["uordblks"] + m["hblkhd"]) / MB, free=m["fordblks"] / MB,
                     sysmem=m["arena"] / MB, mi_us=m["us"])
        out.append(s)
    return out


def merges(ev):
    out, cur = [], None
    for e in ev:
        if e["kind"] == "merge_start":
            cur = dict(t0=e["t"], stream=e["stream"].split("/")[-1], level=e["level"],
                       inputs=e["inputs"], bytes_in=e["bytes_in"])
        elif e["kind"] == "merge_end" and cur is not None:
            cur["t1"] = e["t"]
            out.append(cur)
            cur = None
    mm = {round(e["start_t"], 2): e for e in ev if e["kind"] == "merge_memory"}
    for m in out:
        r = next((v for k, v in mm.items() if abs(k - m["t0"]) < 0.02), None)
        if r:
            m["reserved"] = r["final_reserved"] / MB
            m["decode"] = r["decode"]["measured"] / MB
            m["rows"] = r["rows_merged"]
    return out


def flushes(ev):
    out, open_ = [], {}
    for e in ev:
        if e["kind"] == "flush_start":
            open_[e["stream"]] = e
        elif e["kind"] == "flush_end" and e["stream"] in open_:
            s = open_.pop(e["stream"])
            out.append(dict(t0=s["t"], t1=e["t"], stream=e["stream"].split("/")[-1], bytes=s["bytes"] / MB))
    return out


def loadgen_rows(d):
    out = []
    for x in d["timeline"]:
        sm = x.get("server_metrics") or {}
        out.append(dict(t=x["t_s"], phase=x["phase"],
                        mem=sm.get("vraxelith_engine_memtable_bytes", 0) / MB,
                        reserved=sm.get("vraxelith_engine_maintenance_reserved_bytes", 0) / MB,
                        q=x.get("query_ms_max") or 0, smaps=x.get("server_smaps")))
    return out


def near(rows, t, key="t"):
    return min(rows, key=lambda r: abs(r[key] - t))


def last_mallinfo(ms, t):
    c = [s for s in ms if "inuse" in s and s["t"] <= t + 1e-6]
    return c[-1] if c else None


def steepest(ms, lo, hi, w):
    xs = [s for s in ms if lo <= s["t"] <= hi]
    best, j = None, 0
    for i, s in enumerate(xs):
        while j < len(xs) and xs[j]["t"] - s["t"] < w:
            j += 1
        if j >= len(xs):
            break
        r = xs[j]["rss"] - s["rss"]
        if best is None or r > best[0]:
            best = (r, s["t"], xs[j]["t"])
    return best


def active(ops, t):
    return [o for o in ops if o["t0"] <= t <= o.get("t1", 1e18)]


def fmt_ops(ms, fl, t):
    a = [f"merge {m['stream']} L{m['level']}" for m in active(ms, t)]
    a += [f"flush {f['stream']}" for f in active(fl, t)]
    return ", ".join(a) or "-"


def spearman(x, y):
    def rank(v):
        r = [0] * len(v)
        for k, i in enumerate(sorted(range(len(v)), key=lambda i: v[i])):
            r[i] = k
        return r
    if len(x) < 3:
        return float("nan")
    rx, ry = rank(x), rank(y)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    den = (sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry)) ** 0.5
    return num / den if den else float("nan")


def tag_rates(ms, lo, hi, tags):
    a = [s for s in ms if lo <= s["t"] <= hi]
    if len(a) < 2:
        return None
    dt = a[-1]["t"] - a[0]["t"]
    return {tags[i]: (a[-1]["tag_alloc"][i] - a[0]["tag_alloc"][i]) / MB / dt for i in range(len(tags))}


TAGS = ["other", "ingest", "flush", "merge", "query"]


def row(label, s, ms_all, lg, ms, fl):
    mi = last_mallinfo(ms_all, s["t"])
    g = near(lg, s["t"])
    return (f"| {label} | {s['t']:.1f} | {s['rss']:,.0f} | {s['anon']:,.0f} | {s['file']:.0f} | {s['live']:,.0f} | {s['hwm']:,.0f} | "
            + (f"{mi['inuse']:,.0f} | {mi['free']:,.0f} | {mi['sysmem']:,.0f} | " if mi else "- | - | - | ")
            + f"{s['anon'] - s['live']:,.0f} | {g['mem']:.0f} | {g['reserved']:.0f} | {fmt_ops(ms, fl, s['t'])} |")


HEADER = ["| Point | t s | RSS | anon | file | live | live HWM (prev 0.2 s) | glibc in use | glibc free | glibc arena system | anon - live | memtables | reserved | active |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]


def analyze(dirname, name):
    d, ev = load(dirname, name)
    ms_all = mem_samples(ev)
    lg = loadgen_rows(d)
    ph = {p["name"]: p for p in d["phases"]}
    lo, hi = ph["load"]["start_s"], ph["load"]["end_s"]
    idle_hi = ph.get("idle", ph["load"])["end_s"]
    ms = merges(ev)
    fl = flushes(ev)
    trims = [e for e in ev if e["kind"] == "trim"]
    rounds = [e for e in ev if e["kind"] == "round"]
    load_ms = [s for s in ms_all if lo <= s["t"] <= hi]
    out = [f"## {name}", ""]
    p = ph["load"]
    gaps = [b["t"] - a["t"] for a, b in zip(ms_all, ms_all[1:])]
    mi_us = [s["mi_us"] for s in ms_all if "mi_us" in s]
    tc = (d["timeline"][-1].get("server_metrics") or {}).get("vraxelith_engine_malloc_trims")
    out += ["### Run and instrumentation", "",
            f"- Load {lo:.0f}-{hi:.0f} s: acked {p['acked_records_per_s']:,.0f} of {p['offered_records_per_s']:,} records/s, "
            f"retries {p['retries']}, query mismatches {len(p['query_mismatches'])}; server CPU "
            f"{p['server_cpu_seconds_per_million_acked']:.1f} s per M acked; request p99 {p['request_ms_p99']:.1f} ms; "
            f"loadgen max server RSS {p['server_rss_mb_max']:,.0f} MB; safety stop: {d.get('safety_stop')}.",
            f"- mem samples {len(ms_all)} (largest gap {max(gaps):.2f} s); mallinfo2 samples {len(mi_us)}, "
            f"call p50 {statistics.median(mi_us)/1000:.1f} ms, max {max(mi_us)/1000:.1f} ms.",
            f"- trims recorded {len(trims)} (engine counter at the end: {tc}); rounds {len(rounds)} "
            f"({sum(1 for r in rounds if r['merges'])} merged); merges {len(ms)}; flushes {len(fl)}.",
            "- Units: MB = MiB. glibc in use = uordblks + hblkhd; free = fordblks (includes free pages already",
            "  returned with madvise, so it can exceed resident memory); arena system = mallinfo2 `arena`",
            "  (bytes obtained from the kernel for non-mmapped chunks, resident or not). The three glibc",
            "  columns come from the latest mallinfo2 sample at or before the point (at most 1 s earlier);",
            "  the other columns from the same 200 ms sample. anon - live is resident anonymous memory not",
            "  held by live allocations: resident free chunks, malloc overhead, thread stacks and non-malloc",
            "  anonymous mappings. It is not attributed further.", ""]

    peak = max(load_ms, key=lambda s: s["rss"])
    tr_before = [t for t in trims if t["end_t"] <= peak["t"]]
    tr_after = [t for t in trims if t["start_t"] > peak["t"]]
    g0 = tr_before[-1]["end_t"] if tr_before else lo
    g1 = tr_after[0]["start_t"] if tr_after else hi
    rise = steepest(ms_all, lo, hi, 30)
    out += [f"- **Peak RSS** {peak['rss']:,.0f} MB at {peak['t']:.1f} s, inside the trim-free gap {g0:.1f}-{g1:.1f} s "
            f"({g1 - g0:.0f} s).",
            f"- **Steepest 30 s rise** +{rise[0]:,.0f} MB, {rise[1]:.1f}-{rise[2]:.1f} s.", ""]

    def window_table(title, a, b, extra_t=()):
        w = [s for s in ms_all if a <= s["t"] <= b]
        if not w:
            return []
        pts = [("start", w[0])]
        for f in (0.25, 0.5, 0.75):
            t = a + (b - a) * f
            pts.append((f"{int(f*100)}%", near(w, t)))
        pts.append(("max RSS", max(w, key=lambda s: s["rss"])))
        pts.append(("max live", max(w, key=lambda s: s["live"])))
        pts.append(("end", w[-1]))
        for lab, t in extra_t:
            c = [s for s in ms_all if s["t"] >= t]
            if c:
                pts.append((lab, c[0]))
        pts.sort(key=lambda x: x[1]["t"])
        lines = [f"#### {title}: {a:.1f}-{b:.1f} s", ""] + HEADER
        lines += [row(lab, s, ms_all, lg, ms, fl) for lab, s in pts]
        hw = max(s["hwm"] for s in w)
        lines += ["", f"Window: RSS {w[0]['rss']:,.0f} -> max {max(s['rss'] for s in w):,.0f} MB; live "
                  f"{min(s['live'] for s in w):,.0f}-{max(s['live'] for s in w):,.0f} MB, largest live HWM {hw:,.0f} MB; "
                  f"file {min(s['file'] for s in w):.0f}-{max(s['file'] for s in w):.0f} MB; shmem max {max(s['shmem'] for s in w):.0f} MB.", ""]
        r = tag_rates(ms_all, a, b, TAGS)
        if r:
            lines.append("Allocation volume by operation tag (MB/s allocated by threads inside the operation): "
                         + ", ".join(f"{k} {v:,.0f}" for k, v in r.items()) + ".")
            lines.append("")
        mw = [m for m in ms if m["t0"] < b and m.get("t1", 1e18) > a]
        if mw:
            lines.append("Merges overlapping: " + "; ".join(
                f"{m['stream']} L{m['level']} x{m['inputs']} {m['t0']:.1f}-{m.get('t1', 0):.1f} s"
                + (f" (reserved {m['reserved']:.0f}, decode measured {m['decode']:.0f} MB)" if "reserved" in m else "")
                for m in mw) + ".")
            lines.append("")
        return lines

    # Ordinary: the 60 s window (after 120 s) whose max RSS is the median.
    wins = []
    warm = 120 if hi - lo > 300 else 20
    for s0 in range(int(lo) + warm, int(hi) - 59, 60 if hi - lo > 300 else 10):
        w = [s["rss"] for s in ms_all if s0 <= s["t"] < s0 + 60]
        if w:
            wins.append((max(w), s0))
    med = sorted(wins)[len(wins) // 2]
    nt = tr_after[0] if tr_after else None
    out += window_table("Peak gap (last trim end -> next trim start)", g0, g1)
    if nt:
        out += ["Next trim: requested {:.1f}, ran {:.1f}-{:.1f} s ({:.0f} ms), released={}; RSS {:,.0f} -> {:,.0f} MB, "
                "anon {:,.0f} -> {:,.0f}, live {:,.0f} -> {:,.0f}, glibc free {:,.0f} -> {:,.0f} MB.".format(
                    nt["requested_t"], nt["start_t"], nt["end_t"], (nt["end_t"] - nt["start_t"]) * 1000, nt["released"],
                    nt["before"]["rss_kib"] / 1024, nt["after"]["rss_kib"] / 1024,
                    nt["before"]["anon_kib"] / 1024, nt["after"]["anon_kib"] / 1024,
                    nt["before"]["live"] / MB, nt["after"]["live"] / MB,
                    nt["before"]["mallinfo"]["fordblks"] / MB, nt["after"]["mallinfo"]["fordblks"] / MB), ""]
    out += window_table("Steepest 30 s rise (+-15 s)", rise[1] - 15, rise[2] + 15)
    out += window_table("Ordinary 60 s", med[1], med[1] + 60)

    # Per trim gap
    tl = sorted(trims, key=lambda t: t["start_t"])
    gl = []
    for a, b in zip(tl, tl[1:]):
        if not (lo <= a["end_t"] and b["start_t"] <= hi):
            continue
        w = [s for s in ms_all if a["end_t"] <= s["t"] <= b["start_t"]]
        if len(w) < 2:
            continue
        gl.append(dict(a=a["end_t"], b=b["start_t"], rss0=w[0]["rss"], rss1=max(s["rss"] for s in w),
                       live0=w[0]["live"], live1=max(s["live"] for s in w), hwm=max(s["hwm"] for s in w),
                       anon_end=b["before"]["anon_kib"] / 1024, live_end=b["before"]["live"] / MB,
                       released=(b["before"]["rss_kib"] - b["after"]["rss_kib"]) / 1024,
                       alloc=sum(w[-1]["tag_alloc"]) / MB - sum(w[0]["tag_alloc"]) / MB))
    big = sorted(gl, key=lambda g: g["rss1"] - g["rss0"], reverse=True)
    out += [f"### Trim gaps in load ({len(gl)}), largest RSS rise first", "",
            "| Gap s | Length s | RSS after trim -> max | Rise | live at start -> max (HWM) | At next trim: anon, live, anon - live | Next trim released | Allocated in gap MB |",
            "|---|---|---|---|---|---|---|---|"]
    for g in big[:10]:
        out.append(f"| {g['a']:.0f}-{g['b']:.0f} | {g['b']-g['a']:.0f} | {g['rss0']:,.0f} -> {g['rss1']:,.0f} | {g['rss1']-g['rss0']:,.0f} | "
                   f"{g['live0']:,.0f} -> {g['live1']:,.0f} ({g['hwm']:,.0f}) | {g['anon_end']:,.0f}, {g['live_end']:,.0f}, {g['anon_end']-g['live_end']:,.0f} | "
                   f"{g['released']:,.0f} | {g['alloc']:,.0f} |")
    rises = [g["rss1"] - g["rss0"] for g in gl]
    out += ["", f"Spearman over {len(gl)} gaps: RSS rise vs gap length {spearman(rises, [g['b']-g['a'] for g in gl]):.2f}; "
            f"vs bytes allocated in the gap {spearman(rises, [g['alloc'] for g in gl]):.2f}; "
            f"vs live max in the gap {spearman(rises, [g['live1'] for g in gl]):.2f}; "
            f"vs live HWM in the gap {spearman(rises, [g['hwm'] for g in gl]):.2f}.", ""]

    # Per-sample: RSS increments vs what was running (coincidence, not attribution)
    inc = {"merge only": [], "flush only": [], "both": [], "neither": []}
    trim_iv = [(t["requested_t"] - 0.3, t["end_t"] + 0.3) for t in trims]
    for a, b in zip(load_ms, load_ms[1:]):
        if any(x <= b["t"] and a["t"] <= y for x, y in trim_iv):
            continue
        mid = (a["t"] + b["t"]) / 2
        m, f = bool(active(ms, mid)), bool(active(fl, mid))
        k = "both" if m and f else "merge only" if m else "flush only" if f else "neither"
        inc[k].append((b["rss"] - a["rss"]) / (b["t"] - a["t"]))
    out += ["### RSS change rate by what was running (200 ms samples, outside trims)", "",
            "| Running | Samples | Mean RSS change MB/s | Share of total rise |", "|---|---|---|---|"]
    tot = sum(sum(v) * 0.2 for v in inc.values() if v)
    for k, v in inc.items():
        if v:
            out.append(f"| {k} | {len(v)} | {statistics.mean(v):+.1f} | {sum(v)*0.2/tot*100 if tot else 0:.0f}% |")
    out.append("")

    # Overall answers inputs
    live_load = [s["live"] for s in load_ms]
    out += ["### Whole load phase", "",
            f"- live: median {statistics.median(live_load):,.0f} MB, max {max(live_load):,.0f} MB, largest HWM "
            f"{max(s['hwm'] for s in load_ms):,.0f} MB.",
            f"- RSS: median {statistics.median(s['rss'] for s in load_ms):,.0f} MB, max {peak['rss']:,.0f} MB; "
            f"anon - live at the RSS peak {peak['anon'] - peak['live']:,.0f} MB.",
            f"- file-backed resident: {min(s['file'] for s in load_ms):.0f}-{max(s['file'] for s in load_ms):.0f} MB; "
            f"shmem max {max(s['shmem'] for s in load_ms):.0f} MB.",
            f"- trims in load: {sum(1 for t in trims if lo <= t['start_t'] <= hi)}, RSS released in total "
            f"{sum((t['before']['rss_kib']-t['after']['rss_kib'])/1024 for t in trims if lo <= t['start_t'] <= hi):,.0f} MB; "
            f"live change across trims (sum) {sum((t['after']['live']-t['before']['live'])/MB for t in trims if lo <= t['start_t'] <= hi):+,.0f} MB.",
            f"- Total allocated by tag over load (GB): " + ", ".join(
                f"{TAGS[i]} {(load_ms[-1]['tag_alloc'][i]-load_ms[0]['tag_alloc'][i])/1e9:,.1f}" for i in range(len(TAGS))) + ".",
            ""]
    idle = [s for s in ms_all if hi < s["t"] <= idle_hi]
    if idle:
        out.append(f"- Idle end: RSS {idle[-1]['rss']:,.0f} MB, live {idle[-1]['live']:,.0f} MB.")
        out.append("")
    rl = sorted(((r["t"] - r["start_t"]), r["start_t"], r["merges"]) for r in rounds if r["merges"])
    if rl:
        out.append(f"- Rounds that merged: {len(rl)}; longest {rl[-1][0]:.1f} s (from {rl[-1][1]:.1f} s, {rl[-1][2]} merges); "
                   f"median {statistics.median(x[0] for x in rl):.1f} s.")
        out.append("")
    return out


def main():
    dirname, names = sys.argv[1], sys.argv[2:]
    md = ["# R-28 peak RSS: instrumented run analysis", "", "Generated by `analyze.py`. " + __doc__.split("\n\n")[1].replace("\n", " "), ""]
    for n in names:
        md += analyze(dirname, n)
    print("\n".join(md))


if __name__ == "__main__":
    main()
