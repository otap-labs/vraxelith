#!/usr/bin/env python3
"""Streaming spans compaction A/B at 75k (part 2): analysis.

Criteria and measures are fixed in ../README.md (written before the runs).
C1-C6 come from the backlog analysis (../../2026-11-25-compaction-backlog-75k/
analyze.py, imported unchanged). Writes analysis.md.

Usage: analyze.py [RAW_DIR RUN...]   (defaults: raw/ and the four A/B runs)
"""
import gzip
import importlib.util
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "backlog", os.path.join(HERE, "../../2026-11-25-compaction-backlog-75k/analyze.py"))
backlog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backlog)

RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "raw")
RUNS = sys.argv[2:] or ["sab-inmem-1", "sab-stream-1", "sab-stream-2", "sab-inmem-2"]
HARD = 1 << 30
GB = 1e9


def opener(path):
    return gzip.open(path + ".gz", "rt") if os.path.exists(path + ".gz") else open(path)


def signal_of(stream):
    return stream.split("/")[-1]


def load(name):
    with opener(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    t0m = d["t0_monotonic_s"]
    ev = []
    with opener(os.path.join(RAW, name + "-events.jsonl")) as f:
        for line in f:
            e = json.loads(line)
            e["t"] -= t0m
            ev.append(e)
    return d, ev


def merges_of(ev, stop):
    """(start event, end time, level, signal, bytes_in, ended) per merge."""
    out = []
    starts = [e for e in ev if e["kind"] == "merge_start"]
    ends = [e for e in ev if e["kind"] == "merge_end"]
    for a in starts:
        b = next((x for x in ends if x["t"] >= a["t"] and x["stream"] == a["stream"] and x["level"] == a["level"]
                  and x["bytes_in"] == a["bytes_in"]), None)
        out.append(dict(t0=a["t"], t1=b["t"] if b else stop, level=a["level"], signal=signal_of(a["stream"]),
                        bytes_in=a["bytes_in"], ended=b is not None))
    return out


def analyze(name, match_s=None):
    d, ev = load(name)
    lp = d["phases"][0]
    t0, t1 = lp["start_s"], lp["end_s"]
    if match_s is not None:
        t1 = min(t1, t0 + match_s)
    tl = [s for s in d["timeline"] if s.get("server") and s["server"]["rss_mb"] > 0]
    stop = max(s["t_s"] for s in tl)
    rss = [(s["t_s"], s["server"]["rss_mb"] * 1e6 / 1e9) for s in tl]
    in_load = [(t, r) for t, r in rss if t0 <= t <= t1]
    ms = merges_of(ev, stop)
    paths = sorted({(e["signal"], e["path"]) for e in ev if e["kind"] == "merge_path"})

    def rise(m):
        base = [r for t, r in rss if t <= m["t0"]]
        b = base[-1] if base else 0.0
        top = max((r for t, r in rss if m["t0"] <= t <= m["t1"] + 2), default=b)
        return top - b

    met = []
    for m in ms:
        if m["signal"] != "spans" or not (t0 <= m["t0"] <= t1):
            continue
        met.append(dict(m, rise=rise(m), isolated=True))
    l3 = [m for m in met if m["level"] >= 3 and m["bytes_in"] >= 5e6]
    # Largest 20 s RSS rises and the merges in progress (level >= 2).
    rises = sorted(((in_load[i + 20][1] - in_load[i][1], in_load[i][0]) for i in range(len(in_load) - 20)), reverse=True)
    spikes = []
    for r, t in rises:
        if all(abs(t - x[1]) > 60 for x in spikes):
            act = [f"L{m['level']} {m['signal']}" for m in ms if m["level"] >= 2 and m["t0"] < t + 20 and m["t1"] > t]
            spikes.append((r, t - t0, act))
        if len(spikes) == 3:
            break
    # Flush wait split by the merge in progress (merges are serialized).
    behind = {"metrics": 0.0, "spans": 0.0, "logs": 0.0, "outside": 0.0}
    n_fl, max_wait = 0, 0.0
    for e in ev:
        if e["kind"] != "flush_start" or e.get("reason") not in ("size", "age", "size_late"):
            continue
        if not (t0 <= e["t"] <= t1):
            continue
        due, st = e["due_t"] - d["t0_monotonic_s"], e["t"]
        n_fl += 1
        max_wait = max(max_wait, st - due)
        covered = 0.0
        for m in ms:
            o = min(m["t1"], st) - max(m["t0"], due)
            if o > 0:
                behind[m["signal"]] += o
                covered += o
        behind["outside"] += max(0.0, (st - due) - covered)
    mem = [s["engine"]["memtable_bytes"] for s in d["timeline"] if t0 <= s["t_s"] <= t1]
    at_limit = sum(1 for v in mem if v >= 0.99 * HARD)
    def counter(key):
        vals = [(s["t_s"], (s.get("server_metrics") or {}).get(key)) for s in d["timeline"]]
        vals = [(t, v) for t, v in vals if v is not None]
        inside = [v for t, v in vals if t <= t1]
        return (max(inside) if inside else 0) - (min(v for t, v in vals) if vals else 0)
    return dict(
        name=name, t0=t0, t1=t1, load_s=lp["end_s"] - t0, stopped=d["safety_stop"], paths=paths,
        peak_rss=max((r for _, r in in_load), default=0), spikes=spikes, l3=l3, met=met,
        behind=behind, n_fl=n_fl, max_wait=max_wait,
        min_headroom=(HARD - max(mem)) / 1e6 if mem else None, at_limit_s=at_limit,
        rejections=counter("vraxelith_engine_backpressure_rejections"),
    )


def q1(A, B, MA, MB):
    """Spike part (a)-(c) on full runs; wait part on matched windows."""
    big_b = [r["l3"] for r in B]
    big_a = [m for r in A for m in r["l3"]]
    a = all(len(x) >= 2 for x in big_b)
    b = all(m["rise"] <= 2.0 for x in big_b for m in x)
    c = any(m["rise"] >= 4.0 for m in big_a)
    spike = "inconclusive" if not (a and c) else ("reduced" if b else "not reduced")
    lo = min(r["behind"]["spans"] for r in MA)
    waits = all(r["behind"]["spans"] < 0.5 * lo for r in MB)
    if spike == "reduced" and waits:
        verdict = "reduced"
    elif spike == "reduced":
        verdict = "spike reduced, waits not"
    elif waits and spike == "not reduced":
        verdict = "waits reduced, spike not"
    elif spike == "inconclusive":
        verdict = "inconclusive (spike part)" + ("; waits reduced" if waits else "; waits not reduced")
    else:
        verdict = "not reduced"
    return verdict, spike, a, b, c, waits, lo


def main():
    full = {n: analyze(n) for n in RUNS}
    match_s = min(r["load_s"] for r in full.values())
    matched = {n: analyze(n, match_s) for n in RUNS}
    backlog.RAW = RAW
    crit = {n: backlog.run(n) for n in RUNS}
    A = [full[n] for n in RUNS if "inmem" in n]
    B = [full[n] for n in RUNS if "stream" in n]
    L = ["# Streaming spans A/B at 75k: analysis", "",
         "Generated by `analyze.py`; criteria in ../README.md (fixed before the runs). C1-C6 from the backlog analysis, unchanged.", ""]
    MA = [matched[n] for n in RUNS if "inmem" in n]
    MB = [matched[n] for n in RUNS if "stream" in n]
    v, spike, a, b, c, waits, lo = q1(A, B, MA, MB)
    import statistics
    L += ["## Question 1: did streaming reduce the span-merge spike and the associated flush waits?", "",
          f"**{v}**. Spike: **{spike}** ((a) >= 2 large span merges in each stream run: {a}; "
          f"(b) every large span merge in stream runs raised RSS <= 2.0 GB: {b}; "
          f"(c) a large span merge in an inmem run raised RSS >= 4 GB: {c}). "
          f"Waits: **{'reduced' if waits else 'not reduced'}** (matched-window flush wait behind spans merges in each stream run "
          f"< 50% of the lower inmem run, {lo:.0f} s: "
          + ", ".join(f"{r['name']} {r['behind']['spans']:.0f} s" for r in MB) + ").", "",
          "| Run | Merge paths (from events) | Large span merges (L3, >= 5 MB) during load: input MB, duration s, RSS rise GB | Median duration s |",
          "|---|---|---|---|"]
    for n in RUNS:
        r = full[n]
        ms = "; ".join(f"{m['bytes_in'] / 1e6:.1f} MB, {m['t1'] - m['t0']:.1f} s, {m['rise']:+.1f}{'' if m['ended'] else ' (running at stop)'}"
                       for m in r["l3"]) or "none"
        med = statistics.median([m["t1"] - m["t0"] for m in r["l3"] if m["ended"]] or [0])
        L.append(f"| {n} | {'; '.join(f'{s}: {p}' for s, p in r['paths'])} | {ms} | {med:.1f} |")
    L += ["", "All spans merges (any level) with RSS rise >= 1 GB:", ""]
    for n in RUNS:
        big = [m for m in full[n]["met"] if m["rise"] >= 1.0]
        L.append(f"- {n}: " + ("; ".join(f"L{m['level']} {m['bytes_in'] / 1e6:.1f} MB at {m['t0'] - full[n]['t0']:.0f} s: {m['rise']:+.1f} GB"
                                          for m in big) or "none"))
    L += ["", "## Question 2: did the full server meet the 75k criteria?", "",
          "| Run | Load completed | C1 | C2 | C3 | C4 | C5 | C6 | Backlog answer |", "|---|---|---|---|---|---|---|---|---|"]
    ok = lambda x: "n/a" if x is None else ("pass" if x else "FAIL")
    met = []
    for n in RUNS:
        s, r = crit[n], full[n]
        cc = s["c"]
        done = not r["stopped"] and r["load_s"] >= 1799
        if "stream" in n:
            met.append(done and all(cc[k] for k in ("C1", "C2", "C4", "C5", "C6")))
        L.append(f"| {n} | {'yes' if done else 'no: ' + str(r['stopped'])} | {ok(cc['C1'])} | {ok(cc['C2'])} | {ok(cc['C3'])} | "
                 f"{ok(cc['C4'])} | {ok(cc['C5'])} | {ok(cc['C6'])} | {s['answer']} |")
    L += ["", f"**{'met' if met and all(met) else 'not met'}** (both stream runs must complete and pass C1, C2, C4, C5, C6).", ""]
    for title, R in (("Full load", full), (f"Matched window: first {match_s:.0f} s of load in every run", matched)):
        L += [f"## {title}", "",
              "| Run | Peak server RSS GB | Flush wait behind merges s: metrics / spans / logs / outside | Flushes timed / longest wait s | Min memtable headroom MB / s at >= 99% of limit | Rejections |",
              "|---|---|---|---|---|---|"]
        for n in RUNS:
            r = R[n]
            bh = r["behind"]
            L.append(f"| {n} | {r['peak_rss']:.1f} | {bh['metrics']:.0f} / {bh['spans']:.0f} / {bh['logs']:.0f} / {bh['outside']:.0f} | "
                     f"{r['n_fl']} / {r['max_wait']:.1f} | {r['min_headroom']:.0f} / {r['at_limit_s']} | {r['rejections']:.0f} |")
        L.append("")
    L += ["## Largest 20 s RSS rises during load (L>=2 merges in progress)", ""]
    for n in RUNS:
        L.append(f"- {n}: " + "; ".join(f"+{x[0]:.1f} GB at {x[1]:.0f} s ({', '.join(x[2]) or 'none'})" for x in full[n]["spikes"]))
    L += ["", "## Delivery, retries, latency (backlog analysis)", "",
          "| Run | Logs acked / stored | Spans acked / stored | Metric points acked / stored | Generator / Collector retries | Query mismatches | Safety stop | Ack -> queryable p50 / p99 ms | Peak RSS MB server / Collector |",
          "|---|---|---|---|---|---|---|---|---|"]
    for n in RUNS:
        s = crit[n]
        rr = s["recon"]
        st = (lambda k: f"{rr[k][1]:,}") if s["has_counts"] else (lambda k: "not counted (server stopped)")
        L.append(f"| {n} | {rr['logs'][0]:,} / {st('logs')} | {rr['spans'][0]:,} / {st('spans')} | {rr['metrics'][0]:,} / {st('metrics')} | "
                 f"{s['gen_retries']} / {s['col_retries']} | {s['mism']} | {s['safety'] or 'none'} | "
                 f"{backlog.f(s['vis50'], '{:.0f}')} / {backlog.f(s['vis99'], '{:.0f}')} | {s['rss']:,.0f} / {backlog.f(s['col_rss'], '{:,.0f}')} |")
    L += ["", "## Per 5-minute window (C1-C6 inputs)", ""]
    for n in RUNS:
        L += [f"### {n}", "", "| Window | W mean / max MB | W drains (min picks) | Due -> flush start p99 / max s | Memtable max MB | Merges (large) |",
              "|---|---|---|---|---|---|"]
        for w in crit[n]["W"]:
            L.append(f"| w{w['w']} | {w['mean_b'] / 1e6:.1f} / {w['max_b'] / 1e6:.1f} | {w['drains']} ({w['min_p']}) | "
                     f"{backlog.f(w['d99'], '{:.1f}')} / {backlog.f(w['dmax'], '{:.1f}')} | {w['mem_max'] / 1e6:.0f} | {w['merges']} ({w['large']}) |")
        L.append("")
    with open(os.path.join(HERE, "analysis.md") if len(sys.argv) <= 1 else "/dev/stdout", "w") as fh:
        fh.write("\n".join(L) + "\n")
    if len(sys.argv) <= 1:
        print("\n".join(L))


if __name__ == "__main__":
    main()
