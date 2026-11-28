#!/usr/bin/env python3
"""Concurrency A/B at 75k with early batch release (A = d4fc6ad,
B = de1afdc): analysis.

Rules are those of ../2026-11-28-concurrency-ab-75k (fixed before those
runs), restated in README.md before these runs; section10.py is imported
from that directory unchanged. This file is that directory's analyze.py
with the default run names changed and one added report (early output
batches and failing checkpoints, not a rule). C1-C6 and delivery come from the backlog
analysis (../2026-11-25-compaction-backlog-75k/analyze.py), imported
unchanged. Writes analysis.md (or stdout with arguments).

Usage: analyze.py [RAW_DIR RUN...]   (defaults: raw/ and the four ABBA runs)
"""
import gzip
import importlib.util
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "../2026-11-28-concurrency-ab-75k"))
import section10 as s10  # noqa: E402

spec = importlib.util.spec_from_file_location(
    "backlog", os.path.join(HERE, "../2026-11-25-compaction-backlog-75k/analyze.py"))
backlog = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backlog)

RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "raw")
RUNS = sys.argv[2:] or ["rab-a-1", "rab-b-1", "rab-b-2", "rab-a-2"]
HARD = 1 << 30
COUNTERS = ["merge_memory_abandons", "merge_flush_priority_abandons", "merge_memory_deferred",
            "merge_stale_discards", "compaction_unfit_groups", "merge_memory_overshoots",
            "merge_memory_overshoot_max_bytes", "merge_memory_overshoots_above_output_batch",
            "flush_memory_oversized", "flush_memory_exclusive", "flush_memory_overshoots",
            "flush_memory_overshoot_max_bytes", "maintenance_measured_peak_bytes"]


def opener(path):
    return gzip.open(path + ".gz", "rt") if os.path.exists(path + ".gz") else open(path)


def arm(name):
    return "b" if "-b-" in name else "a"


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))] if v else None


def load(name):
    with opener(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    with opener(os.path.join(RAW, name + "-events.jsonl")) as f:
        ev = [json.loads(line) for line in f]
    return d, ev


def analyze(name, match_s=None):
    d, ev = load(name)
    t0m = d["t0_monotonic_s"]
    lp = d["phases"][0]
    tl = [s for s in d["timeline"] if s.get("server") and s["server"]["rss_mb"] > 0]
    stop = max(s["t_s"] for s in tl)
    t0 = lp["start_s"]
    t1 = min(lp["end_s"], stop)
    load_s = t1 - t0
    if match_s is not None:
        t1 = min(t1, t0 + match_s)
    rel = [dict(e, t=e["t"] - t0m) for e in ev]
    merges = s10.merge_intervals(rel, stop)
    fl = s10.flushes(ev, t0, t1, stop, t0m)
    timing = {}
    for k, end in (("due_to_start", "start"), ("start_to_publication", None), ("due_to_publication", "published")):
        vals = [f[k] for f in fl]
        timing[k] = dict(max=max(vals, default=None), p99=pct(vals, 0.99), total=sum(vals))
    split_pub = s10.split_by_merge(fl, merges, "due_to_publication", "published")
    split_start = s10.split_by_merge(fl, merges, "due_to_start", "start")
    waits = s10.lock_waits_by_holder(ev, t0, t1, t0m)
    mem_v, mem_d = s10.merge_memory_judgment(ev, merges, t0m)
    res_v, res_peak, res_budget = s10.reservation_peak(d["timeline"])
    counters = {k: s10.counter_max(d["timeline"], "vraxelith_engine_" + k) for k in COUNTERS}
    in_load = [s for s in d["timeline"] if t0 <= s["t_s"] <= t1]
    mem = [s["engine"]["memtable_bytes"] for s in in_load]
    rss = [s["server"]["rss_mb"] for s in tl if t0 <= s["t_s"] <= t1]
    rej = [(s.get("server_metrics") or {}).get("vraxelith_engine_backpressure_rejections") for s in d["timeline"] if s["t_s"] <= t1]
    rej = [v for v in rej if v is not None]
    md = {}
    for m in merges:
        if m["ended"] and t0 <= m["t0"] <= t1 and m["outcome"] == "merged":
            md.setdefault(m["signal"], []).append(m["t1"] - m["t0"])
    return dict(name=name, arm=arm(name), t0=t0, load_s=load_s, stopped=d["safety_stop"], n_fl=len(fl),
                censored=sum(1 for f in fl if f["censored"]), timing=timing, split_pub=split_pub,
                split_start=split_start, waits=waits, mem_v=mem_v, mem_d=mem_d, res_v=res_v,
                res_peak=res_peak, res_budget=res_budget, counters=counters,
                min_headroom=(HARD - max(mem)) / 1e6 if mem else None,
                at_limit_s=sum(1 for v in mem if v >= 0.99 * HARD),
                rejections=(max(rej) - min(rej)) if rej else None, peak_rss=max(rss, default=None),
                merge_durations={k: (statistics.median(v), max(v), len(v)) for k, v in md.items()})


def fmt(v, f="{:.1f}"):
    return "n/a" if v is None else f.format(v)


def early_report(names):
    """Report only: early output batches and every checkpoint over the
    reservation by more than its own emitted batch (diag-de1afdc.patch)."""
    L = ["### Output-batch checkpoints in detail (B, report only)", "",
         "| B run | Prepared merges | Checkpoints | Written early | Rows checkpointed / merged | Smallest batch rows / bytes | Over by more than their batch |",
         "|---|---|---|---|---|---|---|"]
    fails = []
    for n in names:
        _, ev = load(n)
        recs = [e for e in ev if e.get("kind") == "merge_memory"]
        ok = [r for r in recs if r.get("ok")]
        missing = sum(1 for r in recs if "early_batches" not in r)
        mins = [(r["min_out_rows"], r["min_out_bytes"]) for r in recs if r.get("min_out_rows") is not None]
        rows_ck = sum(r.get("rows_checkpointed", 0) for r in ok)
        rows_m = sum(r["rows_merged"] for r in ok) if ok and all(r.get("rows_merged") is not None for r in ok) else None
        unequal = sum(1 for r in ok if r.get("rows_merged") != r.get("rows_checkpointed"))
        L.append(f"| {n} | {len(ok)} of {len(recs)} | {sum(r.get('batches', 0) for r in recs):,} | "
                 f"{sum(r.get('early_batches', 0) for r in recs):,} | {rows_ck:,} / {'not recorded' if rows_m is None else f'{rows_m:,}'}"
                 f" ({unequal} merges unequal) | "
                 f"{min(mins)[0] if mins else '-'} / {min(m[1] for m in mins) if mins else '-'} | "
                 f"{sum(r.get('batches_over_above_batch', 0) for r in recs)}"
                 f"{f' (records without the detail fields: {missing})' if missing else ''} |")
        for r in recs:
            for f in r.get("fail_checkpoints") or []:
                fails.append((n, r, f))
    L.append("")
    if fails:
        L += ["Every checkpoint over by more than its emitted batch:", "",
              "| Run | Stream | Level | Inputs | Batch rows (setting) | Checkpoint | Emitted rows | Emitted bytes | Early | Excess | Measured / reserved |",
              "|---|---|---|---|---|---|---|---|---|---|---|"]
        for n, r, f in fails:
            L.append(f"| {n} | {r.get('stream')} | {r.get('level')} | {r.get('inputs')} | {r.get('batch_rows')} | {f['checkpoint']} | "
                     f"{f['out_rows']:,} | {f['out_bytes']:,} | {'yes' if f['early'] else 'no'} | {f['over']:,} | "
                     f"{f['measured']:,} / {f['reserved']:,} |")
    else:
        L.append("No checkpoint was over by more than its emitted batch.")
    L.append("")
    return L


def main():
    full = {n: analyze(n) for n in RUNS}
    match_s = min(r["load_s"] for r in full.values())
    matched = {n: analyze(n, match_s) for n in RUNS}
    backlog.RAW = RAW
    crit = {n: backlog.run(n) for n in RUNS}
    A = [n for n in RUNS if arm(n) == "a"]
    Bn = [n for n in RUNS if arm(n) == "b"]
    lower_a = min(matched[n]["split_pub"]["in_merge"] for n in A)
    L = ["# Concurrency A/B at 75k with early batch release: analysis", "",
         "Generated by `analyze.py`; rules in README.md (fixed before the runs), implemented in `section10.py`. "
         "C1-C6 and delivery from the backlog analysis, unchanged.", "",
         f"Common window (README rule): the first {match_s:.0f} s of load in every run "
         f"({'the full load' if match_s >= 1799 else 'a run stopped early'}).", ""]

    # Question A
    qa = {}
    for n in Bn:
        r, m, c = full[n], matched[n], crit[n]
        longest = r["timing"]["due_to_publication"]["max"]
        parts = dict(
            longest=("pass" if longest is not None and longest <= 10 else "FAIL") if longest is not None else "unmeasured",
            in_merge=("pass" if m["split_pub"]["in_merge"] <= 0.25 * lower_a else "FAIL"),
            reservations=r["res_v"], overshoot=r["mem_v"],
            reconcile=("pass" if c["reconciled"] else "FAIL"))
        qa[n] = parts
    vals = [v for p in qa.values() for v in p.values()]
    ans_a = "yes" if vals and all(v == "pass" for v in vals) else ("no" if "FAIL" in vals else "unmeasured")
    L += ["## Question A: did concurrent preparation remove flush waits behind merges?", "",
          f"**{ans_a}** (yes only if every part passes in both B runs; an unmeasured part is never a pass).", "",
          "| B run | Longest due -> publication <= 10 s | In-merge due -> publication <= 25% of the lower A run | Peak reservations <= budget | Merge overshoot rule | Every signal reconciles |",
          "|---|---|---|---|---|---|"]
    for n, p in qa.items():
        r, m = full[n], matched[n]
        L.append(f"| {n} | {p['longest']} ({fmt(r['timing']['due_to_publication']['max'])} s"
                 f"{', ' + str(r['censored']) + ' unpublished at stop' if r['censored'] else ''}) | "
                 f"{p['in_merge']} ({m['split_pub']['in_merge']:.0f} s vs 25% of {lower_a:.0f} s = {0.25 * lower_a:.0f} s) | "
                 f"{p['reservations']} ({fmt(r['res_peak'], '{:,.0f}')} of {fmt(r['res_budget'], '{:,.0f}')}) | "
                 f"{p['overshoot']} | {p['reconcile']} |")
    L += [""]
    for n in Bn:
        d = full[n]["mem_d"]
        L.append(f"- {n} merge memory: {d['attempts']} attempts, {d['ok']} prepared, {d['abandoned']} abandoned; "
                 f"decode overshoots {len(d['decode_over'])}, close overshoots {len(d['close_over'])}, "
                 f"batch checkpoints {d['batches']}, over the reservation {d['batch_over']}, over by more than their batch {d['batch_above']}, "
                 f"largest batch excess {d['batch_over_max']:,} B; largest measured/reserved at decode {d['decode_max_ratio']:.2f}, at close {d['close_max_ratio']:.2f}; "
                 f"absent: {d['absent'][:5] or 'none'}{' ...' if len(d['absent']) > 5 else ''}")
    L.append("")
    L += early_report(Bn)

    # Question B
    ok = lambda x: "n/a" if x is None else ("pass" if x else "FAIL")
    met = []
    L += ["## Question B: was sustained 75k met?", "",
          "| Run | Load completed | C1 | C2 | C3 | C4 | C5 | C6 | Backlog answer |", "|---|---|---|---|---|---|---|---|---|"]
    for n in RUNS:
        s, r = crit[n], full[n]
        cc = s["c"]
        done = not r["stopped"] and r["load_s"] >= 1799
        if arm(n) == "b":
            met.append(done and all(cc[k] for k in ("C1", "C2", "C4", "C5", "C6")))
        L.append(f"| {n} | {'yes' if done else 'no: ' + str(r['stopped'])} | {ok(cc['C1'])} | {ok(cc['C2'])} | {ok(cc['C3'])} | "
                 f"{ok(cc['C4'])} | {ok(cc['C5'])} | {ok(cc['C6'])} | {s['answer']} |")
    L += ["", f"**{'met' if met and all(met) else 'not met'}** (both B runs must complete without a guard stop and pass C1, C2, C4, C5, C6).", ""]

    for title, R in (("Full load", full), (f"Common window: first {match_s:.0f} s of load", matched)):
        L += [f"## Flush timing, {title.lower()}", "",
              "| Run | Timed flushes (unpublished at stop) | Due -> start max / p99 / total s | Start -> publication max / p99 / total s | Due -> publication max / p99 / total s | Due -> publication in merge: metrics / spans / logs / outside s |",
              "|---|---|---|---|---|---|"]
        for n in RUNS:
            r = R[n]
            t = r["timing"]
            g = lambda k: f"{fmt(t[k]['max'])} / {fmt(t[k]['p99'])} / {t[k]['total']:.0f}"
            sp = r["split_pub"]
            L.append(f"| {n} | {r['n_fl']} ({r['censored']}) | {g('due_to_start')} | {g('start_to_publication')} | {g('due_to_publication')} | "
                     f"{sp['metrics']:.0f} / {sp['spans']:.0f} / {sp['logs']:.0f} / {sp['outside']:.0f} |")
        L.append("")
    L += ["## Wait for the publication lock, by waiter and holder (full load), s", ""]
    for n in RUNS:
        w = full[n]["waits"]
        L.append(f"- {n}: " + (", ".join(f"{a} behind {b}: {v:.1f}" for (a, b), v in sorted(w.items())) or "no wait above 0"))
    L += ["", "## Memory, merges, headroom (full load)", "",
          "| Run | Peak server RSS MB | Min memtable headroom MB / s at >= 99% | Rejections | Merge duration median / max s (count): logs; metrics; spans |",
          "|---|---|---|---|---|"]
    for n in RUNS:
        r = full[n]
        md = "; ".join(f"{fmt(r['merge_durations'].get(k, (None,))[0])} / {fmt(r['merge_durations'].get(k, (None, None))[1])} ({r['merge_durations'].get(k, (0, 0, 0))[2]})"
                       for k in ("logs", "metrics", "spans"))
        L.append(f"| {n} | {fmt(r['peak_rss'], '{:,.0f}')} | {fmt(r['min_headroom'], '{:.0f}')} / {r['at_limit_s']} | {fmt(r['rejections'], '{:.0f}')} | {md} |")
    L += ["", "Arm B counters (`/metrics`, maximum over the run): " , ""]
    for n in Bn:
        L.append(f"- {n}: " + ", ".join(f"{k} {fmt(v, '{:,.0f}')}" for k, v in full[n]["counters"].items()))
    L += ["", "## Delivery, retries, latency (backlog analysis)", "",
          "| Run | Logs acked / stored | Spans acked / stored | Metric points acked / stored | Generator / Collector retries | Query mismatches | Safety stop | Ack -> queryable p50 / p99 ms |",
          "|---|---|---|---|---|---|---|---|"]
    for n in RUNS:
        s = crit[n]
        rr = s["recon"]
        st = (lambda k: f"{rr[k][1]:,}") if s["has_counts"] else (lambda k: "not counted")
        L.append(f"| {n} | {rr['logs'][0]:,} / {st('logs')} | {rr['spans'][0]:,} / {st('spans')} | {rr['metrics'][0]:,} / {st('metrics')} | "
                 f"{s['gen_retries']} / {s['col_retries']} | {s['mism']} | {s['safety'] or 'none'} | "
                 f"{backlog.f(s['vis50'], '{:.0f}')} / {backlog.f(s['vis99'], '{:.0f}')} |")
    L += ["", "## Per 5-minute window (C1-C6 inputs)", ""]
    for n in RUNS:
        L += [f"### {n}", "", "| Window | W mean / max MB | W drains (min picks) | Due -> flush start p99 / max s | Memtable max MB | Merges (large) |",
              "|---|---|---|---|---|---|"]
        for w in crit[n]["W"]:
            L.append(f"| w{w['w']} | {w['mean_b'] / 1e6:.1f} / {w['max_b'] / 1e6:.1f} | {w['drains']} ({w['min_p']}) | "
                     f"{backlog.f(w['d99'], '{:.1f}')} / {backlog.f(w['dmax'], '{:.1f}')} | {w['mem_max'] / 1e6:.0f} | {w['merges']} ({w['large']}) |")
        L.append("")
    out = os.path.join(HERE, "analysis.md") if len(sys.argv) <= 1 else "/dev/stdout"
    with open(out, "w") as fh:
        fh.write("\n".join(L) + "\n")
    if len(sys.argv) <= 1:
        print("\n".join(L))


if __name__ == "__main__":
    main()
