#!/usr/bin/env python3
"""Compaction backlog at 75k: does work waiting for compaction keep growing?

Reads raw/NAME.json.gz (loadgen), raw/NAME-events.jsonl.gz (diagnostic
server events) and raw/NAME-collector.log; writes analysis.md. Criteria
C1-C6 are fixed in README.md before any run:

C1 drain: in every 5-minute window w2-w6 of the load, eligible waiting
   work W reaches zero picks at least once;
C2 no growth in W: not (mean W bytes in both w5 and w6 > 1.5 x the larger
   of w2 and w3, and > 16 MiB);
C3 no growth in flush delay: not (p99 due-to-flush-start delay in both w5
   and w6 > 1.5 x the larger of w2 and w3, and > 2 s);
C4 headroom: memtables never >= 80% of the hard limit, 0 rejections;
C5 delivery: 0 generator retries, 0 Collector export retries, exact
   per-signal reconciliation, 0 query mismatches, no safety stop, not
   generator-limited;
C6 sufficiency: >= 5 large merges (output level >= 3) during load.

Answer per run: "does not keep growing" if C1 and C2 hold, "keeps growing"
otherwise; inconclusive without C6.
"""
import gzip
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
RUNS = ["c50k-1", "s75k-1", "s75k-2"]
SIGNALS = ("logs", "spans", "metrics")
FIXTURES = {"logs": 200, "spans": 32, "metrics": 0}
HARD = 1 << 30
WIN = 300.0
MIB = 1 << 20


def opener(path):
    if os.path.exists(path + ".gz"):
        return gzip.open(path + ".gz", "rt")
    return open(path)


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(round((len(v) - 1) * p)))] if v else None


def step_stats(series, a, b):
    """Time-weighted mean, max and min of a step function [(t, v)] on [a, b)."""
    before = [v for t, v in series if t <= a]
    cur = before[-1] if before else series[0][1] if series else 0
    pts = [(a, cur)] + [(t, v) for t, v in series if a < t < b]
    area, mx, mn = 0.0, None, None
    for (t, v), nxt in zip(pts, pts[1:] + [(b, None)]):
        area += v * (nxt[0] - t)
        mx = v if mx is None else max(mx, v)
        mn = v if mn is None else min(mn, v)
    return area / (b - a), mx, mn


def run(name):
    if not os.path.exists(os.path.join(RAW, name + ".json.gz")) and not os.path.exists(os.path.join(RAW, name + ".json")):
        return None
    with opener(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    ev = []
    with opener(os.path.join(RAW, name + "-events.jsonl")) as f:
        for line in f:
            e = json.loads(line)
            e["t"] -= d["t0_monotonic_s"]
            ev.append(e)
    lp = d["phases"][0]
    t0, t1 = lp["start_s"], lp["end_s"]
    end = d["phases"][-1]["end_s"]
    wins = [(t0 + i * WIN, min(t0 + (i + 1) * WIN, t1)) for i in range(int(round((t1 - t0) / WIN)))]
    elig = [e for e in ev if e["kind"] == "eligible"]
    wbytes = [(e["t"], e["bytes"]) for e in elig]
    wpicks = [(e["t"], e["picks"]) for e in elig]
    wsegs = [(e["t"], e["segments"]) for e in elig]
    live = [(e["t"], e["live_segments"]) for e in elig]
    flushes = [e for e in ev if e["kind"] == "flush_start" and e.get("reason") in ("size", "age", "size_late")]
    merges = [e for e in ev if e["kind"] == "merge_end"]
    tl = d["timeline"]
    W = []
    for i, (a, b) in enumerate(wins):
        mean_b, max_b, _ = step_stats(wbytes, a, b)
        _, max_p, min_p = step_stats(wpicks, a, b)
        _, max_s, _ = step_stats(wsegs, a, b)
        _, max_live, _ = step_stats(live, a, b)
        dl = [e["delay_s"] for e in flushes if a <= e["t"] < b]
        mem = [s["engine"]["memtable_bytes"] for s in tl if a <= s["t_s"] < b]
        mg = [e for e in merges if a <= e["t"] < b]
        # zero-pick moments: number of transitions into picks == 0 inside the window
        drains = sum(1 for (ta, va), (tb, vb) in zip(wpicks, wpicks[1:]) if a <= tb < b and va > 0 and vb == 0)
        W.append(dict(
            w=i + 1, mean_b=mean_b, max_b=max_b, max_p=max_p, min_p=min_p, max_s=max_s, max_live=max_live,
            drains=drains, n_fl=len(dl), d50=pct(dl, 0.5), d99=pct(dl, 0.99), dmax=max(dl) if dl else None,
            mem_max=max(mem) if mem else 0, merges=len(mg), large=sum(1 for e in mg if e["level"] >= 3),
            merge_mb=sum(e["bytes_in"] for e in mg) / 1e6,
        ))
    # longest stretch with picks > 0 during load
    longest, since = 0.0, None
    for t, v in wpicks + [(t1, 0)]:
        if t < t0 or t > t1:
            continue
        if v > 0 and since is None:
            since = t
        elif v == 0 and since is not None:
            longest = max(longest, t - since)
            since = None
    # post-load: W at load end, first time picks == 0 after load end
    at_end = step_stats(wpicks, t1, t1 + 1e-6)[1]
    after = [t for t, v in wpicks if t >= t1 and v == 0]
    drained_after = (after[0] - t1) if at_end and after else (0.0 if not at_end else None)
    # criteria
    early = lambda k: max(W[1][k] or 0, W[2][k] or 0)
    # A run cut short (safety stop) lacks w5-w6: C2 and C3 cannot be
    # evaluated, and C1 covers only the windows it has.
    complete = len(W) >= 6
    c1 = all(w["min_p"] == 0 for w in W[1:])
    c2 = (not all((W[i]["mean_b"] > 1.5 * early("mean_b") and W[i]["mean_b"] > 16 * MIB) for i in (4, 5))) if complete else None
    c3 = (not all(((W[i]["d99"] or 0) > 1.5 * early("d99") and (W[i]["d99"] or 0) > 2) for i in (4, 5))) if complete else None
    load_tl = [s for s in tl if t0 <= s["t_s"] <= t1]
    mem_max = max(s["engine"]["memtable_bytes"] for s in load_tl)
    rej = max((s.get("server_metrics") or {}).get("vraxelith_engine_backpressure_rejections", 0) for s in tl)
    c4 = mem_max < 0.8 * HARD and rej == 0
    with open(os.path.join(RAW, name + "-collector.log")) as f:
        col_retries = sum(1 for line in f if "Exporting failed" in line)
    counts = d.get("final_table_counts") or {}
    probes = d.get("probes", [])
    recon = {}
    for i, s in enumerate(SIGNALS):
        extra = FIXTURES[s] + (len(probes) if s == "logs" else 0)
        recon[s] = (lp["acked_records_by_signal"][i], counts.get(s, 0) - extra)
    reconciled = bool(counts) and all(a == b for a, b in recon.values())
    gen_limited = lp["not_sent_requests"] > 0 or lp["generator_lag_ms_p99"] > 50
    c5 = (lp["retries"] == 0 and col_retries == 0 and reconciled and not lp["query_mismatches"]
          and not d["safety_stop"] and not gen_limited)
    large = sum(w["large"] for w in W)
    c6 = large >= 5
    answer = (f"incomplete: stopped at {t1 - t0:.0f} s of {d['args']['load_seconds']} s ({d['safety_stop']})" if not complete else
              "inconclusive (C6)" if not c6 else
              "does not keep growing" if c1 and c2 else "keeps growing")
    all_fl = [e for e in flushes if t0 <= e["t"] <= t1]
    vis = [p["visible_after_ack_ms"] for p in probes if p["visible_after_ack_ms"] is not None]
    by_level = {}
    for e in merges:
        if t0 <= e["t"] <= t1:
            by_level.setdefault(e["level"], []).append(e)
    # Diagnostic (not a criterion): do long due-to-flush-start delays overlap
    # a merge in progress? (Compaction holds the manifest lock for a whole
    # merge; a flush needs that lock.)
    starts = [e for e in ev if e["kind"] == "merge_start"]
    spans = list(zip(starts, merges))
    long = [e for e in all_fl if e["delay_s"] > 10]
    inside = total = 0.0
    n_ov = 0
    ov_levels = {}
    for e in long:
        due, st = e["due_t"] - d["t0_monotonic_s"], e["t"]
        ov = [(a, b) for a, b in spans if a["t"] < st and b["t"] > due]
        inside += sum(min(b["t"], st) - max(a["t"], due) for a, b in ov)
        total += st - due
        if ov:
            n_ov += 1
            lv = max(b["level"] for _, b in ov)
            ov_levels[lv] = ov_levels.get(lv, 0) + 1
    longest_merges = sorted((b for _, b in spans if t0 <= b["t"] <= t1), key=lambda b: -b["duration_s"])[:3]
    # Diagnostic: the largest 20 s RSS rises and the merges in progress then
    # (a merge still running when the server stopped has no merge_end).
    rss = [(s["t_s"], s["server"]["rss_mb"]) for s in load_tl if s.get("server")]
    open_merges = []
    for a in starts:
        b = next((m for m in merges if m["t"] >= a["t"] and m["stream"] == a["stream"] and m["level"] == a["level"]), None)
        open_merges.append((a, b))
    rises = sorted(((rss[i + 20][1] - rss[i][1], rss[i][0]) for i in range(len(rss) - 20)), reverse=True)
    spikes = []
    for r, t in rises:
        if all(abs(t - x[1]) > 60 for x in spikes):
            act = [f"L{a['level']} {a['stream'].split('/')[-1]}" for a, b in open_merges
                   if a["t"] < t + 20 and (b is None or b["t"] > t) and a["level"] >= 2]
            spikes.append((r, t, act))
        if len(spikes) == 3:
            break
    overlap = dict(n_long=len(long), n_ov=n_ov, share=inside / total if total else None, levels=ov_levels,
                   longest=longest_merges, spikes=spikes)
    return dict(
        name=name, rate=d["args"]["rate"], W=W, c=dict(C1=c1, C2=c2, C3=c3, C4=c4, C5=c5, C6=c6), answer=answer,
        longest=longest, at_end=at_end, drained_after=drained_after, mem_max=mem_max, rej=rej,
        col_retries=col_retries, gen_retries=lp["retries"], recon=recon, reconciled=reconciled,
        mism=len(lp["query_mismatches"]), has_counts=bool(counts), safety=d["safety_stop"], gen_limited=gen_limited, large=large,
        d50=pct([e["delay_s"] for e in all_fl], 0.5), d99=pct([e["delay_s"] for e in all_fl], 0.99),
        dmax=max((e["delay_s"] for e in all_fl), default=None),
        reasons={r: sum(1 for e in all_fl if e["reason"] == r) for r in ("size", "age", "size_late")},
        by_level=by_level, overlap=overlap, rss=lp["server_rss_mb_max"], col_rss=lp.get("collector_rss_mb_max"),
        vis50=pct(vis, 0.5), vis99=pct(vis, 0.99), end_s=end, t1=t1,
        idle_end_picks=step_stats(wpicks, end - 1e-6, end)[1] if end > t1 else None,
    )


def f(v, fm="{:.1f}"):
    return "-" if v is None else fm.format(v)


def main():
    S = [s for s in (run(n) for n in RUNS) if s]
    L = ["# Compaction backlog at 75k: analysis", "",
         "Generated by `analyze.py` from `raw/`; criteria C1-C6 in README.md (fixed before the runs).", "",
         "## Answer per run", "",
         "| Run | Offered rec/s | C1 drain | C2 W growth | C3 flush delay growth | C4 headroom | C5 delivery | C6 large merges | Answer |",
         "|---|---|---|---|---|---|---|---|---|"]
    def ng(b):
        return "n/a (run cut short)" if b is None else "not growing" if b else "GROWING"

    def ok(b):
        return "n/a" if b is None else "pass" if b else "FAIL"

    for s in S:
        c = s["c"]
        L.append(f"| {s['name']} | {s['rate']:,} | {ok(c['C1'])} | {ng(c['C2'])} | "
                 f"{ng(c['C3'])} | {ok(c['C4'])} | {ok(c['C5'])} | {s['large']} ({ok(c['C6'])}) | {s['answer']} |")
    for s in S:
        L += ["", f"## {s['name']}: per 5-minute load window", "",
              "| Window | W mean / max MB | W max picks / segments | W drains to 0 picks (min picks) | Flushes timed | Due -> flush start p50 / p99 / max s | Memtable max MB (headroom MB) | Merges (large) / input MB | Total live segments max |",
              "|---|---|---|---|---|---|---|---|---|"]
        for w in s["W"]:
            L.append(f"| w{w['w']} | {w['mean_b'] / 1e6:.1f} / {w['max_b'] / 1e6:.1f} | {w['max_p']} / {w['max_s']} | "
                     f"{w['drains']} ({w['min_p']}) | {w['n_fl']} | {f(w['d50'], '{:.2f}')} / {f(w['d99'], '{:.2f}')} / {f(w['dmax'], '{:.2f}')} | "
                     f"{w['mem_max'] / 1e6:.0f} ({(HARD - w['mem_max']) / 1e6:.0f}) | {w['merges']} ({w['large']}) / {w['merge_mb']:.0f} | {w['max_live']} |")
        L += ["", f"- Longest stretch with W > 0 during load: {s['longest']:.1f} s. Picks at load end: {s['at_end']}; "
              f"first zero after load end: {f(s['drained_after'])} s; picks at end of idle: {s['idle_end_picks']}.",
              f"- Due -> flush start over the load: p50 {f(s['d50'], '{:.2f}')} s, p99 {f(s['d99'], '{:.2f}')} s, max {f(s['dmax'], '{:.2f}')} s; "
              f"flushes by reason: {s['reasons']}.",
              "- Merges during load by output level: " + "; ".join(
                  f"L{lv}: {len(v)}, input p50 {pct([e['bytes_in'] for e in v], 0.5) / 1e6:.1f} MB, max {max(e['bytes_in'] for e in v) / 1e6:.1f} MB, "
                  f"duration p50 {pct([e['duration_s'] for e in v], 0.5):.2f} s, max {max(e['duration_s'] for e in v):.2f} s"
                  for lv, v in sorted(s["by_level"].items())) + "."]
        o = s["overlap"]
        L += [f"- Diagnostic (not a criterion): {o['n_long']} flushes waited more than 10 s after becoming due; "
              f"{o['n_ov']} of them overlapped a merge in progress (deepest overlapping merge by output level: "
              f"{dict(sorted(o['levels'].items()))}), and {f(o['share'] * 100 if o['share'] is not None else None, '{:.0f}')}% "
              "of their waiting time fell inside merges. Longest merges during load: " + "; ".join(
                  f"L{b['level']} {b['stream'].split('/')[-1]} {b['bytes_in'] / 1e6:.1f} MB in {b['duration_s']:.1f} s"
                  for b in o["longest"]) + ".",
              "- Diagnostic (not a criterion): largest 20 s server RSS rises during load: " + "; ".join(
                  f"+{r / 1024:.1f} GB at {t:.0f} s (level >= 2 merges in progress: {', '.join(act) or 'none'})"
                  for r, t, act in o["spikes"]) + "."]
    L += ["", "## Delivery and resources", "",
          "| Run | Logs acked / stored | Spans acked / stored | Metric points acked / stored | Generator / Collector retries | Rejections | Memtable max MB (min headroom) | Query mismatches | Safety stop | Generator-limited | Ack -> queryable p50 / p99 ms | Peak RSS MB server / Collector |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for s in S:
        r = s["recon"]
        st = (lambda k: f"{r[k][1]:,}") if s["has_counts"] else (lambda k: "not counted (server stopped)")
        L.append(f"| {s['name']} | {r['logs'][0]:,} / {st('logs')} | {r['spans'][0]:,} / {st('spans')} | "
                 f"{r['metrics'][0]:,} / {st('metrics')} | {s['gen_retries']} / {s['col_retries']} | {s['rej']:.0f} | "
                 f"{s['mem_max'] / 1e6:.0f} ({(HARD - s['mem_max']) / 1e6:.0f}) | {s['mism']} | {s['safety'] or 'none'} | "
                 f"{'yes' if s['gen_limited'] else 'no'} | {f(s['vis50'], '{:.0f}')} / {f(s['vis99'], '{:.0f}')} | "
                 f"{s['rss']:,.0f} / {f(s['col_rss'], '{:,.0f}')} |")
    with open(os.path.join(HERE, "analysis.md"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
