#!/usr/bin/env python3
"""Final memtable admission check, 50k A/B: base (aa02cc9) vs new (b04c0e1).

Reads raw/{base,new}-N.json (loadgen) and raw/*-events.jsonl (server events,
CLOCK_MONOTONIC) and writes analysis.md.

Ingest timers (timing.py; R-33 definitions), from per-second sparse
histograms (4 sub-buckets per power of two, about 19% resolution; quantiles
are bucket upper bounds), load phase only:
- order wait: waiting to acquire ingest_order;
- order hold: acquired until the memtable insert is done (the new arm's
  final capacity check is inside it);
- commit wait: after releasing the lock until the WAL commit is acknowledged.

Ack gap (loadgen): more than 100 ms without any acknowledgement; interval
[end - ms, end]. A long gap (>= LONG_GAP_MS) is checked against slow timer
samples (>= 50 ms, interval [t - value, t]), the timer windows it overlaps,
and flush / merge / trim intervals.
"""
import glob
import json
import os
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
TIMERS = ("order_wait", "order_hold", "commit_wait")
LONG_GAP_MS = 250
SUB = 4


def bucket_upper(i):
    if i < SUB:
        return i
    p, sub = divmod(i, SUB)
    return ((4 + sub + 1) << (p - 2)) - 1


def quantile(hist, q):
    n = sum(hist.values())
    if n == 0:
        return 0
    rank = max(1, int(-(-n * q // 1)))
    seen = 0
    for i in sorted(hist):
        seen += hist[i]
        if seen >= rank:
            return bucket_upper(i)
    return bucket_upper(max(hist))


def ov(a, b, lo, hi):
    return max(0.0, min(b, hi) - max(a, lo))


def phase(d, n):
    return next(p for p in d["phases"] if p["name"] == n)


def load(name):
    with open(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    ev = []
    with open(os.path.join(RAW, name + "-events.jsonl")) as f:
        for line in f:
            e = json.loads(line)
            e["t"] -= d["t0_monotonic_s"]
            ev.append(e)
    return d, ev


def intervals(ev, start, end):
    out, cur = [], {}
    for e in ev:
        k = e["stream"]
        if e["kind"] == start:
            cur[k] = e["t"]
        elif e["kind"] == end and k in cur:
            out.append((cur.pop(k), e["t"], k))
    return out


def run_stats(name):
    d, ev = load(name)
    lp = phase(d, "load")
    lo, hi = lp["start_s"], lp["end_s"]
    hists = {t: {} for t in TIMERS}
    counts = {t: 0 for t in TIMERS}
    sums = {t: 0 for t in TIMERS}
    maxes = {t: 0 for t in TIMERS}
    windows = []
    for e in ev:
        if e["kind"] != "ingest_timers":
            continue
        windows.append(e)
        # A window covers the second before its timestamp.
        if not (lo <= e["t"] - 1.0 and e["t"] <= hi + 1.0):
            continue
        for t in TIMERS:
            w = e["timers"][t]
            counts[t] += w["count"]
            sums[t] += w["sum_ns"]
            maxes[t] = max(maxes[t], w["max_ns"])
            for i, n in w["buckets"].items():
                hists[t][int(i)] = hists[t].get(int(i), 0) + n
    slow = [(e["t"] - e["value"] / 1e9, e["t"], e["kind"][5:], e["value"] / 1e6)
            for e in ev if e["kind"].startswith("slow_")]
    busy = (
        [(a, b, "flush " + k) for a, b, k in intervals(ev, "flush_work_start", "flush_work_end")]
        + [(a, b, "merge " + k) for a, b, k in intervals(ev, "merge_start", "merge_end")]
        + [(a, b, "trim") for a, b, _ in intervals(ev, "trim_start", "trim_end")]
    )
    gaps = [(g["end_s"] - g["ms"] / 1e3, g["end_s"], g["ms"])
            for g in d["ack_gaps"] if lo <= g["end_s"] <= hi]
    long_gaps = []
    for a, b, ms in gaps:
        if ms < LONG_GAP_MS:
            continue
        win = [w for w in windows if ov(w["t"] - 1.0, w["t"], a, b) > 0]
        long_gaps.append(dict(
            start=a, end=b, ms=ms,
            slow=[(k, round(v, 1), round(sa, 2)) for sa, sb, k, v in slow if ov(sa, sb, a, b) > 0],
            win_max={t: max((w["timers"][t]["max_ns"] for w in win), default=0) / 1e6 for t in TIMERS},
            busy=sorted({k for x, y, k in busy if ov(x, y, a, b) > 0}),
        ))
    tl = [x for x in d["timeline"] if lo <= x["t_s"] <= hi]
    disk = []
    p = os.path.join(RAW, name + "-disk.log")
    if os.path.exists(p):
        disk = [int(x.split()[1]) for x in open(p) if x.strip()]
    return dict(
        d=d, lp=lp,
        q={t: {"p50": quantile(hists[t], 0.50) / 1e6, "p99": quantile(hists[t], 0.99) / 1e6,
               "p999": quantile(hists[t], 0.999) / 1e6, "max": maxes[t] / 1e6, "n": counts[t],
               "mean_us": sums[t] / counts[t] / 1e3 if counts[t] else 0.0}
           for t in TIMERS},
        slow_n={t: sum(1 for s in slow if s[2] == t and lo <= s[1] <= hi) for t in TIMERS},
        gap_max=max((g[2] for g in gaps), default=0),
        gaps_250=sum(1 for g in gaps if g[2] >= LONG_GAP_MS),
        long_gaps=long_gaps,
        mem=max(x["engine"]["memtable_bytes"] for x in tl) / 1e6,
        disk_min=min(disk, default=None),
    )


def fmt_ms(v):
    return f"{v:.3f}" if v < 1 else f"{v:,.1f}"


def main():
    names = sorted(
        os.path.basename(p)[:-5] for p in glob.glob(os.path.join(RAW, "*.json"))
    )
    S = {n: run_stats(n) for n in names}
    L = ["# Final memtable admission check, 50k A/B: analysis", "",
         "Generated by `analyze.py` from `raw/`. Load phase only (480 s at 50,000 records/s offered).",
         "Timer quantiles are histogram bucket upper bounds (about 19% resolution).", "",
         "## Per run", "",
         "| Run | Accepted / offered rec/s | Retries | Ingest p99 ms | Longest ack gap ms | Ack gaps >= 250 ms | Order wait p99 / max ms | Order hold p99 / max ms | Commit wait p99 / max ms | Requests timed | Server CPU s per M acked | Peak memtable MB | Peak RSS MB | Min disk free GiB | Query mismatches | Safety stop |",
         "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for n in names:
        s = S[n]
        lp, q = s["lp"], s["q"]
        L.append(
            f"| {n} | {lp['acked_records_per_s']:,.0f} / {lp['offered_records_per_s']:,.0f} | {lp['retries']:,} | "
            f"{lp['request_ms_p99']:,.1f} | {s['gap_max']:,.0f} | {s['gaps_250']} | "
            + " | ".join(f"{fmt_ms(q[t]['p99'])} / {fmt_ms(q[t]['max'])}" for t in TIMERS)
            + f" | {q['order_wait']['n']:,} | {lp['server_cpu_seconds_per_million_acked']:.1f} | {s['mem']:,.0f} | "
            f"{lp['server_rss_mb_max']:,.0f} | {s['disk_min'] if s['disk_min'] is not None else '-'} | "
            f"{lp['query_mismatches']} | {s['d']['safety_stop'] or 'none'} |"
        )
    L += ["", "## Per arm (min-max over runs)", "",
          "| Arm | Runs | Order wait p99 ms | Order hold p99 ms | Order hold p50 ms | Commit wait p99 ms | Ingest p99 ms | Longest ack gap ms | Accepted rec/s | Retries | Peak memtable MB | Server CPU s per M acked |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for arm in ("base", "new"):
        rs = [S[n] for n in names if n.startswith(arm + "-")]
        if not rs:
            continue

        def r(f, fm="{:,.1f}"):
            v = [f(s) for s in rs]
            return fm.format(min(v)) + "-" + fm.format(max(v))
        L.append(
            f"| {arm} | {len(rs)} | {r(lambda s: s['q']['order_wait']['p99'], '{:.3f}')} | "
            f"{r(lambda s: s['q']['order_hold']['p99'], '{:.3f}')} | {r(lambda s: s['q']['order_hold']['p50'], '{:.4f}')} | "
            f"{r(lambda s: s['q']['commit_wait']['p99'])} | {r(lambda s: s['lp']['request_ms_p99'])} | "
            f"{r(lambda s: s['gap_max'], '{:,.0f}')} | {r(lambda s: s['lp']['acked_records_per_s'], '{:,.0f}')} | "
            f"{r(lambda s: s['lp']['retries'], '{:,.0f}')} | {r(lambda s: s['mem'], '{:,.0f}')} | "
            f"{r(lambda s: s['lp']['server_cpu_seconds_per_million_acked'])} |"
        )
    L += ["", "## Exact means (sum / count of every timed request, load phase)", "",
          "Means are exact (not bucketed). Quantiles above are bucket upper bounds; adjacent buckets "
          "differ by about 12-25% (4 per power of two).", "",
          "| Run | Order wait mean us | Order hold mean us | Order hold p50 us | Commit wait mean ms |",
          "|---|---|---|---|---|"]
    for n in names:
        q = S[n]["q"]
        L.append(f"| {n} | {q['order_wait']['mean_us']:.2f} | {q['order_hold']['mean_us']:.2f} | "
                 f"{q['order_hold']['p50'] * 1e3:.1f} | {q['commit_wait']['mean_us'] / 1e3:.2f} |")
    L += ["", "| Arm | Runs | Order wait mean us | Order hold mean us | Commit wait mean ms |", "|---|---|---|---|---|"]
    for arm in ("base", "new"):
        rs = [S[n] for n in names if n.startswith(arm + "-")]
        if not rs:
            continue
        def rng(f, fm):
            v = [f(s) for s in rs]
            return fm.format(min(v)) + "-" + fm.format(max(v)) + " (mean " + fm.format(sum(v) / len(v)) + ")"
        L.append(f"| {arm} | {len(rs)} | {rng(lambda s: s['q']['order_wait']['mean_us'], '{:.2f}')} | "
                 f"{rng(lambda s: s['q']['order_hold']['mean_us'], '{:.2f}')} | "
                 f"{rng(lambda s: s['q']['commit_wait']['mean_us'] / 1e3, '{:.2f}')} |")
    L += ["", "## Slow timer samples (>= 50 ms) in the load phase", "",
          "| Run | " + " | ".join(TIMERS) + " |", "|---|---|---|---|"]
    for n in names:
        L.append(f"| {n} | " + " | ".join(str(S[n]["slow_n"][t]) for t in TIMERS) + " |")
    L += ["", f"## Ack gaps >= {LONG_GAP_MS} ms", "",
          "Window max: largest sample of each timer in the per-second windows the gap overlaps. "
          "Slow samples: timer samples >= 50 ms whose interval overlaps the gap (timer, ms, start s). "
          "Busy: flush, merge and trim intervals overlapping the gap.", "",
          "| Run | Gap start-end s | Gap ms | Window max wait / hold / commit ms | Slow samples overlapping | Busy |",
          "|---|---|---|---|---|---|"]
    for n in names:
        for g in S[n]["long_gaps"]:
            wm = g["win_max"]
            L.append(
                f"| {n} | {g['start']:.2f}-{g['end']:.2f} | {g['ms']:,.0f} | "
                f"{fmt_ms(wm['order_wait'])} / {fmt_ms(wm['order_hold'])} / {fmt_ms(wm['commit_wait'])} | "
                f"{'; '.join(f'{k} {v} @{a}' for k, v, a in g['slow']) or 'none'} | "
                f"{', '.join(g['busy']) or 'none'} |"
            )
    with open(os.path.join(HERE, "analysis.md"), "w") as f:
        f.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
