#!/usr/bin/env python3
"""Trim fallback A/B at 75k: analysis and the predeclared decision
(README.md, "Rules"). One binary (26de082 + diag-trimfb.patch); arm B sets
storage.compaction_malloc_trim_fallback = "10s".

Delivery, Collector retries and reconciliation come from
../2026-11-25-compaction-backlog-75k/analyze.py `run()` (imported
unchanged, as in the earlier A/B analyses).

Usage: analyze.py [RAW_DIR [RUN...]]   (defaults: raw/ and the ABBA runs;
markdown to stdout)
"""
import gzip
import importlib.util
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "raw")
RUNS = sys.argv[2:] or ["tfb-a-1", "tfb-b-1", "tfb-b-2", "tfb-a-2"]

spec = importlib.util.spec_from_file_location(
    "backlog", os.path.join(HERE, "../2026-11-25-compaction-backlog-75k/analyze.py"))
backlog = importlib.util.module_from_spec(spec)
sys.argv, _argv = [sys.argv[0]], sys.argv
spec.loader.exec_module(backlog)
sys.argv = _argv
backlog.RAW = RAW

# Rules (README.md): fixed before the measured runs.
PEAK_MAX_RATIO = 0.70        # R1: each B peak <= 70% of the lower A peak
CPU_MAX_RATIO = 1.05         # R2: mean B CPU per M acked <= 105% of mean A
LAT_RATIO = 1.20             # R3: worse B run <= max(worse A x 1.2, worse A + floor)
FLOORS = {"ingest_p99_ms": 2.0, "trace_p99_ms": 10.0, "window_p99_ms": 10.0,
          "flush_max_s": 1.0, "flush_p99_s": 0.5, "ack_gap_max_ms": 100.0}
PREDICTION_MB = 4 * 1024     # recorded, not a criterion


def opener(path):
    return gzip.open(path + ".gz", "rt") if os.path.exists(path + ".gz") else open(path)


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))] if v else None


def arm(name):
    return "b" if "-b-" in name else "a"


def analyze(name):
    with opener(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    with opener(os.path.join(RAW, name + "-events.jsonl")) as f:
        ev = [json.loads(line) for line in f]
    t0m = d["t0_monotonic_s"]
    for e in ev:
        for k in ("t", "start_t", "end_t", "due_t", "published_t"):
            if e.get(k) is not None:
                e[k] -= t0m
    ph = {p["name"]: p for p in d["phases"]}
    lp = ph["load"]
    lo, hi = lp["start_s"], lp["end_s"]
    end = d["phases"][-1]["end_s"]
    tl = [s for s in d["timeline"] if s.get("server") and s["server"]["rss_mb"] > 0]
    peak = max(tl, key=lambda s: s["server"]["rss_mb"])
    idle = [s for s in tl if s["t_s"] > hi]
    trims = sorted((e for e in ev if e["kind"] == "trim"), key=lambda e: e["start_t"])
    tload = [e for e in trims if lo <= e["start_t"] <= hi]
    dur = [(e["end_t"] - e["start_t"]) * 1000 for e in tload]
    gaps = [(b["start_t"] - a["end_t"], a["end_t"]) for a, b in zip(tload, tload[1:])]
    if tload:
        gaps.append((tload[0]["start_t"] - lo, lo))
        gaps.append((hi - tload[-1]["end_t"], tload[-1]["end_t"]))
    gl = [g for g, _ in gaps]
    fl = [e for e in ev if e["kind"] == "flush_end" and lo <= (e.get("due_t") or e["t"]) <= hi
          and e.get("due_to_publication_s") is not None]
    fdp = [e["due_to_publication_s"] for e in fl]
    ack = [g for g in d.get("ack_gaps", []) if lo <= g["end_s"] <= hi]
    sm = (d["timeline"][-1].get("server_metrics") or {})
    b = backlog.run(name)
    return dict(
        name=name, arm=arm(name), safety=d.get("safety_stop"), load_s=hi - lo,
        peak_mb=peak["server"]["rss_mb"], peak_t=peak["t_s"], peak_anon=peak["server"]["rss_anon_mb"],
        peak_file=peak["server"]["rss_file_mb"],
        idle_end_mb=idle[-1]["server"]["rss_mb"] if idle else None,
        load_end_mb=max((s for s in tl if s["t_s"] <= hi), key=lambda s: s["t_s"])["server"]["rss_mb"],
        rss_median=statistics.median(s["server"]["rss_mb"] for s in tl if lo <= s["t_s"] <= hi),
        trims=len(tload), fallbacks=sum(1 for e in tload if e["fallback"]),
        coalesced=sum(1 for e in ev if e["kind"] == "trim_coalesced" and lo <= e["t"] <= hi),
        counters=(sm.get("vraxelith_engine_malloc_trims"), sm.get("vraxelith_engine_malloc_trim_fallbacks"),
                  sm.get("vraxelith_engine_malloc_trims_coalesced"), len(trims)),
        trim_p50=pct(dur, 0.5), trim_p99=pct(dur, 0.99), trim_max=max(dur, default=None),
        trim_total_s=sum(dur) / 1000,
        released_gb=sum((e["rss_before_kib"] - e["rss_after_kib"]) for e in tload) / 1024 / 1024,
        gap_max=max(gl, default=None), gap_max_at=max(gaps, default=(0, 0))[1], gap_p99=pct(gl, 0.99),
        gap_p50=pct(gl, 0.5), gaps_over_30=sum(1 for g in gl if g > 30),
        cpu=lp["server_cpu_seconds_per_million_acked"], acked=lp["acked_records_per_s"],
        ingest_p99_ms=lp["request_ms_p99"], request_max_ms=lp["request_ms_max"],
        trace_p99_ms=lp["trace_query_ms_p99"], window_p99_ms=lp["window_query_ms_p99"],
        ack_gaps=len(ack), ack_gap_max_ms=max((g["ms"] for g in ack), default=0.0),
        flush_max_s=max(fdp, default=None), flush_p99_s=pct(fdp, 0.99), flush_p50_s=pct(fdp, 0.5),
        flushes=len(fl), gen_retries=lp["retries"], col_retries=b["col_retries"],
        recon=b["recon"], reconciled=b["reconciled"], mism=b["mism"], rej=b["rej"],
        complete=(d.get("safety_stop") is None and hi - lo >= d["args"]["load_seconds"] - 1),
        drained=end > hi,
    )


def f(v, fm="{:,.1f}"):
    return "-" if v is None else fm.format(v)


def main():
    R = [analyze(n) for n in RUNS if os.path.exists(os.path.join(RAW, n + ".json.gz"))
         or os.path.exists(os.path.join(RAW, n + ".json"))]
    A = [r for r in R if r["arm"] == "a"]
    B = [r for r in R if r["arm"] == "b"]
    md = ["# Trim fallback A/B at 75k: analysis", "",
          "Generated by `analyze.py`. Units: MB = MiB (loadgen RSS). Load phase unless stated.", ""]
    md += ["## Per run", "",
           "| Run | Arm | Complete | Peak RSS MB (t s) | Anon / file at peak | Load-end RSS | Post-idle RSS | Median RSS (load) |",
           "|---|---|---|---|---|---|---|---|"]
    for r in R:
        md.append(f"| {r['name']} | {r['arm'].upper()} | {'yes' if r['complete'] else 'NO: ' + str(r['safety'])} | "
                  f"{r['peak_mb']:,.0f} ({r['peak_t']:.0f}) | {r['peak_anon']:,.0f} / {r['peak_file']:.0f} | "
                  f"{r['load_end_mb']:,.0f} | {f(r['idle_end_mb'], '{:,.0f}')} | {r['rss_median']:,.0f} |")
    md += ["", "### Trims", "",
           "| Run | Trims (fallback) | Coalesced round-end | Engine counters (trims, fallbacks, coalesced) / events | Duration ms p50 / p99 / max | Total s | RSS released GB | Gap s p50 / p99 / max (from s) | Gaps > 30 s |",
           "|---|---|---|---|---|---|---|---|---|"]
    for r in R:
        c = r["counters"]
        md.append(f"| {r['name']} | {r['trims']} ({r['fallbacks']}) | {r['coalesced']} | "
                  f"{f(c[0], '{:.0f}')}, {f(c[1], '{:.0f}')}, {f(c[2], '{:.0f}')} / {c[3]} | "
                  f"{f(r['trim_p50'], '{:.0f}')} / {f(r['trim_p99'], '{:.0f}')} / {f(r['trim_max'], '{:.0f}')} | "
                  f"{r['trim_total_s']:.1f} | {r['released_gb']:,.1f} | {f(r['gap_p50'])} / {f(r['gap_p99'])} / "
                  f"{f(r['gap_max'])} ({r['gap_max_at']:.0f}) | {r['gaps_over_30']} |")
    md += ["", "### Cost, latency, delivery", "",
           "| Run | CPU s / M acked | Acked rec/s | Ingest p99 ms (max) | Trace / window p99 ms | Ack gaps > 100 ms (longest ms) | Flush due -> publication s p50 / p99 / max | Gen / Collector retries | Rejections | Query mismatches |",
           "|---|---|---|---|---|---|---|---|---|---|"]
    for r in R:
        md.append(f"| {r['name']} | {r['cpu']:.2f} | {r['acked']:,.0f} | {r['ingest_p99_ms']:.2f} ({r['request_max_ms']:.0f}) | "
                  f"{r['trace_p99_ms']:.1f} / {r['window_p99_ms']:.1f} | {r['ack_gaps']} ({r['ack_gap_max_ms']:.0f}) | "
                  f"{f(r['flush_p50_s'], '{:.2f}')} / {f(r['flush_p99_s'], '{:.2f}')} / {f(r['flush_max_s'], '{:.2f}')} | "
                  f"{r['gen_retries']} / {r['col_retries']} | {r['rej']:.0f} | {r['mism']} |")
    md += ["", "### Per-signal reconciliation (acknowledged = stored after drain)", "",
           "| Run | Logs | Spans | Metric points | Exact |", "|---|---|---|---|---|"]
    for r in R:
        cells = " | ".join(f"{a:,} = {s:,}" if a == s else f"**{a:,} != {s:,}**" for a, s in r["recon"].values())
        md.append(f"| {r['name']} | {cells} | {'yes' if r['reconciled'] else 'NO'} |")

    md += ["", "## Decision (rules fixed before the runs)", ""]
    if len(A) < 2 or len(B) < 2 or not all(r["complete"] for r in A):
        md.append("**Incomplete:** fewer than two completed runs per arm (or an A run stopped). No verdict.")
        print("\n".join(md))
        return
    a_low = min(r["peak_mb"] for r in A)
    r1 = all(r["peak_mb"] <= PEAK_MAX_RATIO * a_low for r in B)
    cpu_a = statistics.mean(r["cpu"] for r in A)
    cpu_b = statistics.mean(r["cpu"] for r in B)
    r2 = cpu_b <= CPU_MAX_RATIO * cpu_a
    lat = []
    r3 = True
    for k, floor in FLOORS.items():
        wa = max(r[k] for r in A)
        wb = max(r[k] for r in B)
        limit = max(wa * LAT_RATIO, wa + floor)
        ok = wb <= limit
        r3 &= ok
        lat.append(f"| {k} | {wa:,.2f} | {wb:,.2f} | {limit:,.2f} | {'pass' if ok else 'FAIL'} |")
    r4 = all(r["complete"] and r["gen_retries"] == 0 and r["col_retries"] == 0 and r["reconciled"]
             and r["mism"] == 0 for r in B)
    md += [f"- **R1 peak RSS (primary):** each B peak <= {PEAK_MAX_RATIO:.0%} of the lower A peak "
           f"({a_low:,.0f} MB -> limit {PEAK_MAX_RATIO * a_low:,.0f} MB). B peaks: "
           + ", ".join(f"{r['peak_mb']:,.0f}" for r in B) + f" MB. **{'pass' if r1 else 'FAIL'}**.",
           f"- **R2 CPU:** mean B {cpu_b:.2f} vs mean A {cpu_a:.2f} s per M acked "
           f"({(cpu_b / cpu_a - 1) * 100:+.1f}%; limit +{(CPU_MAX_RATIO - 1) * 100:.0f}%). **{'pass' if r2 else 'FAIL'}**.",
           f"- **R3 latency** (worse B run against max(worse A x {LAT_RATIO}, worse A + floor)): **{'pass' if r3 else 'FAIL'}**.", "",
           "| Metric | Worse A | Worse B | Limit | Result |", "|---|---|---|---|---|"] + lat + [""]
    md += [f"- **R4 integrity (B runs):** complete load and drain, no guard stop, 0 generator and Collector retries, "
           f"exact per-signal reconciliation, 0 query mismatches. **{'pass' if r4 else 'FAIL'}**.",
           f"- **Prediction (recorded, not a criterion):** B peak about {PREDICTION_MB:,} MB. Measured: "
           + ", ".join(f"{r['peak_mb']:,.0f}" for r in B) + " MB.", "",
           f"**Verdict: the fallback {'earned' if r1 and r2 and r3 and r4 else 'did not earn'} its cost** "
           "(earned only if R1, R2, R3 and R4 all pass)."]
    print("\n".join(md))


if __name__ == "__main__":
    main()
