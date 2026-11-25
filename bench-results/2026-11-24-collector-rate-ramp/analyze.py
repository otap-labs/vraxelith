#!/usr/bin/env python3
"""Collector rate ramp (gRPC export): does an offered rate hold during load?

Reads raw/rNNk-M.json (loadgen with the Collector options) and writes
analysis.md. Criteria (fixed before the higher-rate runs; see README.md),
over the steady window = the second half of the load phase:

A throughput: server-accepted rate (slope of the engine's ingested rows)
  >= 98% of the offered rate;
B backlog: records acknowledged by the Collector but not yet in the server
  (generator acknowledged - server ingested) do not grow: slope < 1% of the
  offered rate, and < 2 s of offered records at the end of the load;
C Collector queue: at most 100 of 1000 batches queued, no enqueue failures;
D memtables: no backpressure (no generator retries, no non-ok server
  responses) and the mean memtable bytes of the last load quarter at most
  1.5 x the second quarter's;
E compaction: live segments do not keep growing (slope over the steady
  window <= 1 segment per minute, or no more than the 50k control's);
F generator: nothing left unsent and generator lag p99 <= 50 ms, otherwise
  the run is generator-limited (neither pass nor fail for the server);
G no safety stop, and every signal reconciles exactly after the drain;
H no query mismatches.

A run passes if A-E, G and H hold and it is not generator-limited. Eventual
delivery (G) alone is not a pass.
"""
import glob
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
SIGNALS = ("logs", "spans", "metrics")
CN = {"logs": "log_records", "spans": "spans", "metrics": "metric_points"}
FIXTURES = {"logs": 200, "spans": 32, "metrics": 0}
MEMTABLE_HARD_LIMIT = 1 << 30


def ssum(m, name):
    return sum(v for k, v in (m or {}).items() if k.split("{")[0] == name)


def scrape_text(text):
    out = {}
    for line in (text or "").splitlines():
        if line.startswith("#") or not line.strip():
            continue
        k, v = line.rsplit(" ", 1)
        out[k] = float(v)
    return out


def slope(points):
    """Least-squares slope of [(x, y)]."""
    n = len(points)
    if n < 2:
        return 0.0
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    den = sum((p[0] - mx) ** 2 for p in points)
    return sum((p[0] - mx) * (p[1] - my) for p in points) / den if den else 0.0


def pct(v, p):
    v = sorted(x for x in v if x is not None)
    return v[min(len(v) - 1, int(round((len(v) - 1) * p)))] if v else None


def run_stats(name):
    with open(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    lp = d["phases"][0]
    offered = d["args"]["rate"]
    t0, t1 = lp["start_s"], lp["end_s"]
    dur = t1 - t0
    tl = [s for s in d["timeline"] if t0 <= s["t_s"] <= t1]
    steady = [s for s in tl if s["t_s"] >= t0 + dur / 2]
    q2 = [s for s in tl if t0 + dur / 4 <= s["t_s"] < t0 + dur / 2]
    q4 = [s for s in tl if s["t_s"] >= t0 + 3 * dur / 4]

    def backlog(s):
        return s["acked_records"] - s["engine"]["ingested_rows"]

    def qsize(s):
        return ssum(s.get("collector_metrics"), "otelcol_exporter_queue_size")

    accepted_rate = slope([(s["t_s"], s["engine"]["ingested_rows"]) for s in steady])
    backlog_slope = slope([(s["t_s"], backlog(s)) for s in steady])
    backlog_end = backlog(tl[-1]) if tl else 0
    seg_slope = slope([(s["t_s"], s["engine"]["segments"]) for s in steady]) * 60
    mem_q2 = sum(s["engine"]["memtable_bytes"] for s in q2) / max(len(q2), 1)
    mem_q4 = sum(s["engine"]["memtable_bytes"] for s in q4) / max(len(q4), 1)
    mem_max = max((s["engine"]["memtable_bytes"] for s in tl), default=0)
    q_max = max((qsize(s) for s in tl), default=0)
    fin = scrape_text(d.get("collector_metrics_final"))
    sfin = scrape_text(d.get("server_metrics_final"))
    enqueue_failed = sum(v for k, v in fin.items() if k.startswith("otelcol_exporter_enqueue_failed"))
    send_failed = sum(v for k, v in fin.items() if k.startswith("otelcol_exporter_send_failed"))
    refused = sum(v for k, v in fin.items() if k.startswith("otelcol_receiver_refused"))
    not_ok = sum(v for k, v in sfin.items() if k.startswith("vraxelith_ingest_requests_total") and 'code="ok"' not in k)
    probes = d.get("probes", [])
    vis = [p["visible_after_ack_ms"] for p in probes]
    counts = d.get("final_table_counts") or {}
    recon = {}
    for i, s in enumerate(SIGNALS):
        extra = FIXTURES[s] + (len(probes) if s == "logs" else 0)
        recon[s] = (lp["acked_records_by_signal"][i], counts.get(s, 0) - extra)
    reconciled = all(a == b for a, b in recon.values()) and bool(counts)
    gen_limited = lp["not_sent_requests"] > 0 or lp["generator_lag_ms_p99"] > 50
    # First component to fall behind (earliest during load, seconds after load start).
    firsts = {}

    def first(label, pred):
        for s in tl:
            if pred(s):
                firsts[label] = s["t_s"] - t0
                return
    first("Collector queue >= 10 batches", lambda s: qsize(s) >= 10)
    first("server backpressure (generator retries)", lambda s: s["retries"] > 0)
    first("server backpressure rejection",
          lambda s: (s.get("server_metrics") or {}).get("vraxelith_engine_backpressure_rejections", 0) > 0)
    first("memtables >= 80% of the hard limit", lambda s: s["engine"]["memtable_bytes"] >= 0.8 * MEMTABLE_HARD_LIMIT)
    first("generator unsent requests", lambda s: s["not_sent_requests"] > 0)
    first("backlog >= 2 s of offered records", lambda s: backlog(s) >= 2 * offered)
    # Diagnostics only (not criteria): background maintenance during the load.
    # A flush stall is a stretch of samples with no new flush; merges counts
    # compactions that published inside it (compaction holds the manifest lock
    # for a whole merge, and flush needs the same lock).
    stalls = []
    start = None
    for a, b in zip(tl, tl[1:]):
        if b["engine"]["flushes"] == a["engine"]["flushes"]:
            start = start if start is not None else a
        elif start is not None:
            stalls.append((b["t_s"] - start["t_s"], b["engine"]["compactions"] - start["engine"]["compactions"]))
            start = None
    stalls.sort(reverse=True)

    def per_min(key):
        return slope([(s["t_s"], s["engine"][key]) for s in steady]) * 60

    def cbytes(s):
        return (s.get("server_metrics") or {}).get("vraxelith_engine_compaction_bytes_in", 0)

    n = len(tl)
    maint = dict(
        flushes_pm=per_min("flushes"), merges_pm=per_min("compactions"),
        merge_mb_s=slope([(s["t_s"], cbytes(s)) for s in steady]) / 1e6,
        stall=stalls[0] if stalls else (0, 0), stalls_10s=sum(1 for st in stalls if st[0] >= 10),
        seg_q=[max((s["engine"]["segments"] for s in tl[i * n // 4:(i + 1) * n // 4]), default=0) for i in range(4)],
        rejections=(tl[-1].get("server_metrics") or {}).get("vraxelith_engine_backpressure_rejections", 0) if tl else 0,
    )
    crit = {
        "A": accepted_rate >= 0.98 * offered,
        "B": backlog_slope < 0.01 * offered and backlog_end < 2 * offered,
        "C": q_max <= 100 and enqueue_failed == 0,
        "D": lp["retries"] == 0 and not_ok == 0 and mem_q4 <= 1.5 * max(mem_q2, 1),
        "E": seg_slope <= 1.0,
        "G": not d["safety_stop"] and reconciled,
        "H": len(lp["query_mismatches"]) == 0,
    }
    return dict(
        d=d, lp=lp, offered=offered, accepted_rate=accepted_rate, backlog_slope=backlog_slope,
        backlog_end=backlog_end, seg_slope=seg_slope, seg_end=tl[-1]["engine"]["segments"] if tl else 0,
        mem_q2=mem_q2, mem_q4=mem_q4, mem_max=mem_max, q_max=q_max, enqueue_failed=enqueue_failed,
        send_failed=send_failed, refused=refused, not_ok=not_ok, recon=recon, reconciled=reconciled,
        gen_limited=gen_limited, crit=crit, firsts=firsts, maint=maint,
        vis_p50=pct(vis, 0.5), vis_p99=pct(vis, 0.99), vis_max=max((v for v in vis if v is not None), default=None),
        vis_missing=sum(1 for v in vis if v is None), n_probes=len(vis),
        col_rss=lp.get("collector_rss_mb_max"),
    )


def f(v, fm="{:,.0f}"):
    return "-" if v is None else fm.format(v)


def main():
    names = sorted(
        (os.path.basename(p)[:-5] for p in glob.glob(os.path.join(RAW, "*.json"))),
        key=lambda n: (int(re.match(r"r(\d+)k", n).group(1)), n),
    )
    S = {n: run_stats(n) for n in names}
    ctrl = [S[n]["seg_slope"] for n in names if n.startswith("r50k")]
    ctrl_seg = max(ctrl) if ctrl else None
    L = ["# Collector rate ramp (gRPC export): analysis", "",
         "Generated by `analyze.py` from `raw/`. Criteria A-H in the docstring and README.md; steady window = second half of the load.", "",
         "## Verdict per run", "",
         "| Run | Offered rec/s | Server-accepted rate (steady) | Backlog slope rec/s / at load end (s of offered) | Collector queue max | Memtable mean q2 -> q4 MB / max | Live segments slope per min / at load end | Retries / server non-ok | A B C D E G H | Generator-limited | Verdict |",
         "|---|---|---|---|---|---|---|---|---|---|---|"]
    for n in names:
        s = S[n]
        c = dict(s["crit"])
        if ctrl_seg is not None and not c["E"] and s["seg_slope"] <= ctrl_seg:
            c["E"] = True
        ok = all(c.values()) and not s["gen_limited"]
        verdict = "generator-limited" if s["gen_limited"] else ("PASS" if ok else "FAIL")
        marks = " ".join(k if v else k.lower() + "!" for k, v in c.items())
        L.append(
            f"| {n} | {s['offered']:,} | {s['accepted_rate']:,.0f} ({s['accepted_rate'] / s['offered'] * 100:.1f}%) | "
            f"{s['backlog_slope']:,.0f} / {s['backlog_end'] / s['offered']:.2f} | {s['q_max']:.0f} | "
            f"{s['mem_q2'] / 1e6:,.0f} -> {s['mem_q4'] / 1e6:,.0f} / {s['mem_max'] / 1e6:,.0f} | "
            f"{s['seg_slope']:.2f} / {s['seg_end']} | {s['lp']['retries']} / {s['not_ok']:.0f} | {marks} | "
            f"{'yes' if s['gen_limited'] else 'no'} | {verdict} |")
    L += ["", "Lower-case letters with `!` mark failed criteria.", "",
          "## Delivery after drain (records; fixtures and probes excluded)", "",
          "| Run | Logs acked / stored | Spans acked / stored | Metric points acked / stored | Refused / send failed / enqueue failed | Safety stop |",
          "|---|---|---|---|---|---|"]
    for n in names:
        s = S[n]
        r = s["recon"]
        L.append(f"| {n} | {r['logs'][0]:,} / {r['logs'][1]:,} | {r['spans'][0]:,} / {r['spans'][1]:,} | "
                 f"{r['metrics'][0]:,} / {r['metrics'][1]:,} | {s['refused']:.0f} / {s['send_failed']:.0f} / {s['enqueue_failed']:.0f} | "
                 f"{s['d']['safety_stop'] or 'none'} |")
    L += ["", "## Latency, queries, resources", "",
          "| Run | Generator -> Collector ack p99 ms | Generator lag p99 ms / unsent | Ack -> queryable (probe) p50 / p99 / max ms | Query mismatches | Trace / window query p99 ms | Peak RSS MB server / Collector | Server CPU s per M | First to fall behind (s into load) |",
          "|---|---|---|---|---|---|---|---|---|"]
    for n in names:
        s, lp = S[n], S[n]["lp"]
        fb = "; ".join(f"{k} at {v:.0f}" for k, v in sorted(s["firsts"].items(), key=lambda kv: kv[1])) or "none"
        L.append(
            f"| {n} | {lp['request_ms_p99']:.1f} | {lp['generator_lag_ms_p99']:.1f} / {lp['not_sent_requests']} | "
            f"{f(s['vis_p50'])} / {f(s['vis_p99'])} / {f(s['vis_max'])} ({s['n_probes']} probes, {s['vis_missing']} not seen) | "
            f"{len(lp['query_mismatches'])} | {lp['trace_query_ms_p99']:.1f} / {lp['window_query_ms_p99']:.1f} | "
            f"{lp['server_rss_mb_max']:,.0f} / {f(s['col_rss'])} | {lp['server_cpu_seconds_per_million_acked']:.1f} | {fb} |")
    L += ["", "## Background maintenance during load (diagnostic, not a criterion)", "",
          "Rates are slopes over the steady window. A flush stall is a stretch with no new flush; "
          "merges = compactions published inside the longest stall.", "",
          "| Run | Flushes per min | Merges per min / merge input MB/s | Live segments max by load quarter | Longest flush stall s (merges in it) / stalls >= 10 s | Backpressure rejections |",
          "|---|---|---|---|---|---|"]
    for n in names:
        m = S[n]["maint"]
        L.append(f"| {n} | {m['flushes_pm']:.1f} | {m['merges_pm']:.1f} / {m['merge_mb_s']:.2f} | "
                 f"{' / '.join(str(x) for x in m['seg_q'])} | {m['stall'][0]:.0f} ({m['stall'][1]}) / {m['stalls_10s']} | "
                 f"{m['rejections']:.0f} |")
    with open(os.path.join(HERE, "analysis.md"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
