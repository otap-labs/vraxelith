#!/usr/bin/env python3
"""Part 1: gRPC ingest profile on the real (diagnostic) server.

usage: analyze_grpc.py RAW_GRPC_DIR > analysis-grpc.md
Per run: window differences between the SIGUSR1 / SIGUSR2 snapshots, the
window's pprof folded stacks (99 Hz), and loadgen's per-signal counts.
"""
import gzip
import json
import os
import re
import statistics as st
import sys

d = sys.argv[1]
HZ = 99
FIXTURE = {"logs": 200, "spans": 32, "metrics": 0}

# Profile buckets: the first rule (in this order) with a matching frame wins.
RULES = [
    ("compaction (background)", lambda t, f: any("prepare_merge" in x or "stream_merge" in x
                                                 or "merge_segment" in x or "compaction" in x for x in f)),
    ("flush (background)", lambda t, f: any(x.startswith("vraxelith_storage") and "flush" in x for x in f)),
    ("malloc_trim", lambda t, f: any("malloc_trim" in x for x in f)),
    ("WAL payload encode", lambda t, f: any("OtlpRequest::encode" in x or "IngestPayload::encode" in x for x in f)),
    ("request free", lambda t, f: any(x.startswith("core::ptr::drop_in_place<") and "opentelemetry_proto" in x
                                      for x in f)),
    ("Arrow conversion", lambda t, f: any("OtlpRequest::convert" in x or "vraxelith_model::convert" in x for x in f)),
    ("Prost decode", lambda t, f: any("ProstDecoder" in x or "prost::message::Message::decode" in x
                                      or "prost::message::Message::merge" in x for x in f)),
    ("gzip decompress", lambda t, f: any("flate2" in x or "miniz_oxide" in x or "inflate" in x.lower()
                                         or "codec::compression" in x for x in f)),
    ("WAL writer thread", lambda t, f: t.startswith("vraxelith-wal")),
    ("Engine::ingest, rest", lambda t, f: any("Engine::ingest" in x for x in f)),
    ("gRPC transport (tonic, h2, hyper)", lambda t, f: any(x.startswith(("tonic", "h2::", "hyper", "<tonic", "<h2",
                                                                         "<hyper", "tower", "<tower"))
                                                           for x in f)),
    ("tokio runtime", lambda t, f: any("tokio::runtime" in x for x in f)),
]
STAGES = ["Prost decode", "Arrow conversion", "WAL payload encode", "request free"]
TIMERS = {"Arrow conversion": ["cpu_convert"], "WAL payload encode": ["cpu_wal_reencode", "cpu_wal_envelope"],
          "request free": ["cpu_request_drop"]}


def bucket_quantile(b, q):
    from_bucket = lambda i: upper(int(i))
    tot = sum(b.values())
    if not tot:
        return 0
    acc = 0
    for i in sorted(b, key=int):
        acc += b[i]
        if acc >= q * tot:
            return from_bucket(i)
    return 0


def upper(i):
    if i < 8:
        return i + 1
    p, sub = i // 4, i % 4
    return (1 << p) + ((sub + 1) << (p - 2))


def wdiff(a, b, k):
    ta, tb = a["timers"][k], b["timers"][k]
    bk = {i: tb["buckets"].get(i, 0) - ta["buckets"].get(i, 0) for i in tb["buckets"]}
    return tb["count"] - ta["count"], tb["sum"] - ta["sum"], {i: c for i, c in bk.items() if c > 0}


def prom(text, name, label):
    m = re.search(rf'^{name}\{{[^}}]*{label}[^}}]*\}} ([0-9.e+]+)$', text, re.M)
    return float(m.group(1)) if m else None


runs = sorted(n[: -len("-diag.jsonl")] for n in os.listdir(d) if n.endswith("-diag.jsonl"))
R = []
for name in runs:
    snaps = [json.loads(l) for l in open(os.path.join(d, f"{name}-diag.jsonl"))]
    a = next(s for s in snaps if s["label"] == "start")
    b = next(s for s in snaps if s["label"] == "end")
    rows = sum(b["accepted_rows"][k] - a["accepted_rows"][k] for k in ("logs", "traces", "metrics"))
    reqs = sum(b["accepted_requests"][k] - a["accepted_requests"][k] for k in ("logs", "traces", "metrics"))
    cpu = (b["process_cpu_ns"] - a["process_cpu_ns"]) / 1e9
    tck = b["clk_tck"]
    thr = {k: ((v["utime_ticks"] + v["stime_ticks"]) - (a["threads"].get(k, {}).get("utime_ticks", 0)
                                                         + a["threads"].get(k, {}).get("stime_ticks", 0))) / tck
           for k, v in b["threads"].items()}
    # Profile.
    samples, buckets = 0, {r[0]: 0 for r in RULES}
    buckets["unattributed (no rule matched)"] = 0
    for line in gzip.open(os.path.join(d, f"{name}.folded.gz"), "rt"):
        stack, c = line.rsplit(" ", 1)
        c = int(c)
        fr = stack.split(";")
        t, frames = fr[0], fr[1:]
        samples += c
        for rname, rule in RULES:
            if rule(t, frames):
                buckets[rname] += c
                break
        else:
            buckets["unattributed (no rule matched)"] += c
    exact = {k: sum(wdiff(a, b, t)[1] for t in ts) / 1e9 for k, ts in TIMERS.items()}
    wal = {}
    for k in ("wal_queue_wait", "wal_write", "wal_fdatasync", "wal_sync", "wal_record_commit", "order_wait",
              "order_hold", "commit_wait", "wal_batch_records"):
        n, s, bk = wdiff(a, b, k)
        wal[k] = (n, s / max(n, 1), bucket_quantile(bk, 0.5), bucket_quantile(bk, 0.99))
    lg = json.load(open(os.path.join(d, f"{name}.json")))
    load = next(p for p in lg["phases"] if p["name"] == "load")
    cm = lg.get("collector_metrics_final") or ""
    sent = {s: prom(cm, f"otelcol_exporter_sent_{m}", 'exporter="otlp_grpc"')
            for s, m in (("logs", "log_records"), ("spans", "spans"), ("metrics", "metric_points"))}
    R.append(dict(name=name, rows=rows, reqs=reqs, cpu=cpu, thr=thr, samples=samples, buckets=buckets,
                  exact=exact, wal=wal, load=load, final=lg["final_table_counts"], sent=sent,
                  rss_max=load["server_rss_mb_max"]))

L = []
P = L.append
P(f"Runs: {', '.join(r['name'] for r in R)}. Window: 180 s from 60 s into the 300 s load.\n")
P("## Server CPU in the window\n")
P("| Run | Accepted rows | Requests | Rows / request | Process CPU s | CPU s / M rows | worker threads s | WAL writer thread s | pprof samples (x 1/99 s) |")
P("|---|---|---|---|---|---|---|---|---|")
for r in R:
    w = sum(v for k, v in r["thr"].items() if k.startswith("vraxelith-work"))
    ww = sum(v for k, v in r["thr"].items() if k.startswith("vraxelith-wal"))
    P(f"| {r['name']} | {r['rows']:,} | {r['reqs']:,} | {r['rows'] / r['reqs']:,.0f} | {r['cpu']:.1f} "
      f"| {r['cpu'] / r['rows'] * 1e6:.2f} | {w:.1f} | {ww:.1f} | {r['samples']:,} ({r['samples'] / HZ:.1f} s, "
      f"{r['samples'] / HZ / r['cpu']:.0%} of process CPU) |")

P("\n## Where the CPU goes (profile shares scaled to process CPU; s per million accepted rows)\n")
P("Profile bucket CPU = bucket share of samples x process CPU in the window. Exact = thread-CPU timers "
  "summed over the same window (no sampling).\n")
names = list(R[0]["buckets"].keys())
hdr = "| Bucket | " + " | ".join(f"{r['name']} share" for r in R) + " | median share | median s / M rows | exact s / M rows (median) |"
P(hdr)
P("|---|" + "---|" * (len(R) + 3))
for bn in names:
    shares = [r["buckets"][bn] / r["samples"] for r in R]
    per_m = [r["buckets"][bn] / r["samples"] * r["cpu"] / r["rows"] * 1e6 for r in R]
    ex = ""
    if bn in TIMERS:
        ex = f"{st.median(r['exact'][bn] / r['rows'] * 1e6 for r in R):.3f}"
    P(f"| {bn} | " + " | ".join(f"{s:.1%}" for s in shares)
      + f" | {st.median(shares):.1%} | {st.median(per_m):.3f} | {ex} |")
P("")
for r in R:
    st4 = sum(r["buckets"][k] for k in STAGES) / r["samples"]
    pd = (r["buckets"]["Prost decode"] + r["buckets"]["request free"]) / r["samples"]
    P(f"- {r['name']}: the four named stages {st4:.1%} of process CPU; Prost decode + request free {pd:.1%}.")
P("")
P("Exact timers against profile buckets (s in the window):\n")
P("| Run | Bucket | Profile-scaled s | Exact thread CPU s | Profile / exact |")
P("|---|---|---|---|---|")
for r in R:
    for k in TIMERS:
        ps = r["buckets"][k] / r["samples"] * r["cpu"]
        P(f"| {r['name']} | {k} | {ps:.2f} | {r['exact'][k]:.2f} | {ps / r['exact'][k]:.2f} |")

P("\n## WAL and ingest-order waits (elapsed, not CPU)\n")
P("Quantiles are histogram bucket upper bounds (about 19% resolution).\n")
P("| Run | Timer | Count | Mean | p50 | p99 |")
P("|---|---|---|---|---|---|")
lab = {"wal_queue_wait": "WAL queue wait (per record)", "wal_write": "WAL write (per batch)",
       "wal_fdatasync": "fdatasync (per batch)", "wal_sync": "sync incl. watermark (per batch)",
       "wal_record_commit": "record handover -> committed", "commit_wait": "caller commit wait",
       "order_wait": "ingest-order wait", "order_hold": "ingest-order hold",
       "wal_batch_records": "records per WAL batch (count, not time)"}
for r in R:
    for k, (n, mean, p50, p99) in r["wal"].items():
        if k == "wal_batch_records":
            P(f"| {r['name']} | {lab[k]} | {n:,} | {mean:.3f} | - | - |")
        else:
            P(f"| {r['name']} | {lab[k]} | {n:,} | {mean / 1e6:.3f} ms | {p50 / 1e6:.3f} ms | {p99 / 1e6:.3f} ms |")

P("\n## Counts per signal (whole run)\n")
P("Offered and acked exclude loadgen's fixtures (200 log records, 32 spans); the Collector's sent counter "
  "(records the server acknowledged) and the stored counts include them.\n")
P("| Run | Signal | Offered | Acked by Collector | Sent by Collector = acked by server | Stored after idle | Stored - fixtures = offered |")
P("|---|---|---|---|---|---|---|")
for r in R:
    for i, s in enumerate(("logs", "spans", "metrics")):
        sent = r["sent"][s]
        P(f"| {r['name']} | {s} | {r['load']['offered_records_by_signal'][i]:,} | {r['load']['acked_records_by_signal'][i]:,} "
          f"| {('{:,}'.format(round(sent))) if sent is not None else 'n/a'} | {r['final'][s]:,} "
          f"| {'yes' if r['final'][s] - FIXTURE[s] == r['load']['offered_records_by_signal'][i] else 'NO'} |")
P("")
for r in R:
    P(f"- {r['name']}: retries {r['load']['retries']}, failed {r['load']['failed_requests']}, "
      f"ack p99 {r['load']['request_ms_p99']:.1f} ms (generator to Collector), server RSS max {r['rss_max']:.0f} MB, "
      f"whole-load server CPU {r['load']['server_cpu_seconds_per_million_acked']:.2f} s / M acked.")
print("\n".join(L))
