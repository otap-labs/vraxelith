#!/usr/bin/env python3
"""Part 2: HTTP logs A/B (current path vs reused request bytes).

usage: analyze_http.py RAW_HTTP_DIR > analysis-http.md
Per run: window differences between the SIGUSR1 and SIGUSR2 snapshots
(`<name>-diag.jsonl`) and the client's replay summary (`replay.jsonl`).
Applies the README's predeclared criteria.
"""
import json
import os
import statistics as st
import sys

d = sys.argv[1]
replays = {}
for line in open(os.path.join(d, "replay.jsonl")):
    v = json.loads(line)
    replays[v["label"]] = v

STAGES = ["cpu_http_body", "cpu_http_decode", "cpu_convert", "cpu_wal_reencode",
          "cpu_wal_envelope", "cpu_request_drop"]


def run(name):
    snaps = [json.loads(l) for l in open(os.path.join(d, f"{name}-diag.jsonl"))]
    a = next(s for s in snaps if s["label"] == "start")
    b = next(s for s in snaps if s["label"] == "end")
    rows = b["accepted_rows"]["logs"] - a["accepted_rows"]["logs"]
    reqs = b["accepted_requests"]["logs"] - a["accepted_requests"]["logs"]
    cpu = (b["process_cpu_ns"] - a["process_cpu_ns"]) / 1e9
    t = lambda k, f: b["timers"][k][f] - a["timers"][k][f]
    r = replays[name]
    out = {
        "name": name, "arm": "B" if b["wal_raw"] else "A",
        "rows": rows, "requests": reqs,
        "cpu_s_per_m": cpu / rows * 1e6,
        "allocs_per_rec": (b["alloc"]["calls"] - a["alloc"]["calls"]) / rows,
        "alloc_bytes_per_rec": (b["alloc"]["bytes"] - a["alloc"]["bytes"]) / rows,
        "wal_bytes_per_rec": (b["wal_payload_bytes"]["logs"] - a["wal_payload_bytes"]["logs"]) / rows,
        "fdatasync_mean_ms": t("wal_fdatasync", "sum") / max(t("wal_fdatasync", "count"), 1) / 1e6,
        "queue_wait_mean_ms": t("wal_queue_wait", "sum") / max(t("wal_queue_wait", "count"), 1) / 1e6,
        "p50": r["window_latency"]["p50_ms"], "p99": r["window_latency"]["p99_ms"],
        "max": r["window_latency"]["max_ms"], "statuses": r["statuses"],
        "skipped": r["skipped_inflight_cap"],
    }
    for k in STAGES:
        out[k] = t(k, "sum") / max(t(k, "count"), 1) / 1e3  # us per request
        out[k + "_s_per_m"] = t(k, "sum") / 1e9 / rows * 1e6
    return out


names = sorted({n[: -len("-diag.jsonl")] for n in os.listdir(d) if n.endswith("-diag.jsonl")},
               key=lambda n: (int(n.split("-")[0][1:]), n.split("-")[1], int(n.split("-")[2][:-1])))
runs = [run(n) for n in names if n in replays]
L = []
P = L.append
for size in ("50", "500"):
    rs = [r for r in runs if r["name"].startswith(f"s{size}-")]
    if not rs:
        continue
    P(f"## {size} records per request\n")
    P("| Run | Arm | Accepted rows | Server CPU s / M rows | Allocs / row | Alloc bytes / row | WAL payload B / row "
      "| Prost decode us/req | Convert us/req | WAL re-encode us/req | WAL envelope us/req | Request free us/req "
      "| Ack p50 / p99 / max ms | fdatasync mean ms | Statuses |")
    P("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for r in rs:
        P(f"| {r['name']} | {r['arm']} | {r['rows']:,} | {r['cpu_s_per_m']:.2f} | {r['allocs_per_rec']:.1f} "
          f"| {r['alloc_bytes_per_rec']:,.0f} | {r['wal_bytes_per_rec']:.1f} | {r['cpu_http_decode']:.1f} "
          f"| {r['cpu_convert']:.1f} | {r['cpu_wal_reencode']:.1f} | {r['cpu_wal_envelope']:.1f} "
          f"| {r['cpu_request_drop']:.1f} | {r['p50']:.2f} / {r['p99']:.2f} / {r['max']:.1f} "
          f"| {r['fdatasync_mean_ms']:.2f} | {r['statuses']} |")
    A = [r for r in rs if r["arm"] == "A"]
    B = [r for r in rs if r["arm"] == "B"]
    med = lambda xs, k: st.median(x[k] for x in xs)
    P("")
    P("| Per arm (median, min-max) | A (current) | B (reused bytes) | B vs A |")
    P("|---|---|---|---|")
    for k, lab in [("cpu_s_per_m", "Server CPU s / M rows"), ("allocs_per_rec", "Allocation calls / row"),
                   ("alloc_bytes_per_rec", "Allocated bytes / row"), ("wal_bytes_per_rec", "WAL payload bytes / row"),
                   ("cpu_wal_reencode_s_per_m", "WAL re-encode CPU s / M rows"),
                   ("cpu_wal_envelope_s_per_m", "WAL envelope CPU s / M rows"),
                   ("p50", "Ack p50 ms"), ("p99", "Ack p99 ms")]:
        ma, mb = med(A, k), med(B, k)
        rng = lambda xs: f"{min(x[k] for x in xs):,.2f}-{max(x[k] for x in xs):,.2f}"
        rel = f"{(mb - ma) / ma:+.1%}" if ma else "-"
        P(f"| {lab} | {ma:,.2f} ({rng(A)}) | {mb:,.2f} ({rng(B)}) | {rel} |")
    P("")
    P("Request-path stages, current path (A), exact thread CPU: median s per million rows and share of server CPU.\n")
    P("| Stage | s / M rows | Share of server CPU |")
    P("|---|---|---|")
    cpu_a = med(A, "cpu_s_per_m")
    for k, lab in [("cpu_http_body", "HTTP body (identity copy)"), ("cpu_http_decode", "Prost decode"),
                   ("cpu_convert", "Arrow conversion"), ("cpu_wal_reencode", "WAL re-encode"),
                   ("cpu_wal_envelope", "WAL envelope"), ("cpu_request_drop", "request free")]:
        v = med(A, k + "_s_per_m")
        P(f"| {lab} | {v:.3f} | {v / cpu_a:.1%} |")
    pf = (med(A, "cpu_http_decode_s_per_m") + med(A, "cpu_request_drop_s_per_m")) / cpu_a
    P(f"| Prost decode + request free | | {pf:.1%} |")
    # Criteria.
    c1 = med(B, "cpu_s_per_m") <= 0.95 * med(A, "cpu_s_per_m")
    c2 = True
    for blk in sorted({r["name"].split("-")[1] for r in rs}):
        br = [r for r in rs if r["name"].split("-")[1] == blk]
        a_cpu = [r["cpu_s_per_m"] for r in br if r["arm"] == "A"]
        c2 &= all(r["cpu_s_per_m"] < min(a_cpu) for r in br if r["arm"] == "B")
    a_p99 = [r["p99"] for r in A]
    c3 = med(B, "p99") <= med(A, "p99") + (max(a_p99) - min(a_p99))
    # Equal per request on a canonical fixture; per-row medians differ only in the last digits
    # because the window's row counts differ.
    c4 = med(B, "wal_bytes_per_rec") <= med(A, "wal_bytes_per_rec") * (1 + 1e-6)
    ok = lambda b: "met" if b else "**not met**"
    P("")
    P(f"Criteria: (1) B median CPU <= 95% of A: {ok(c1)} "
      f"({(med(B, 'cpu_s_per_m') / med(A, 'cpu_s_per_m') - 1):+.1%}); "
      f"(2) every B below both A runs of its block: {ok(c2)}; "
      f"(3) ack p99 within A's range: {ok(c3)}; (4) WAL bytes not larger: {ok(c4)}.\n")
print("\n".join(L))
