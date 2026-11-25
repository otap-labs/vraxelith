#!/usr/bin/env python3
"""Collector-to-server transport A/B at 50k: OTLP/gRPC vs OTLP/HTTP protobuf.

Reads raw/{grpc,http}-N.json (loadgen with the Collector options) and
raw/*-collector.log, and writes analysis.md.

Accounting per signal (logs, spans, metric points):
- offered: records the generator scheduled during the load phase;
- generator acknowledged: acknowledged by the Collector's OTLP/gRPC receiver;
- Collector accepted / exported: otelcol_receiver_accepted_* and
  otelcol_exporter_sent_* (final scrape, after the idle period);
- server: rows per table after the idle period, minus fixtures (200 logs,
  32 spans) and probes (one log each).

Latency, by measurement endpoint:
- generator -> Collector acknowledgement: loadgen, from each request's
  scheduled send time until the Collector's OTLP/gRPC response;
- Collector export round trip: the Collector's exporter client, from sending
  a batch until the server responded (rpc_client_call_duration /
  http_client_request_duration; final histogram, load and drain);
- server engine ingest: vraxelith_ingest_seconds (after decoding, through
  WAL commit; mean only, summary);
- Collector queue: Little's law, mean otelcol_exporter_queue_size (sampled
  once a second, load phase) / batches exported per second. The gauge
  keeps a batch until its export completes, so this estimates queue wait
  plus export; queue wait alone = that minus the export round trip mean;
- end to end: a probe log record every 5 s, from the Collector's
  acknowledgement until a server query returned it (includes the batch
  timeout of up to 200 ms and the 50 ms poll interval).
"""
import glob
import json
import os
import re
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "raw")
SIGNALS = ("logs", "spans", "metrics")
COLLECTOR_NAMES = {"logs": "log_records", "spans": "spans", "metrics": "metric_points"}
FIXTURES = {"logs": 200, "spans": 32, "metrics": 0}


def series_sum(m, name, **labels):
    """Sum of every series of `name` whose labels include `labels`."""
    tot, found = 0.0, False
    for k, v in m.items():
        if k.split("{")[0] != name:
            continue
        if all(f'{a}="{b}"' in k for a, b in labels.items()):
            tot += v
            found = True
    return tot if found else 0.0


def histogram(text, name):
    """Cumulative buckets of `name` (summed over label sets): [(le, count)]."""
    b = {}
    for line in text.splitlines():
        if not line.startswith(name + "_bucket"):
            continue
        k, v = line.rsplit(" ", 1)
        le = re.search(r'le="([^"]+)"', k).group(1)
        le = float("inf") if le == "+Inf" else float(le)
        b[le] = b.get(le, 0.0) + float(v)
    return sorted(b.items())


def quantile(buckets, q):
    if not buckets or buckets[-1][1] == 0:
        return None
    total = buckets[-1][1]
    rank = q * total
    prev_le, prev_c = 0.0, 0.0
    for le, c in buckets:
        if c >= rank:
            if le == float("inf"):
                return prev_le
            return prev_le + (le - prev_le) * (rank - prev_c) / max(c - prev_c, 1e-12)
        prev_le, prev_c = le, c
    return buckets[-1][0]


def pct(v, p):
    v = sorted(x for x in v if x is not None)
    return v[min(len(v) - 1, int(round((len(v) - 1) * p)))] if v else None


def run_stats(name):
    with open(os.path.join(RAW, name + ".json")) as f:
        d = json.load(f)
    arm = name.split("-")[0]
    lp, ip = d["phases"][0], d["phases"][1]
    final = d.get("collector_metrics_final") or ""
    from_text = {}
    for line in final.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        k, v = line.rsplit(" ", 1)
        from_text[k] = float(v)
    probes = d.get("probes", [])
    n_probes = len(probes)
    counts = d.get("final_table_counts") or {}
    acc = {}
    for i, s in enumerate(SIGNALS):
        cn = COLLECTOR_NAMES[s]
        server_rows = counts.get(s, 0) - FIXTURES[s] - (n_probes if s == "logs" else 0)
        acc[s] = dict(
            offered=lp["offered_records_by_signal"][i],
            gen_acked=lp["acked_records_by_signal"][i],
            col_accepted=series_sum(from_text, f"otelcol_receiver_accepted_{cn}")
            - FIXTURES[s] - (n_probes if s == "logs" else 0),
            col_refused=series_sum(from_text, f"otelcol_receiver_refused_{cn}"),
            col_sent=series_sum(from_text, f"otelcol_exporter_sent_{cn}")
            - FIXTURES[s] - (n_probes if s == "logs" else 0),
            col_send_failed=series_sum(from_text, f"otelcol_exporter_send_failed_{cn}"),
            col_enqueue_failed=series_sum(from_text, f"otelcol_exporter_enqueue_failed_{cn}"),
            server_rows=server_rows,
        )
    # Queue and drain from the timeline.
    tl = d["timeline"]
    load_end = lp["end_s"]

    def qsize(s):
        m = s.get("collector_metrics") or {}
        return series_sum(m, "otelcol_exporter_queue_size")

    def outstanding(s):
        m = s.get("collector_metrics") or {}
        return sum(
            series_sum(m, f"otelcol_receiver_accepted_{c}") - series_sum(m, f"otelcol_exporter_sent_{c}")
            for c in COLLECTOR_NAMES.values()
        )

    load_tl = [s for s in tl if lp["start_s"] <= s["t_s"] <= load_end]
    qs = [qsize(s) for s in load_tl]
    drained_at = next(
        (s["t_s"] - load_end for s in tl if s["t_s"] >= load_end and qsize(s) == 0 and outstanding(s) == 0),
        None,
    )
    # Export round trip histograms.
    client = "rpc_client_call_duration" if arm == "grpc" else "http_client_request_duration"
    hb = histogram(final, client)
    calls = series_sum(from_text, client + "_count")
    secs = series_sum(from_text, client + "_sum")
    load_s = load_end - lp["start_s"]
    batches_per_s = calls / load_s if load_s else 0
    queue_mean = statistics.mean(qs) if qs else 0.0
    sm = d.get("server_metrics_final") or ""
    sfin = {}
    for line in sm.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        k, v = line.rsplit(" ", 1)
        sfin[k] = float(v)
    ing_n = series_sum(sfin, "vraxelith_ingest_seconds_count")
    ing_s = series_sum(sfin, "vraxelith_ingest_seconds_sum")
    not_ok = sum(v for k, v in sfin.items() if k.startswith("vraxelith_ingest_requests_total") and 'code="ok"' not in k)
    retry_lines = 0
    p = os.path.join(RAW, name + "-collector.log")
    if os.path.exists(p):
        retry_lines = sum(1 for l in open(p) if re.search(r"retry|Exporting failed|dropped", l, re.I))
    vis = [x["visible_after_ack_ms"] for x in probes]
    acked_total = sum(a["gen_acked"] for a in acc.values())
    return dict(
        d=d, lp=lp, ip=ip, acc=acc, arm=arm,
        queue_max=max(qs, default=0), queue_mean=queue_mean,
        queue_wait_ms=queue_mean / batches_per_s * 1e3 if batches_per_s else None,
        drained_s=drained_at,
        export_mean_ms=secs / calls * 1e3 if calls else None,
        export_p50_ms=(quantile(hb, 0.5) or 0) * 1e3, export_p99_ms=(quantile(hb, 0.99) or 0) * 1e3,
        batches=calls, batch_size=(series_sum(from_text, "otelcol_processor_batch_batch_send_size_sum")
                                   / max(series_sum(from_text, "otelcol_processor_batch_batch_send_size_count"), 1)),
        server_ingest_mean_ms=ing_s / ing_n * 1e3 if ing_n else None,
        server_not_ok=not_ok, collector_retry_lines=retry_lines,
        probe_n=len(vis), probe_missing=sum(1 for v in vis if v is None),
        probe_p50=pct(vis, 0.5), probe_p99=pct(vis, 0.99), probe_max=max((v for v in vis if v is not None), default=None),
        col_cpu_per_m=(lp.get("collector_cpu_seconds") or 0) / (acked_total / 1e6) if acked_total else None,
    )


def f(v, fm="{:,.1f}"):
    return "-" if v is None else fm.format(v)


def main():
    names = sorted(os.path.basename(p)[:-5] for p in glob.glob(os.path.join(RAW, "*.json")))
    S = {n: run_stats(n) for n in names}
    L = ["# Collector-to-server transport A/B at 50k: analysis", "",
         "Generated by `analyze.py` from `raw/`. Definitions in the docstring of `analyze.py` and in README.md.", "",
         "## Accounting per signal (records; fixtures and probes excluded)", "",
         "| Run | Signal | Offered | Generator acknowledged | Collector accepted | Collector exported | Server rows | Refused / send failed / enqueue failed |",
         "|---|---|---|---|---|---|---|---|"]
    for n in names:
        for s in SIGNALS:
            a = S[n]["acc"][s]
            L.append(f"| {n} | {s} | {a['offered']:,} | {a['gen_acked']:,} | {a['col_accepted']:,.0f} | {a['col_sent']:,.0f} | "
                     f"{a['server_rows']:,} | {a['col_refused']:.0f} / {a['col_send_failed']:.0f} / {a['col_enqueue_failed']:.0f} |")
    L += ["", "## Per run", "",
          "| Run | Collector-acknowledged / offered rec/s | Retries: generator / Collector log lines / server non-ok | Not sent | Query mismatches | Fixture visible ms | Queue max / mean batches | Drained after load s | Server CPU s (per M) | Collector CPU s (per M) | Generator CPU s | Peak RSS MB server / Collector / generator | Safety stop |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for n in names:
        s, lp = S[n], S[n]["lp"]
        L.append(
            f"| {n} | {lp['acked_records_per_s']:,.0f} / {lp['offered_records_per_s']:,} | {lp['retries']} / {s['collector_retry_lines']} / {s['server_not_ok']:.0f} | "
            f"{lp['not_sent_requests']} | {len(lp['query_mismatches'])} | {f(s['d'].get('fixture_visible_ms'), '{:.0f}')} | "
            f"{s['queue_max']:.0f} / {s['queue_mean']:.2f} | {f(s['drained_s'], '{:.0f}')} | "
            f"{lp['server_cpu_seconds']:.0f} ({lp['server_cpu_seconds_per_million_acked']:.1f}) | "
            f"{f(lp.get('collector_cpu_seconds'), '{:.0f}')} ({f(s['col_cpu_per_m'])}) | {lp['generator_cpu_seconds']:.0f} | "
            f"{lp['server_rss_mb_max']:,.0f} / {f(lp.get('collector_rss_mb_max'), '{:,.0f}')} / {lp['generator_rss_mb_max']:,.0f} | {s['d']['safety_stop'] or 'none'} |")
    L += ["", "## Latency by measurement endpoint (ms)", "",
          "| Run | Generator -> Collector ack p50 / p99 | Collector export round trip mean / p50 / p99 | Server engine ingest mean | Collector queue + export (Little) / queue wait alone | End to end (probe) p50 / p99 / max | Batches exported, mean size | Trace / window query p99 |",
          "|---|---|---|---|---|---|---|---|"]
    for n in names:
        s, lp = S[n], S[n]["lp"]
        L.append(
            f"| {n} | {lp['request_ms_p50']:.2f} / {lp['request_ms_p99']:.2f} | {f(s['export_mean_ms'])} / {f(s['export_p50_ms'])} / {f(s['export_p99_ms'])} | "
            f"{f(s['server_ingest_mean_ms'])} | {f(s['queue_wait_ms'], '{:.1f}')} / "
            f"{f(s['queue_wait_ms'] - s['export_mean_ms'] if s['queue_wait_ms'] is not None and s['export_mean_ms'] else None, '{:+.1f}')} | "
            f"{f(s['probe_p50'], '{:.0f}')} / {f(s['probe_p99'], '{:.0f}')} / {f(s['probe_max'], '{:.0f}')} ({s['probe_n']} probes, {s['probe_missing']} not seen) | "
            f"{s['batches']:,.0f}, {s['batch_size']:,.0f} | {lp['trace_query_ms_p99']:.1f} / {lp['window_query_ms_p99']:.1f} |")
    L += ["", "## Per arm (min-max over runs)", "",
          "| Arm | Runs | Collector-acknowledged rec/s | Export round trip mean ms | Export p99 ms | Server ingest mean ms | End to end p50 ms | Server CPU s per M | Collector CPU s per M | Peak server RSS MB | Peak Collector RSS MB | Queue max |",
          "|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for arm in ("grpc", "http"):
        rs = [S[n] for n in names if S[n]["arm"] == arm]
        if not rs:
            continue

        def r(fn, fm="{:,.1f}"):
            v = [fn(x) for x in rs if fn(x) is not None]
            return (fm.format(min(v)) + "-" + fm.format(max(v))) if v else "-"
        L.append(
            f"| {arm} | {len(rs)} | {r(lambda x: x['lp']['acked_records_per_s'], '{:,.0f}')} | {r(lambda x: x['export_mean_ms'])} | "
            f"{r(lambda x: x['export_p99_ms'])} | {r(lambda x: x['server_ingest_mean_ms'])} | {r(lambda x: x['probe_p50'], '{:.0f}')} | "
            f"{r(lambda x: x['lp']['server_cpu_seconds_per_million_acked'])} | {r(lambda x: x['col_cpu_per_m'])} | "
            f"{r(lambda x: x['lp']['server_rss_mb_max'], '{:,.0f}')} | {r(lambda x: x['lp'].get('collector_rss_mb_max'), '{:,.0f}')} | "
            f"{r(lambda x: x['queue_max'], '{:.0f}')} |")
    with open(os.path.join(HERE, "analysis.md"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))


if __name__ == "__main__":
    main()
