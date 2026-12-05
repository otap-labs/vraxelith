#!/usr/bin/env python3
"""Two-tenant memory baseline: outcomes, attribution at peaks, retention.

usage: analyze.py RAW_DIR NAME [NAME ...] > analysis.md
"""
import json
import os
import statistics as st
import sys

d = sys.argv[1]
names = sys.argv[2:]
MiB = 1 << 20
LIMIT = 1 << 30


def load(name):
    cl = [json.loads(l) for l in open(os.path.join(d, f"{name}-client.jsonl"))]
    head, secs = cl[0], cl[1:]
    sm = [json.loads(l) for l in open(os.path.join(d, f"{name}-samples.jsonl"))]
    marks = [(p["phase"], p["start_unix_s"]) for p in head["phases"]]
    return head, secs, sm, marks


def phase_at(marks, t):
    cur = None
    for name, start in marks:
        if t >= start:
            cur = name
    return cur


def counted(s):
    e = s["engine"] or {}
    return (e.get("memtable_bytes", 0) + s["snapshot_retained_bytes"] + e.get("wal_inflight_bytes", 0)
            + max(s["ingest_inflight_body_bytes"], 0) + max(s["query_pool_reserved_bytes"], 0))


def row(s):
    e = s["engine"] or {}
    live = s["live_heap_bytes"]
    c = counted(s)
    res = e.get("maintenance_reserved_bytes", 0)
    return {
        "RSS": s["rss_kib"] * 1024, "RSS anon": s["rss_anon_kib"] * 1024, "RSS file": s["rss_file_kib"] * 1024,
        "live heap": live, "malloc in use": s["malloc_inuse_bytes"], "malloc free in arenas": s["malloc_free_bytes"],
        "malloc mmapped": s["malloc_mmap_bytes"],
        "memtable (accounted)": e.get("memtable_bytes", 0),
        "  noisy": (e.get("memtable_by_tenant") or {}).get("noisy", 0),
        "  steady": (e.get("memtable_by_tenant") or {}).get("steady", 0),
        "snapshot-retained": s["snapshot_retained_bytes"],
        "WAL in flight": e.get("wal_inflight_bytes", 0),
        "ingest bodies in flight": s["ingest_inflight_body_bytes"],
        "query pool reserved": s["query_pool_reserved_bytes"],
        "maintenance reserved": res,
        "unattributed live (excl. reservations)": live - c,
        "unattributed live (minus reservations too)": live - c - res,
        "RSS - live heap": s["rss_kib"] * 1024 - live,
    }


L = []
P = L.append
for name in names:
    head, secs, sm, marks = load(name)
    P(f"## {name}\n")
    # Outcomes per tenant and phase.
    P("| Phase | Tenant | Offered req | 200 | 503 | Other | Refused % | Ack p99 (max of per-second p99) ms | Light q ok / other | Heavy q ok / other, max ms |")
    P("|---|---|---|---|---|---|---|---|---|---|")
    for ph, _ in marks:
        for t in head["tenants"]:
            rows = [x["tenants"][t] for x in secs if x["phase"] == ph]
            if not rows:
                continue
            tot = lambda k: sum(r["status"].get(k, 0) for r in rows)
            ok, ref = tot("200"), tot("503")
            other = sum(v for r in rows for k, v in r["status"].items() if k not in ("200", "503"))
            off = sum(r["offered"] for r in rows)
            lq = sum(r["light_query_status"].get("200", 0) for r in rows)
            lqo = sum(v for r in rows for k, v in r["light_query_status"].items() if k != "200")
            hq = sum(r["heavy_query_status"].get("200", 0) for r in rows)
            hqo = sum(v for r in rows for k, v in r["heavy_query_status"].items() if k != "200")
            hmax = max((r["heavy_query_max_ms"] for r in rows), default=0)
            p99 = max((r["ack_p99_ms"] for r in rows), default=0)
            pct = 100 * ref / max(ok + ref + other, 1)
            P(f"| {ph} | {t} | {off:,} | {ok:,} | {ref:,} | {other} | {pct:.1f}% | {p99:.0f} | {lq} / {lqo} | {hq} / {hqo}, {hmax:.0f} |")
    # Steady refusals vs its own memtable share.
    by_sec = {}
    for s in sm:
        by_sec.setdefault(int(s["unix_s"]), s)
    refused_secs = [x for x in secs if x["tenants"]["steady"]["status"].get("503", 0) > 0]
    st_mem = []
    for x in refused_secs:
        smp = by_sec.get(int(x["unix_s"])) or by_sec.get(int(x["unix_s"]) - 1)
        if smp and smp["engine"]:
            mt = smp["engine"]["memtable_by_tenant"]
            st_mem.append((mt.get("steady", 0), mt.get("noisy", 0), smp["engine"]["memtable_bytes"]))
    if st_mem:
        P(f"\nSteady refused in {len(refused_secs)} one-second windows "
          f"({sum(x['tenants']['steady']['status'].get('503', 0) for x in refused_secs)} requests). In those windows "
          f"steady held {min(a for a, _, _ in st_mem) / MiB:.0f}-{max(a for a, _, _ in st_mem) / MiB:.0f} MiB of accounted "
          f"memtable (limit {LIMIT / MiB:.0f} MiB, half = 512 MiB); noisy held "
          f"{min(b for _, b, _ in st_mem) / MiB:.0f}-{max(b for _, b, _ in st_mem) / MiB:.0f} MiB; total "
          f"{min(c for _, _, c in st_mem) / MiB:.0f}-{max(c for _, _, c in st_mem) / MiB:.0f} MiB.")
    else:
        P("\nSteady was never refused.")
    # Peaks.
    srss = max(sm, key=lambda s: s["rss_kib"])
    slive = max(sm, key=lambda s: s["live_heap_bytes"])
    burst = [s for s in sm if phase_at(marks, s["unix_s"]) == "burst"]
    rr, rl = row(srss), row(slive)
    rb = {k: st.mean(row(s)[k] for s in burst) for k in rr} if burst else {}
    mx = {k: max(row(s)[k] for s in burst) for k in rr} if burst else {}
    P(f"\nPeak samples: max RSS at t={srss['t_s']:.1f} s ({phase_at(marks, srss['unix_s'])}), "
      f"max live heap at t={slive['t_s']:.1f} s ({phase_at(marks, slive['unix_s'])}). MiB.\n")
    P("| Counter | at max RSS | at max live heap | burst mean | burst max |")
    P("|---|---|---|---|---|")
    for k in rr:
        P(f"| {k} | {rr[k] / MiB:,.0f} | {rl[k] / MiB:,.0f} | {rb.get(k, 0) / MiB:,.0f} | {mx.get(k, 0) / MiB:,.0f} |")
    # Retention.
    ret = [s["snapshot_retained_bytes"] for s in sm]
    longest = cur = 0
    for v in ret:
        cur = cur + 1 if v > 0 else 0
        longest = max(longest, cur)
    P(f"\nSnapshot-retained: max {max(ret) / MiB:.0f} MiB; {sum(1 for v in ret if v > 0)} of {len(ret)} samples "
      f"non-zero; longest continuous stretch {longest * 0.25:.2f} s (250 ms samples).\n")
print("\n".join(L))
