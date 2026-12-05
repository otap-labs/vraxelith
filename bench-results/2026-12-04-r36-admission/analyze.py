#!/usr/bin/env python3
"""Summarize admission_probe JSON lines: outcomes and per-stage CPU.

usage: analyze.py runs.jsonl [label-prefix] > analysis.md
"""
import json
import sys
from collections import defaultdict

path = sys.argv[1]
prefix = sys.argv[2] if len(sys.argv) > 2 else ""
rows = [json.loads(l) for l in open(path) if l.strip()]
rows = [r for r in rows if r.get("label", "").startswith(prefix)]
labels = sorted({r["label"] for r in rows})
out = []
P = out.append

P(f"Runs: {', '.join(labels)} ({len(labels)} fresh processes)\n")

# Outcomes: identical in every run?
oc = defaultdict(list)
for r in rows:
    if r["part"] == "outcome":
        key = {k: v for k, v in r.items() if k not in ("label",)}
        oc[r["case"]].append(json.dumps(key, sort_keys=True))
P("## Outcomes\n")
P("| Case | Room bytes | Valid / invalid records | Accepted batch bytes | Result | Client sees | WAL record | Reopen: records replayed, rows (expected) | Same in all runs |")
P("|---|---|---|---|---|---|---|---|---|")
for case, vs in oc.items():
    r = json.loads(vs[0])
    res = r["result"]
    if "ok" in res:
        o = res["ok"]
        rs = f"ok: accepted {o['accepted']}, rejected {o['rejected']}"
        if o.get("first_error"):
            rs += f" (\"{o['first_error'][:40]}...\")"
    else:
        rs = "ResourceExhausted (retryable)" if res.get("retryable") else res["err"]
    reo = r.get("reopen")
    reos = f"{reo['wal_records_replayed']}, {reo['stream_rows']} ({reo['expected_rows']})" if reo else "-"
    nv = r.get("request_valid_rows", "-")
    ni = r.get("request_invalid_rows", "-")
    P(f"| {case} | {r.get('room_bytes', '1 GiB limit')} | {nv} / {ni} | {r.get('accepted_batch_bytes', '-')} "
      f"| {rs} | {r['client']} | {'yes' if r['wal_record'] else 'no'} | {reos} | {'yes' if len(set(vs)) == 1 else 'NO'} |")
for r in rows:
    if r["part"] == "note":
        P(f"\nPartially valid request (D1/D2): accepted rows charge {r['partial_request_accepted_bytes']:,} bytes; "
          f"the same request with every record valid would charge {r['partial_request_if_all_valid_bytes']:,} bytes.")
        break
start = next(r for r in rows if r["part"] == "start")
P(f"\nFiller: {start['filler_requests']} col8k logs requests, {start['filler_bytes']:,} bytes, "
  f"{start['filler_rows']:,} rows (checked against `memtable_bytes` in every pressured engine).\n")

# Timing.
stages = ["gunzip", "prost_decode", "convert", "ingest_refused", "ingest_accepted_headroom"]
tim = defaultdict(lambda: defaultdict(list))
meta = {}
for r in rows:
    if r["part"] != "timing":
        continue
    k = (r["shape"], r["signal"])
    meta[k] = r
    for s in stages:
        tim[k][s].append(r[s]["cpu"]["median_us"])
    tim[k]["wall_accepted"].append(r["ingest_accepted_headroom"]["wall"]["median_us"])
    tim[k]["refused_wal"].append(r["refused_wal_records"])


def rng(v):
    v = sorted(v)
    med = v[len(v) // 2]
    return med, v[0], v[-1]


def fmt(v):
    med, lo, hi = rng(v)
    return f"{med:,.0f} ({lo:,.0f}-{hi:,.0f})"


P("## Thread CPU per request, us: median of per-process medians (min-max across processes)\n")
P("| Shape | Signal | Rows | Wire / gzip bytes | Charged batch bytes | gunzip | prost decode | convert | ingest, refused | ingest, accepted (headroom) | accepted wall (incl. WAL sync) |")
P("|---|---|---|---|---|---|---|---|---|---|---|")
order = [(sh, sg) for sh in ("gen500", "col8k") for sg in ("logs", "spans", "metrics")]
for k in order:
    if k not in meta:
        continue
    m, t = meta[k], tim[k]
    P(f"| {k[0]} | {k[1]} | {m['rows']:,} | {m['wire_bytes']:,} / {m['gzip_bytes']:,} | {m['batch_bytes']:,} "
      f"| {fmt(t['gunzip'])} | {fmt(t['prost_decode'])} | {fmt(t['convert'])} | {fmt(t['ingest_refused'])} "
      f"| {fmt(t['ingest_accepted_headroom'])} | {fmt(t['wall_accepted'])} |")
P("\nEvery refused iteration returned `ResourceExhausted` and wrote no WAL record "
  f"(refused WAL records across all runs: {sum(sum(t['refused_wal']) for t in tim.values())}).\n")

P("## Share of a refused request's server CPU (transport decoding + `Engine::ingest`)\n")
P("Per process: convert / (gunzip + prost decode + ingest refused). `ingest refused` includes the conversion, "
  "the batch size, the check and dropping the request and batch.\n")
P("| Shape | Signal | Refused total us | Conversion share | Non-conversion part of ingest refused us |")
P("|---|---|---|---|---|")
share = {}
for k in order:
    if k not in meta:
        continue
    t = tim[k]
    tot = [g + d + i for g, d, i in zip(t["gunzip"], t["prost_decode"], t["ingest_refused"])]
    sh = [c / x for c, x in zip(t["convert"], tot)]
    rest = [i - c for i, c in zip(t["ingest_refused"], t["convert"])]
    share[k] = (sh, t["convert"], tot)
    med, lo, hi = rng(sh)
    P(f"| {k[0]} | {k[1]} | {fmt(tot)} | {med:.0%} ({lo:.0%}-{hi:.0%}) | {fmt(rest)} |")

P("\n## Lower bounds on the charged bytes knowable before building the batch\n")
P("(1) fixed-width top-level columns x accepted rows: needs the accepted row count (a validation pass). "
  "(2) adds the value bytes of top-level string/binary columns: needs a pass over the accepted records' "
  "string fields. Attribute maps and nested lists are not counted. An exact early refusal may only refuse "
  "when the free room is below the bound, so the fraction is the most of a request's size it can decide on.\n")
P("| Shape | Signal | Charged bytes | (1) fixed width | (2) + top-level strings |")
P("|---|---|---|---|---|")
for k in order:
    if k in meta:
        m = meta[k]
        b = m["batch_bytes"]
        f = m["fixed_width_bytes"]
        s = f + m.get("top_level_string_bytes", 0)
        P(f"| {k[0]} | {k[1]} | {b:,} | {f:,} ({f / b:.1%}) | {s:,} ({s / b:.1%}) |")

P("\n## Criteria\n")
for sg in ("logs", "spans", "metrics"):
    k = ("col8k", sg)
    if k not in share:
        continue
    sh, conv, tot = share[k]
    cmed = rng(conv)[0]
    P(f"- col8k {sg}: conversion share {rng(sh)[0]:.0%}; conversion per refused batch {cmed / 1e3:.2f} ms; "
      f"at the modeled 2 refusals/s the avoidable conversion CPU is {2 * cmed / 1e6:.4f} core; "
      f"0.25 core is reached at {0.25e6 / cmed:,.0f} refusals/s.")
gen = [rng(tim[("gen500", s)]["convert"])[0] for s in ("logs", "spans", "metrics") if ("gen500", s) in tim]
if gen:
    mix = 0.5 * gen[0] + 0.3 * gen[1] + 0.2 * gen[2]
    P(f"- gen500 stress bound (50/30/20 mix): {mix:,.0f} us of conversion per refused request; "
      f"9 cores of conversion alone would need {9e6 / mix:,.0f} refusals/s.")
print("\n".join(out))
