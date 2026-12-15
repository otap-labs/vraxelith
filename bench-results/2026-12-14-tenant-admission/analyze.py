#!/usr/bin/env python3
"""Reproduce the tables using the prior study's raw files and this repeat's raw/."""
from collections import Counter
import argparse
import gzip
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
OLD = HERE.parent / "2026-12-05-memory-baseline" / "raw"
RAW = HERE / "raw"
TENANTS = ("noisy", "steady")


def read(path):
    with (gzip.open(path, "rt") if path.suffix == ".gz" else path.open()) as f:
        return [json.loads(line) for line in f]


def table(head, rows):
    def row(cells):
        print("| " + " | ".join(map(str, cells)) + " |")
    row(head)
    row(["---"] * len(head))
    for r in rows:
        row(r)
    print()


def open_run(name, raw):
    if name.startswith("base-"):
        head, *secs = read(OLD / f"{name}-client.jsonl")
        samples = []
        for s in read(OLD / f"{name}-samples.jsonl"):
            e = s["engine"]
            if e:
                samples.append([s["unix_s"], e["ingested_rows"], e["flushes"], e["compactions"],
                                e["segments"], *(e["memtable_by_tenant"].get(t, 0) for t in TENANTS)])
        trial = None
    else:
        head, *secs = read(raw / f"{name}-client.jsonl.gz")
        samples = read(raw / f"{name}-samples.jsonl.gz")
        trial = json.loads((raw / f"{name}.json").read_text())
    starts = {p["phase"]: p["start_unix_s"] for p in head["phases"]}
    end = starts["idle"] + 15
    samples = [s for s in samples if s[0] <= end]
    assert 0 <= end - samples[-1][0] < 2, "missing samples at fixed end point"
    return secs, samples, trial, starts


def combined(seconds, key):
    return sum((Counter(s[key]) for s in seconds), Counter())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW)
    raw = parser.parse_args().raw
    bursts, work, final, reopen, retries, phase_rows = [], [], [], [], [], []
    for arm in ["base", "control", "candidate"]:
        for i in [1, 2, 3]:
            name = f"{arm}-{i}"
            secs, samples, trial, starts = open_run(name, raw)
            end = samples[-1]
            st = trial["before_shutdown"] if trial else None
            ack = {}
            for idx, t in enumerate(TENANTS):
                allsecs = [s["tenants"][t] for s in secs]
                allstatus = combined(allsecs, "status")
                ack[t] = allstatus["200"] * 500
                assert set(allstatus) <= {"200", "503"}
                assert sum(r["offered"] - r["skipped_inflight_cap"] for r in allsecs) == allstatus.total()
                if st and "admission_refusals_by_tenant" in st:
                    reasons = st["admission_refusals_by_tenant"].get(t, {})
                    assert not reasons.get("limit", 0) and not reasons.get("share", 0)
                    assert reasons.get("capacity", 0) == allstatus["503"]
                for phase in starts:
                    rows = [s["tenants"][t] for s in secs if s["phase"] == phase]
                    status = combined(rows, "status")
                    if phase == "burst":
                        peak = max(s[5 + idx] for s in samples if starts["burst"] <= s[0] < starts["recover"])
                        bursts.append((name, t, f"{status['503']:,}/{status.total():,}",
                                       f"{100 * status['503'] / status.total():.2f}",
                                       f"{max(r['ack_p99_ms'] for r in rows):.0f}", f"{peak / 2**20:.1f}"))
                    queries = combined(rows, "light_query_status") + combined(rows, "heavy_query_status")
                    phase_rows.append((name, t, phase, sum(r["offered"] for r in rows),
                                       sum(r["skipped_inflight_cap"] for r in rows), status["200"], status["503"],
                                       queries["200"], queries.total() - queries["200"]))
            assert end[1] == sum(ack.values())
            m = end[1] / 1e6
            peak_mib = max((s[5] + s[6]) / 2**20 for s in samples)
            work.append((name, f"{m:.3f}", f"{peak_mib:.1f}", end[2], f"{end[2]/m:.2f}", end[3], f"{end[3]/m:.2f}",
                         end[4], max(s[4] for s in samples)))
            if st:
                assert trial["ack_rows"] == trial["live_count"] == trial["reopened_count"] == ack
                assert trial["guards"]["initial"]["pid"] != trial["guards"]["reopen"]["pid"]
                assert ("memtable_pressure_freezes" in st) == (arm == "candidate")
                assert st["ingested_rows"] == end[1] and st["rejected_rows"] == 0
                assert not any(q.get("tripped") for q in trial["guards"].values())
                refusals = sum(combined([s["tenants"][t] for s in secs], "status")["503"] for t in TENANTS)
                assert st["backpressure_rejections"] == refusals
                if arm == "candidate":
                    assert st["admission_refusals"] == {"limit": 0, "share": 0, "capacity": refusals}
                bytes_in, bytes_out = st["compaction_bytes_in"], st["compaction_bytes_out"]
                final.append((name, st.get("memtable_pressure_freezes", "—"), st["flushes"], st["compactions"],
                              st["segments"], f"{bytes_in/2**20:.1f}", f"{bytes_out/2**20:.1f}",
                              f"{(bytes_in+bytes_out)/end[1]:.2f}"))
                reopen.append((name, f"{ack['noisy']:,}", f"{ack['steady']:,}", "match", "match"))
                probe = json.loads((raw / f"{arm}-retry-{i}.json").read_text())
                attempts = probe["retry"]["attempts"]
                assert probe["ack_rows"] == probe["live_count"] == probe["reopened_count"]
                assert all(a["status"] == 503 and a["retry_after"] == "1" for a in attempts[:-1])
                assert attempts[-1]["status"] == 200 and len(attempts) >= 2
                retries.append((name, len(attempts) - 1, f"{attempts[-1]['elapsed_since_first_503_s']:.3f}",
                                probe["before_shutdown"].get("memtable_pressure_freezes", "—"),
                                probe["before_shutdown"]["flushes"]))
    print("### Burst (client responses, as binned by the original driver)\n")
    table(["Run", "Tenant", "503 / completed", "%", "Max 1-s ack p99 ms", "Peak tenant MiB"], bursts)
    print("### Fixed workload end (last diagnostic sample at/before end of 15 s idle)\n")
    table(["Run", "Ack Mrows", "Peak total memtable MiB", "Flushes", "Flush/Mrow", "Merges", "Merge/Mrow",
           "Live segments", "Peak live segments"], work)
    print("### Post-driver, before stop (exact admin counters, before COUNT queries)\n")
    table(["Run", "Pressure freezes", "Flushes", "Merges", "Live segments",
           "Merge in MiB", "Merge out MiB", "Merge in+out B/ack row"], final)
    print("### Client acknowledgement vs tenant-scoped SQL counts\n")
    table(["Run", "Noisy ack rows", "Steady ack rows", "Live SQL", "SQL after reopen"], reopen)
    print("### Separate same-payload retry probe (1 s Retry-After)\n")
    table(["Run", "503s incl. initial", "First 503 to 200 (s)", "Pressure freezes", "Flushes"], retries)
    print("<details><summary>All phases: ingest and query outcomes</summary>\n")
    table(["Run", "Tenant", "Phase", "Offered", "Skipped cap", "200", "503", "Query 200", "Query other"],
          phase_rows)
    print("</details>")


if __name__ == "__main__":
    main()
