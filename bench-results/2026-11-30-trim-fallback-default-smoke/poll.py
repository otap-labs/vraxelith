#!/usr/bin/env python3
"""Poll the server's /metrics and /proc RSS every 0.5 s: CSV to stdout."""
import sys, time, urllib.request
pid, url = sys.argv[1], sys.argv[2]
keys = ["compaction_rounds", "compactions", "malloc_trims", "malloc_trim_fallbacks",
        "malloc_trims_coalesced", "malloc_trim_micros", "memtable_bytes", "segments",
        "maintenance_reserved_bytes"]
print("t_s," + ",".join(keys) + ",rss_mb", flush=True)
t0 = time.monotonic()
while True:
    try:
        body = urllib.request.urlopen(url, timeout=2).read().decode()
        st = open(f"/proc/{pid}/status").read()
    except Exception:
        break
    m = {}
    for line in body.splitlines():
        if line.startswith("vraxelith_engine_"):
            k, v = line.split()[:2]
            m[k[len("vraxelith_engine_"):]] = v
    rss = next(int(l.split()[1]) for l in st.splitlines() if l.startswith("VmRSS")) / 1024
    print(f"{time.monotonic() - t0:.1f}," + ",".join(m.get(k, "") for k in keys) + f",{rss:.0f}", flush=True)
    time.sleep(0.5)
