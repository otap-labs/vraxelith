#!/usr/bin/env python3
"""Build a merge_probe capture from the probe data directory: the first N
level-0 segments (by id, the picker's order) of the logs partition with the most rows, with
their manifest entries. Usage: make_capture.py DATA_DIR OUT_DIR N"""
import json
import os
import shutil
import sys

data, out, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
env = json.load(open(os.path.join(data, "MANIFEST")))
body = json.loads(env["body"])
segs = []
for e in body["streams"].values():
    key = e.get("key") or {}
    if key.get("signal") in ("logs", "Logs") or "logs" in json.dumps(key).lower():
        segs = [s for s in e["segments"] if s["level"] == 0]
by_part = {}
for s in segs:
    by_part.setdefault(s["partition_start"], []).append(s)
part, group = max(by_part.items(), key=lambda kv: sum(s["rows"] for s in kv[1]))
group.sort(key=lambda s: s["id"])
pick = group[:n]
os.makedirs(out, exist_ok=True)
inputs = []
for s in pick:
    f = os.path.basename(s["path"])
    shutil.copy(os.path.join(data, s["path"]), os.path.join(out, f))
    inputs.append(dict(file=f, id=s["id"], level=s["level"], rows=s["rows"], file_bytes=s["file_bytes"],
                       crc32c=s["file_crc32c"], partition_start=s["partition_start"], min_time=s["min_time"],
                       max_time=s["max_time"], min_seq=s["min_seq"], max_seq=s["max_seq"],
                       schema_version=s["schema_version"]))
cap = dict(stream="bench/logs", signal="logs", bytes_in=sum(i["file_bytes"] for i in inputs), output_level=1,
           inputs=inputs)
json.dump(cap, open(os.path.join(out, "capture.json"), "w"), indent=2)
print(f"partition {part}: {len(group)} level-0 segments; captured {len(inputs)}: "
      f"{cap['bytes_in'] / 1e6:.1f} MB, {sum(i['rows'] for i in inputs):,} rows, "
      f"rows per input {min(i['rows'] for i in inputs):,}-{max(i['rows'] for i in inputs):,}")
