#!/usr/bin/env python3
"""Repeat the memory baseline workload, or time a separate real HTTP retry."""
import argparse
import contextlib
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.request

PHASES = "warm:30:30000:5000,burst:90:300000:5000,recover:45:30000:5000,idle:15:0:0"
MIB = 1 << 20
TENANTS = ("noisy", "steady")
http = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def require(condition, msg):
    if not condition:
        raise RuntimeError(msg)


def proc_kib(path, field):
    for line in Path(path).read_text().splitlines():
        if line.startswith(field + ":"):
            return int(line.split()[1])
    return 0


def host(path):
    return dict(load1=os.getloadavg()[0], available_kib=proc_kib("/proc/meminfo", "MemAvailable"),
                free_disk_bytes=shutil.disk_usage(path).free,
                utc=datetime.now(timezone.utc).isoformat())


def ready_host(path, mode):
    for _ in range(120):
        state = host(path)
        require(state["available_kib"] >= 22 * MIB and state["free_disk_bytes"] >= 8 << 30,
                f"insufficient memory/disk: {state}")
        # tenant_load generates one minute of timestamps centered on startup.
        # Keep them in one hourly partition, as in all three historical runs.
        single_partition = 45 < time.time() % 3600 < 3540
        if state["load1"] < 2 and (mode != "load" or single_partition):
            return state
        time.sleep(5)
    raise RuntimeError("no quiet start outside the partition-boundary window")


def request(url, path, body=None, tenant=None, content="application/json", timeout=65):
    headers = {"Content-Type": content}
    if tenant:
        headers["x-tenant-id"] = tenant
    try:
        response = http.open(urllib.request.Request(url + path, body, headers), timeout=timeout)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, response.read(), response.headers


def api(url, path, **kwargs):
    code, body, _ = request(url, path, **kwargs)
    require(code == 200, f"{path}: {code}: {body[:200]}")
    return json.loads(body)


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=120)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def owns_listener(pid, port):
    endpoint = f"0100007F:{port:04X}"
    sockets = set()
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            sockets.add(os.readlink(fd))
        except FileNotFoundError:
            pass
    with open(f"/proc/{pid}/net/tcp") as table:
        return any(f[1] == endpoint and f[3] == "0A" and f"socket:[{f[9]}]" in sockets
                   for line in table.readlines()[1:] if (f := line.split()))


@contextlib.contextmanager
def serve(binary, work, extra, tag, guards):
    # Distinct loopback-only ports; require a fresh process for each reopen.
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        port, grpc = a.getsockname()[1], b.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    config = work / f"{tag}.toml"
    config.write_text(f'data_dir = {json.dumps(str(work / "data"))}\n[server]\n'
                      f'http_addr = "127.0.0.1:{port}"\ngrpc_addr = "127.0.0.1:{grpc}"\n'
                      '[auth]\nmode = "none"\n' + extra)
    # Match the saved baseline sampler; never inherit a profiling/alternate-WAL switch.
    env = {k: v for k, v in os.environ.items() if not k.startswith("VRAXELITH_DIAG_")}
    env["VRAXELITH_DIAG_SAMPLES"] = str(work / f"{tag}-samples.jsonl")
    with (work / f"{tag}.log").open("xb") as log:
        p = subprocess.Popen([binary, "serve", "--config", config], env=env,
                             stdout=log, stderr=subprocess.STDOUT)
        done = threading.Event()
        g = {"pid": p.pid, "max_rss_kib": 0, "min_available_kib": 1 << 60}
        guards[tag] = g

        def watch():
            while not done.is_set() and p.poll() is None:
                try:
                    rss = proc_kib(f"/proc/{p.pid}/status", "VmRSS")
                except FileNotFoundError:
                    return
                available = proc_kib("/proc/meminfo", "MemAvailable")
                g["max_rss_kib"] = max(g["max_rss_kib"], rss)
                g["min_available_kib"] = min(g["min_available_kib"], available)
                if rss >= 16 * MIB or available < 6 * MIB or shutil.disk_usage(work).free < 2 << 30:
                    g["tripped"] = True
                    p.terminate()
                    return
                done.wait(1)
        watcher = threading.Thread(target=watch, daemon=True)
        watcher.start()
        try:
            deadline = time.monotonic() + 90
            while True:
                require(p.poll() is None and time.monotonic() < deadline,
                        f"startup failed: {work}/{tag}.log")
                try:
                    if owns_listener(p.pid, port) and request(url, "/health/ready", timeout=2)[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(.2)
            yield url, p
            require(p.poll() is None, f"server exited before planned shutdown: {g}")
        finally:
            stop(p)
            done.set()
            watcher.join()
        require(p.returncode == 0 and not g.get("tripped"), f"server exit {p.returncode}: {g}")


def counts(url):
    return {t: int(api(url, "/api/v1/query", tenant=t,
                       body=b'{"sql":"SELECT COUNT(*) AS n FROM logs"}')["rows"][0]["n"])
            for t in TENANTS}


def load_run(driver, url, server, work):
    dest = work / "client.jsonl"
    with (work / "client.log").open("xb") as log:
        p = subprocess.Popen([driver, "--url", url, "--out", dest, "--phases", PHASES],
                             stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 300
            while p.poll() is None:
                require(server.poll() is None and time.monotonic() < deadline,
                        "server exited or driver timed out")
                time.sleep(.2)
            require(p.returncode == 0, f"driver exit {p.returncode}")
        finally:
            stop(p)
    lines = [json.loads(line) for line in dest.read_text().splitlines()][1:]
    ack = {}
    for tenant in TENANTS:
        sec = [line["tenants"][tenant] for line in lines]
        statuses = {}
        for r in sec:
            for k, v in r["status"].items():
                statuses[k] = statuses.get(k, 0) + v
        skipped = sum(r["skipped_inflight_cap"] for r in sec)
        require(set(statuses) <= {"200", "503"} and
                sum(r["offered"] for r in sec) == sum(statuses.values()) + skipped,
                f"incomplete or unexpected {tenant} responses: {statuses}")
        ack[tenant] = statuses.get("200", 0) * 500
    return ack


def save_samples(work, dest):
    with (work / "initial-samples.jsonl").open() as src, gzip.open(dest, "xt") as f:
        for line in src:
            s = json.loads(line)
            e = s["engine"]
            if e is not None:
                # Only keep evidence used here, not the diagnostic heap/allocator series.
                data = [s["unix_s"], e["ingested_rows"], e["flushes"], e["compactions"],
                        e["segments"], *(e["memtable_by_tenant"].get(t, 0) for t in TENANTS)]
                f.write(json.dumps(data, separators=(",", ":")) + "\n")


def vint(n):
    out = bytearray()
    while n >= 128:
        out.append(128 | (n & 127))
        n >>= 7
    out.append(n)
    return bytes(out)


def field(n, b):
    return vint(n * 8 + 2) + vint(len(b)) + b


def retry_run(url):
    # ExportLogsServiceRequest: one ResourceLogs, one ScopeLogs, 500 valid log records.
    record = b"\x09" + struct.pack("<Q", time.time_ns()) + field(5, field(1, b"x" * 100))
    payload = field(1, field(2, field(2, record) * 500))

    def send(t):
        return request(url, "/v1/logs", payload, t, "application/x-protobuf")

    require(send("noisy")[:2] == (200, b""), "filler had partial success or failed")
    b = api(url, "/admin/stats")["memtable_bytes"]
    batches, remainder = divmod(4 * MIB, b)
    require(batches > 1 and remainder, "fixture would naturally freeze on insert")
    for _ in range(batches - 1):
        require(send("noisy")[:2] == (200, b""), "filler refused/partial")
    before = api(url, "/admin/stats")
    require(before["memtable_bytes"] == b * batches and not before["flushes"],
            "filler unexpectedly changed charge or became due")
    attempts, origin = [], None
    for _ in range(25):
        start = time.monotonic()
        code, raw, h = send("steady")
        end = time.monotonic()
        if origin is None:
            require(code == 503, f"expected initial capacity refusal; got {code}")
            origin = end
        attempts.append({"status": code, "elapsed_since_first_503_s": round(end - origin, 6),
                         "response_ms": round((end - start) * 1000, 3),
                         "retry_after": h.get("Retry-After")})
        if code == 200:
            require(not raw, "partial success in retry fixture")
            return {"noisy": batches * 500, "steady": 500}, {
                "batch_bytes": b, "filled_bytes": before["memtable_bytes"], "attempts": attempts}
        require(code == 503 and h.get("Retry-After") == "1", f"unexpected refusal: {code} {h}")
        time.sleep(1)
    raise RuntimeError("same request did not succeed in 25 attempts")


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ["server", "driver", "scratch", "out"]:
        parser.add_argument("--" + key, required=True, type=Path)
    parser.add_argument("name")
    parser.add_argument("mode", choices=["load", "retry"])
    args = parser.parse_args()
    require(Path(args.name).name == args.name and args.name not in ("", ".", ".."), "invalid name")
    args.scratch.mkdir(parents=True, exist_ok=True)
    args.out.mkdir(parents=True, exist_ok=True)
    work = args.scratch.resolve() / args.name
    out = args.out / f"{args.name}.json"
    require(not out.exists(), f"refusing to overwrite {out}")
    work.mkdir()   # Fresh store, never reuse or delete another run's directory.
    trial = {"name": args.name, "mode": args.mode, "guards": {}, "start": ready_host(work, args.mode),
             "server_sha256": digest(args.server), "driver_sha256": digest(args.driver)}
    extra = "" if args.mode == "load" else (
        f"[storage]\nmemtable_hard_limit_bytes = {4*MIB}\nmemtable_flush_bytes = {4*MIB}\n"
        'memtable_max_age = "12s"\n')
    with serve(args.server.resolve(), work, extra, "initial", trial["guards"]) as (url, p):
        if args.mode == "load":
            ack = load_run(args.driver.resolve(), url, p, work)
        else:
            ack, trial["retry"] = retry_run(url)
        trial["before_shutdown"] = api(url, "/admin/stats")
        trial["ack_rows"] = ack
        trial["live_count"] = counts(url)
        require(trial["live_count"] == ack and
                trial["before_shutdown"]["ingested_rows"] == sum(ack.values()),
                f"pre-reopen reconciliation failed: {trial}")
    with serve(args.server.resolve(), work, extra, "reopen", trial["guards"]) as (url, _):
        state = api(url, "/admin/stats")
        trial["reopened_state"] = {k: state[k] for k in ("wal_committed_seq", "memtable_bytes",
                                                          "segments", "segment_rows")}
        trial["reopened_count"] = counts(url)
        require(trial["reopened_count"] == ack, f"reopen reconciliation failed: {trial}")
    trial["end"] = host(work)
    if args.mode == "load":
        dest = args.out / f"{args.name}-client.jsonl.gz"
        with (work / "client.jsonl").open("rb") as src, gzip.open(dest, "xb") as f:
            shutil.copyfileobj(src, f)
        save_samples(work, args.out / f"{args.name}-samples.jsonl.gz")
    with out.open("x") as f:
        json.dump(trial, f, indent=2, sort_keys=True)
        f.write("\n")
    shutil.rmtree(work / "data")  # Only on successful reconciliation, inside our fresh run.
    print(args.name, trial["reopened_count"], flush=True)


if __name__ == "__main__":
    def interrupt(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupt)
    main()
