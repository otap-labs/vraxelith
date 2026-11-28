"""Section 10 judgments (docs/design/concurrent-flush-compaction.md), shared
by fixture_check.py and analyze.py. Rules are in README.md (fixed before the
runs). Times are seconds from the generator's load start unless noted.

An absent measurement is never read as zero: every judgment returns
"pass", "FAIL" or "unmeasured", and "unmeasured" never counts as a pass.
"""

TIMED_REASONS = ("size", "age", "size_late")


def merge_intervals(ev, stop):
    """Merges in event order (one compaction round at a time, so merges never
    overlap): dict(t0, t1, signal, level, bytes_in, outcome, ended)."""
    out, open_ = [], None
    for e in ev:
        if e["kind"] == "merge_start":
            open_ = e
        elif e["kind"] == "merge_end" and open_ is not None:
            out.append(dict(t0=open_["t"], t1=e["t"], signal=open_["stream"].split("/")[-1],
                            level=open_["level"], bytes_in=open_["bytes_in"],
                            outcome=e.get("outcome", "merged" if e.get("ok") else "error"), ended=True))
            open_ = None
    if open_ is not None:
        out.append(dict(t0=open_["t"], t1=stop, signal=open_["stream"].split("/")[-1], level=open_["level"],
                        bytes_in=open_["bytes_in"], outcome="running at stop", ended=False))
    return out


def overlap(a0, a1, b0, b1):
    return max(0.0, min(a1, b1) - max(a0, b0))


def flushes(ev, t_lo, t_hi, stop, t0m):
    """Timed flushes (size/age due) whose due time is in [t_lo, t_hi).
    Each: due, start, published (None if not published by the stop),
    due_to_start, start_to_publication, due_to_publication; unpublished
    ones are censored at the stop (lower bounds).

    Pairing: one flush pass runs at a time and its memtables are flushed
    one after another (both arms), so a `flush_start` belongs to the first
    `flush_end` of the same stream after it and before the next
    `flush_start`. A start without one was not published (error or stop).
    Times in the events are monotonic; `t0m` converts them."""
    out = []
    seq = [e for e in ev if e["kind"] in ("flush_start", "flush_end")]
    for i, s in enumerate(seq):
        if s["kind"] != "flush_start" or s.get("reason") not in TIMED_REASONS or s.get("due_t") is None:
            continue
        due = s["due_t"] - t0m
        if not (t_lo <= due < t_hi):
            continue
        e = None
        for x in seq[i + 1:]:
            if x["kind"] == "flush_start":
                break
            if x["stream"] == s["stream"]:
                e = x
                break
        if e is not None:
            out.append(dict(stream=s["stream"], due=due, start=e["start_t"] - t0m, published=e["published_t"] - t0m,
                            due_to_start=e["due_to_start_s"], start_to_publication=e["start_to_publication_s"],
                            due_to_publication=e["due_to_publication_s"], censored=False))
        else:
            st = s["t"] - t0m
            out.append(dict(stream=s["stream"], due=due, start=st, published=None,
                            due_to_start=st - due, start_to_publication=max(0.0, stop - st),
                            due_to_publication=max(0.0, stop - due), censored=True))
    return out


def split_by_merge(fl, merges, key, end_key):
    """Total of each flush's [due, end] interval, split by the merge signal in
    progress (or 'outside'). end_key: 'start' or 'published'."""
    tot = {"metrics": 0.0, "spans": 0.0, "logs": 0.0, "outside": 0.0}
    for f in fl:
        a = f["due"]
        b = f[end_key] if f[end_key] is not None else a + f[key]
        covered = 0.0
        for m in merges:
            o = overlap(a, b, m["t0"], m["t1"])
            if o > 0:
                tot[m["signal"]] += o
                covered += o
        tot["outside"] += max(0.0, (b - a) - covered)
    tot["in_merge"] = tot["metrics"] + tot["spans"] + tot["logs"]
    return tot


def lock_waits_by_holder(ev, t_lo, t_hi, t0m):
    """Wait for the publication lock, by waiter and by the holder whose hold
    overlapped the wait (exact: from request, acquisition, release times)."""
    locks = [e for e in ev if e["kind"] == "publish_lock"]
    holds = [(e["who"], e["acquired_t"] - t0m, e["released_t"] - t0m) for e in locks]
    out = {}
    for e in locks:
        r, a = e["requested_t"] - t0m, e["acquired_t"] - t0m
        if not (t_lo <= r < t_hi) or a <= r:
            continue
        for who, h0, h1 in holds:
            o = overlap(r, a, h0, h1)
            if o > 0:
                k = (e["who"], who)
                out[k] = out.get(k, 0.0) + o
    return out


def merge_memory_judgment(ev, merges_, t0m):
    """Overshoot rule. For every merge_memory record: overshoot at decode and
    at writer close = max(0, measured - reserved) must be 0; batch
    checkpoints over the reservation by more than their output batch must be
    0. A successful merge attempt (ok) must carry both decode and close;
    either missing is 'absent'. Every merged merge_end must contain a
    successful merge_memory record in its interval, else 'absent'.
    Returns (verdict, details)."""
    recs = [dict(e, t=e["t"] - t0m) for e in ev if e["kind"] == "merge_memory"]
    d = dict(attempts=len(recs), ok=0, abandoned=0, absent=[], decode_over=[], close_over=[],
             batch_above=0, batch_over=0, batch_over_max=0, batches=0, decode_max_ratio=0.0, close_max_ratio=0.0)
    for r in recs:
        if r["ok"]:
            d["ok"] += 1
        if r.get("abandoned"):
            d["abandoned"] += 1
        for point in ("decode", "close"):
            m = r.get(point)
            if m is None:
                if r["ok"]:
                    d["absent"].append(f"{r['stream']} id {r['id']}: no {point} measurement")
                continue
            over = max(0, m["measured"] - m["reserved"])
            if over > 0:
                d[point + "_over"].append((r["stream"], r["id"], over))
            if m["reserved"] > 0:
                d[point + "_max_ratio"] = max(d[point + "_max_ratio"], m["measured"] / m["reserved"])
        d["batch_above"] += r["batches_over_above_batch"]
        d["batch_over"] += r["batches_over"]
        d["batch_over_max"] = max(d["batch_over_max"], r["batch_over_max"])
        d["batches"] += r["batches"]
    for m in merges_:
        if m["outcome"] != "merged":
            continue
        if not any(r["ok"] and m["t0"] <= r["t"] <= m["t1"] for r in recs):
            d["absent"].append(f"merge of {m['signal']} at {m['t0']:.1f} s: no merge_memory record")
    if d["absent"]:
        v = "unmeasured"
    elif d["decode_over"] or d["close_over"] or d["batch_above"]:
        v = "FAIL"
    else:
        v = "pass"
    return v, d


def reservation_peak(timeline):
    """Peak sum of reservations against the budget, from the server's
    /metrics as sampled by the generator. Absent metrics: unmeasured."""
    peak = budget = None
    for s in timeline:
        m = s.get("server_metrics") or {}
        p = m.get("vraxelith_engine_maintenance_reserved_peak_bytes")
        b = m.get("vraxelith_engine_maintenance_memory_budget_bytes")
        if p is not None:
            peak = max(peak or 0, p)
        if b is not None:
            budget = b
    if peak is None or budget is None:
        return "unmeasured", peak, budget
    return ("pass" if peak <= budget else "FAIL"), peak, budget


def counter_max(timeline, key):
    vals = [(s.get("server_metrics") or {}).get(key) for s in timeline]
    vals = [v for v in vals if v is not None]
    return max(vals) if vals else None
