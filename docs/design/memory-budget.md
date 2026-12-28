# Process-wide memory budget and per-tenant admission

Milestone 4, PLAN step 13 (R-10, R-28). **Status: tenant floors, pressure
flushing, snapshot-held charges, shared query reservations and the
in-flight ingest budget (section 7, step 4) implemented.** The process-wide
limit remains design work.

**Revision 2** (after review of PR #25) replaces section 6 with:
- one admission rule for every batch;
- defined demand registration and expiry;
- defined pressure-freeze candidates;
- a testable progress condition;
- a corrected snapshot lifetime;
- a decision table and deterministic scenarios.

Sections 1 and 4 describe production behavior *before* per-tenant admission
and snapshot accounting.

Evidence: [`bench-results/2026-12-05-memory-baseline/`](../../bench-results/2026-12-05-memory-baseline/README.md).
Base: `1a7eda9`.

Section 1 comes from reading the code at `1a7eda9`. Sections 4 onward
use measurements; each figure is labelled with its source:
- **real server**: the diagnostic build serving OTLP/HTTP;
- **isolated probe**: an in-process engine running production code.

## 1. Where memory goes today

### 1.1 One accepted OTLP/HTTP logs request

Sizes are for a 500-record logs request: about 88 KB of protobuf and about
219 KB of Arrow (PR #23 fixtures). A Collector batch of about 8,500
records is about 17 times that.

| Allocation | Size | Owner | Released | Counted by |
|---|---|---|---|---|
| Request body (`Bytes`, as received) | wire size; at most `max_request_bytes` after decompression | axum handler | when the handler returns, after the WAL commit wait | Per-request size limit only |
| Decompressed body (`decode_body`, a `Vec`; an identity body is copied) | 1x protobuf | handler | when the handler returns, after the commit wait | Per-request size limit only |
| Decoded Prost request | about 1-3x protobuf in many small allocations | `Engine::ingest` (moved in) | when `ingest` returns, after the commit wait | **Nothing** |
| Converted Arrow batch | about 2.4x protobuf for logs | `Engine::ingest`, then the memtable (moved in at insert) | at flush publication, unless a snapshot holds it (section 2) | `memtable_bytes`, from the insert. Between conversion and insert: **nothing** |
| WAL re-encode (`req.encode()`) | 1x protobuf | `Engine::ingest` | after the envelope copy | **Nothing** (transient) |
| WAL payload (envelope copy) | 1x protobuf + at most 77 B | WAL queue, then the writer | when the writer has written it | WAL `max_inflight_bytes` (256 MiB), from submit to write |
| WAL writer batch buffer | the largest batch written | WAL writer thread (reused) | never (capacity kept) | **Nothing** |

**gRPC differs only before the engine.** tonic buffers and decompresses
the message (limit `max_decoding_message_size`), decodes it, and drops
the buffers before the handler runs.

**Nothing bounds the number of ingest requests in flight.** Every one of
them holds the uncounted rows above until its WAL commit.

### 1.2 One query (`QueryEngine::sql`)

| Allocation | Owner | Released | Counted by |
|---|---|---|---|
| Session, `RuntimeEnv`, and a new `FairSpillPool` of `memory_limit_bytes` (512 MiB) | the query | when `sql` returns | Concurrency: 16 slots. The pool is per query, so 16 x 512 MiB = 8 GiB in total |
| Snapshot of memtable batches (`RecordBatch` clones that share the memtable's column arrays) | the plan's `MemorySourceConfig` | when the plan is dropped | `memtable_bytes`, **only while the memtable is unflushed** |
| Segment handles: open file, cached trace filter | the snapshot; the cache lives as long as the handle | when the last handle is dropped | **Nothing** (small; obsolete segments also keep their files) |
| CRC check buffer | the blocking task | after the check (1 MiB, streamed) | **Nothing** (bounded) |
| Parquet range reads and decoded scan batches (`batch_size` 8,192 rows) | scan operators | as the stream advances | **Nothing**: DataFusion scans do not reserve |
| Hash tables, sort buffers | operators | at operator end, or by spilling | The per-query pool |
| Result batches (at most `max_result_rows` = 100,000) | `sql` caller | after the response is built | Row count only |
| Response JSON (`batches_to_json`, then `format!` into the body) | HTTP handler | when the response is sent | **Nothing** (two copies) |

### 1.3 One flush and one merge

| Allocation | Owner | Released | Counted by |
|---|---|---|---|
| Frozen memtable (input) | engine state | at publication, unless a snapshot holds its buffers | `memtable_bytes` until publication |
| Concatenation, partition split, sorted copy, Parquet writer buffers | the flush's blocking worker | when the files are written (`drop(res)`) | Maintenance reservation, estimated at 4x the accounted memtable bytes from the flush reserve, checked at checkpoints |
| Merge inputs read whole for the CRC check; decoded batches; output batches; writer; trace-id hashes; filter | the merge's blocking worker | at completion or abandon | Maintenance reservation: exact for inputs and hashes, estimated and checked for the rest |
| Freed memory kept resident by glibc | allocator | at the next `malloc_trim`, or never | **Nothing** (R-28) |

### 1.4 The limits that exist

| Limit | Scope | Counts | Misses |
|---|---|---|---|
| `max_request_bytes` (32 MiB) | one request | decompressed body | in-flight concurrency; decoded and converted copies |
| `memtable_hard_limit_bytes` (1 GiB) | **one number for all tenants** | accounted memtable Arrow bytes | tenants; memtable bytes still held by snapshots after a flush; anything else |
| `maintenance_memory_bytes` (1.5 GiB), with a flush reserve | flush and merge preparation | reservations, checked at checkpoints | live heap between checkpoints; allocator retention |
| WAL `max_inflight_bytes` (256 MiB) | WAL queue | payload bytes between submit and write | the request's other copies |
| Query `memory_limit_bytes` (512 MiB), 16 slots, 100,000 result rows | per query | operator reservations | the process total; scans, results, response JSON, snapshots |

No limit is process-wide, and none is per tenant.

**Gap: memory pressure never makes a flush due.** A flush is due only
for a frozen memtable, a stream at `memtable_flush_bytes` (64 MiB), or a
memtable `memtable_max_age` old (5 min). So when several streams are each
below 64 MiB but together reach the limit, admission refuses and nothing
flushes until a memtable ages out. Section 4.3 shows this.

## 2. Shared buffers: counting once

**Accounting unit: one original converted batch**, at its existing
`get_array_memory_size()` on insertion (including replay). This is a
conservative charge, not allocator telemetry. One small slice can keep the
whole batch charged, but never another unreferenced batch in the same
memtable. No result or snapshot is measured again.

- **Acquisition.** Each entry has a weak link to one shared reader token.
  `snapshot` acquires the token under the state read lock, then constructs
  Arrow views after unlocking. Each buffer owner keeps the original buffer
  and token alive, including child arrays, offsets and validity bitmaps.
  This allocates metadata only, not copies of the column data. No reader
  token or view is allocated for a batch nobody reads.
- **Publication.** Under the state write lock, subtract the buffered charge
  and upgrade the weak link. If successful, transfer that batch's charge to
  the retained ledger for its original tenant. Otherwise release it. The
  upgrade keeps a concurrent last drop from racing the transfer.
- **Release.** Dropping the last shared buffer removes the charge immediately.
  Lock order is state then ledger; final drop takes only the ledger lock.
  The token does not own the engine or directory lock. Clones taken from
  `StreamSnapshot.mem`, projected arrays and sliced SQL results can escape
  their original wrappers. An independent result such as `COUNT(*)` holds
  no input charge once the plan and other views are gone.
- **New allocations.** A flush's copies, a merge's batches and a query
  operator's state are new allocations, so they carry their own charges:
  the maintenance reservation and the query pool.
- **Disjoint charges.** A buffer is charged by the memtable ledger or by a
  reservation, never both. The memtable does not hold the flush's sorted
  copy, and the flush reservation does not include the memtable input.
  That is the existing split.

`memtable_charged_bytes = memtable_bytes + memtable_retained_bytes`.
Admission and stats observe both under the same locks. Only the first
term is buffered (active or frozen); the second is already published.

**There is no time bound on how long these bytes stay held.**
`Engine::snapshot` returns owned data, which an embedded caller can keep
indefinitely. A server query holds its snapshot until its plan and results
are dropped (6.6).

## 3. What the design must account for

| Component | Kind | Bounded today by | Planned bound |
|---|---|---|---|
| Unflushed memtable Arrow bytes | live | global memtable limit | per-tenant shares within it (first change) |
| Flushed memtable bytes still held by snapshots or results | live | memtable limit and tenant floors | same charge until the last shared buffer drops |
| Flush and merge preparation | reserved, checked at checkpoints | maintenance budget, flush reserve | unchanged; the flush reserve is never lent |
| Query operator state | reserved | 1 GiB shared per server, 512 MiB per query by default | [fallible grants, not a physical bound](query.md#41-reservation-ownership-and-lifetime) |
| In-flight ingest requests (body, decoded request, batch) | reserved, estimated | `server.ingest_memory_limit_bytes` (512 MiB), shared by both transports (step 4, section 7.1) | gRPC decoding before the handler: per-message size only |
| WAL queue | live | 256 MiB | unchanged |
| Scans, results, response JSON, handles, filters | live | partly by row limits | measured; not budgeted in these steps |
| Freed memory kept resident (allocator) | resident | nothing (`malloc_trim` policy) | not a budget: RSS headroom plus trim (R-28) |

## 4. Baseline evidence

Details and every run: `bench-results/2026-12-05-memory-baseline/`.

### 4.1 Real server: two tenants, ingest and queries overlapping maintenance

**Setup.**
- Production defaults: 1 GiB memtable limit, 1.5 GiB maintenance budget,
  512 MiB per query.
- OTLP/HTTP logs at 500 records per request.
- A steady tenant at 5,000 records/s throughout. A noisy tenant at
  30,000 records/s, with a 90 s burst at 300,000 records/s.
- Light queries on both tenants, a heavy aggregation on the noisy
  tenant, and a 50,000-row result query on the steady tenant.
- Three runs.

**Headroom.** The steady tenant was refused on 7.0-8.8% of its burst
requests (63-79 of 900). In those seconds it held 10-78 MiB; the noisy
tenant held 888-1,012 MiB. One tenant does consume the headroom another
needs. The steady tenant's refusals track the global total, not its own
usage.

**Live, reserved, resident** (median of runs):

| | At max live heap (burst) | At max RSS |
|---|---|---|
| Live heap | 2,406 MiB | 1,406 MiB |
| Accounted memtable | 1,024 MiB | 683 MiB |
| Maintenance reserved | 1,103 MiB | 824 MiB |
| Query pool reserved | 93 MiB | 1 MiB |
| Unattributed live, net of reservations | 192 MiB (164-202) | -142 MiB |
| RSS | 5,112 MiB | 5,741 MiB |
| RSS minus live heap | 2,716 MiB | 4,228 MiB (4,127-4,651) |

**What this shows:**
- **Live heap.** The existing counters cover the live heap to within
  about 0.2-0.36 GB under this load: memtable accounting for the data,
  maintenance reservations for flush and merge preparation.
- **Resident memory.** The largest unbudgeted term is resident memory the
  allocator keeps after Rust frees it: up to 4.7 GB.
- **Snapshot retention:** 64-128 MiB at most, for at most 1 s.
- **Small terms:** query pool reservations at most 130-140 MiB; WAL and
  in-flight bodies at most 15 MiB.

### 4.2 Isolated probe: snapshot-held buffers after a flush

The same data, flushed with and without a snapshot held:
- **No snapshot:** the flush frees 104% of the accounted bytes from live
  heap.
- **Snapshot held:** the flush frees 0.3%, and the remaining 99.7% is
  freed at the snapshot's release. Accounted bytes drop to 0 at the flush
  in both cases.

Deterministic; three runs at 4.4, 17.5 and 35.0 MB.

### 4.3 Isolated probe: memory pressure does not make a flush due

- **Setup.** Memtable limit 64 MiB, per-stream flush threshold 48 MiB,
  maintenance running. Two tenants each hold about 32 MiB.
- **Result.** 40 of 40 retries over 10 s are refused, and no flush
  happens. A forced flush frees both memtables and the next request is
  admitted. Deterministic in three runs.
- **With production limits** this needs 17 or more streams each below
  64 MiB.

## 5. Target structure

**One process budget**, split into pools with fixed limits:
- memtables (with per-tenant shares);
- maintenance (with its flush reserve);
- queries;
- ingest in flight;
- the WAL queue.

**Rules:**
- **Disjoint pools.** Each pool is counted once, and the pools are
  disjoint by the section 2 rule.
- **The flush reserve is never lent.** The flush reserve belongs to
  flushes and cannot be lent to any other pool. Freeing memtable memory
  depends on flushes, so they must always be able to run.
- **Admission is the only enforcement point for ingest.** A refused
  request has allocated only its decode and conversion, which are freed
  at once.
- **Allocator headroom is separate.** The budget bounds live
  allocations, not RSS. Operators size `process budget + allocator
  headroom` to the machine. The headroom is what the trim policy
  controls, and this baseline shows it can reach 4.7 GB at the 1 GiB +
  1.5 GiB defaults.

## 6. Recommendation: the first enforceable change

**Per-tenant floors within the existing memtable limit, plus
pressure-driven freezing.**

**Why this first:**
- It addresses the failure the baseline shows: a tenant refused while
  using under 8% of the limit.
- It uses the existing enforcement point: admission, with the final
  check under `ingest_order`.
- It also closes the progress gap of section 4.3, which per-tenant
  limits would otherwise make easier to hit.

*Revision 2* (after review of PR #25):
- one admission rule for every batch, with no exception for an empty
  tenant;
- defined demand registration and expiry;
- a defined set of pressure-freeze candidates;
- a testable progress condition in place of "one flush";
- a corrected snapshot lifetime;
- a decision table and deterministic scenarios.

### 6.1 Terms

| Term | Meaning |
|---|---|
| `L` | `memtable_hard_limit_bytes` |
| `F` | `memtable_tenant_floor_bytes` (default `L / 4`) |
| `W` | `tenant_active_window` (default 60 s) |
| `b` | Accounted bytes of the request's accepted rows (`get_array_memory_size` of the converted batch), known after conversion |
| `m_u` | Tenant `u`'s charged bytes: active plus frozen plus published-but-retained, all signals |
| `M` | The sum of `m_u` over all tenants (`memtable_charged_bytes`) |
| Active | Tenant `u` is active if `m_u > 0`, or if it registered demand (6.3) less than `W` ago |
| `A_t` | The active tenants, **with the requesting tenant `t` counted as active** |
| `n` | The number of tenants in `A_t` |
| `g` | The floor: `min(F, L / n)`. Floors never sum above `L` |
| `H_t` | Unused floors of the other active tenants: the sum of `max(0, g - m_u)` over every `u` in `A_t` other than `t` |
| `S_t` | The most one tenant can be granted while the others keep their floors: `L - (n - 1) * g` |

### 6.2 One admission rule

The same rule applies to every batch: a tenant's first batch, its first
batch after a flush, and every later one. There is no special case for
`m_t = 0`.

The checks below are evaluated in order, at the early check (before WAL
encoding) and again at the final check under `ingest_order`.
- The early check may refuse.
- Only the final check admits.

0. **No accepted rows:** return as today, with no admission and no
   registration.
1. **`b > L`: refuse permanently.** No state could ever hold the batch.
2. **`b > S_t`: refuse, retryable, for share.** The batch cannot fit
   while the other active tenants keep their floors, even if every
   memtable were flushed. A flush cannot help, so nothing is frozen and
   no demand is registered (6.3).
3. **`M + b + H_t > L`: refuse, retryable, for capacity.** Register
   demand, and freeze candidates to cover the shortfall (6.4).
4. **Otherwise admit,** and register demand.

Check 3 is the whole fairness rule: a tenant may use free memory only as
long as every other active tenant's unused floor stays free.
- It implies today's global check, `M + b <= L`, because `H_t >= 0`.
- With one active tenant, `n = 1`, `g = min(F, L)`, `H_t = 0` and
  `S_t = L`, so the rule is today's check. Single-tenant behavior is
  unchanged except for check 1 (6.7).

**Why no exception for an empty tenant.** Revision 1 admitted an empty
tenant on the global check alone. That let a large first batch take
another tenant's protected headroom. The worked example shows this.

#### Worked example

`L = 64 MiB` and `F = 16 MiB`. Active tenant A holds 4 MiB. Tenant B is
empty and inactive, and requests `b = 60 MiB`.

| Step | Value |
|---|---|
| `A_B` | {A, B}, so `n = 2` |
| `g` | `min(16, 64 / 2)` = **16 MiB** |
| `H_B` | `max(0, 16 - 4)` = **12 MiB**: A's protected headroom |
| Check 1 | `60 <= 64`: passes |
| Check 2 | `S_B = 64 - (2 - 1) * 16` = 48 MiB, and 60 > 48: **refused for share** |

**What B receives:** a retryable refusal.
- HTTP 503 with `Retry-After: 1`, or gRPC `UNAVAILABLE`.
- Message: `tenant B: accepted rows need 60 MiB; at most 48 MiB can be
  granted to one tenant while 2 tenants are active`.
- Nothing is written to the WAL, B registers no demand, and nothing is
  frozen.

**A keeps its headroom.** B did not become active, so A is still the
only active tenant: `H_A = 0` and `S_A = 64 MiB`. A can still add 12 MiB
(and more): `4 + 12 + 0 <= 64`.

**Under revision 1**, B was empty, so only `M + b <= L` applied:
`4 + 60 = 64 <= 64`. B would have been admitted, `M` would reach `L`, and
every further batch from A would be refused. A would have lost its
12 MiB.

**When B's batch can be admitted.** Only when B is alone, after A's
demand has expired with `m_A = 0`. While A stays active, no flush can
make the batch fit. A client that keeps retrying it gets 503 until A
leaves or the client's retry budget ends (6.7).

A smaller batch from B fits now. For an 8 MiB batch, `n = 2`, `H_B = 12`
and `4 + 8 + 12 = 24 <= 64`, so it is admitted and B registers demand.

### 6.3 Demand: when a tenant gets a share

**Registration.** A request registers demand for its tenant (sets
`last_demand_t = now`) when **both** hold:
- it is valid at admission: at least one accepted row (check 0 passes)
  and `b <= L` (check 1 passes);
- it is feasible: `b <= S_t` (check 2 passes).

**Registration happens whether the request is then admitted (check 4) or
refused for capacity (check 3).** A refused request still claims its
tenant's floor:
- from that moment, other tenants above their floors are held back by
  `H`;
- pressure freezing (6.4) frees room for the tenant's retry.

**What does not register:**
- requests refused before conversion: authentication, malformed
  protobuf, an oversized body;
- all-invalid requests (no accepted rows);
- requests whose original protobuf plus WAL envelope exceeds the record limit
  (checked without encoding, before either admission check);
- requests refused by check 1 or check 2.

The last group matters: a tenant that keeps sending batches it cannot be
granted (the 60 MiB batch of the example) does not hold back other
tenants' headroom.

**Expiry.** Tenant `t` stays active while `m_t > 0` (it holds memtable
data), or until `W` after its latest registration. Expiry is evaluated
when an admission decision reads the set; expired entries are dropped
then. A tenant whose memtables were just flushed (`m_t = 0`) therefore
keeps its floor for up to `W` after its last request. That covers its
first batch after a flush.

**Returning tenant.** A tenant whose demand expired is inactive and
holds no floor. Its next valid, feasible request registers it, and that
same request is evaluated with the tenant counted in `n` (`A_t` includes
`t`). It is admitted if `M + b + H_t <= L`. Otherwise it is refused for
capacity, stays registered, and triggers pressure freezing.

**Simultaneous arrivals.**
- **Decisions are serialized.** Registrations and admission decisions are
  made under the state lock, and the deciding evaluation is the final
  check under `ingest_order`. So decisions happen one at a time.
- **Registration is idempotent.** It only sets a timestamp, so concurrent
  registrations commute.
- **Every check registers.** Each check that evaluates a valid, feasible
  request registers it, the early check included. A request refused by
  the early check is never re-evaluated (the existing early-refusal
  behavior), and it has still claimed its floor.
- **What a decision sees.** It uses the registrations present at that
  moment. These can include tenants whose own requests are still in
  flight, between their early and final checks.
- **The outcome.** That can only make a decision more conservative than
  strict one-at-a-time processing: it reserves floors for tenants that
  have already arrived. It never admits more than `L`, and never takes an
  active tenant's unused floor, under any interleaving.
- **Progress.** A request refused this way is a capacity refusal (check
  3). It is covered by the progress condition (6.5).

**Existing behaviors preserved:**
- **All-invalid requests:** 200 with partial success, no WAL record, no
  registration.
- **Partially valid requests:** admission uses the accepted rows' bytes
  only.
  - Admitted: 200 with partial success, as today.
  - Refused: 503 with no partial-success detail, as today.

### 6.4 Pressure freezing: when a flush can help

**When it runs.** Only on a capacity refusal (check 3), at the check that
refuses. Refusals by check 1 or 2 never freeze: no flush could make
those batches fit.

**Shortfall.** `s = M + b + H_t - L`, which is greater than 0.

**Candidates.** Count only buffered entries without a live reader at
selection. Already published charges and pinned buffered entries give
zero flush credit. Candidates are data whose flush lowers `M + H_t`:
- every memtable of `t`, credited for its unpinned bytes;
- memtables of another tenant `u` with `m_u > g`, credited at most
  `m_u - g` per tenant in total. Flushing `u` below its floor would raise
  `H_t` by as much as it lowers `M`, so it would not help.

Tenants at or below their floor are never candidates for another
tenant's refusal.

**Selection,** until the credited bytes reach `s`:
1. **Data already frozen.** Frozen, unpublished candidate memtables are
   credited first; a flush pass will publish them anyway. If they cover
   `s`, nothing new is frozen and the flush worker is only woken.
2. **The largest eligible memtable.** Then active candidate memtables of
   at least `memtable_pressure_freeze_min_bytes` (1 MiB), largest first.
3. **All candidates below the minimum.** If the credit is still short,
   active candidates below the minimum, largest first.
   - The minimum orders choices: small memtables are frozen only when
     larger data cannot cover the shortfall. It never blocks progress.
   - Segment count stays bounded. Each refusal freezes only enough to
     cover its own shortfall, and already-frozen data is credited first.
     So repeated refusals while a flush is pending freeze nothing more.

Freezing is the existing `Memtable::freeze` (active becomes frozen, so
it is flush-due), done under the state lock; the flush worker is then
woken.

**Counters.** `EngineStats` gains:
- `memtable_pressure_freezes`: memtables frozen by pressure;
- `admission_refusals`, by reason (`limit`, `share`, `capacity`),
  with per-tenant counts in `/admin/stats` only.

**Without readers the candidates always suffice.** From the definitions,
`M + H_t = C + (n - 1) * g`, where `C` is the total candidate credit. So
`s = C - (S_t - b)`. Check 2 passed, so `b <= S_t`, and therefore
`s <= C`.

**Requests larger than the entire limit** are refused by check 1: they
are permanent, and nothing is frozen.

### 6.5 Progress condition (replaces "one flush")

A flush pass freezes due memtables. It then flushes every memtable that
is frozen when the pass starts, in every stream, publishing each one
(`flush_memtables` at `c843bf2`). Memtables frozen after the pass has
started wait for the next pass.

**P.** Let request `R` = (`t`, `b`) be refused for capacity (check 3)
with enough releasable credit. If credit is insufficient, the refusal is
still retryable but no new stream is frozen. Releasing published charges
restores headroom directly; unpinning buffered data makes it eligible for
the next pressure decision, not free before publication.
1. When the refusal returns, the frozen candidate bytes credited for `t`
   are at least the shortfall `s` (6.4).
2. Take the first flush pass that starts after the refusal. Suppose that
   between the refusal and the end of that pass, no request is admitted
   and no tenant newly registers demand. Then a retry of `R` after the
   pass is admitted.
3. If requests are admitted, or tenants register, in between:
   - the pass still lowers `M + H_t` by at least `s`;
   - the room it frees goes to whichever requests reach the final check
     first, under the same rule.

**P is testable without timing.** No background worker, and explicit
`flush(false)` calls (6.10).

**In production.** A refusal with sufficient credit wakes the background flush worker, so
the pass starts at once unless one is already running. In that case it
starts after the running pass. How long a pass takes is measured, not
promised.

**P assumes:**
- the engine is not fatal, and the flush succeeds;
- no new snapshot pins credited data between selection and publication.
  If one does, publication rechecks ownership and retains its charge.

### 6.6 How a flush keeps making progress

1. **Admission never gates flushes.** A flush does not pass through
   ingest admission.
2. **The flush's memory is its own.** It reserves from the maintenance
   budget's flush reserve, which only flushes may take, one flush at a
   time (existing invariant). Merges are asked to abandon if a flush
   needs more. Ingest and queries cannot hold any part of it.
3. **Refused data becomes flushable.** Pressure freezing makes the
   refused tenant's shortfall due (6.4). This closes the stall of
   section 4.3, where nothing becomes due until `memtable_max_age`.
4. **Snapshots and flush.** Snapshots never block a flush. They can keep
   bytes charged after it.
   - **Correction.** Revision 1 said a snapshot is bounded by the 60 s
     query timeout. That is wrong:
     - `Engine::snapshot` returns owned data, and an embedded caller can
       keep it indefinitely;
     - server queries hold their snapshot until the plan, and any results
       sliced from it, are dropped, which is after the response is
       written.
   - **Consequence.** The maximum obtainable after flushing is `S_t - R_t`,
     where `R_t` is pinned bytes of `t` plus other tenants' pinned excess
     above their floors. The engine checks this by comparing the shortfall
     with total releasable credit before freezing. A shortage due to readers
     is temporary capacity pressure, not a permanent batch-size error.

### 6.7 What clients observe

| Case | Today | After the change |
|---|---|---|
| Single tenant | 503 / `UNAVAILABLE` at the global limit | Unchanged, except a batch above the whole limit (below) |
| A tenant within its floor while another fills the budget | Refused (7-9% in the baseline) | Admitted. If the other tenant got above its floor before this tenant registered, the first request may be refused; the retry is admitted under P |
| A tenant above its share | Refused only at the global limit | Refused at `L - H_t`: 503 + `Retry-After: 1` / `UNAVAILABLE`, with a message naming the share |
| A batch above what one tenant can be granted (`S_t < b <= L`) | Admitted if the global check passes (example: B's 60 MiB) | 503 / `UNAVAILABLE`, retryable; the message gives `S_t` and `n`. Admitted once enough tenants are inactive |
| A batch above the whole limit (`b > L`) | 503 / `UNAVAILABLE` forever: a retryable error that can never succeed | **400 / `INVALID_ARGUMENT`** (non-retryable), the class already used for "encoded request exceeds the byte limit". *Client-visible change, for review* |
| Streams all below the per-stream threshold fill the budget | Refused until a memtable ages out (up to 5 min) | Refused until the first flush pass after the refusal publishes (P) |
| All-invalid / partial success / ack / WAL durability | - | Unchanged |

With production defaults (`L` = 1 GiB, `F` = 256 MiB):
- `S_t` is 768 MiB with 2 active tenants and 256 MiB with 4.
- It is `L / n` beyond 4 tenants, for example 85 MiB with 12.
- The largest logs batch the server can produce is about 2.4 x
  `max_request_bytes` = 77 MiB. So check 2 starts refusing maximum-size
  batches at about 13 active tenants.

Operators who expect more concurrently active tenants should lower
`max_request_bytes` or raise `L`.

### 6.8 Decision table

`n` counts the requesting tenant.

| # | Condition, in order | Decision | Registers demand | Freezes | Client sees |
|---|---|---|---|---|---|
| 0 | No accepted rows | Return before admission | No | No | 200 + partial success (unchanged) |
| 1 | `b > L` | Refuse, permanent | No | No | 400 / `INVALID_ARGUMENT` |
| 2 | `b > S_t = L - (n - 1) * g` | Refuse for share | No | No | 503 + `Retry-After` / `UNAVAILABLE` |
| 3 | `M + b + H_t > L` | Refuse for capacity | **Yes** | **Yes**: credit frozen data first, then the largest eligible, then below the minimum, until `s` | 503 + `Retry-After` / `UNAVAILABLE` |
| 4 | Otherwise | Admit | Yes | No | 200 (+ partial success when rows were rejected) |

### 6.9 Configuration

| Key | Default | Meaning |
|---|---|---|
| `storage.memtable_tenant_floor_bytes` | `memtable_hard_limit_bytes / 4` | `F`, capped at `L / n`. `0` disables floors, not the global check or pressure freezing |
| `storage.tenant_active_window` | `60s` | `W` |
| `storage.memtable_pressure_freeze_min_bytes` | 1 MiB | Orders freeze candidates (6.4); never blocks progress |

### 6.10 Deterministic test scenarios

**Common setup** (`crates/vraxelith-storage/tests/admission.rs`):
- `L` = 64 MiB; `memtable_flush_bytes` = 64 MiB, so nothing becomes due
  by size; `F` = 16 MiB.
- No background workers; flushes are explicit `flush(false)` calls.
- **Test clock.** Demand expiry uses Tokio's monotonic clock, which the
  test can pause and advance without sleeping.
- **Making batches.** Batches of a chosen size are made from 500-record
  logs requests. A `b` that is not a multiple of a request uses a
  synthetic batch with known `get_array_memory_size`.
- **Asserted in every scenario:** for each refusal, the error kind and
  retryability, and that `wal_committed_seq` did not advance. After a
  reopen, exactly the admitted rows are present.

| # | Scenario | Pass condition | Today |
|---|---|---|---|
| T1 | **Worked example.** A holds 4 MiB; B (inactive) sends 60 MiB | B refused for share (503-class, retryable); B not active afterwards; nothing frozen; A then admitted for 12 MiB | B admitted; A's next request refused |
| T2 | **Floor protection.** `steady` registers with one small request; `noisy` fills until refused; `steady` sends requests up to its floor | `noisy` is refused exactly when `M + b > L - (g - m_steady)`, and `M` never exceeds that bound through `noisy`'s admissions; every `steady` request up to 16 MiB admitted | `steady` refused once `noisy` fills `L` |
| T3 | **Returning tenant.** `noisy` alone fills to 64 MiB; `steady` (inactive) sends 8 MiB | Refused for capacity; `steady` registered; frozen `noisy` credit at least `s`; one `flush(false)`; `steady`'s retry admitted (P) | Refused; the pass writes nothing; still refused |
| T4 | **Expiry.** `steady` registers; its data is flushed with `flush(true)`, so `m = 0`; `noisy` is refused once `M + b > L - g` | At `W - 1 ms` after `steady`'s last registration, `noisy` is still limited to `L - g`. Advance to `W`: `noisy` is admitted up to `L` | No floors |
| T5a | **Sequential arrivals.** `noisy` holds 56 MiB. B, then C (both inactive), send 8 MiB each; C starts after B's response | B admitted (`n = 2`, `H_B = 0`, `56 + 8 <= 64`). C refused for capacity (`n = 3`, `H_C = 16 - 8 = 8`, `64 + 8 + 8 > 64`, `s = 16`), registered. Pressure freezes `noisy` excess, crediting at least 16 MiB. One `flush(false)`; C's retry admitted | C refused; nothing flushable; still refused |
| T5b | **Simultaneous arrivals.** The same, with B and C released together from a barrier at a new failpoint `ingest-before-early-admission`, in both release orders | For every interleaving: `M <= L` at every step; B and C are both registered; each is admitted or refused for capacity; after one `flush(false)`, every refused one's retry is admitted; `noisy`'s next request is refused unless `M + b + H_noisy <= L`, with B's and C's unused floors in `H` | No registration or floors |
| T6 | **All-invalid and partial.** C sends an all-invalid request, then a partially valid one | All-invalid: 200 + partial success, no registration (`noisy`'s limit unchanged), no WAL. Partial: admission on accepted bytes, registration, 200 + partial success | Same responses; no registration exists |
| T7 | **Candidates below the minimum.** `memtable_pressure_freeze_min_bytes` = 32 MiB; every candidate memtable is under 32 MiB | The refusal freezes candidates largest first until credit is at least `s`; one `flush(false)`; retry admitted | Nothing frozen; the pass writes nothing |
| T8 | **Already frozen.** `memtable_flush_bytes` = 24 MiB, so `noisy`'s stream freezes on insert at 24 MiB, unpublished with no workers. `noisy` reaches 60 MiB; `steady` sends 8 MiB (`s = 4`) | The refusal freezes nothing new (`memtable_pressure_freezes` unchanged): the frozen 24 MiB is credited. One `flush(false)`; retry admitted | - |
| T9 | **Larger than the limit.** Any tenant sends `b = 65 MiB` | Refused with `InvalidArgument` (400-class, not retryable); no registration; nothing frozen | 503-class, retryable, forever |
| T10 | **Property.** Random tenants, batch sizes and orders; after each capacity refusal, one `flush(false)`, then a retry with no interleaving | Every retry admitted (P); `M <= L` at every step; after every admission of a tenant `t`, `M + H_t <= L`, so no admission takes another active tenant's unused floor. A newcomer's registration may leave the unused floors above the free room until the next flush; T10 checks admissions, not that state | - |

### 6.11 What the first change does not do

It does not:
- bound RSS;
- count snapshot-held bytes (added separately in step 2);
- bound query or in-flight ingest memory;
- add token buckets or rate limits per tenant.

## 7. Next steps, in order

1. **The first change** (section 6).
2. **Count-once ledger (implemented, section 2).**
   - **What it does.** Memtable entries carry a shared charge, and
     snapshots and results hold it until they drop (section 2).
   - **Evidence.** Section 4.2 (deterministic); server peak 128 MiB for
     1 s.
   - **No time bound.** Embedded callers can hold snapshots indefinitely
     (6.6). Retained bytes reduce available capacity, are not flush
     candidates and are reported per tenant in `/admin/stats`.
3. **One shared query budget per server (implemented).** DataFusion
   reservations share 1 GiB by default, with the existing 512 MiB
   per-query cap. The historical 16 independent pools allowed 8 GiB;
   section 4.1 observed up to 140 MiB. See [query limits](query.md#4-resource-controls)
   for mandatory growth and the separate tenant scheduling decision.
4. **In-flight ingest budget at the transport (implemented, section 7.1).**
   One server-wide reservation budget for OTLP requests in flight, both
   transports and all signals; 503 + `Retry-After: 1` / `UNAVAILABLE` above
   it. Baseline peak: 15 MiB of bodies; unbounded in principle.
5. **Process budget.** Validate at startup that the pools sum to at most
   a configured process budget, with documented allocator headroom.
   Report live versus RSS on `/metrics`. Per-tenant token buckets
   (R-10) build on the per-tenant accounting of step 1.

### 7.1 The in-flight ingest budget (step 4)

Evidence: [`bench-results/2026-12-27-ingest-budget/`](../../bench-results/2026-12-27-ingest-budget/README.md).
Base: `7114fcd` (after #29).

**Ownership, at `7114fcd`.**

| Stage | OTLP/HTTP | OTLP/gRPC |
|---|---|---|
| Body buffered | axum's `Bytes` extractor, before the handler | tonic `Streaming`: the frame length is checked against `max_request_bytes`, then reserved in its `BytesMut`, before the handler |
| Decompressed | `decode_body` into a `Vec` (identity bodies copied) | tonic, into a second `BytesMut`, before the handler |
| Prost decode | handler | tonic (`ProstCodec`), before the handler; both buffers are dropped when `map_request_unary` returns |
| Arrow conversion, WAL encode | `Engine::ingest`, which holds the decoded request until the WAL commit | same |
| Handed to storage | memtable insert under `ingest_order` (memtable ledger); WAL payload at submit (`max_inflight_bytes`) | same |

**What the budget covers.** A `Charge` grows before each allocation it
claims and is dropped by whatever owns the memory:

| Transport | Reserved before allocating | Earlier, not covered |
|---|---|---|
| HTTP | the body buffer (its declared `Content-Length`, checked against `max_request_bytes`; or each capacity growth of a chunked body), the decompressed buffer (each growth), then the working set estimate before Prost decode | hyper's connection read buffers |
| gRPC | the working set estimate, when the handler starts: the decoded message it already holds, conversion and WAL copies | tonic's frame buffer, decompression buffer and Prost decode. All finish before the handler can run |

Authorization, content type and encoding are checked before any HTTP body
byte is read; the compressed body is freed (and its charge returned) once
decompressed; an identity body is decoded in place instead of copied.

**Working set estimate** (`ingest_budget::working_set`): the decoded request
plus the conversion peak plus the WAL re-encode and envelope copy (2x the
protobuf), which overlap; the decompressed buffer is freed before
conversion. Factors of the protobuf size, about 10% above the largest
measured: logs 9.5, spans 13.5, metrics 14.5, plus 256 KiB per request.
These are reserved bytes, not measured live memory. Measured working sets
(counting allocator, deterministic):

| Shape | Logs | Spans | Metrics |
|---|---|---|---|
| Workload (500, 496, 500 records) | 9.52x | 14.25x | 18.10x (small batch: the 256 KiB term covers it) |
| Collector-sized (about 8,192) | 8.55x | 11.99x | 13.02x |
| Adversarial (near-empty records) | **189.99x** | 22.29x | 22.08x |

Near-empty records are not bounded by the estimate. Only
`max_request_bytes` bounds them, as before.

**Handoff.** `Engine::ingest_handoff` runs the release under the
ingest-order lock right after the memtable insert has charged the batch, so
the two charges overlap for an instant and never leave a gap, and the same
Arrow buffers are never counted by both for longer. The engine now drops
the decoded request after encoding the WAL payload, before the WAL submit
and commit wait. Refusal, malformed input, no accepted rows, cancellation
and shutdown drop the charge with the request. Work that continues after
the caller disconnects keeps its charge until it releases the memory.

**Permanent versus temporary.** Startup refuses a budget below
`max_charge(max_request_bytes)` (the working set of a maximum-size metrics
request, at least twice the request size), so a request within the
per-request limit always fits alone and every budget refusal is temporary:
HTTP 503 + `Retry-After: 1`, gRPC `UNAVAILABLE`. A request above the
per-request limit is refused permanently as before (HTTP 413; gRPC
`OUT_OF_RANGE` from tonic).

**Default: 512 MiB** (or `max_charge(max_request_bytes)` if larger). One
maximum-size request needs 464.25 MiB at the default 32 MiB, so it must
fit. Baseline section 4.1 saw at most 15 MiB of in-flight bodies, about
140 MiB at these factors. In the evidence, ordinary ingestion reserved at
most 28 MiB. 64 Collector-sized requests started at the same instant
reserved 118-503 MiB, with one refusal in three bursts, while the peak live
heap above baseline was 205-262 MiB. Reserved bytes run ahead of live
memory because concurrent estimates add up even when their peaks do not
coincide.

**Tenants.** The budget has no per-tenant share: one tenant can occupy all
of it, and every other tenant is refused until those requests finish. The
memtable floors (section 6) still apply after the handoff.

**Not covered; the tradeoff.** Bounding gRPC before decoding means
replacing tonic's generated services with a handler that receives the raw
frame (a custom codec, with compression handled outside tonic), or a layer
that reads the 5-byte frame header before tonic buffers it. The header
gives the exact protobuf size only for uncompressed messages; for gzip
(the Collector default) the decompressed size is unknown until
decompressing. Left for review.

## 8. Implementation decisions

One configurable floor applies to all tenants, including on their first
request. Share and capacity refusals are retryable; only an accepted batch
larger than the entire limit requires splitting. Within each size tier,
prefer the largest **useful credit**, then the oldest memtable.
The one-pass progress guarantee requires sufficient unpinned credit.
