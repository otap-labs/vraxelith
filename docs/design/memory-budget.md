# Process-wide memory budget and per-tenant admission

Milestone 4, PLAN step 13 (R-10, R-28). **Status: proposal for review.**
This change set adds evidence and this design; production behavior is
unchanged.

Evidence: [`bench-results/2026-12-05-memory-baseline/`](../../bench-results/2026-12-05-memory-baseline/README.md).
Base: `1a7eda9`.

Sections 1-3 come from reading the code at `1a7eda9`. Sections 4 onward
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

A memtable batch's columns are `Arc`-shared arrays. A query snapshot
clones the `RecordBatch`, sharing those arrays and their buffers.

**What happens at flush publication today:**
1. `memtable_bytes` drops by the memtable's accounted bytes.
2. The memtable is dropped.
3. If a snapshot still references the columns, the buffers stay
   allocated until the plan, and any results sliced from it, are dropped.

The bytes are then live but counted by nothing. Measured in sections 4.1
(real server) and 4.2 (isolated probe).

**Rule: one charge per allocation, shared by its holders, released by the
last one.**
- **Memtable entries.** A memtable entry carries a charge for its batch
  (`Arc<Charge>`), taken at admission.
- **Snapshots.** A snapshot clones the charge together with the batch.
- **Release.** Flush publication drops the memtable's clone. The bytes
  leave the budget when the last clone drops: immediately with no
  snapshot, or at the snapshot's release.
- **Slices and results.** A slice or projection of a charged batch
  carries the same charge; it is never charged again with
  `get_array_memory_size`, which would count the shared buffers twice.
  Result batches sliced from a snapshot keep the snapshot's charges
  until the response is written.
- **New allocations.** A flush's copies, a merge's batches and a query
  operator's state are new allocations, so they carry their own charges:
  the maintenance reservation and the query pool.
- **Disjoint charges.** A buffer is charged by the memtable ledger or by a
  reservation, never both. The memtable does not hold the flush's sorted
  copy, and the flush reservation does not include the memtable input.
  That is the existing split.

**How the ledger counts it.** The memtable budget would then count:
- accounted bytes of unflushed memtables, as today;
- bytes of flushed memtables while any snapshot or result still holds
  them, which nothing counts today.

Each buffer is counted once. This is step 2 of section 7; it is not part
of the first change. Section 4.1 measures how large these bytes get and
how long they live.

## 3. What the design must account for

| Component | Kind | Bounded today by | Planned bound |
|---|---|---|---|
| Unflushed memtable Arrow bytes | live | global memtable limit | per-tenant shares within it (first change) |
| Flushed memtable bytes still held by snapshots | live | nothing | the same ledger entry until the last holder drops (step 2) |
| Flush and merge preparation | reserved, checked at checkpoints | maintenance budget, flush reserve | unchanged; the flush reserve is never lent |
| Query operator state | reserved | 512 MiB per query, 16 queries | one process-wide query pool with a per-query cap (step 3) |
| In-flight ingest requests (body, decoded request, batch) | live | per-request size only | an in-flight byte budget at the transport (step 4) |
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

### 6.1 Rule

**Definitions:**
- `L` = `memtable_hard_limit_bytes`.
- `m_t` = tenant `t`'s accounted memtable bytes, active plus frozen, all
  signals. This is maintained with `mem_bytes` under the same state
  lock.
- `M` = the sum of `m_t` over all tenants.
- **Active tenants `A`:** tenants with `m_t > 0` or an admitted request
  within `tenant_active_window`.
- **Floor `g`** = `min(memtable_tenant_floor_bytes, L / |A|)`.
- **Unused floors held for others:**
  `H_t` = the sum of `max(0, g - m_u)` over every `u` in `A` other than
  `t`.

**Admission of `b` accounted bytes for tenant `t`.** Both checks are made
in the early check and again in the final check under `ingest_order`.
1. **Global:** `M + b <= L` (unchanged).
2. **Others' floors:** if `m_t + b > g`, also require `M + b + H_t <= L`.
   A tenant within its own floor is never refused for others' floors.

**Consequences:**
- **One tenant: unchanged.** `A` holds only that tenant, so `H_t = 0` and
  the rule is today's global check.
- **Two tenants with a floor of `L / 4` (256 MiB):** the steady tenant,
  at most 78 MiB in the baseline, would never be refused. The noisy
  tenant would be held to about `L - (256 MiB - m_steady)`, roughly
  800-830 MiB.
- **A newly active tenant** arriving while others already fill `L` waits
  at most one flush. Its activity reserves its floor from then on.
- **Progress for an empty tenant.** A tenant with `m_t = 0` is admitted
  whenever rule 1 holds. Rule 2 would hold it back only above its floor,
  and an empty tenant's first request is within it unless the batch
  alone exceeds `g`. The final rule should check rule 1 alone when
  `m_t = 0`, so a large single request can always make progress.

### 6.2 When the budget is exhausted

- **The refusal.** The request is refused before the WAL, as today:
  `ResourceExhausted`, retryable.
  - The message distinguishes "tenant `t` above its share while others
    hold unused floors" from "memtable budget full".
  - Nothing is written to the WAL or acknowledged.
  - The refusal is counted per reason. A per-tenant count goes to
    `/admin/stats`, not to Prometheus labels, which would have unbounded
    cardinality.
- **Pressure freezing (new).** On any refusal, the engine freezes the
  refused tenant's largest active memtable, if it holds at least
  `memtable_pressure_freeze_min_bytes`, and wakes the flush worker.
  - If the global limit refused a tenant within its floor, it freezes
    the largest active memtable of the tenant with the most bytes.
  - Freezing is the existing `Memtable::freeze`. Frozen memtables are
    flush-due, so the next flush pass writes them.
  - Freezing happens under the state lock that admission already uses
    for the final check.

### 6.3 How a flush still makes progress

1. **Admission never gates flushes.** A flush does not pass through
   ingest admission.
2. **The flush's memory is its own.** It reserves from the maintenance
   budget's flush reserve, which only flushes may take, one flush at a
   time (existing invariant). Merges are asked to abandon if a flush
   needs more. Ingest and queries cannot hold any part of it.
3. **Pressure makes data due.** Pressure freezing makes the refused
   bytes flushable, closing the stall of section 4.3. Without it, a
   tenant whose streams are each below `memtable_flush_bytes` could wait
   until `memtable_max_age`.
4. **Publication frees the room.** It subtracts the bytes from `m_t` and
   `M`.
   - Under step 2 (the ledger), bytes a snapshot still holds stay
     charged until the snapshot drops. That is bounded by the query
     timeout, 60 s, and in the baseline it was 1 s.
   - So step 2 can delay admission but cannot block flushes.

### 6.4 What clients observe

| Case | Today | After the change |
|---|---|---|
| Single tenant | 503 / `UNAVAILABLE` at the global limit | Unchanged |
| A tenant within its floor while another fills the budget | Refused (7-9% in the baseline) | Admitted |
| The tenant above its share | Refused only at the global limit | Refused earlier, at `L - H_t`: 503 + `Retry-After: 1` / `UNAVAILABLE`; message names the tenant share |
| Streams all below the per-stream threshold fill the budget | Refused until a memtable ages out (up to 5 min) | Refused until the frozen memtable is flushed (one flush) |
| Partial success, acknowledgement, WAL durability | - | Unchanged |

The extra freezing writes smaller segments under pressure, which means
more compaction work. That cost should be measured in the enforcement PR.

### 6.5 Configuration

| Key | Default | Meaning |
|---|---|---|
| `storage.memtable_tenant_floor_bytes` | `memtable_hard_limit_bytes / 4` | Floor per active tenant (capped at `L / |A|`). `0` disables floors |
| `storage.tenant_active_window` | `60s` | How long a tenant stays active after its last admitted request |
| `storage.memtable_pressure_freeze_min_bytes` | 1 MiB | Smallest active memtable that pressure freezing freezes |

### 6.6 Regression tests

Both tests go in `crates/vraxelith-storage/tests/admission.rs`. Both are
deterministic: no background workers and no sleeps.

**Test 1: `a_tenant_within_its_floor_is_admitted_while_another_fills_the_budget`.**
- **Setup.**
  - `L` = 64 MiB; `memtable_flush_bytes` = 64 MiB, so nothing becomes
    due by size.
  - Floor 16 MiB; tenants `noisy` and `steady`.
  - `steady` sends one request first, so it is active.
- **Steps.**
  1. `noisy` ingests 500-record logs requests until refused.
  2. `steady` ingests requests while its own accounted bytes plus the
     next batch stay at or below 16 MiB.
- **Pass:**
  - every `steady` request is admitted;
  - `noisy`'s accounted bytes at its first refusal are at most
    `L - (16 MiB - m_steady)`;
  - the refusal is `ResourceExhausted` and is retryable;
  - `wal_committed_seq` did not advance for refused requests;
  - after a reopen, exactly the admitted rows are present.
- **Today:** `steady`'s first request after `noisy` fills `L` is
  refused, so the test fails.

**Test 2: `a_refusal_makes_the_refused_tenants_data_flushable`.**
- **Setup.** `L` = 64 MiB, `memtable_flush_bytes` = 48 MiB. Two tenants
  each hold about 32 MiB, as in the probe of section 4.3.
- **Steps.**
  1. The next request is refused.
  2. `engine.flush(false)` runs: a non-forced pass, the one the
     background worker runs.
- **Pass:**
  - the flush writes at least one memtable;
  - a retry of the refused request is then admitted.
- **Today:** the pass writes nothing (0 flushes) and the retry is
  refused, so the test fails.

**Later, with step 2:**
`a_snapshot_keeps_flushed_memtable_bytes_charged_until_released`.
- Hold a snapshot across a flush.
- **Pass:** the memtable budget counts the memtable's bytes until the
  snapshot drops, then returns exactly those bytes. Live heap moves with
  them, as in section 4.2.

### 6.7 What the first change does not do

It does not:
- bound RSS;
- count snapshot-held bytes;
- bound query or in-flight ingest memory;
- add token buckets or rate limits per tenant.

Those are the next steps below.

## 7. Next steps, in order

1. **The first change** (section 6).
2. **Count-once ledger.** Memtable entries carry a shared charge, and
   snapshots and results hold it until they drop (section 2). Evidence:
   section 4.2 (deterministic). Server peak 128 MiB for 1 s; up to the
   60 s timeout in principle.
3. **One process-wide query pool.** One shared DataFusion pool, for
   example 1 GiB, with a per-query cap, instead of 16 separate 512 MiB
   pools (8 GiB in total today). Baseline peak: 140 MiB.
4. **In-flight ingest budget at the transport.** Count decompressed
   bodies, plus a decode factor, before decoding; refuse with 503 above
   the cap. Baseline peak: 15 MiB of bodies; unbounded in principle.
5. **Process budget.** Validate at startup that the pools sum to at most
   a configured process budget, with documented allocator headroom.
   Report live versus RSS on `/metrics`. Per-tenant token buckets
   (R-10) build on the per-tenant accounting of step 1.

## 8. Open questions for review

1. **Floor default.** Is `L / 4` the right floor default, or should
   floors be per-tenant configuration from the start?
2. **Activity window.** Is 60 s right? Too short and a quiet tenant
   loses its floor between batches; too long and departed tenants hold
   headroom.
3. **Which memtable pressure freezing picks.** It freezes the refused
   tenant's largest memtable. Should it prefer the oldest, which keeps
   WAL reclamation moving?
4. **Order of steps 1 and 2.** Should step 2 (the ledger) come first,
   so the memtable budget reflects snapshot-held bytes before shares are
   enforced on it? This baseline says it is smaller than the share
   problem.
