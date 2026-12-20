# Shared query reservations: overlapping hash joins

The parent is `86a2ab0` (after #28). This is a deterministic overlap
fixture, **not** a throughput benchmark or evidence of tenant fairness.
The tests use smaller limits than the server defaults to isolate contention.

## Baseline

Two `QueryEngine::session` calls used to create independent DataFusion
`FairSpillPool`s. The same held `MemoryConsumer` test on the parent granted
6,291,456 bytes twice (each below the 8 MiB individual limit) against a
proposed 10 MiB aggregate. The candidate refuses the second 6 MiB grant
without changing either balance, accepts the remaining 4 MiB exactly, and
releases grants even after their sessions go away. A separate barrier race
grants only one of two simultaneous 6 MiB requests.

## Real operator overlap

Run the isolated test binary (debug workspace profile, Linux x86-64,
Rust 1.95.0, DataFusion 55.2.0):

```sh
source scripts/env.sh
cargo test --locked -p vraxelith-query --test overlap -- --nocapture
```

The [fixture](../../crates/vraxelith-query/tests/overlap.rs) ingests one
500-row logs batch for each tenant. One partition, 128-row output batches,
8 MiB per query and 64 KiB shared. Poll the following query on two separate
`noisy` sessions to the first output and keep **both streams** alive. Then
start the same query for `quiet`:

```sql
SELECT a.body, b.body AS other FROM logs a
JOIN logs b ON a.severity_number = b.severity_number
```

On the parent, omit `shared_memory_limit_bytes` and the new `memory()`
assertions. Poll and hold all three streams in order (`noisy`, `noisy`,
`quiet`), then sum `ctx.task_ctx().memory_pool().reserved()` across the
three contexts. The parent failed `sum <= 65536`. On the candidate the
third query goes through `QueryEngine::sql` and fails before returning
any rows. The two checkpoints are intentionally different: third stream
held on the parent, third query refused on the candidate.

| Bytes unless noted | Parent | Candidate |
|---|---:|---:|
| Per-stream reservations at checkpoint | 30,780 + 30,780 + 30,780 | 30,780 + 30,780 |
| Sum at checkpoint | 92,340 | 61,560 |
| Shared pool high-water mark | no shared counter | 61,560 |
| Storage charge for both inputs | 425,874 | 425,874 |
| One isolated snapshot's live heap increment | 15,997 | 15,997 |
| Process live Rust heap at checkpoint | 2,008,649 | 1,889,891 |
| Observed peak live Rust heap through checkpoint | 2,069,850 | 2,062,459 |
| `quiet` outcome | first 128 rows returned | `Resources exhausted: shared query memory limit (65536 bytes) exceeded` |

These measurements are from `f0fb3cb`. The review follow-up classifies
the same quiet-tenant refusal as temporary shared contention (HTTP 429,
`Retry-After: 1`), not a query that cannot fit alone (HTTP 400).

The candidate reported **zero forced overruns** in this case. Its peak
is recorded at grants, not sampled. The parent sum is an observed overlap,
not a high-water counter. The test's counting allocator tracks requested
live bytes across threads, resetting the peak just before the first join.
The snapshot increment is measured separately around `Engine::snapshot`
before starting the joins. These are individual observations, not stable
assertions or an RSS measurement. Heap includes runtime, test and planning
allocations; input buffers stay charged by storage and snapshot metadata
is extra. Operator reservations can estimate buffered inputs and are not
additive with these live byte counts. A plain projected scan is tested
separately to create no new reservation for the shared Arrow input.

While both joins were held, a third tenant ingested 2,000 rows and a
non-forced flush published its size-due memtable. Cancelling one join
released its reservation; `quiet` succeeded alongside the remaining join.
Dropping both returned the pool to zero. An independent result-limit
failure after reserving also returned to zero before the next query.

**Scope.** The checks bound fallible grants. A separate mandatory-growth
test records 110 bytes against 100 (90 granted, 20 force-reported) and
blocks more grants until release. A real nested-loop fallback tests that
the server query path stops rather than returning partial results. See
[ownership and limitations](../../docs/design/query.md#41-reservation-ownership-and-lifetime).
The quiet tenant has no guaranteed headroom: granting it some would require
a scheduling or reservation policy beyond an aggregate pool.
