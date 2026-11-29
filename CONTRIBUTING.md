# Contributing to Vraxelith

Thank you for helping. Vraxelith is pre-release, and small, well-explained
changes are welcome: a clearer sentence, a missing test, or a fix to how
one OpenTelemetry field is stored. You do not need database experience to
start. This guide shows where things live, one fast test to run, and what
to include in a pull request.

If you have not run the server yet, do the
[README quick start](README.md#quick-start-store-and-query-one-log-record)
first. The walkthrough below follows the log record it sends.

## Contents

- [How one log record moves through the code](#how-one-log-record-moves-through-the-code)
- [Three places to start](#three-places-to-start)
- [Run one focused test](#run-one-focused-test)
- [Checks before a pull request](#checks-before-a-pull-request)
- [Describing your change in a pull request](#describing-your-change-in-a-pull-request)
- [Licence](#licence)

## How one log record moves through the code

1. **Server handler.** `POST /v1/logs` reaches `otlp_logs` in
   [`crates/vraxelith-server/src/http.rs`](crates/vraxelith-server/src/http.rs)
   (gRPC requests arrive in
   [`grpc.rs`](crates/vraxelith-server/src/grpc.rs)). `otlp_ingest` checks
   the API key, decompresses and decodes the protobuf, and calls
   `AppState::ingest` in [`state.rs`](crates/vraxelith-server/src/state.rs).
2. **Conversion.** `Engine::ingest` in
   [`crates/vraxelith-storage/src/engine.rs`](crates/vraxelith-storage/src/engine.rs)
   calls `convert_logs` in
   [`crates/vraxelith-model/src/convert.rs`](crates/vraxelith-model/src/convert.rs),
   which turns the OTLP records into rows of the `logs` table (columns in
   [`schema.rs`](crates/vraxelith-model/src/schema.rs)). Invalid records
   are rejected one by one and reported back as a partial success.
3. **Storage.** The engine appends the request to the write-ahead log
   ([`crates/vraxelith-wal`](crates/vraxelith-wal/src/lib.rs)), adds the rows
   to an in-memory table (a *memtable*), and replies only after the log is
   `fsync`ed. Later, the background flush worker (started by
   `run_maintenance`) writes memtables to Parquet files (`flush_memtable`,
   `write_segment`) and lists them in the manifest
   ([`manifest.rs`](crates/vraxelith-storage/src/manifest.rs)).
4. **Query visibility.** `POST /api/v1/query` reaches `query` in
   `http.rs`, which calls `QueryEngine::sql` in
   [`crates/vraxelith-query/src/lib.rs`](crates/vraxelith-query/src/lib.rs).
   For each table, `TelemetryTable::scan` takes `Engine::snapshot`:
   memtable rows that are already durable, plus the Parquet files. That is
   why the quick-start record can be queried as soon as it is
   acknowledged, before any flush.

Diagrams of the same paths:
[write path](docs/architecture.md#4-write-path) and
[read path](docs/architecture.md#5-read-path).

## Three places to start

### Improve the documentation

- **Where:** [`README.md`](README.md), this file,
  [`docs/operations.md`](docs/operations.md),
  [`docs/architecture.md`](docs/architecture.md),
  [`docs/benchmarks.md`](docs/benchmarks.md), and the design notes in
  [`docs/design/`](docs/design/).
- **Good first changes:** a step that did not work for you, an unexplained
  term, a broken link, or a statement that no longer matches the code.
- **Check:** run every command you add or change, from a clean clone if it
  is part of the quick start, and paste the real output. Check that
  relative links resolve. Numbers about performance must match the report
  in [`bench-results/`](bench-results/) that they come from.

### Change how an OTLP record is converted

- **Where:**
  [`crates/vraxelith-model/src/convert.rs`](crates/vraxelith-model/src/convert.rs)
  (OTLP to rows),
  [`schema.rs`](crates/vraxelith-model/src/schema.rs) (columns), and
  [`anyvalue.rs`](crates/vraxelith-model/src/anyvalue.rs) (typed attribute
  values).
- **Read first:** what each OTLP field becomes, in
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md)
  and [`docs/design/data-model.md`](docs/design/data-model.md); and
  "Deterministic conversion" and "A column" in
  [`docs/developer-guide.md`](docs/developer-guide.md). A change to the rows
  produced for the same input needs a `CONVERTER_VERSION` bump.
- **Check:** `cargo test -p vraxelith-model --test convert` (tests in
  [`crates/vraxelith-model/tests/convert.rs`](crates/vraxelith-model/tests/convert.rs)),
  then `cargo test -p vraxelith-storage --test fidelity` for the round trip
  through storage.

### Investigate storage or query behaviour

- **Where:**
  [`crates/vraxelith-storage/src/engine.rs`](crates/vraxelith-storage/src/engine.rs)
  (ingest, snapshots, flush, compaction, recovery),
  [`segment.rs`](crates/vraxelith-storage/src/segment.rs) (Parquet files),
  [`manifest.rs`](crates/vraxelith-storage/src/manifest.rs), and
  [`crates/vraxelith-query/src/`](crates/vraxelith-query/src/lib.rs) (SQL,
  pruning, limits).
- **Read first:** the
  [invariants](docs/developer-guide.md#invariants-to-preserve-read-before-changing-storage-code)
  in the developer guide, then
  [`docs/design/storage-engine.md`](docs/design/storage-engine.md) and
  [`docs/design/query.md`](docs/design/query.md). Known open problems are
  in [`RISKS.md`](RISKS.md).
- **Check:**
  `cargo test -p vraxelith-query --test query sql_over_memtable_and_segments`
  queries data that is partly in memory and partly in Parquet files. For
  durability changes, also run the crash tests:
  `cargo test -p vraxelith-storage --test crash` and
  `cargo test -p vraxelith-server --test kill9`.

## Run one focused test

This test converts a small OTLP logs request and checks the timestamp
fallbacks and the rejection of invalid records. It is the conversion step
of the walkthrough above.

```bash
source scripts/env.sh
cargo test -p vraxelith-model --test convert log_timestamp_fallbacks_and_rejections
```

The first run compiles the dependencies (about 1.5 minutes on 16 vCPUs);
later runs take seconds. Expected output ends with:

```text
running 1 test
test log_timestamp_fallbacks_and_rejections ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out; finished in 0.00s
```

Check for `running 1 test`. The name is a filter: a misspelled name still
"passes", with `running 0 tests`. To change the behaviour, edit
`convert_logs` in `crates/vraxelith-model/src/convert.rs` and run the test
again.

## Checks before a pull request

There is no CI workflow in the repository yet, so run these locally from
the repository root:

```bash
source scripts/env.sh
cargo fmt --all -- --check              # formatting; `cargo fmt --all` fixes it
cargo clippy --workspace --all-targets  # lints
cargo test --workspace                  # every test, including fault injection and kill -9
```

`cargo test --workspace` took about 10 minutes on 16 vCPUs, including
compiling the tests. More targeted commands are in
[`docs/developer-guide.md`](docs/developer-guide.md#building-and-testing).

## Describing your change in a pull request

Keep the description short and concrete:

- **What changed and why.** For a behaviour change, state the behaviour
  before and after, with a small input that shows the difference, such as
  one OTLP record and the row it produces.
- **Evidence.** Name the test that fails without your change and passes
  with it, and list the commands you ran with their results. For
  documentation, say which commands you ran and on what system.
- **Compatibility.** Say whether stored data or the write-ahead log change
  (`CONVERTER_VERSION`, `SCHEMA_VERSION`, file formats; see
  [Formats and versions](docs/developer-guide.md#formats-and-versions)).
- **Documentation.** Update the docs that describe the behaviour you
  changed, and link a related risk in [`RISKS.md`](RISKS.md) if there is
  one.

Commit subjects start with the area, as in the history: `storage: ...`,
`server: ...`, `docs: ...`, `bench: ...`.

Most changes need no benchmark. Long benchmarks are for changes whose
performance needs measuring, such as flush, compaction, memory, or ingest
throughput. Those follow the pattern in [`bench-results/`](bench-results/):
write the question and pass/fail criteria before any run, keep every run,
and report the result against those criteria. The
[benchmark guide](docs/benchmarks.md#from-a-headline-to-the-evidence) shows
one example from start to finish.

## Licence

Unless you explicitly state otherwise, any contribution you submit for
inclusion in this project is licensed under
[Apache-2.0](LICENSE), without additional terms or conditions.
