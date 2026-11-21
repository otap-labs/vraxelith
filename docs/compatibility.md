# Storage-format compatibility

How data directories written by one build behave under another, and the
evidence for it (PLAN step 4, RISKS R-30, PRODUCTION_READINESS Gate 4). The
reader rules themselves are in
[`operations.md`, "Table schema version"](operations.md#table-schema-version).

## Rules being tested

* A build opens a data directory whose table schema version equals its own
  `SCHEMA_VERSION` (currently 2).
* A directory of another version without segments is upgraded in place.
* A directory of another version with segments is refused with
  `IncompatibleSchema`, before recovery changes anything, so the directory is
  left byte-identical and the build that wrote it can still open it.
* WAL records written by an older converter version are refused the same way.

## Fixtures

Each fixture is a real data directory written by an older commit, plus the
rows that commit read back from it. They are produced by
[`scripts/compat.sh`](../scripts/compat.sh) with the generator
`crates/vraxelith-bench/examples/compat_fixture.rs`, compiled against that
commit, and committed under `crates/vraxelith-query/tests/fixtures/compat/`.

| Fixture | Written by | Table schema | WAL format | Contents |
|---|---|---|---|---|
| `v1-4f3fb7b` | `4f3fb7b` (last pushed commit before milestone 3B) | 1 | 1, no `SYNCED` | 3 segments (logs, spans, metrics) plus WAL-only records |
| `v2-aa1cc07` | `aa1cc07` (pushed `origin/main`, 2026-11-15) | 2 | 2, with `SYNCED` | Same layout |

Both hold the same synthetic data: 20 log records, 24 spans and 30 metric
points, about half in segments and half only in the WAL. The row dumps use
columns whose meaning is the same in both schema versions (`series_id` is
excluded: it was redefined in version 2); the v1 and v2 dumps are
identical.

No released versions exist yet, so the fixtures come from commits. Every
release that changes an on-disk format must add a fixture:
`scripts/compat.sh <tag> v<N>-<tag>`.

## Results (2026-11-21)

`scripts/compat.sh` builds each old commit in its own worktree and target
directory and runs both directions. The current build was `4011c35` plus the
uncommitted compatibility tooling.

| Old build | Current build opens the old database | Old build opens a current database |
|---|---|---|
| `4f3fb7b` (v1) | Refused: `IncompatibleSchema` ("holds segments with table schema version 1, but this build reads only version 2"). Directory byte-identical; the old build then reads exactly the same rows. | Refused: "WAL corruption ... unsupported WAL format version 2". Directory byte-identical. |
| `aa1cc07` (v2) | Opens (3 segments, 3 WAL records replayed); reads exactly the old build's rows. | Opens; reads exactly the rows the current build reads. |

Exact outputs: `NAME.rows.txt`, `NAME.current.txt` and `NAME.reverse.txt`
next to each fixture.

The current-side checks are also regression tests that need no old build
(`crates/vraxelith-query/tests/compat.rs`):

* `current_build_reads_a_schema_v2_database_written_by_aa1cc07`: same rows,
  clean `verify()`, then a flush of the replayed records, a reopen with
  nothing to replay, and the same rows again.
* `current_build_refuses_a_schema_v1_database_written_by_4f3fb7b`:
  `IncompatibleSchema`, directory byte-identical.
* `queries_are_the_generators`: the test's SQL equals the generator's.

Disabling the table-schema check makes the v1 test fail; the open is then
still refused, by the older-converter WAL check, with a different message.

## Decision: no migration code yet

* The only older format is pre-release schema version 1. A v1 -> v2
  migration cannot be lossless: v1 stored attribute values as text without
  their types, and `series_id` v2 needs those types.
* Refusal is clean and reversible: the v1 directory is untouched and the
  build that wrote it still reads it.
* So version-1 directories are not migrated: keep running the old build, or
  start the new build on an empty directory (operations.md). A migration is
  written when a released format must be carried forward; its fixture then
  proves it.

## Limits

* Fixtures come from two commits, not releases; Gate 10 (upgrade across two
  released versions) stays open.
* The pre-versioning build `4f3fb7b` refuses newer directories only because
  it rejects WAL segment format 2, and it reports that as "WAL corruption".
  Nothing in that build enforces a table schema version. Builds from
  `aa1cc07` on refuse other table schema versions explicitly
  (`data_directory_with_another_schema_version_is_refused`).
* Each fixture is small and synthetic; it covers every on-disk structure
  (manifest, Parquet segments, trace filters, WAL, `SYNCED`), not volume.
