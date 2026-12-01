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
| `v2-ceb07b3` | `ceb07b3` (last build with manifest format 1, 2026-11-24) | 2 | 2, `SYNCED` version 2 slots | Same layout |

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
| `4f3fb7b` (v1) | Refused: `IncompatibleSchema` ("holds segments with table schema version 1, but this build reads only version 2"). Directory byte-identical; the old build then reads exactly the same rows. | Refused: "WAL corruption ... unsupported WAL format version 2". Directory byte-identical. Since manifest format 2 (below): "manifest format 2 is newer than supported 1". |
| `aa1cc07` (v2) | Opens (3 segments, 3 WAL records replayed); reads exactly the old build's rows. | Opens; reads exactly the rows the current build reads. Since the WAL start record (below): refused, directory byte-identical. Since manifest format 2: refused by the manifest check first. |

Exact outputs: `NAME.rows.txt`, `NAME.current.txt` and `NAME.reverse.txt`
next to each fixture.

## WAL start record (2026-11-24, RISKS R-37)

The R-37 fix writes version 2 `wal/SYNCED` slots (magic `VRXSYNC2`, with the
start of the log). Rerun against `aa1cc07`, which writes version 1 slots:
`COMPAT_REUSE_OLD=1 COMPAT_KEEP_FIXTURE=1 scripts/compat.sh aa1cc07 v2-aa1cc07`
(the existing old build and the committed fixture; the current build was the
R-37 working tree).

| Direction | Result |
|---|---|
| Current build opens the `aa1cc07` database (version 1 slots) | Opens (3 segments, 3 WAL records replayed); reads exactly the old build's rows. The start is not recorded, so it adopts the first WAL segment and records it in a version 2 slot. A WAL prefix lost before this first open could not be detected. |
| `aa1cc07` opens a database written by the current build | **Refused**: "WAL corruption in <copy>/wal/SYNCED at offset 0: a written slot of the synced watermark is damaged; recovery cannot prove which acknowledged WAL records exist". Directory byte-identical. Downgrade requires restoring a backup taken before the upgrade. |

Before this change the reverse direction opened. Regression test without an
old build: `current_build_reads_a_schema_v2_database_written_by_aa1cc07` now
also checks that the first open writes a version 2 slot;
`version_1_watermark_adopts_its_first_segment_and_records_it`
(`vraxelith-wal`) covers adoption, including the undetectable earlier loss.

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

## Segment sort-key declaration (2026-11-30)

Metrics segments written before this date declare their Parquet `sorting_columns` by
top-level Arrow position. Read through the leaf schema, the declaration names
`(metric_name, is_monotonic, series_id)` instead of `(metric_name, series_id, timestamp)`.
Logs and spans are unaffected ([ADR-0003](adr/0003-segment-format-and-sort-keys.md)).

No migration was needed:
- the rows are correctly sorted;
- Vraxelith's reader ignores the declaration;
- compaction rewrites a file with the correct declaration.

`current_build_reads_a_schema_v2_database_written_by_aa1cc07` checks that the fixture's
metrics segment carries the old declaration and still reads exactly as written. It also
checks that segments the current build writes beside it declare the contract.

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

## Manifest format 2: WAL-required record (2026-11-24, RISKS R-37)

The manifest now records `wal_required` (envelope format 2), so a lost
`wal/` is refused instead of read as an empty WAL. `scripts/compat.sh`
gained two checks:
- 3b: an old database upgraded in place by the current build, then
  `wal/` removed (output `NAME.upgraded-nowal.txt`);
- 5: a current database with `wal/` removed, opened by the old build
  (`NAME.reverse-nowal.txt`).

A refused open must leave files and directories unchanged and create no
`wal/`. The new fixture `v2-ceb07b3` is a database written by the last
build with manifest format 1. Runs:
`COMPAT_REUSE_OLD=1 scripts/compat.sh ceb07b3 v2-ceb07b3` (writes the
fixture), then `COMPAT_REUSE_OLD=1 COMPAT_KEEP_FIXTURE=1` for `aa1cc07` and
`4f3fb7b`.

| Old build | Current build opens the old database | Upgraded copy, `wal/` removed | Old build opens a current database | ... with `wal/` removed |
|---|---|---|---|---|
| `ceb07b3` | Opens (3 segments, 3 WAL records replayed), same rows; publishes format 2 with `wal_required = true` | Both builds refuse; unchanged; no `wal/` created. Old: "manifest format 2 is newer than supported 1". Current: "... uses a WAL ..." | Refused ("manifest format 2 is newer than supported 1"), unchanged | Refused, unchanged, no `wal/` created |
| `aa1cc07` | Opens, same rows | Both refuse; unchanged; no `wal/` created | Refused (manifest format), unchanged | Refused, unchanged, no `wal/` created |
| `4f3fb7b` | Refused (`IncompatibleSchema`), unchanged | Not applicable (not opened) | Refused (manifest format), unchanged | Refused, unchanged, no `wal/` created |

A format 1 manifest is adopted on the first open. A `wal/` lost before that
open cannot be detected (`version_1_manifest_is_adopted_on_first_open`).
Regression test without an old build:
`current_build_adopts_a_manifest_format_1_database_written_by_ceb07b3`.
