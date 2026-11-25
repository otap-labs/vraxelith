# WAL-required record (RISKS R-37 remaining case)

Status: **implemented** (2026-11-24), after design review. The review
changed two things: the manifest envelope is versioned (format 2 requires
the field), and the claim about `max_seq` below was corrected.

## Problem

The WAL start record (`docs/design/wal-start-record.md`) lives in
`wal/SYNCED`. If the whole `wal/` directory is lost, it goes with it:
startup sees no `SYNCED` and no segment, reads that as an empty WAL, and
starts a new one at `manifest.max_seq + 1`. Acknowledged records that were
not yet flushed are gone, without an error.

Reproduced on `ceb07b3` (`tests/crash.rs`):

| Test | Fixture | Result before the fix |
|---|---|---|
| `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused` (now refused twice, files and directories unchanged, no replacement `wal/`) | `sync = always`; 50 rows acknowledged (committed sequence covers them), not flushed (0 flushes, 0 segments); closed without flushing; `wal/` removed | Opens, replays 0 records: **0 of 50 rows** |
| `restored_backup_without_wal_opens_with_every_row` (control, passes) | `Engine::backup` of a database with flushed rows and rows only in the WAL; the backup has a `MANIFEST` and segments, and **no `wal/`**; a copy is opened as a data directory | Opens with every row, replays nothing; a new write then survives a restart |

Startup has to accept the second directory and refuse the first. Today they
look alike: a `MANIFEST`, no `wal/`.

## Why existing state is not enough

- `wal/SYNCED`, including the start base, is inside the directory that was
  lost.
- `manifest.max_seq` cannot separate them. In the reproduction it is **0**
  (nothing was ever flushed), the same as in a fresh directory. A backup
  carries the live database's value, which is usually greater than 0, as is
  a live database's after its first flush. A directory with `max_seq = 0`
  may be fresh or may have lost its WAL; one with `max_seq > 0` may be a
  backup or a live database.
- Segments: a backup has them, and a live database may have none (the
  reproduction).
- A live database whose WAL holds nothing unflushed (after a clean shutdown)
  still has a `wal/` with an empty segment, so "the WAL has records" is not
  the distinction either.

What differs is whether this data directory uses a WAL. Only the manifest is
outside `wal/`, checksummed and atomically published, and written separately
for a backup (`Engine::backup` stores its own copy last).

## Proposal

### Record

`wal_required: bool` in the manifest body. The envelope `format_version`
is now 2:
- **format 2** must contain an explicit boolean `wal_required`; a missing
  or non-boolean value is a corruption error;
- **format 1** (written by `ceb07b3` and older builds) is still read, with
  `wal_required = false`, and is adopted on the first open;
- this build writes only format 2;
- the envelope's `format_version` lies outside the checksum. It must equal
  the checksummed body's `format_version` before any legacy default
  applies, and only formats 1 and 2 are accepted. Otherwise a format 2
  manifest relabelled as format 1 would drop the flag: found on `d73e118`,
  where startup recreated the WAL and opened with 0 of 40 acknowledged
  rows. A format 1 body may not contain `wal_required`.

Meaning: this data directory has a WAL, and `wal/SYNCED` with a written slot
was durable when the flag was published. Startup must therefore find the
WAL.

### When it becomes durable

`Engine::open`, after `Wal::open` returns and before replay or serving. If
`wal_required` is false, it publishes the manifest with it set to true: the
usual store, `fsync` of `MANIFEST.tmp`, rename, directory `fsync`.

- If this publication fails, the open fails.
- A pending table-schema upgrade is not persisted by this publication; it is
  still persisted only after WAL replay.

`Wal::open` returns only after the WAL is durable: the directory is created
and its parent synced; the segment is created through a temporary file,
rename and directory `fsync`; `SYNCED` is created the same way, and a slot
is written and `fdatasync`ed. So the flag never claims a WAL that might not
exist.

The first acknowledgement happens only after `Engine::open` returns, so the
flag is durable before any write is acknowledged. The cost is one manifest
publication on the first open of a fresh directory, a restored backup, or a
directory written by an older build; later opens find it set.

`Engine::backup` writes its copy of the manifest with
`wal_required = false`, because the copy has no WAL. The source manifest is
unchanged, and `backup()` returns exactly the manifest it wrote.

### Startup rule

The check runs in the read-only preflight, using the WAL state that
`vraxelith_wal::validate` reads, before any file is changed. Startup used to
create `segments/` before the preflight. It now creates it at the start of
the mutation phase, so a refused start changes neither files nor
directories.

If `wal_required` is true and the watermark is not `Exact` (`wal/` is
missing, `wal/SYNCED` is missing, or `SYNCED` is all zero), startup fails
with `Corruption`:

> wal/ (or wal/SYNCED) is missing, but MANIFEST records that this data
> directory uses a WAL; acknowledged records that were not flushed would be
> lost

Every file is left in place. Partial losses (some segments, or `SYNCED`
alone) are already refused by the existing rules: the start record, the
watermark checks, and F17.

## Crash and interruption walk-through

Fresh directory (steps 1, 2 and 4 exist today; step 3 is new):

1. store `MANIFEST` (`wal_required = false`);
2. `Wal::open` creates `wal/`, the first segment and `SYNCED`, and writes a
   slot;
3. publish `MANIFEST` with `wal_required = true`;
4. replay (nothing), then serve.

| Crash point | On disk | Next start |
|---|---|---|
| After 1, during or after 2 | `MANIFEST` (false), `wal/` partial or complete | The WAL is recovered or created as today; step 3 runs; nothing was ever acknowledged |
| During 3 | Old (false) or new (true) manifest; WAL durable (2 completed) | Either opens; with false, step 3 runs again |
| After 3 | `MANIFEST` (true), WAL | Opens; a lost `wal/` is refused from now on |

Restored backup (`MANIFEST` with false, segments, no `wal/`):

1. first open: step 2 creates the WAL, step 3 publishes true, then it
   serves;
2. the first new write is acknowledged only after that, so losing `wal/`
   after any write to the restored database is detected;
3. a crash before step 3 leaves false, and the next open repeats it, as in
   the table.

Interruptions:

- **Interrupted backup or restore copy:** `Engine::backup` writes the
  manifest last. A directory with segments but no `MANIFEST` is refused (the
  earlier R-37 fix), and a short segment file is refused by the size check.
  Neither needs this flag.
- **Restore copied over an old `wal/`:** an operator error. The backup's
  `MANIFEST` says false, so that WAL is replayed. It is out of scope here; a
  WAL identity (below) would catch it.

## Existing databases and backups

- **Existing manifests** have no field, which reads as false. The first open
  by the new build publishes true. A `wal/` lost before that open cannot be
  detected; this is the same limit as adopting a v1 `SYNCED` slot.
- **Existing backups** (no field) and new backups (false) open normally, and
  are marked on their first open.
- **Downgrade:** older builds refuse manifest format 2 ("manifest format 2
  is newer than supported 1"). They do so before touching the WAL, so they
  leave the directory unchanged and create no replacement `wal/`, even when
  `wal/` is gone. This was checked with `ceb07b3`, `aa1cc07` and `4f3fb7b`
  (`scripts/compat.sh`, `docs/compatibility.md`).

## Not covered

- **A `wal/` replaced by another database's WAL.** Detecting it needs an
  identity in both the manifest and `SYNCED`; it could extend this record
  later.
- **A deleted `wal/` that held nothing unflushed** (after a clean shutdown)
  is refused too. The manifest cannot know the WAL was empty, so this is a
  conservative availability cost. Operators must never delete `wal/`.
- **`MANIFEST` and `wal/` lost together, with no segments:** the directory
  is indistinguishable from a fresh one. Nothing outside those files records
  that a database existed.

## Alternatives considered

- **A marker file outside `wal/`** (for example `WAL_REQUIRED`): one more
  file that can be lost, needing its own missing-file rule. The manifest
  already has atomic publication and a backup-specific copy.
- **Setting the flag at the first acknowledgement:** this puts a manifest
  publication on the ingest path, with no benefit, since step 3 already
  precedes any acknowledgement.
- **Inferring it from `max_seq`, `version` or segments:** insufficient (see
  above).

## Tests

`crates/vraxelith-storage/tests/crash.rs`:
- the reproduction above (also removes the empty `segments/`, so a refused
  start must not create directories either);
- `restored_backup_without_wal_opens_with_every_row`: the backup's manifest
  is false and equal to what `backup()` returned; the source stays true;
  the restore sets true before serving; after one new acknowledged,
  unflushed write, removing the restored `wal/` is refused;
- `lost_wal_directory_after_clean_shutdown_is_refused` (the documented
  conservative case);
- `missing_or_zeroed_synced_with_a_required_wal_is_refused` (an empty WAL,
  where only the new rule applies);
- `interrupted_wal_required_publication_fails_the_open_and_recovers`
  (failpoints before and after the manifest rename);
- `wal_required_is_published_once` (no publication on later opens or
  ingests);
- `version_1_manifest_is_adopted_on_first_open`, including the documented
  undetectable loss before adoption.

Two refused attempts each, with files and directories compared.

Also:
- `manifest.rs` unit test: format 2 without the field, or with a string or
  null, is corrupt; format 1 reads as false.
- `crates/vraxelith-query/tests/compat.rs`:
  `current_build_adopts_a_manifest_format_1_database_written_by_ceb07b3`.

Mutation-checked: removing the refusal, creating `segments/` before the
preflight, skipping the publication, or leaving the backup copy true each
fails a test.
