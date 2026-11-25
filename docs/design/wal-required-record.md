# WAL-required record (proposed, RISKS R-37 remaining case)

Status: **proposed, for design review; not implemented.** No on-disk format
change has been made.

## Problem

The WAL start record (`docs/design/wal-start-record.md`) lives in
`wal/SYNCED`. If the whole `wal/` directory is lost, it goes with it:
startup sees no `SYNCED` and no segment, reads that as an empty WAL, and
starts a new one at `manifest.max_seq + 1`. Acknowledged records that were
not yet flushed are gone, without an error.

Reproduced on `ceb07b3` (`tests/crash.rs`):

| Test | Fixture | Result today |
|---|---|---|
| `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused` (`#[ignore]` until fixed) | `sync = always`; 50 rows acknowledged (committed sequence covers them), not flushed (0 flushes, 0 segments); closed without flushing; `wal/` removed | Opens, replays 0 records: **0 of 50 rows** |
| `restored_backup_without_wal_opens_with_every_row` (control, passes) | `Engine::backup` of a database with flushed rows and rows only in the WAL; the backup has a `MANIFEST` and segments, and **no `wal/`**; a copy is opened as a data directory | Opens with every row, replays nothing; a new write then survives a restart |

Startup has to accept the second directory and refuse the first. Today they
look alike: a `MANIFEST`, no `wal/`.

## Why existing state is not enough

- `wal/SYNCED`, including the start base, is inside the directory that was
  lost.
- `manifest.max_seq` is greater than 0 in both directories; a backup carries
  the live database's value.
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

`wal_required: bool` in the manifest body (`serde(default)` = false; the
envelope `format_version` stays 1).

Meaning: this data directory has a WAL, and `wal/SYNCED` with a written slot
was durable when the flag was published. Startup must therefore find the
WAL.

### When it becomes durable

`Engine::open`, after `Wal::open` returns and before replay or serving. If
`wal_required` is false, it publishes the manifest with it set to true: the
usual store, `fsync` of `MANIFEST.tmp`, rename, directory `fsync`.

`Wal::open` returns only after the WAL is durable: the directory is created
and its parent synced; the segment is created through a temporary file,
rename and directory `fsync`; `SYNCED` is created the same way, and a slot
is written and `fdatasync`ed. So the flag never claims a WAL that might not
exist.

The first acknowledgement happens only after `Engine::open` returns, so the
flag is durable before any write is acknowledged. The cost is one manifest
publication on the first open of a fresh directory, a restored backup, or a
directory written by an older build; later opens find it set.

`Engine::backup` writes its snapshot with `wal_required = false`, because
the copy has no WAL.

### Startup rule

The check runs in the read-only preflight, before any file is changed. If
`wal_required` is true and the watermark is not `Exact` (`wal/SYNCED` is
missing, `wal/` is missing, or all zero), startup fails with `Corruption`:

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
- **Downgrade:** builds before `3483866` already refuse version 2 `SYNCED`
  slots. A build that reads them but predates this change ignores the
  unknown field (no `deny_unknown_fields`); if it rewrites the manifest, the
  flag is dropped and the next open by a newer build adopts again.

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

## Tests to add with the implementation

- Remove `#[ignore]` from the reproduction: two refused opens, byte-identical
  tree, `wal/` still absent.
- Keep the backup control. Add: the backup's manifest has
  `wal_required = false`; after the first open it is true; after one new
  write, removing `wal/` is refused.
- Crash between `Wal::open` and step 3 (failpoint before that publication):
  the next open succeeds and sets the flag.
- A manifest without the field (as written by `ceb07b3`) is adopted, and the
  flag is then set.
- A clean shutdown followed by removing `wal/`: refused (documented
  conservative case).
