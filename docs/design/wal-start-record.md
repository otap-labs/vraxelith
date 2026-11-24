# WAL start record (RISKS R-37)

Status: **implemented** (2026-11-24), after design review. The review changed
one rule: an empty last segment and `manifest.max_seq` alone never move the
start (see "Open-time mutations"). Summary in ADR-0002, "Start of the log".

## Problem

WAL recovery checks two things today: continuity between the segments that
survive, and the end of the log against the synced watermark (`wal/SYNCED`,
ADR-0002). Nothing durable records where the required log **begins**.
`Wal::remove_through` deletes a prefix of segments after flushes. At
startup, a prefix that reclamation deleted correctly looks the same as a
prefix that was lost. Recovery accepts the first surviving segment as the
start and silently drops the acknowledged records before it.

Reproduced from source before the fix (`tests/crash.rs`); both now refuse
startup with a corruption error and leave the files unchanged:

| Test | Fixture | Before the fix |
|---|---|---|
| `missing_first_wal_segment_with_unflushed_records_is_refused` | Reviewer's case: two acknowledged requests in WAL segments 1 and 2, nothing flushed, segment 1 removed (segment 2 and `SYNCED` intact) | Opens, replays 1 record: 100 of 200 rows |
| `missing_needed_wal_segment_below_manifest_max_seq_is_refused` | Two-stream fixture below, segment 2 removed | Opens, replays 0 records: 400 of 460 rows |
| `legitimately_reclaimed_wal_prefix_opens_with_every_row` | Two-stream fixture below, as the engine left it | Opens with every row (must stay so) |

Two-stream fixture: segment size 4 KiB, so each request gets its own WAL
segment.

| Seq | Stream | WAL segment | State |
|---|---|---|---|
| 1 | `a` (large) | 1 | flushed; segment 1 reclaimed by the engine |
| 2 | `b` (small) | 2 | never flushed, still needed |
| 3 | `a` (large) | 3 | flushed |

The manifest then holds `max_seq = 3`, `flushed_seq(a) = 3` and
`flushed_seq(b) = 0`.

## Why existing state is not enough

- **`manifest.max_seq`** is the highest sequence applied to any segment, not
  a bound below which nothing is needed. In the fixture it is 3 while seq 2
  is still needed. The rule "first surviving base <= `max_seq + 1`"
  accepts the directory with segment 2 removed (base 3 <= 4), losing seq 2.
- **Per-stream `flushed_seq`** cannot help either. A missing record's stream
  is unknown because the record is gone. The rule "every stream is flushed
  through the first surviving base - 1" refuses the legitimate directory:
  stream `b` has `flushed_seq = 0`, but segment 1 was reclaimed correctly.
- **Segment continuity** is checked only between survivors.

What is needed is the start of the required log, recorded by the component
that deletes it, before it deletes.

## Proposal

### Record

`start_base`: the base sequence of the first WAL segment that must exist.

It claims that every record with `seq < start_base` is no longer needed.
That record's rows are in segments referenced by a manifest made durable
before the claim (or were removed by retention). It also claims that the
segment named `start_base` existed when the claim was written.

### Where

The record is a new field in the synced-watermark slot. The slot moves to
format v2:

- magic `VRXSYNC2`;
- `start_base` (u64) at bytes 40..48;
- CRC32C of bytes 0..48 at 48..52.

The slot is 52 bytes, still inside its own 4 KiB block.

Why there:

- `SYNCED` already has two alternating slots, refusal of a damaged slot,
  and detection of a missing file whenever a format-2 segment holds data
  (failure scenario F17).
- Its writer thread already orders slot writes after data syncs.
- The field rides on every slot write, so the commit path gains no write
  or fsync.

Alternatives considered:

- **A `wal_start` field in the manifest, published before deletion.** It
  would work, but it adds a full manifest rewrite per reclamation
  (O(segments), R-13). It also splits the log's invariant across two
  files, and the WAL crate, which does the deleting, would depend on the
  engine publishing first.
- **A separate `wal/START` file.** A build without this change would
  reclaim without updating it. After a downgrade and re-upgrade the file
  would be stale and cause false refusals. It would also need its own
  missing-file rule.

### Reclamation protocol (`remove_through(checkpoint)`)

Precondition (unchanged): the engine computes `checkpoint` under
`ingest_order`, after the manifest containing every record `<= checkpoint`
was published. Publication fsyncs the segment, fsyncs `MANIFEST.tmp`,
renames it, and fsyncs the directory.

1. Victims are the leading segments whose successor base is
   `<= checkpoint + 1` (the current rule; the active segment is never a
   victim). If there are none, return. `new_start` is the base of the
   first kept segment.
2. The engine sends `Cmd::Reclaim(checkpoint)` to the WAL writer thread
   (`Wal::reclaim_through`, async; no engine lock is held while it waits).
   The writer computes the victims and `new_start`, writes the next slot
   (the last durable position plus `new_start`), and runs `fdatasync` on
   `SYNCED`. A request that would not advance the start is a no-op without
   a slot write.
3. The writer unlinks the victims.
4. The writer `fsync`s the `wal/` directory, then replies.

The start is durable before any unlink. Later slot writes carry the new
`start` from the writer's memory. If step 2 fails, nothing is unlinked; any
failure poisons the WAL and the engine becomes read-only.

### Recovery rule

`Wal::open` and the engine's read-only preflight both apply this rule,
before any mutation:

1. Read `SYNCED` with the current rules: missing, never written, or a
   damaged slot. Let `S` be the `start_base` of the slot in force. Require
   `S <= watermark.segment_base`.
2. Segments with `base < S` are leftovers of a reclamation that crashed
   between steps 2 and 4. Skip them in the continuity check and in replay.
   Delete them only after every check has passed.
3. The first remaining segment must have `base == S`. Otherwise fail with
   `WalError::Corruption`, naming the missing file
   `wal/<S as 20 digits>.wal` and the unreclaimed range `S ..= (next
   surviving base - 1)`, or `S ..= watermark.last_seq` if none survives.
4. Keep the existing checks: continuity from `S` onward, and the watermark
   at the end.

Move the `*.wal.tmp` cleanup in `Wal::open` after the checks. The engine
already runs WAL checks in its read-only preflight
(`check_wal_replayable`), so a refusal leaves the data directory
byte-identical, as in F19 and F26. The surviving segments, `SYNCED` and
`MANIFEST` are kept for inspection or restore.

## Crash walk-through

Reclamation:

| Crash point | On disk | Next start |
|---|---|---|
| Before step 2 (manifest already durable) | Old slot (`S`), all segments | Opens; flushed records are skipped by `flushed_seq`; the next flush reclaims again |
| During the slot write | Old slot intact; the new slot is either written or torn | With atomic sector writes (the R-02 assumption), old or new slot: see the rows above and below. Without them a torn slot is damaged, so startup is refused (existing R-02 availability cost; no loss) |
| After the slot write, before its `fdatasync` returns | Old or new slot | Old: as the first row. New: as the next row |
| After the `fdatasync`, before or during the unlinks, `wal/` not yet synced | New slot (`S'`), any subset of victims (unlink order is not durable before step 4) | Victims are below `S'`, so they are leftovers and are deleted. Segment `S'` exists, so startup opens |
| After step 4 | New slot, victims gone | Opens |

Open-time mutations:

- **Normal restart.** A new segment at `next_seq` follows the last segment
  that holds data. `S` is unchanged and the new base is contiguous. A crash
  after creating the segment leaves an empty segment that the next open
  reuses (as today).
- **`next_seq` beyond the end of the log** (`min_next_seq`, from
  `manifest.max_seq`, is larger than the next sequence the WAL would use).
  An empty last segment says nothing about earlier segments, and
  `manifest.max_seq` is not a bound below which nothing is needed (the
  two-stream fixture), so neither authorizes moving the start:
  - if any required segment still holds a record, startup is refused with
    a corruption error and no file changes. Moving the start could drop a
    needed record; continuing behind a gap would make the next start fail
    (the earlier code did that: the first start succeeded and created the
    gap). Under `wal_sync = always` this state cannot arise; with
    `interval`/`never` it can after an OS crash (R-32). Test:
    `manifest_max_seq_beyond_the_wal_does_not_move_its_start`;
  - if no required segment holds a record, nothing at or after the start is
    needed (everything below it was reclaimed by the engine), so the start
    moves to `next_seq`: write the slot `{start = next_seq, segment =
    next_seq, offset = header length, last_seq = next_seq - 1}` and
    `fdatasync` it, unlink the empty segments, create the new one. A crash
    after the slot write leaves the start segment missing while the
    watermark records no synced byte in it (it is the watermark's segment,
    offset = header length, `last_seq = S - 1`): it cannot have held an
    acknowledged record, and recovery recreates it. Test:
    `missing_empty_start_segment_is_recreated_only_if_nothing_was_synced_in_it`.
- **First open of a fresh WAL.** It creates segment `min_next_seq` and then
  writes the first slot with `start = min_next_seq`. A crash before the
  slot write leaves `SYNCED` never written and a segment without data,
  which is accepted as today; `S` is then the first segment.

## Existing data directories

- **v1 slot (`VRXSYNC1`, no start):** the start is unknown. Adopt the first
  surviving segment as `S` with a warning: "WAL start not recorded; a
  segment removed before this upgrade cannot be detected". The slot write
  that `Wal::open` already does records `S` in v2. This is the same
  guarantee as today for that first open, and the full guarantee after it.
- **Format-1 WAL without `SYNCED`:** adopt in the same way, inside the
  existing legacy path.
- **Reader and writer:** the reader accepts v1 and v2 slots; the writer
  writes only v2. A valid v1 slot with a higher counter than a v2 slot
  cannot be produced by this build, so it is corruption.
- **Downgrade:** a build without this change reads a `VRXSYNC2` slot as
  damaged and refuses to start. That is safe, and it matches format-2
  segments today. Document it in operations.md.

## Not covered

- **Loss of the whole `wal/` directory** (segments and `SYNCED`). It is
  still read as an empty WAL, and records above `manifest.max_seq` are
  lost silently. Detecting it needs a record outside `wal/`, for example
  in the manifest. Separate change.
- **Already refused today, and unchanged:** a deleted middle segment
  (continuity check), a truncated or deleted last segment (watermark), a
  deleted `SYNCED` while data exists (F17).
- **Deliberate rewriting of `SYNCED`.**

## Tests

- `crates/vraxelith-storage/tests/crash.rs`: the two reproductions above
  (no longer ignored; two refused opens, byte-identical tree, with
  `MANIFEST.tmp`, a WAL temp file and an orphan segment left in place in
  the two-stream case), the legitimate control (empty last segment, start
  unchanged across reopens), `manifest_max_seq_beyond_the_wal_does_not_move_its_start`,
  and `wal_reclamation_faults_are_fatal_and_lose_nothing` (failpoints
  `wal-watermark-sync`: nothing unlinked; `wal-reclaim-before-unlink`: start
  durable, nothing unlinked; `wal-reclaim-after-unlink`: part-way; every
  case read-only, then every row after restart).
- `crates/vraxelith-wal/tests/wal.rs`: `stale_and_equal_reclaim_requests_are_no_ops`
  (no slot write, no unlink), `rotation_after_reclaim_keeps_the_recorded_start`,
  `version_1_watermark_adopts_its_first_segment_and_records_it` (a prefix
  lost before adoption is not detected; after adoption it is),
  `min_next_seq_beyond_a_log_with_records_is_refused`,
  `missing_empty_start_segment_is_recreated_only_if_nothing_was_synced_in_it`.
- `crates/vraxelith-wal/src/watermark.rs` unit tests: version 1 slots read
  without a start and upgrade on write; a version 1 slot newer than a
  version 2 slot is corruption.
- Downgrade: the `aa1cc07` build refuses a directory written by this build
  (`docs/compatibility.md`).
