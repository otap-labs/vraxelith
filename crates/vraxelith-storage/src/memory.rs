//! Maintenance memory budget (docs/design/concurrent-flush-compaction.md,
//! section 7): flush and merge preparation share one byte budget,
//! `EngineConfig::maintenance_memory_bytes`, with a part only flushes may
//! take (`EngineConfig::flush_reserve_bytes`).
//!
//! - A **reservation** is a claim taken before allocating, from exact
//!   quantities or estimates. The sum of reservations never exceeds the
//!   budget: two semaphores (the flush reserve and the shared rest) refuse
//!   the excess.
//! - A **measured allocation** is what an operation holds as far as it can
//!   be observed (Arrow buffer sizes, the Parquet writer's in-progress
//!   size, vector capacities), sampled at checkpoints. Between checkpoints
//!   it can exceed the reservation; the excess at a checkpoint is recorded
//!   as an overshoot. Nothing here bounds live heap between checkpoints or
//!   RSS (R-28).
//!
//! Flushes take memory from the reserve first and wait for it (only one
//! flush runs, so the reserve is free). An oversized flush takes the excess
//! from the shared part; if a merge holds it, merges are asked to abandon
//! (`flush_waiting`). A flush that needs more than the whole budget takes
//! all of it (exclusive mode). Merges never wait: they take memory from the
//! shared part only, or are deferred; at their checkpoints they top up or
//! abandon.
//!
//! Reservations are owned values: whoever holds one (an async task or a
//! blocking worker) releases it by dropping it, so a blocking worker that
//! outlives its async caller keeps its memory reserved until it finishes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use vraxelith_model::Signal;

use crate::error::{Error, Result};

/// Semaphore permits are KiB: `acquire_many` takes a `u32`.
const UNIT: u64 = 1024;
/// The smallest merge batch (rows per decoded input batch, per output batch
/// and per Parquet row group).
pub(crate) const MIN_MERGE_BATCH_ROWS: usize = 4 * 1024;
/// Arrow bytes per row assumed for a signal before any merge of it has been
/// measured.
pub(crate) const DEFAULT_BYTES_PER_ROW: u64 = 1024;
/// Estimated bytes per row of a converted sort key (`arrow::row`).
const KEY_BYTES_PER_ROW: u64 = 64;
/// Estimated bytes per distinct trace id to build a trace filter
/// (`BinaryFuse8` construction arrays plus the serialized filter).
pub(crate) const FILTER_BYTES_PER_TRACE: u64 = 32;

fn units(bytes: u64) -> u64 {
    bytes.div_ceil(UNIT)
}

/// Estimated flush preparation for a memtable of `bytes` accounted bytes:
/// three copies (concatenation, partition split, sorted copy) and the
/// Parquet writer's buffers (at most one more copy). Accounted bytes run
/// below real allocations (R-28); checkpoints measure the copies.
pub(crate) fn flush_estimate(memtable_bytes: u64) -> u64 {
    memtable_bytes.saturating_mul(4)
}

/// Estimated decoded-phase memory of a merge of inputs with `rows` rows
/// each, with `batch_rows`-row batches at `bytes_per_row` Arrow bytes per
/// row: each input's current batch (at most its rows) plus one more (a
/// cursor's finished batch, written out before its replacement is decoded;
/// `stream_merge` never holds more than one batch per input), the output
/// batch and the Parquet writer's in-progress row group (row groups hold
/// `batch_rows` rows; at most all rows), sort keys and interleave indices.
pub(crate) fn merge_decoded_estimate(rows: &[u64], batch_rows: usize, bytes_per_row: u64) -> u64 {
    let b = batch_rows as u64;
    let current = rows.iter().map(|&r| r.min(b));
    let held = current.clone().sum::<u64>() + current.max().unwrap_or(0);
    let out = rows.iter().sum::<u64>().min(b);
    let rows_held = held + 2 * out;
    rows_held
        .saturating_mul(bytes_per_row)
        .saturating_add(held * KEY_BYTES_PER_ROW + out * 16)
}

#[derive(Default)]
struct Counters {
    peak_units: AtomicU64,
    measured_peak: AtomicU64,
    flush_oversized: AtomicU64,
    flush_exclusive: AtomicU64,
    flush_overshoots: AtomicU64,
    flush_overshoot_max: AtomicU64,
    merge_abandons: AtomicU64,
    merge_flush_abandons: AtomicU64,
    merge_deferred: AtomicU64,
    merge_overshoots: AtomicU64,
    merge_overshoot_max: AtomicU64,
    merge_overshoots_above_output_batch: AtomicU64,
}

/// A snapshot of the budget and its counters (`EngineStats`).
#[derive(Debug, Clone, Default)]
pub(crate) struct MemoryStats {
    pub budget_bytes: u64,
    pub flush_reserve_bytes: u64,
    pub reserved_bytes: u64,
    pub reserved_peak_bytes: u64,
    pub measured_peak_bytes: u64,
    pub flush_oversized: u64,
    pub flush_exclusive: u64,
    pub flush_overshoots: u64,
    pub flush_overshoot_max_bytes: u64,
    pub merge_abandons: u64,
    pub merge_flush_abandons: u64,
    pub merge_deferred: u64,
    pub merge_overshoots: u64,
    pub merge_overshoot_max_bytes: u64,
    pub merge_overshoots_above_output_batch: u64,
}

pub(crate) struct MaintenanceMemory {
    /// The flush reserve: only flushes take from it.
    reserve: Arc<Semaphore>,
    /// The rest of the budget: merges, and flushes beyond the reserve.
    shared: Arc<Semaphore>,
    reserve_units: u64,
    shared_units: u64,
    /// Flushes waiting for shared memory. While nonzero no merge starts, and
    /// running merges abandon at their next abandon point.
    flush_waiting: AtomicUsize,
    /// Per signal: the largest Arrow bytes per row measured in the most
    /// recent completed merge (0: none yet). Only a hint for sizing a
    /// merge's first attempt: it never makes a group unfit.
    bytes_per_row: [AtomicU64; 3],
    c: Counters,
}

fn signal_index(s: Signal) -> usize {
    match s {
        Signal::Logs => 0,
        Signal::Traces => 1,
        Signal::Metrics => 2,
    }
}

impl MaintenanceMemory {
    /// `budget` and `flush_reserve` as validated by `EngineConfig::validate`.
    pub(crate) fn new(budget: u64, flush_reserve: u64) -> Arc<Self> {
        let budget_units = budget / UNIT;
        let reserve_units = units(flush_reserve).min(budget_units);
        let shared_units = budget_units - reserve_units;
        Arc::new(Self {
            reserve: Arc::new(Semaphore::new(reserve_units as usize)),
            shared: Arc::new(Semaphore::new(shared_units as usize)),
            reserve_units,
            shared_units,
            flush_waiting: AtomicUsize::new(0),
            bytes_per_row: Default::default(),
            c: Counters::default(),
        })
    }

    /// The most a merge may hold: the budget minus the flush reserve.
    pub(crate) fn merge_share_bytes(&self) -> u64 {
        self.shared_units * UNIT
    }

    fn reserved_units(&self) -> u64 {
        let held = |s: &Semaphore, total: u64| total.saturating_sub(s.available_permits() as u64);
        held(&self.reserve, self.reserve_units) + held(&self.shared, self.shared_units)
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reserved_units() * UNIT
    }

    fn note_peak(&self) {
        self.c
            .peak_units
            .fetch_max(self.reserved_units(), Ordering::Relaxed);
    }

    fn note_measured(&self, bytes: u64) {
        self.c.measured_peak.fetch_max(bytes, Ordering::Relaxed);
    }

    pub(crate) fn flush_waiting(&self) -> bool {
        self.flush_waiting.load(Ordering::Acquire) > 0
    }

    /// Arrow bytes per row to assume for a merge of `signal`.
    pub(crate) fn bytes_per_row(&self, signal: Signal) -> u64 {
        match self.bytes_per_row[signal_index(signal)].load(Ordering::Relaxed) {
            0 => DEFAULT_BYTES_PER_ROW,
            v => v,
        }
    }

    pub(crate) fn set_bytes_per_row(&self, signal: Signal, v: u64) {
        if v > 0 {
            self.bytes_per_row[signal_index(signal)].store(v, Ordering::Relaxed);
        }
    }

    pub(crate) fn note_merge_deferred(&self) {
        self.c.merge_deferred.fetch_add(1, Ordering::Relaxed);
    }

    /// Reserve `bytes` for a flush's preparation. Within the reserve this
    /// never waits for a merge. Beyond it (oversized), the excess comes from
    /// the shared part; if that is held, merges are asked to abandon and the
    /// flush waits for them. Beyond the whole budget (exclusive mode), the
    /// flush takes all of it and the excess is recorded as overshoot.
    pub(crate) async fn reserve_flush(self: &Arc<Self>, bytes: u64) -> Reservation {
        let need = units(bytes);
        let reserve = acquire(&self.reserve, need.min(self.reserve_units)).await;
        let mut r = Reservation {
            mem: self.clone(),
            reserve: Some(reserve),
            shared: None,
        };
        if need > self.reserve_units {
            self.c.flush_oversized.fetch_add(1, Ordering::Relaxed);
            let extra = (need - self.reserve_units).min(self.shared_units);
            if need > self.reserve_units + self.shared_units {
                let over = (need - self.reserve_units - self.shared_units) * UNIT;
                self.c.flush_exclusive.fetch_add(1, Ordering::Relaxed);
                self.c.flush_overshoots.fetch_add(1, Ordering::Relaxed);
                self.c
                    .flush_overshoot_max
                    .fetch_max(over, Ordering::Relaxed);
                tracing::warn!(
                    needed_bytes = bytes,
                    budget_bytes = (self.reserve_units + self.shared_units) * UNIT,
                    "flush needs more than the maintenance memory budget; running it alone"
                );
            }
            let shared = match try_acquire(&self.shared, extra) {
                Some(p) => p,
                None => {
                    let _waiting = Waiting::new(&self.flush_waiting);
                    acquire(&self.shared, extra).await
                }
            };
            r.shared = Some(shared);
        }
        self.note_peak();
        r
    }

    /// Reserve `bytes` for a merge from the shared part, without waiting.
    /// `None` if a flush is waiting for memory or the bytes are not free now.
    pub(crate) fn try_reserve_merge(self: &Arc<Self>, bytes: u64) -> Option<Reservation> {
        if self.flush_waiting() {
            return None;
        }
        let p = try_acquire(&self.shared, units(bytes))?;
        self.note_peak();
        Some(Reservation {
            mem: self.clone(),
            reserve: None,
            shared: Some(p),
        })
    }

    pub(crate) fn stats(&self) -> MemoryStats {
        let c = &self.c;
        let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
        MemoryStats {
            budget_bytes: (self.reserve_units + self.shared_units) * UNIT,
            flush_reserve_bytes: self.reserve_units * UNIT,
            reserved_bytes: self.reserved_bytes(),
            reserved_peak_bytes: l(&c.peak_units) * UNIT,
            measured_peak_bytes: l(&c.measured_peak),
            flush_oversized: l(&c.flush_oversized),
            flush_exclusive: l(&c.flush_exclusive),
            flush_overshoots: l(&c.flush_overshoots),
            flush_overshoot_max_bytes: l(&c.flush_overshoot_max),
            merge_abandons: l(&c.merge_abandons),
            merge_flush_abandons: l(&c.merge_flush_abandons),
            merge_deferred: l(&c.merge_deferred),
            merge_overshoots: l(&c.merge_overshoots),
            merge_overshoot_max_bytes: l(&c.merge_overshoot_max),
            merge_overshoots_above_output_batch: l(&c.merge_overshoots_above_output_batch),
        }
    }
}

async fn acquire(s: &Arc<Semaphore>, units: u64) -> OwnedSemaphorePermit {
    // `units` is at most the semaphore's size, which validation keeps below
    // `u32::MAX`; the semaphore is never closed.
    s.clone()
        .acquire_many_owned(units as u32)
        .await
        .expect("maintenance memory semaphore is never closed")
}

fn try_acquire(s: &Arc<Semaphore>, units: u64) -> Option<OwnedSemaphorePermit> {
    s.clone()
        .try_acquire_many_owned(u32::try_from(units).ok()?)
        .ok()
}

/// Counts a waiting flush for as long as it waits (also if its future is
/// dropped).
struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(n: &'a AtomicUsize) -> Self {
        n.fetch_add(1, Ordering::AcqRel);
        Self(n)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Reserved bytes, released when dropped.
pub(crate) struct Reservation {
    mem: Arc<MaintenanceMemory>,
    reserve: Option<OwnedSemaphorePermit>,
    shared: Option<OwnedSemaphorePermit>,
}

impl Reservation {
    pub(crate) fn bytes(&self) -> u64 {
        let n = |p: &Option<OwnedSemaphorePermit>| p.as_ref().map_or(0, |p| p.num_permits() as u64);
        (n(&self.reserve) + n(&self.shared)) * UNIT
    }

    /// Take `bytes` more from the shared part, without waiting.
    fn try_grow(&mut self, bytes: u64) -> bool {
        let n = units(bytes);
        if n == 0 {
            return true;
        }
        let Some(p) = try_acquire(&self.mem.shared, n) else {
            return false;
        };
        match &mut self.shared {
            Some(s) => s.merge(p),
            None => self.shared = Some(p),
        }
        self.mem.note_peak();
        true
    }

    /// A flush checkpoint: `measured` bytes are allocated now. An excess
    /// over the reservation is recorded as overshoot and topped up from the
    /// shared part if free; a flush cannot abandon (its rows exist only in
    /// memory and the WAL), so it continues either way.
    pub(crate) fn flush_checkpoint(&mut self, measured: u64) {
        self.mem.note_measured(measured);
        let held = self.bytes();
        if measured > held {
            let c = &self.mem.c;
            c.flush_overshoots.fetch_add(1, Ordering::Relaxed);
            c.flush_overshoot_max
                .fetch_max(measured - held, Ordering::Relaxed);
            let _ = self.try_grow(measured - held);
        }
    }
}

/// What a merge's memory is counted for.
#[derive(Clone, Copy)]
pub(crate) enum Part {
    /// Compressed input files, held whole for the CRC check (exact).
    Inputs = 0,
    /// Decoded input batches, output batch, writer, sort keys, indices:
    /// estimated before decoding, measured at each output batch.
    Decoded = 1,
    /// Pending trace-id hashes (exact: capacity x 8).
    Hashes = 2,
    /// Trace-filter construction (estimated).
    Filter = 3,
}

/// Why a merge gave up before publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Abandon {
    /// It needed `needed` bytes in total and could not reserve them.
    Memory { needed: u64 },
    /// A flush is waiting for memory.
    FlushPriority,
}

/// A merge's reservation and what it is counted for. Every `set` and
/// `checkpoint` is an abandon point.
pub(crate) struct MergeMemory {
    res: Reservation,
    parts: [u64; 4],
    pub(crate) abandoned: Option<Abandon>,
    /// This merge's own bytes per row known before it reads (from an
    /// earlier attempt on the same group), used with its footers.
    pub(crate) bytes_per_row_floor: u64,
    /// Bytes per row from this merge's input footers (uncompressed sizes,
    /// parsed after the CRC check).
    pub(crate) footer_bytes_per_row: u64,
    /// Largest Arrow bytes per row of the output measured so far, each
    /// measurement over at least one output batch's worth of rows.
    pub(crate) measured_bytes_per_row: u64,
}

impl MergeMemory {
    pub(crate) fn new(
        res: Reservation,
        input_bytes: u64,
        decoded_estimate: u64,
        bytes_per_row_floor: u64,
    ) -> Self {
        let mut parts = [0; 4];
        parts[Part::Inputs as usize] = input_bytes;
        parts[Part::Decoded as usize] = decoded_estimate;
        Self {
            res,
            parts,
            abandoned: None,
            bytes_per_row_floor,
            footer_bytes_per_row: 0,
            measured_bytes_per_row: 0,
        }
    }

    /// `part` now needs `bytes`. Takes any excess over the reservation from
    /// the shared part, or abandons.
    pub(crate) fn set(&mut self, part: Part, bytes: u64) -> Result<()> {
        self.parts[part as usize] = bytes;
        if self.res.mem.flush_waiting() {
            return self.abandon(Abandon::FlushPriority);
        }
        let need: u64 = self.parts.iter().sum();
        let held = self.res.bytes();
        if need > held && !self.res.try_grow(need - held) {
            return self.abandon(Abandon::Memory { needed: need });
        }
        Ok(())
    }

    /// Checkpoint after an output batch: `decoded` bytes measured for the
    /// decoded part, of which `out_bytes` is the output batch just written.
    pub(crate) fn checkpoint(&mut self, decoded: u64, out_bytes: u64) -> Result<()> {
        let mut parts = self.parts;
        parts[Part::Decoded as usize] = decoded;
        let total: u64 = parts.iter().sum();
        let mem = &self.res.mem;
        mem.note_measured(total);
        let held = self.res.bytes();
        if total > held {
            let over = total - held;
            mem.c.merge_overshoots.fetch_add(1, Ordering::Relaxed);
            mem.c.merge_overshoot_max.fetch_max(over, Ordering::Relaxed);
            if over > out_bytes {
                mem.c
                    .merge_overshoots_above_output_batch
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        self.set(Part::Decoded, decoded)
    }

    /// `bytes` Arrow bytes of output measured over `rows` rows: updates the
    /// largest bytes per row seen.
    pub(crate) fn note_output(&mut self, bytes: u64, rows: u64) {
        if let Some(bpr) = bytes.checked_div(rows) {
            self.measured_bytes_per_row = self.measured_bytes_per_row.max(bpr);
        }
    }

    fn abandon(&mut self, a: Abandon) -> Result<()> {
        self.abandoned = Some(a);
        let c = &self.res.mem.c;
        match a {
            Abandon::Memory { .. } => c.merge_abandons.fetch_add(1, Ordering::Relaxed),
            Abandon::FlushPriority => c.merge_flush_abandons.fetch_add(1, Ordering::Relaxed),
        };
        Err(Error::ResourceExhausted(format!(
            "compaction abandoned before publication: {a:?}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    #[tokio::test]
    async fn flush_takes_the_reserve_then_the_shared_part_then_the_whole_budget() {
        let m = MaintenanceMemory::new(10 * MIB, 4 * MIB);
        assert_eq!(m.merge_share_bytes(), 6 * MIB);

        // Within the reserve: nothing from the shared part.
        let r = m.reserve_flush(3 * MIB).await;
        assert_eq!((r.bytes(), m.reserved_bytes()), (3 * MIB, 3 * MIB));
        let merge = m
            .try_reserve_merge(6 * MIB)
            .expect("the shared part is free");
        drop(r);
        // A flush within the reserve does not wait while a merge holds the
        // whole shared part.
        let r = tokio::time::timeout(std::time::Duration::from_secs(5), m.reserve_flush(4 * MIB))
            .await
            .expect("never waits");
        assert_eq!(m.reserved_bytes(), 10 * MIB);
        drop((r, merge));
        assert_eq!(m.reserved_bytes(), 0);

        // Oversized: the excess comes from the shared part.
        let r = m.reserve_flush(7 * MIB).await;
        assert_eq!(r.bytes(), 7 * MIB);
        assert!(
            m.try_reserve_merge(4 * MIB).is_none(),
            "only 3 MiB shared left"
        );
        drop(r);

        // Exclusive: more than the budget waits for the merge, takes it all.
        let merge = m.try_reserve_merge(MIB).unwrap();
        let m2 = m.clone();
        let flush = tokio::spawn(async move { m2.reserve_flush(25 * MIB).await.bytes() });
        while !m.flush_waiting() {
            tokio::task::yield_now().await;
        }
        assert!(
            m.try_reserve_merge(1).is_none(),
            "no merge starts meanwhile"
        );
        drop(merge);
        assert_eq!(flush.await.unwrap(), 10 * MIB);
        assert!(!m.flush_waiting());
        let s = m.stats();
        assert_eq!((s.flush_oversized, s.flush_exclusive), (2, 1));
        assert_eq!(s.flush_overshoot_max_bytes, 15 * MIB);
        assert_eq!((s.reserved_bytes, s.reserved_peak_bytes), (0, 10 * MIB));
    }

    #[tokio::test]
    async fn merges_top_up_or_abandon_and_yield_to_a_waiting_flush() {
        let m = MaintenanceMemory::new(10 * MIB, 4 * MIB);
        let r = m.try_reserve_merge(2 * MIB).unwrap();
        let mut mm = MergeMemory::new(r, MIB, MIB, DEFAULT_BYTES_PER_ROW);
        // Top-up within the share.
        mm.set(Part::Hashes, 3 * MIB).unwrap();
        assert_eq!(m.reserved_bytes(), 5 * MIB);
        // A measured excess beyond one output batch is recorded; the share
        // cannot cover 7 MiB: abandon.
        mm.note_output(MIB, 512);
        mm.note_output(MIB, 1024);
        let e = mm.checkpoint(3 * MIB, MIB).unwrap_err();
        assert!(matches!(e, Error::ResourceExhausted(_)), "{e}");
        assert_eq!(mm.abandoned, Some(Abandon::Memory { needed: 7 * MIB }));
        assert_eq!(mm.measured_bytes_per_row, 2048);
        let s = m.stats();
        assert_eq!(
            (s.merge_overshoots, s.merge_overshoots_above_output_batch),
            (1, 1)
        );
        assert_eq!(
            (s.merge_overshoot_max_bytes, s.merge_abandons),
            (2 * MIB, 1)
        );
        drop(mm);
        assert_eq!(m.reserved_bytes(), 0);

        // A flush waiting for shared memory: the merge abandons at its next
        // abandon point, which lets the flush through.
        let mut mm = MergeMemory::new(m.try_reserve_merge(6 * MIB).unwrap(), MIB, MIB, 1);
        let m2 = m.clone();
        let flush = tokio::spawn(async move { m2.reserve_flush(5 * MIB).await.bytes() });
        while !m.flush_waiting() {
            tokio::task::yield_now().await;
        }
        mm.set(Part::Hashes, 0).unwrap_err();
        assert_eq!(mm.abandoned, Some(Abandon::FlushPriority));
        drop(mm);
        assert_eq!(flush.await.unwrap(), 5 * MIB);
        assert_eq!(m.stats().merge_flush_abandons, 1);
    }
}
