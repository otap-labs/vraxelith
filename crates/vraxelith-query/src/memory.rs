//! Each session keeps DataFusion's local spill policy. The engine-wide
//! ledger serializes grants, not execution or spilling.
use std::fmt;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use parking_lot::Mutex;
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default)]
pub struct QueryMemory {
    pub reserved_bytes: usize,
    pub peak_bytes: usize,
    /// Infallible DataFusion notifications that exceeded either limit.
    pub forced_overruns: u64,
}

impl QueryMemory {
    fn add(&mut self, bytes: usize) {
        self.reserved_bytes += bytes;
        self.peak_bytes = self.peak_bytes.max(self.reserved_bytes);
    }
}

#[derive(Debug)]
pub(super) struct QueryPool {
    local: FairSpillPool,
    limit: usize,
    shared: Arc<Mutex<QueryMemory>>,
    shared_limit: usize,
    pub overrun: watch::Sender<bool>,
}

impl QueryPool {
    pub fn new(limit: usize, shared: Arc<Mutex<QueryMemory>>, shared_limit: usize) -> Self {
        Self {
            local: FairSpillPool::new(limit),
            limit,
            shared,
            shared_limit,
            overrun: watch::Sender::new(false),
        }
    }
}

impl fmt::Display for QueryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (shared limit: {} bytes)",
            self.local, self.shared_limit
        )
    }
}

impl MemoryPool for QueryPool {
    fn name(&self) -> &str {
        "shared-query"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.local.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.local.unregister(consumer);
    }

    fn try_grow(&self, r: &MemoryReservation, bytes: usize) -> Result<()> {
        let mut shared = self.shared.lock();
        // FairSpillPool divides space among current spillable consumers.
        // An earlier grant can exceed a later, smaller share, so also check
        // the sum across reservations (including split reservations).
        if bytes > self.limit.saturating_sub(self.local.reserved()) {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "per-query memory limit ({} bytes) exceeded",
                self.limit
            )));
        }
        if bytes > self.shared_limit.saturating_sub(shared.reserved_bytes) {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "shared query memory limit ({} bytes) exceeded",
                self.shared_limit
            )));
        }
        self.local.try_grow(r, bytes)?;
        shared.add(bytes);
        Ok(())
    }

    fn grow(&self, r: &MemoryReservation, bytes: usize) {
        // Unlike try_grow, this reports memory already committed (e.g. a
        // join's fallback bitmap). DataFusion requires it to succeed. Keep
        // the full debt until shrink/drop, and stop the offending query.
        let mut shared = self.shared.lock();
        self.local.grow(r, bytes);
        shared.add(bytes);
        if shared.reserved_bytes > self.shared_limit || self.local.reserved() > self.limit {
            shared.forced_overruns += 1;
            drop(shared);
            self.overrun.send_replace(true);
        }
    }

    fn shrink(&self, r: &MemoryReservation, bytes: usize) {
        let mut shared = self.shared.lock();
        self.local.shrink(r, bytes);
        shared.reserved_bytes -= bytes;
    }

    fn reserved(&self) -> usize {
        self.local.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit.min(self.shared_limit))
    }
}
