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

// DataFusion's spill protocol requires ResourcesExhausted(String). Identify
// only our own exact cause, not a previous denial that spilling resolved.
pub(super) const CONTENTION: &str = "shared query memory is busy; retry later";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Overrun {
    Contention,
    Limit,
}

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
    pub overrun: watch::Sender<Option<Overrun>>,
}

impl QueryPool {
    pub fn new(limit: usize, shared: Arc<Mutex<QueryMemory>>, shared_limit: usize) -> Self {
        Self {
            local: FairSpillPool::new(limit),
            limit,
            shared,
            shared_limit,
            overrun: watch::Sender::new(None),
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
        let own = self.local.reserved();
        if bytes > self.limit.saturating_sub(own) {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "per-query memory limit ({} bytes) exceeded",
                self.limit
            )));
        }
        if bytes > self.shared_limit.saturating_sub(own) {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "shared query memory limit ({} bytes) exceeded",
                self.shared_limit
            )));
        }
        // First enforce the session's own spill shares. Only a grant that
        // would succeed alone can be refused for temporary contention.
        self.local.try_grow(r, bytes)?;
        if bytes > self.shared_limit.saturating_sub(shared.reserved_bytes) {
            self.local.shrink(r, bytes);
            return Err(DataFusionError::ResourcesExhausted(CONTENTION.into()));
        }
        shared.add(bytes);
        Ok(())
    }

    fn grow(&self, r: &MemoryReservation, bytes: usize) {
        if bytes == 0 {
            return;
        }
        // Unlike try_grow, this reports memory already committed (e.g. a
        // join's fallback bitmap). DataFusion requires it to succeed. Keep
        // the full debt until shrink/drop, and stop the offending query.
        let mut shared = self.shared.lock();
        self.local.grow(r, bytes);
        shared.add(bytes);
        let own = self.local.reserved();
        if shared.reserved_bytes > self.shared_limit || own > self.limit {
            let cause = if own > self.limit.min(self.shared_limit) {
                Overrun::Limit
            } else {
                Overrun::Contention
            };
            shared.forced_overruns += 1;
            drop(shared);
            // A later notification cannot make an intrinsic limit retryable.
            self.overrun.send_if_modified(|current| {
                if *current == Some(Overrun::Limit) {
                    return false;
                }
                *current = Some(cause);
                true
            });
        }
    }

    fn shrink(&self, r: &MemoryReservation, bytes: usize) {
        let mut shared = self.shared.lock();
        self.local.shrink(r, bytes);
        shared.reserved_bytes -= bytes;
    }

    fn reserved(&self) -> usize {
        // Don't expose a tentative local grant while checking shared capacity.
        let _shared = self.shared.lock();
        self.local.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(self.limit.min(self.shared_limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_growth_during_another_sessions_overrun_is_inert() {
        let shared = Arc::new(Mutex::new(QueryMemory::default()));
        let pool_a: Arc<dyn MemoryPool> = Arc::new(QueryPool::new(200, shared.clone(), 100));
        let pool_b = Arc::new(QueryPool::new(200, shared.clone(), 100));
        let signal = pool_b.overrun.subscribe();
        let pool_b: Arc<dyn MemoryPool> = pool_b;
        let a = MemoryConsumer::new("a").register(&pool_a);
        let b = MemoryConsumer::new("b").register(&pool_b);
        b.try_grow(10).unwrap();
        a.grow(110);
        b.grow(0);
        let state = *shared.lock();
        assert_eq!((pool_a.reserved(), pool_b.reserved()), (110, 10));
        assert_eq!((state.reserved_bytes, state.peak_bytes), (120, 120));
        assert_eq!(
            (state.forced_overruns, signal.has_changed().unwrap()),
            (1, false)
        );
        assert!(b.try_grow(1).is_err());
        drop(a);
        b.try_grow(90).unwrap();
        assert_eq!(shared.lock().reserved_bytes, 100);
    }

    #[test]
    fn shared_failure_depends_on_the_whole_sessions_existing_reservations() {
        let shared = Arc::new(Mutex::new(QueryMemory::default()));
        let pool_a: Arc<dyn MemoryPool> = Arc::new(QueryPool::new(200, shared.clone(), 100));
        let pool_b: Arc<dyn MemoryPool> = Arc::new(QueryPool::new(200, shared.clone(), 100));
        let a = MemoryConsumer::new("a").register(&pool_a);
        let b = MemoryConsumer::new("b").register(&pool_b);
        let other = MemoryConsumer::new("b2").register(&pool_b);
        a.try_grow(40).unwrap();
        b.try_grow(60).unwrap();
        let error =
            |bytes| crate::QueryError::from(other.try_grow(bytes).unwrap_err().context("operator"));
        assert!(matches!(error(40), crate::QueryError::MemoryContention));
        assert!(error(41).is_client_error());
        assert_eq!((pool_b.reserved(), shared.lock().reserved_bytes), (60, 100));
        drop(a);
        other.try_grow(40).unwrap();
    }
}
