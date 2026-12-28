//! One server-wide budget for OTLP ingest requests in flight, shared by
//! OTLP/HTTP and OTLP/gRPC and by logs, spans and metrics
//! (docs/design/memory-budget.md, section 7 step 4).
//!
//! A [`Charge`] is a request's reservation. It grows *before* the
//! allocations it covers, is released when it is dropped (success, refusal,
//! malformed input, cancellation or shutdown: whatever owns the request's
//! memory owns the charge), and is handed to storage when the converted
//! batch enters a memtable (`Engine::ingest_handoff`), so the memtable
//! ledger and this budget never count the same Arrow buffers together.
//!
//! **Reserved bytes are an estimate, not measured live memory.** The body
//! and decompressed buffers are charged at their allocated capacity. The
//! decoded request, the Arrow conversion and the WAL encode copies are
//! charged as [`working_set`] of the protobuf size, calibrated on the
//! workloads in `bench-results/2026-12-27-ingest-budget/`. Records that
//! are nearly empty on the wire decode to far more than that (up to about
//! 190x the protobuf size for empty log records).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;
use vraxelith_model::Signal;

/// Fixed part of [`working_set`]: per-request Arrow builders and Prost
/// containers that do not scale with the request.
pub const WORKING_SET_FIXED_BYTES: u64 = 256 << 10;

/// Default [`IngestBudget`] limit, unless one maximum-size request needs more.
pub const DEFAULT_LIMIT_BYTES: u64 = 512 << 20;

/// Estimated bytes one request of `protobuf_bytes` holds from the start of
/// Prost decoding until its storage handoff: the decoded request, the
/// conversion peak (Arrow builders and the batch), and the WAL re-encode and
/// envelope copy (2x the protobuf). The decompressed buffer is freed before
/// conversion, so it fits within the same estimate.
///
/// Factors of the protobuf size (quarters, with about 10% margin over the
/// largest measured working set): logs 9.5, spans 13.5, metrics 14.5.
pub fn working_set(signal: Signal, protobuf_bytes: u64) -> u64 {
    let quarters = match signal {
        Signal::Logs => 38,
        Signal::Traces => 54,
        Signal::Metrics => 58,
    };
    protobuf_bytes.saturating_mul(quarters) / 4 + WORKING_SET_FIXED_BYTES
}

/// The largest charge a request within `max_request_bytes` can need: the
/// working set of a maximum-size request of the most expensive signal. Every
/// budget is at least this, so a request refused only for aggregate pressure
/// always fits once the others finish.
pub fn max_charge(max_request_bytes: u64) -> u64 {
    [Signal::Logs, Signal::Traces, Signal::Metrics]
        .into_iter()
        .map(|s| working_set(s, max_request_bytes))
        .max()
        .unwrap_or(0)
        // A compressed HTTP body is held beside its decompressed copy.
        .max(max_request_bytes.saturating_mul(2))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Http,
    Grpc,
}

impl Transport {
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::Http => "http",
            Transport::Grpc => "grpc",
        }
    }
}

/// Temporary refusal: the request fits the budget alone, but not beside the
/// requests now in flight. Retryable (HTTP 503 with `Retry-After: 1`, gRPC
/// `UNAVAILABLE`).
#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "ingest memory budget exhausted: the request needs {needed} more bytes, but {reserved} of \
     {limit} bytes are reserved by requests in flight; retry later"
)]
pub struct Refused {
    pub needed: u64,
    pub reserved: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct IngestMemoryStats {
    pub limit_bytes: u64,
    pub reserved_bytes: u64,
    pub peak_bytes: u64,
    /// Requests holding a charge (including zero-byte charges).
    pub requests_in_flight: u64,
    pub refusals_http: u64,
    pub refusals_grpc: u64,
}

#[derive(Debug)]
pub struct IngestBudget {
    limit: u64,
    reserved: AtomicU64,
    peak: AtomicU64,
    in_flight: AtomicU64,
    refusals: [AtomicU64; 2],
}

impl IngestBudget {
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            reserved: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            refusals: [AtomicU64::new(0), AtomicU64::new(0)],
        })
    }

    /// A new, empty charge for one request.
    pub fn charge(self: &Arc<Self>, transport: Transport) -> Charge {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        Charge {
            budget: self.clone(),
            transport,
            bytes: 0,
            refused: false,
        }
    }

    pub fn stats(&self) -> IngestMemoryStats {
        IngestMemoryStats {
            limit_bytes: self.limit,
            reserved_bytes: self.reserved.load(Ordering::Relaxed),
            peak_bytes: self.peak.load(Ordering::Relaxed),
            requests_in_flight: self.in_flight.load(Ordering::Relaxed),
            refusals_http: self.refusals[0].load(Ordering::Relaxed),
            refusals_grpc: self.refusals[1].load(Ordering::Relaxed),
        }
    }

    fn try_take(&self, n: u64) -> Result<(), Refused> {
        let mut cur = self.reserved.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(n);
            if next > self.limit {
                return Err(Refused {
                    needed: n,
                    reserved: cur,
                    limit: self.limit,
                });
            }
            match self.reserved.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.peak.fetch_max(next, Ordering::Relaxed);
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn give_back(&self, n: u64) {
        if n > 0 {
            self.reserved.fetch_sub(n, Ordering::AcqRel);
        }
    }
}

/// One request's reservation. Dropping it returns every byte.
#[derive(Debug)]
pub struct Charge {
    budget: Arc<IngestBudget>,
    transport: Transport,
    bytes: u64,
    refused: bool,
}

impl Charge {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Reserve `n` more bytes, before allocating them.
    pub fn try_grow(&mut self, n: u64) -> Result<(), Refused> {
        match self.budget.try_take(n) {
            Ok(()) => {
                self.bytes += n;
                Ok(())
            }
            Err(e) => {
                // Count each refused request once, however far it got.
                if !self.refused {
                    self.refused = true;
                    let i = match self.transport {
                        Transport::Http => 0,
                        Transport::Grpc => 1,
                    };
                    self.budget.refusals[i].fetch_add(1, Ordering::Relaxed);
                }
                Err(e)
            }
        }
    }

    /// Grow the charge to at least `total` bytes.
    pub fn try_grow_to(&mut self, total: u64) -> Result<(), Refused> {
        match total.checked_sub(self.bytes) {
            Some(n) if n > 0 => self.try_grow(n),
            _ => Ok(()),
        }
    }

    /// Return `n` bytes whose memory has been freed.
    pub fn shrink(&mut self, n: u64) {
        let n = n.min(self.bytes);
        self.bytes -= n;
        self.budget.give_back(n);
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.give_back(self.bytes);
        self.budget.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grants_refuses_and_returns_every_byte() {
        let b = IngestBudget::new(100);
        let mut a = b.charge(Transport::Http);
        a.try_grow(60).unwrap();
        let mut g = b.charge(Transport::Grpc);
        let e = g.try_grow(41).unwrap_err();
        assert_eq!((e.needed, e.reserved, e.limit), (41, 60, 100));
        assert_eq!(g.bytes(), 0, "a refusal reserves nothing");
        // A second refusal of the same request is not counted again.
        g.try_grow(50).unwrap_err();
        g.try_grow(40).unwrap();
        a.shrink(10);
        a.try_grow_to(55).unwrap();
        assert_eq!(a.bytes(), 55, "already above: unchanged");
        let s = b.stats();
        assert_eq!(
            (s.reserved_bytes, s.peak_bytes, s.requests_in_flight),
            (95, 100, 2)
        );
        assert_eq!((s.refusals_http, s.refusals_grpc), (0, 1));
        drop(a);
        drop(g);
        let s = b.stats();
        assert_eq!((s.reserved_bytes, s.requests_in_flight), (0, 0));
    }

    #[test]
    fn concurrent_charges_never_exceed_the_limit() {
        let b = IngestBudget::new(1_000);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    for _ in 0..10_000 {
                        let mut c = b.charge(Transport::Grpc);
                        let _ = c.try_grow(300);
                        assert!(b.stats().reserved_bytes <= 1_000);
                    }
                });
            }
        });
        let s = b.stats();
        assert!(s.peak_bytes <= 1_000);
        assert_eq!((s.reserved_bytes, s.requests_in_flight), (0, 0));
    }

    #[test]
    fn a_maximum_size_request_fits_the_default_budget() {
        let max = 32 << 20;
        assert!(max_charge(max) <= DEFAULT_LIMIT_BYTES);
        assert_eq!(max_charge(max), working_set(Signal::Metrics, max));
    }
}
