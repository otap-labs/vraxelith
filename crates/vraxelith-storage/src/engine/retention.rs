//! A reader shares one charge per original converted batch. The memtable
//! itself owns only a weak link to readers, so flush preparation is not a pin.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, Weak};

use arrow::array::{ArrayData, RecordBatch, make_array};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use bytes::Bytes;
use parking_lot::Mutex;

// Lock order: engine state, then retained. Final buffer drops only take
// retained, never engine state, and cannot keep the engine or directory alive.
pub(super) type Retained = Arc<Mutex<BTreeMap<String, usize>>>;

struct Charge {
    retained: Retained,
    tenant: String,
    bytes: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut retained = self.retained.lock();
        let total = retained.get_mut(&self.tenant).unwrap();
        *total -= self.bytes;
        if *total == 0 {
            retained.remove(&self.tenant);
        }
    }
}

type Readers = OnceLock<Charge>;

pub(super) struct Entry {
    pub seq: u64,
    pub batch: RecordBatch,
    bytes: usize,
    readers: Mutex<Weak<Readers>>,
}

impl Entry {
    pub fn new(seq: u64, batch: RecordBatch, bytes: usize) -> Self {
        Self {
            seq,
            batch,
            bytes,
            readers: Mutex::default(),
        }
    }

    pub fn releasable(&self) -> usize {
        if self.readers.lock().strong_count() == 0 {
            self.bytes
        } else {
            0
        }
    }

    // Called under the state read lock. Reserve the pin before publication
    // can run; rebuilding the Arrow metadata can then happen outside the lock.
    pub fn snapshot(&self) -> SnapshotBatch {
        let mut weak = self.readers.lock();
        let readers = weak.upgrade().unwrap_or_else(|| {
            let readers = Arc::new(Readers::new());
            *weak = Arc::downgrade(&readers);
            readers
        });
        SnapshotBatch {
            batch: self.batch.clone(),
            readers,
        }
    }

    // Publication owns the state write lock. The upgrade either fails (no
    // readers) or holds the last reader through the transfer of its charge.
    pub fn publish(&self, retained: &Retained, tenant: &str) {
        if let Some(readers) = self.readers.lock().upgrade() {
            *retained.lock().entry(tenant.into()).or_default() += self.bytes;
            readers.get_or_init(|| Charge {
                retained: retained.clone(),
                tenant: tenant.into(),
                bytes: self.bytes,
            });
        }
    }
}

pub(super) struct SnapshotBatch {
    batch: RecordBatch,
    readers: Arc<Readers>,
}

// ArrayRef alone is insufficient: slicing can create an entirely new array
// sharing just a values, offsets, child or validity buffer.
struct PinnedBuffer {
    buffer: Buffer,
    _readers: Arc<Readers>,
}

impl AsRef<[u8]> for PinnedBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.buffer
    }
}

impl SnapshotBatch {
    fn pin(&self, buffer: Buffer) -> Buffer {
        Bytes::from_owner(PinnedBuffer {
            buffer,
            _readers: self.readers.clone(),
        })
        .into()
    }

    fn view(&self, data: ArrayData) -> ArrayData {
        let (ty, len, nulls, offset, buffers, children) = data.into_parts();
        let nulls = nulls.map(|n| {
            let bits = BooleanBuffer::new(self.pin(n.buffer().clone()), n.offset(), n.len());
            // SAFETY: the bitmap, bit offset and length are unchanged.
            unsafe { NullBuffer::new_unchecked(bits, n.null_count()) }
        });
        let builder = ArrayData::builder(ty)
            .len(len)
            .offset(offset)
            .nulls(nulls)
            .buffers(buffers.into_iter().map(|b| self.pin(b)).collect())
            .child_data(children.into_iter().map(|c| self.view(c)).collect());
        // SAFETY: only ownership changed. The same immutable allocations,
        // addresses, lengths and offsets back the already-valid input array.
        unsafe { builder.build_unchecked() }
    }

    pub fn into_batch(self) -> RecordBatch {
        let columns = self
            .batch
            .columns()
            .iter()
            .map(|a| make_array(self.view(a.to_data())))
            .collect();
        RecordBatch::try_new(self.batch.schema(), columns).expect("unchanged memtable schema")
    }
}
