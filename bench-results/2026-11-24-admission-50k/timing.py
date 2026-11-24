import sys
def edit(p, old, new):
    s=open(p).read(); assert s.count(old)==1, (p, old[:70]); open(p,'w').write(s.replace(old,new,1))
w=sys.argv[1]
ev=w+'/crates/vraxelith-storage/src/events.rs'
s=open(ev).read()
s=s.replace('''//! - `VRAXELITH_DIAG_TRIM_ORDER=trim_first`: skip the pre-trim flush pass.
''','''//! - `VRAXELITH_DIAG_TRIM_ORDER=trim_first`: skip the pre-trim flush pass.
//! - Ingest timers (admission A/B; definitions and histogram from the R-33
//!   `diag.patch`): `order_wait` (waiting to acquire `ingest_order`),
//!   `order_hold` (acquired until the memtable insert is done; includes the
//!   final admission check where present), `commit_wait` (after releasing
//!   the lock until the WAL commit is acknowledged). With
//!   `VRAXELITH_DIAG_EVENTS` set, one `ingest_timers` line per second with
//!   per-window sparse histograms, and one `slow_<timer>` event (value ns,
//!   `t` at the end) for every sample of at least 50 ms.
''')
s += r'''
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

const SUB: usize = 4; // sub-buckets per power of two (about 19% resolution)
const BUCKETS: usize = 64 * SUB;
const SLOW_NS: u64 = 50_000_000;

pub struct Timer {
    name: &'static str,
    count: AtomicU64,
    sum: AtomicU64,
    window_max: AtomicU64,
    buckets: [AtomicU64; BUCKETS],
}

fn bucket(v: u64) -> usize {
    if v < SUB as u64 {
        return v as usize;
    }
    let p = 63 - v.leading_zeros() as usize;
    let sub = ((v >> (p - 2)) & 3) as usize;
    p * SUB + sub
}

impl Timer {
    pub const fn new(name: &'static str) -> Self {
        Timer {
            name,
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            window_max: AtomicU64::new(0),
            buckets: [const { AtomicU64::new(0) }; BUCKETS],
        }
    }

    pub fn record_since(&'static self, t: Instant) {
        if OUT.get().is_some_and(|o| o.is_none()) {
            return;
        }
        start_dumper();
        let v = t.elapsed().as_nanos() as u64;
        self.count.fetch_add(1, Relaxed);
        self.sum.fetch_add(v, Relaxed);
        self.window_max.fetch_max(v, Relaxed);
        self.buckets[bucket(v)].fetch_add(1, Relaxed);
        if v >= SLOW_NS {
            record(&format!("slow_{}", self.name), "", v);
        }
    }
}

pub static ORDER_WAIT: Timer = Timer::new("order_wait");
pub static ORDER_HOLD: Timer = Timer::new("order_hold");
pub static COMMIT_WAIT: Timer = Timer::new("commit_wait");

fn start_dumper() {
    static STARTED: OnceLock<()> = OnceLock::new();
    STARTED.get_or_init(|| {
        record("ingest_timers_start", "", 0);
        std::thread::spawn(|| {
            let timers: [&'static Timer; 3] = [&ORDER_WAIT, &ORDER_HOLD, &COMMIT_WAIT];
            let mut prev = vec![vec![0u64; BUCKETS + 2]; timers.len()];
            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
                let mut obj = serde_json::Map::new();
                for (i, tm) in timers.iter().enumerate() {
                    let mut cur: Vec<u64> = tm.buckets.iter().map(|b| b.load(Relaxed)).collect();
                    cur.push(tm.count.load(Relaxed));
                    cur.push(tm.sum.load(Relaxed));
                    let mut sparse = serde_json::Map::new();
                    for (j, (c, p)) in cur[..BUCKETS].iter().zip(&prev[i][..BUCKETS]).enumerate() {
                        if c > p {
                            sparse.insert(j.to_string(), (c - p).into());
                        }
                    }
                    obj.insert(
                        tm.name.to_string(),
                        serde_json::json!({
                            "count": cur[BUCKETS] - prev[i][BUCKETS],
                            "sum_ns": cur[BUCKETS + 1] - prev[i][BUCKETS + 1],
                            "max_ns": tm.window_max.swap(0, Relaxed),
                            "buckets": sparse,
                        }),
                    );
                    prev[i] = cur;
                }
                if let Some(Some(f)) = OUT.get() {
                    let line = serde_json::json!({
                        "t": monotonic_s(),
                        "kind": "ingest_timers",
                        "stream": "",
                        "value": 0,
                        "timers": obj,
                    });
                    let _ = writeln!(f.lock().unwrap(), "{line}");
                }
            }
        });
    });
}
'''
open(ev,'w').write(s)
en=w+'/crates/vraxelith-storage/src/engine.rs'
edit(en,'''        let pending = {
            let _order = self.ingest_order.lock().await;
            self.check_writable()?;''','''        let pending = {
            let wait = std::time::Instant::now();
            let _order = self.ingest_order.lock().await;
            crate::events::ORDER_WAIT.record_since(wait);
            let hold = std::time::Instant::now();
            self.check_writable()?;''')
edit(en,'''                self.flush_needed.notify_one();
            }
            pending
        };
        let seq = pending
            .wait()
            .await
            .map_err(|e| self.set_fatal(format!("WAL commit failed: {e}")))?;''','''                self.flush_needed.notify_one();
            }
            crate::events::ORDER_HOLD.record_since(hold);
            pending
        };
        let wait = std::time::Instant::now();
        let seq = pending
            .wait()
            .await
            .map_err(|e| self.set_fatal(format!("WAL commit failed: {e}")))?;
        crate::events::COMMIT_WAIT.record_since(wait);''')
print('ok', w)
