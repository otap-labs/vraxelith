//! R-36 admission probe: what does a capacity-refused request cost, and where?
//!
//! Criteria and method: `bench-results/2026-12-04-r36-admission/README.md`.
//! One fresh process per run. Two parts:
//!
//! - **Outcomes:** cases A-E and H against an engine whose free memtable
//!   room is set exactly (filler requests, then a hard limit of filler bytes
//!   plus room; background workers are not started, so nothing flushes).
//!   Records the result, whether a WAL record was written, and what a
//!   reopen replays.
//! - **Timing:** per signal and request shape, thread CPU and wall time of
//!   gzip decompression, prost decoding, conversion alone, `Engine::ingest`
//!   refused for capacity, and `Engine::ingest` accepted with headroom.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use arrow::array::RecordBatch;
use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use serde_json::{Value, json};
use vraxelith_model::{Signal, convert_logs, convert_metrics, convert_spans, synth};
use vraxelith_storage::{Engine, EngineConfig, Error, OtlpRequest, StreamKey, segment};

const SEC: u64 = 1_000_000_000;
const BASE: u64 = 1_700_000_000_000_000_000;
const TENANT: &str = "bench";
const FILLERS: u64 = 4;

#[derive(Parser)]
struct Args {
    /// Scratch directory for engine data (one subdirectory per engine).
    #[arg(long)]
    dir: PathBuf,
    /// JSON lines output.
    #[arg(long)]
    out: PathBuf,
    /// Timed iterations per stage.
    #[arg(long, default_value_t = 40)]
    iters: usize,
    /// Untimed iterations before each stage.
    #[arg(long, default_value_t = 5)]
    warmup: usize,
    /// Run label recorded in every line.
    #[arg(long, default_value = "")]
    label: String,
}

#[derive(Clone, Copy, Debug)]
enum Shape {
    Gen500,
    Col8k,
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::Gen500 => "gen500",
            Shape::Col8k => "col8k",
        }
    }
    /// Resources / series multiplier.
    fn n(self) -> usize {
        match self {
            Shape::Gen500 => 1,
            Shape::Col8k => 17,
        }
    }
}

fn request(sig: Signal, shape: Shape, seed: u64) -> OtlpRequest {
    match sig {
        Signal::Logs => {
            OtlpRequest::Logs(synth::logs_request(seed, shape.n(), 500, BASE, 60 * SEC))
        }
        Signal::Traces => {
            OtlpRequest::Traces(synth::traces_request(seed, 62 * shape.n(), 8, BASE, 60 * SEC).0)
        }
        Signal::Metrics => {
            OtlpRequest::Metrics(synth::metrics_request(seed, shape.n(), 100, BASE, SEC))
        }
    }
}

/// `col8k` logs where every record except each `keep_every`-th has an
/// invalid trace id (`keep_every == 0`: all invalid).
fn logs_with_invalid(seed: u64, keep_every: usize) -> OtlpRequest {
    let mut r = synth::logs_request(seed, Shape::Col8k.n(), 500, BASE, 60 * SEC);
    let mut i = 0usize;
    for rl in &mut r.resource_logs {
        for sl in &mut rl.scope_logs {
            for lr in &mut sl.log_records {
                if keep_every == 0 || !i.is_multiple_of(keep_every) {
                    lr.trace_id = vec![1, 2, 3];
                }
                i += 1;
            }
        }
    }
    OtlpRequest::Logs(r)
}

fn wire(r: &OtlpRequest) -> Vec<u8> {
    match r {
        OtlpRequest::Logs(r) => r.encode_to_vec(),
        OtlpRequest::Traces(r) => r.encode_to_vec(),
        OtlpRequest::Metrics(r) => r.encode_to_vec(),
    }
}

fn decode(sig: Signal, b: &[u8]) -> OtlpRequest {
    match sig {
        Signal::Logs => OtlpRequest::Logs(ExportLogsServiceRequest::decode(b).unwrap()),
        Signal::Traces => OtlpRequest::Traces(ExportTraceServiceRequest::decode(b).unwrap()),
        Signal::Metrics => OtlpRequest::Metrics(ExportMetricsServiceRequest::decode(b).unwrap()),
    }
}

fn convert(r: &OtlpRequest, ingest_ns: i64) -> vraxelith_model::Converted {
    match r {
        OtlpRequest::Logs(r) => convert_logs(r, ingest_ns),
        OtlpRequest::Traces(r) => convert_spans(r, ingest_ns),
        OtlpRequest::Metrics(r) => convert_metrics(r, ingest_ns),
    }
    .unwrap()
}

/// Arrow bytes the engine charges against the memtable limit.
fn charged(r: &OtlpRequest) -> (usize, u64, u64) {
    let c = convert(r, 0);
    (segment::batch_bytes(&c.batch), c.accepted(), c.rejected)
}

/// Bytes of top-level fixed-width columns: a lower bound on the charged
/// bytes of any batch with these rows, knowable from the row count alone.
fn fixed_width_bytes(b: &RecordBatch) -> usize {
    b.columns()
        .iter()
        .filter_map(|c| c.data_type().primitive_width())
        .sum::<usize>()
        * b.num_rows()
}

/// Value bytes of top-level string and binary columns: what a pass over
/// the accepted records' string fields could add to that lower bound
/// (attribute maps and nested lists are not counted).
fn top_level_string_bytes(b: &RecordBatch) -> usize {
    use arrow::array::AsArray;
    use arrow::datatypes::DataType;
    b.columns()
        .iter()
        .map(|c| match c.data_type() {
            DataType::Utf8 => c.as_string::<i32>().values().len(),
            DataType::LargeUtf8 => c.as_string::<i64>().values().len(),
            DataType::Binary => c.as_binary::<i32>().values().len(),
            DataType::FixedSizeBinary(w) => *w as usize * c.len(),
            _ => 0,
        })
        .sum()
}

fn thread_cpu_ns() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: valid out pointer; the clock id is supported on Linux.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as u64 * SEC + t.tv_nsec as u64
}

struct Samples {
    cpu: Vec<u64>,
    wall: Vec<u64>,
}

impl Samples {
    fn new() -> Self {
        Samples {
            cpu: Vec::new(),
            wall: Vec::new(),
        }
    }
    fn summary(&mut self) -> Value {
        fn q(v: &mut [u64]) -> Value {
            v.sort_unstable();
            let p = |f: f64| v[((v.len() - 1) as f64 * f).round() as usize];
            let mean = v.iter().sum::<u64>() as f64 / v.len() as f64;
            json!({"p10_us": p(0.1) as f64 / 1e3, "median_us": p(0.5) as f64 / 1e3,
                   "p90_us": p(0.9) as f64 / 1e3, "mean_us": mean / 1e3})
        }
        json!({"n": self.cpu.len(), "cpu": q(&mut self.cpu), "wall": q(&mut self.wall)})
    }
}

/// Time `f` `iters` times after `warmup` untimed calls; `setup` runs
/// outside the timed region and its output is passed to `f`.
fn time_sync<S, T>(
    warmup: usize,
    iters: usize,
    mut setup: impl FnMut() -> S,
    mut f: impl FnMut(S) -> T,
) -> Samples {
    let mut s = Samples::new();
    for i in 0..warmup + iters {
        let input = setup();
        let (c0, w0) = (thread_cpu_ns(), Instant::now());
        let out = f(input);
        let (c1, w1) = (thread_cpu_ns(), w0.elapsed());
        drop(out);
        if i >= warmup {
            s.cpu.push(c1 - c0);
            s.wall.push(w1.as_nanos() as u64);
        }
    }
    s
}

fn config(dir: &Path, hard_limit: Option<usize>) -> EngineConfig {
    let mut c = EngineConfig::new(dir);
    if let Some(h) = hard_limit {
        c.memtable_hard_limit_bytes = h;
        c.memtable_flush_bytes = c.memtable_flush_bytes.min(h.max(1));
    }
    c
}

struct Probe {
    args: Args,
    out: std::fs::File,
    rt: tokio::runtime::Runtime,
    n_dirs: usize,
    fillers: Vec<OtlpRequest>,
    filler_bytes: usize,
    filler_rows: u64,
}

impl Probe {
    fn emit(&mut self, mut v: Value) -> Result<()> {
        v["label"] = json!(self.args.label);
        writeln!(self.out, "{v}")?;
        eprintln!("{v}");
        Ok(())
    }

    fn fresh_dir(&mut self) -> PathBuf {
        self.n_dirs += 1;
        let d = self.args.dir.join(format!("e{:03}", self.n_dirs));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    /// Engine with exactly `room` free bytes after the filler requests.
    fn pressured(&mut self, dir: &Path, room: usize) -> Result<(Arc<Engine>, EngineConfig)> {
        let cfg = config(dir, Some(self.filler_bytes + room));
        let (e, _) = self.rt.block_on(Engine::open(cfg.clone()))?;
        for f in &self.fillers {
            self.rt.block_on(e.ingest(TENANT, f.clone()))?;
        }
        let mem = e.stats().memtable_bytes as usize;
        ensure!(
            mem == self.filler_bytes,
            "filler charged {mem} bytes, expected {}",
            self.filler_bytes
        );
        Ok((e, cfg))
    }

    /// One outcome case: result, WAL record, and what a reopen replays.
    fn case(&mut self, name: &str, room: usize, req: OtlpRequest) -> Result<()> {
        let dir = self.fresh_dir();
        let (charged_bytes, valid, invalid) = charged(&req);
        let sig = req.signal();
        let (e, cfg) = self.pressured(&dir, room)?;
        let s0 = e.stats();
        let r = self.rt.block_on(e.ingest(TENANT, req));
        let s1 = e.stats();
        let (result, client, accepted) = match &r {
            Ok(o) => (
                json!({"ok": {"accepted": o.accepted, "rejected": o.rejected,
                        "first_error": o.first_error, "seq": o.seq}}),
                if o.rejected > 0 {
                    "200 / OK with partial_success"
                } else {
                    "200 / OK"
                },
                o.accepted,
            ),
            Err(e @ Error::ResourceExhausted(_)) => (
                json!({"err": e.to_string(), "retryable": e.is_retryable()}),
                "503 + Retry-After: 1 / UNAVAILABLE",
                0,
            ),
            Err(e) => bail!("case {name}: unexpected error {e}"),
        };
        let wal_record = s1.wal_committed_seq > s0.wal_committed_seq;
        drop(e);
        // Reopen without shutdown (shutdown would flush): WAL replay only.
        let (e, info) = self.rt.block_on(Engine::open(cfg))?;
        let key = StreamKey::new(TENANT, sig);
        let snap = e.snapshot(&key);
        let rows = snap.mem.iter().map(|b| b.num_rows() as u64).sum::<u64>()
            + snap.segments.iter().map(|s| s.meta.rows).sum::<u64>();
        let filler_rows = if sig == Signal::Logs {
            self.filler_rows
        } else {
            0
        };
        let expected_rows = filler_rows + accepted;
        let expected_replayed = FILLERS + u64::from(wal_record);
        drop(e);
        ensure!(
            rows == expected_rows && info.wal_records_replayed == expected_replayed,
            "case {name}: reopen has {rows} rows / {} records, expected {expected_rows} / {expected_replayed}",
            info.wal_records_replayed
        );
        self.emit(json!({
            "part": "outcome", "case": name, "room_bytes": room,
            "request_valid_rows": valid, "request_invalid_rows": invalid,
            "accepted_batch_bytes": charged_bytes,
            "result": result, "client": client, "wal_record": wal_record,
            "backpressure_rejections": s1.backpressure_rejections - s0.backpressure_rejections,
            "memtable_bytes_after": s1.memtable_bytes,
            "reopen": {"wal_records_replayed": info.wal_records_replayed,
                       "stream_rows": rows, "expected_rows": expected_rows},
        }))?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    fn outcomes(&mut self) -> Result<()> {
        let a = request(Signal::Logs, Shape::Col8k, 11);
        let (a_bytes, _, _) = charged(&a);
        let small = OtlpRequest::Logs(synth::logs_request(12, 1, 1, BASE, SEC));
        let (small_bytes, _, _) = charged(&small);
        let partial = logs_with_invalid(13, 10);
        let (partial_bytes, _, _) = charged(&partial);
        let (partial_full_bytes, _, _) = charged(&request(Signal::Logs, Shape::Col8k, 13));
        let invalid = logs_with_invalid(14, 0);
        self.case("A fits exactly", a_bytes, a.clone())?;
        self.case("B exceeds by 1 byte", a_bytes - 1, a)?;
        self.case("C small request, room of B", a_bytes - 1, small.clone())?;
        self.case("C' small request fits exactly", small_bytes, small)?;
        self.emit(
            json!({"part": "note", "partial_request_if_all_valid_bytes": partial_full_bytes,
                         "partial_request_accepted_bytes": partial_bytes}),
        )?;
        self.case(
            "D1 partially valid, accepted rows fit",
            partial_bytes,
            partial.clone(),
        )?;
        self.case(
            "D2 partially valid, accepted rows exceed by 1 byte",
            partial_bytes - 1,
            partial,
        )?;
        self.case("E all invalid, room 0", 0, invalid)?;
        // H: ordinary ingest with the default 1 GiB limit, empty memtable.
        let dir = self.fresh_dir();
        let (e, _) = self.rt.block_on(Engine::open(config(&dir, None)))?;
        let s0 = e.stats();
        let o = self
            .rt
            .block_on(e.ingest(TENANT, request(Signal::Logs, Shape::Col8k, 15)))?;
        let s1 = e.stats();
        drop(e);
        self.emit(json!({"part": "outcome", "case": "H headroom",
            "result": {"ok": {"accepted": o.accepted, "rejected": o.rejected, "seq": o.seq}},
            "client": "200 / OK", "wal_record": s1.wal_committed_seq > s0.wal_committed_seq}))?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    fn timing(&mut self, sig: Signal, shape: Shape) -> Result<()> {
        let (w, it) = (self.args.warmup, self.args.iters);
        let req = request(sig, shape, 21);
        let bytes = wire(&req);
        let gz = {
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(&bytes)?;
            e.finish()?
        };
        let conv = convert(&req, 0);
        let batch_bytes = segment::batch_bytes(&conv.batch);
        let fixed = fixed_width_bytes(&conv.batch);
        let strings = top_level_string_bytes(&conv.batch);
        let rows = conv.accepted();
        drop(conv);

        let mut gunzip = time_sync(
            w,
            it,
            || (),
            |_| {
                let mut out = Vec::new();
                flate2::read::GzDecoder::new(gz.as_slice())
                    .read_to_end(&mut out)
                    .unwrap();
                out
            },
        );
        let mut dec = time_sync(w, it, || (), |_| decode(sig, &bytes));
        let mut conv = time_sync(w, it, || (), |_| convert(&req, 0));

        // Refused: free room one byte short of this request.
        let dir = self.fresh_dir();
        let (e, _) = self.pressured(&dir, batch_bytes - 1)?;
        let seq0 = e.stats().wal_committed_seq;
        let mut refused_ok = true;
        let mut refused = time_sync(
            w,
            it,
            || req.clone(),
            |r| {
                let res = self.rt.block_on(e.ingest(TENANT, r));
                refused_ok &= matches!(res, Err(Error::ResourceExhausted(_)));
            },
        );
        let st = e.stats();
        ensure!(
            refused_ok,
            "{sig} {}: a request was not refused",
            shape.name()
        );
        ensure!(
            st.wal_committed_seq == seq0,
            "refused requests reached the WAL"
        );
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);

        // Accepted with headroom (default limit).
        let dir = self.fresh_dir();
        let (e, _) = self.rt.block_on(Engine::open(config(&dir, None)))?;
        let mut accepted_ok = true;
        let mut accepted = time_sync(
            w,
            it,
            || req.clone(),
            |r| {
                accepted_ok &= self.rt.block_on(e.ingest(TENANT, r)).is_ok();
            },
        );
        ensure!(accepted_ok, "headroom ingest failed");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);

        self.emit(json!({
            "part": "timing", "signal": sig.to_string(), "shape": shape.name(),
            "rows": rows, "wire_bytes": bytes.len(), "gzip_bytes": gz.len(),
            "batch_bytes": batch_bytes, "fixed_width_bytes": fixed,
            "top_level_string_bytes": strings,
            "refused_wal_records": st.wal_committed_seq - seq0,
            "gunzip": gunzip.summary(), "prost_decode": dec.summary(),
            "convert": conv.summary(), "ingest_refused": refused.summary(),
            "ingest_accepted_headroom": accepted.summary(),
        }))
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    std::fs::create_dir_all(&args.dir)?;
    let out = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&args.out)
        .with_context(|| format!("open {}", args.out.display()))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let fillers: Vec<_> = (0..FILLERS)
        .map(|i| request(Signal::Logs, Shape::Col8k, 1000 + i))
        .collect();
    let (filler_bytes, filler_rows) = fillers.iter().fold((0, 0), |(b, r), f| {
        let (cb, ok, _) = charged(f);
        (b + cb, r + ok)
    });
    let mut p = Probe {
        args,
        out,
        rt,
        n_dirs: 0,
        fillers,
        filler_bytes,
        filler_rows,
    };
    p.emit(json!({"part": "start", "pid": std::process::id(),
        "filler_requests": FILLERS, "filler_bytes": filler_bytes, "filler_rows": filler_rows,
        "iters": p.args.iters, "warmup": p.args.warmup}))?;
    p.outcomes()?;
    for shape in [Shape::Gen500, Shape::Col8k] {
        for sig in [Signal::Logs, Signal::Traces, Signal::Metrics] {
            p.timing(sig, shape)?;
        }
    }
    let _ = std::fs::remove_dir_all(&p.args.dir);
    Ok(())
}
