//! Segment format benchmark: the current Parquet segment encoding versus
//! Arrow IPC files with plain and dictionary-encoded arrays, on identical
//! sorted data. Evidence for ADR-0009; method and limits in BENCHMARKS.md
//! ("Segment format: Parquet vs Arrow IPC").
//!
//! ```text
//! source scripts/env.sh
//! cargo run --release -p vraxelith-bench --bin format_bench -- \
//!     --dir .tmp/format-bench --out bench-results/<date>-format
//! ```
//!
//! Writes `<out>.json` (raw samples), `<out>.plans.txt` (physical plans with
//! execution metrics) and `<out>.md` (median summary).
//!
//! Per signal and format it measures:
//! * write phases, each `--write-runs` times: dictionary preparation
//!   (dictionary formats only); encoding into memory; durable publication of
//!   those bytes through the segment writer's routine (CRC32C, temp file,
//!   fsync, rename, parent-directory fsync); and a streaming durable write in
//!   which the encoder writes straight into that routine, as the engine
//!   writes segments. Sorting is done once, before all formats.
//! * per query, `--runs` times after a POSIX_FADV_DONTNEED eviction request
//!   and `--runs` times warm: elapsed and CPU time, peak heap growth,
//!   logical reads (`rchar`, bytes returned by read syscalls) and physical
//!   reads (`read_bytes`, bytes the kernel fetched from the block device),
//!   plus page-cache residency measured with mincore after the request.
//! * the physical plan with execution metrics, and an order-independent
//!   digest of the result, which must match the current Parquet format's.
//!
//! Every query run builds a fresh DataFusion session with an explicit
//! schema, as the engine does per query, so no metadata cache carries over.

mod dataset;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::File;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ipc::CompressionType;
use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use clap::Parser;
use datafusion::datasource::file_format::options::ArrowReadOptions;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde::Serialize;
use serde_json::{Value as Json, json};
use vraxelith_model::Signal;
use vraxelith_model::synth::Rng;
use vraxelith_storage::segment::{self, SegmentOptions};

use dataset::{BASE_NS, Dataset, Probes, World};

// ---------------------------------------------------------------------------
// Heap tracking: current and peak bytes allocated through the global allocator.
// ---------------------------------------------------------------------------

struct Tracking;
static CUR: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(n: usize) {
    let c = CUR.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(c, Relaxed);
}

unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            grow(l.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            grow(l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        CUR.fetch_sub(l.size(), Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            if n > l.size() {
                grow(n - l.size());
            } else {
                CUR.fetch_sub(l.size() - n, Relaxed);
            }
        }
        q
    }
}

#[global_allocator]
static ALLOC: Tracking = Tracking;

// ---------------------------------------------------------------------------
// Measurement
// ---------------------------------------------------------------------------

#[derive(Default, Clone, Copy)]
struct Io {
    rchar: u64,
    read_bytes: u64,
    syscr: u64,
}

fn io() -> Io {
    let text = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let mut out = Io::default();
    for line in text.lines() {
        let Some((k, v)) = line.split_once(": ") else {
            continue;
        };
        let v: u64 = v.trim().parse().unwrap_or(0);
        match k {
            "rchar" => out.rchar = v,
            "read_bytes" => out.read_bytes = v,
            "syscr" => out.syscr = v,
            _ => {}
        }
    }
    out
}

fn cpu_ms() -> f64 {
    // SAFETY: getrusage writes into a zeroed, properly sized struct.
    let ru = unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut ru);
        ru
    };
    let tv = |t: libc::timeval| t.tv_sec as f64 * 1e3 + t.tv_usec as f64 / 1e3;
    tv(ru.ru_utime) + tv(ru.ru_stime)
}

#[derive(Serialize, Clone, Copy, Default)]
struct Sample {
    elapsed_ms: f64,
    cpu_ms: f64,
    peak_heap_bytes: u64,
    rchar: u64,
    read_bytes: u64,
    syscr: u64,
}

struct Meter {
    t: Instant,
    cpu: f64,
    heap0: usize,
    io: Io,
}

impl Meter {
    fn start() -> Self {
        let heap0 = CUR.load(Relaxed);
        PEAK.store(heap0, Relaxed);
        let io = io();
        Meter {
            t: Instant::now(),
            cpu: cpu_ms(),
            heap0,
            io,
        }
    }
    fn stop(self) -> Sample {
        let elapsed_ms = self.t.elapsed().as_secs_f64() * 1e3;
        let cpu = cpu_ms() - self.cpu;
        let now = io();
        Sample {
            elapsed_ms,
            cpu_ms: cpu,
            peak_heap_bytes: PEAK.load(Relaxed).saturating_sub(self.heap0) as u64,
            rchar: now.rchar - self.io.rchar,
            read_bytes: now.read_bytes - self.io.read_bytes,
            syscr: now.syscr - self.io.syscr,
        }
    }
}

/// Ask the kernel to drop the file's clean pages from the page cache.
fn evict(path: &Path) -> Result<()> {
    let f = File::open(path)?;
    // SAFETY: plain syscall on an open descriptor.
    let rc = unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    if rc != 0 {
        bail!("posix_fadvise failed: {rc}");
    }
    Ok(())
}

/// Fraction of the file's pages resident in the page cache (mincore).
fn resident(path: &Path) -> Result<f64> {
    let f = File::open(path)?;
    let len = f.metadata()?.len() as usize;
    if len == 0 {
        return Ok(0.0);
    }
    // SAFETY: read-only shared mapping of an open file, unmapped before return;
    // mincore only inspects residency and does not fault pages in.
    unsafe {
        let page = libc::sysconf(libc::_SC_PAGESIZE) as usize;
        let addr = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            f.as_raw_fd(),
            0,
        );
        if addr == libc::MAP_FAILED {
            bail!("mmap failed");
        }
        let pages = len.div_ceil(page);
        let mut v = vec![0u8; pages];
        let rc = libc::mincore(addr, len, v.as_mut_ptr());
        libc::munmap(addr, len);
        if rc != 0 {
            bail!("mincore failed");
        }
        Ok(v.iter().filter(|b| *b & 1 == 1).count() as f64 / pages as f64)
    }
}

// ---------------------------------------------------------------------------
// Formats
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
enum Codec {
    None,
    Lz4,
    Zstd3,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Parquet(Codec),
    IpcPlain(Codec),
    IpcDict(Codec),
}

const FORMATS: [Format; 8] = [
    Format::Parquet(Codec::Zstd3),
    Format::Parquet(Codec::None),
    Format::IpcPlain(Codec::None),
    Format::IpcPlain(Codec::Lz4),
    Format::IpcPlain(Codec::Zstd3),
    Format::IpcDict(Codec::None),
    Format::IpcDict(Codec::Lz4),
    Format::IpcDict(Codec::Zstd3),
];

/// Rows per IPC record batch, equal to the Parquet row-group size.
const IPC_BATCH_ROWS: usize = 64 * 1024;

impl Format {
    fn name(self) -> String {
        let c = |c: Codec| match c {
            Codec::None => "none",
            Codec::Lz4 => "lz4",
            Codec::Zstd3 => "zstd3",
        };
        match self {
            Format::Parquet(x) => format!("parquet-{}", c(x)),
            Format::IpcPlain(x) => format!("ipc-plain-{}", c(x)),
            Format::IpcDict(x) => format!("ipc-dict-{}", c(x)),
        }
    }
    fn ext(self) -> &'static str {
        match self {
            Format::Parquet(_) => "parquet",
            _ => "arrow",
        }
    }
    fn settings(self) -> Json {
        match self {
            Format::Parquet(c) => json!({
                "container": "Apache Parquet (arrow-rs ArrowWriter)",
                "settings": "segment::parquet_writer_props (ADR-0003): 64Ki-row row groups, 8Ki-row pages, page statistics, dictionary encoding (default), bloom filters on trace_id/span_id, sorting_columns",
                "compression": if c == Codec::Zstd3 { "ZSTD level 3 (current default)" } else { "UNCOMPRESSED (all other settings as current)" },
            }),
            Format::IpcPlain(c) | Format::IpcDict(c) => json!({
                "container": "Arrow IPC file format (arrow-rs FileWriter), metadata V5, default 64-byte alignment",
                "record_batch_rows": IPC_BATCH_ROWS,
                "arrays": if matches!(self, Format::IpcDict(_)) {
                    "dictionary-encoded: every Utf8 array (top level and inside maps, lists and structs) whose distinct values are at most half its non-null values, smallest signed key type that fits; one dictionary per column for the whole file"
                } else { "as produced by the converter (plain Utf8 strings)" },
                "compression": match c {
                    Codec::None => "none",
                    Codec::Lz4 => "LZ4_FRAME per buffer",
                    Codec::Zstd3 => "ZSTD level 3 per buffer",
                },
            }),
        }
    }
}

fn parquet_props(signal: Signal, codec: Codec, schema: &Schema) -> Result<WriterProperties> {
    let props = segment::parquet_writer_props(signal, &SegmentOptions::default(), schema)?;
    Ok(match codec {
        Codec::Zstd3 => props,
        Codec::None => props
            .into_builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build(),
        Codec::Lz4 => bail!("parquet-lz4 is not part of this benchmark"),
    })
}

fn ipc_options(codec: Codec) -> Result<IpcWriteOptions> {
    let o = IpcWriteOptions::default();
    Ok(match codec {
        Codec::None => o,
        Codec::Lz4 => o.try_with_compression(Some(CompressionType::LZ4_FRAME))?,
        Codec::Zstd3 => o
            .try_with_compression(Some(CompressionType::ZSTD))?
            .try_with_compression_level(Some(3))?,
    })
}

fn encode_into<W: Write + Send>(
    fmt: Format,
    signal: Signal,
    batch: &RecordBatch,
    w: W,
) -> Result<()> {
    match fmt {
        Format::Parquet(c) => {
            let props = parquet_props(signal, c, batch.schema_ref())?;
            let mut aw = ArrowWriter::try_new(w, batch.schema(), Some(props))?;
            aw.write(batch)?;
            aw.close()?;
        }
        Format::IpcPlain(c) | Format::IpcDict(c) => {
            let mut fw = FileWriter::try_new_with_options(w, &batch.schema(), ipc_options(c)?)?;
            let n = batch.num_rows();
            for off in (0..n).step_by(IPC_BATCH_ROWS) {
                fw.write(&batch.slice(off, IPC_BATCH_ROWS.min(n - off)))?;
            }
            fw.finish()?;
        }
    }
    Ok(())
}

fn key_type(distinct: usize) -> DataType {
    if distinct <= i8::MAX as usize {
        DataType::Int8
    } else if distinct <= i16::MAX as usize {
        DataType::Int16
    } else {
        DataType::Int32
    }
}

/// Target type for `a` with dictionary encoding applied to qualifying strings.
fn dict_type(a: &dyn Array, path: &str, report: &mut Vec<Json>) -> DataType {
    match a.data_type() {
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            let values = s.len() - s.null_count();
            let distinct = s.iter().flatten().collect::<HashSet<&str>>().len();
            let dict = values > 0 && distinct * 2 <= values;
            report.push(
                json!({"path": path, "values": values, "distinct": distinct, "dictionary": dict}),
            );
            if dict {
                DataType::Dictionary(Box::new(key_type(distinct)), Box::new(DataType::Utf8))
            } else {
                DataType::Utf8
            }
        }
        DataType::List(f) => {
            let inner = dict_type(
                a.as_list::<i32>().values().as_ref(),
                &format!("{path}[]"),
                report,
            );
            DataType::List(Arc::new(f.as_ref().clone().with_data_type(inner)))
        }
        DataType::Struct(fields) => {
            let s = a.as_struct();
            let fields: Vec<_> = fields
                .iter()
                .zip(s.columns())
                .map(|(f, c)| {
                    let t = dict_type(c.as_ref(), &format!("{path}.{}", f.name()), report);
                    f.as_ref().clone().with_data_type(t)
                })
                .collect();
            DataType::Struct(fields.into())
        }
        DataType::Map(f, sorted) => {
            let inner = dict_type(a.as_map().entries(), path, report);
            DataType::Map(Arc::new(f.as_ref().clone().with_data_type(inner)), *sorted)
        }
        other => other.clone(),
    }
}

fn dict_encode(batch: &RecordBatch) -> Result<(RecordBatch, Json)> {
    let schema = batch.schema();
    let mut report = Vec::new();
    let mut fallbacks = Vec::new();
    let mut fields = Vec::new();
    let mut cols: Vec<ArrayRef> = Vec::new();
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        let target = dict_type(c.as_ref(), f.name(), &mut report);
        if &target == c.data_type() {
            fields.push(f.as_ref().clone());
            cols.push(c.clone());
            continue;
        }
        match arrow::compute::cast(c, &target) {
            Ok(a) => {
                fields.push(f.as_ref().clone().with_data_type(target));
                cols.push(a);
            }
            Err(e) => {
                fallbacks.push(json!({"column": f.name(), "error": e.to_string()}));
                fields.push(f.as_ref().clone());
                cols.push(c.clone());
            }
        }
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok((
        RecordBatch::try_new(schema, cols)?,
        json!({"strings": report, "cast_fallbacks": fallbacks}),
    ))
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

struct Query {
    id: &'static str,
    what: &'static str,
    sql: String,
}

fn ts(ns: u64) -> String {
    format!("to_timestamp_nanos({ns})")
}

fn queries(signal: Signal, p: &Probes) -> Vec<Query> {
    let min = 60_000_000_000u64;
    let (lo, hi) = (BASE_NS + 30 * min, BASE_NS + 30 * min + 36_000_000_000);
    let q = |id, what, sql: String| Query { id, what, sql };
    match signal {
        Signal::Logs => vec![
            q("window_rows", "all columns for 1% of the hour",
              format!("SELECT * FROM logs WHERE timestamp >= {} AND timestamp < {}", ts(lo), ts(hi))),
            q("service_errors", "count ERROR+ for one service",
              format!("SELECT count(*) FROM logs WHERE service_name = '{}' AND severity_number >= 17", p.service)),
            q("body_search", "substring search over every body",
              "SELECT count(*) FROM logs WHERE body LIKE '%timeout%'".into()),
            q("attr_needle", "one user.id value in the attribute map",
              format!("SELECT timestamp, service_name, body FROM logs WHERE attributes['user.id'] = '{}' ORDER BY timestamp, service_name", p.user_id)),
            q("trace_logs", "logs of one trace",
              format!("SELECT timestamp, body FROM logs WHERE trace_id = '{}' ORDER BY timestamp", p.trace_id)),
            q("severity_counts", "group by two low-cardinality columns",
              "SELECT service_name, severity_text, count(*) AS n FROM logs GROUP BY 1, 2 ORDER BY 1, 2".into()),
            q("full_scan", "every column of every row", "SELECT * FROM logs".into()),
        ],
        Signal::Traces => vec![
            q("trace_lookup", "all spans of one trace",
              format!("SELECT * FROM spans WHERE trace_id = '{}' ORDER BY start_time, span_id", p.trace_id)),
            q("window_count", "count spans in 1% of the hour",
              format!("SELECT count(*) FROM spans WHERE start_time >= {} AND start_time < {}", ts(lo), ts(hi))),
            q("op_latency", "latency per service and operation",
              "SELECT service_name, name, count(*) AS n, round(avg(duration_ns)) AS avg_ns, max(duration_ns) AS max_ns FROM spans GROUP BY 1, 2 ORDER BY 1, 2".into()),
            q("route_errors", "errors for one route (attribute map)",
              format!("SELECT count(*) FROM spans WHERE status_code = 2 AND attributes['http.route'] = '{}'", p.route)),
            q("full_scan", "every column of every row", "SELECT * FROM spans".into()),
        ],
        Signal::Metrics => vec![
            q("series_window", "one series over 10 minutes",
              format!("SELECT timestamp, value_double FROM metrics WHERE metric_name = '{}' AND series_id = {} AND timestamp >= {} AND timestamp < {} ORDER BY timestamp",
                      p.metric, p.series_id, ts(BASE_NS + 10 * min), ts(BASE_NS + 20 * min))),
            q("metric_rollup", "one metric averaged per service",
              format!("SELECT service_name, count(*) AS n, round(avg(value_double), 6) AS avg_v FROM metrics WHERE metric_name = '{}' GROUP BY 1 ORDER BY 1", p.metric)),
            q("histogram_totals", "sum histogram counts per metric",
              "SELECT metric_name, sum(\"count\") AS n, round(sum(\"sum\"), 3) AS s FROM metrics WHERE metric_type = 'histogram' GROUP BY 1 ORDER BY 1".into()),
            q("full_scan", "every column of every row", "SELECT * FROM metrics".into()),
        ],
    }
}

/// Order-independent digest of a result: sum of per-row hashes of the
/// displayed cell values (dictionary and plain strings display the same).
fn digest(batches: &[RecordBatch]) -> Result<(usize, String)> {
    let opts = FormatOptions::default().with_null("<null>");
    let mut acc = 0u64;
    let mut rows = 0;
    let mut cell = String::new();
    for b in batches {
        let fmts = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for r in 0..b.num_rows() {
            let mut h = xxhash_rust::xxh3::Xxh3::new();
            for f in &fmts {
                cell.clear();
                write!(cell, "{}", f.value(r))?;
                h.update(cell.as_bytes());
                h.update(&[0x1f]);
            }
            acc = acc.wrapping_add(h.digest());
        }
        rows += b.num_rows();
    }
    Ok((rows, format!("{acc:016x}")))
}

async fn run_query(
    fmt: Format,
    signal: Signal,
    path: &Path,
    schema: &Schema,
    sql: &str,
    partitions: usize,
) -> Result<(Vec<RecordBatch>, Arc<dyn ExecutionPlan>)> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_batch_size(8192);
    let o = cfg.options_mut();
    o.execution.parquet.pushdown_filters = true;
    o.execution.parquet.reorder_filters = true;
    o.execution.parquet.bloom_filter_on_read = true;
    o.execution.parquet.enable_page_index = true;
    let ctx = SessionContext::new_with_config(cfg);
    let table = signal.table_name();
    let p = path.to_str().context("utf-8 path")?;
    match fmt {
        Format::Parquet(_) => {
            ctx.register_parquet(table, p, ParquetReadOptions::default().schema(schema))
                .await?
        }
        _ => {
            ctx.register_arrow(table, p, ArrowReadOptions::default().schema(schema))
                .await?
        }
    }
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let out = collect(plan.clone(), ctx.task_ctx()).await?;
    Ok((out, plan))
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(about = "Segment format benchmark: Parquet vs Arrow IPC (ADR-0009)")]
struct Args {
    /// Directory for the segment files (deleted and recreated).
    #[arg(long, default_value = ".tmp/format-bench")]
    dir: PathBuf,
    /// Output prefix: writes <out>.json, <out>.plans.txt and <out>.md.
    #[arg(long)]
    out: PathBuf,
    /// Rows per signal.
    #[arg(long, default_value_t = 1_000_000)]
    rows: usize,
    /// DataFusion target partitions to run every query with.
    #[arg(long, default_value = "1,8", value_delimiter = ',')]
    partitions: Vec<usize>,
    /// Timed runs per query, both after eviction and warm.
    #[arg(long, default_value_t = 5)]
    runs: usize,
    /// Repetitions of each write phase.
    #[arg(long, default_value_t = 3)]
    write_runs: usize,
    #[arg(long, default_value = "logs,spans,metrics", value_delimiter = ',')]
    signals: Vec<String>,
    #[arg(long, default_value_t = 42)]
    seed: u64,
}

fn sh(cmd: &str, args: &[&str]) -> String {
    Command::new(cmd)
        .args(args)
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

fn environment(dir: &Path) -> Json {
    let lock = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.lock"))
        .unwrap_or_default();
    let mut versions = serde_json::Map::new();
    let wanted = [
        "arrow",
        "arrow-ipc",
        "parquet",
        "datafusion",
        "datafusion-datasource-arrow",
        "object_store",
        "zstd",
        "lz4_flex",
    ];
    let mut lines = lock.lines();
    while let Some(l) = lines.next() {
        if let Some(name) = l
            .strip_prefix("name = \"")
            .and_then(|r| r.strip_suffix('"'))
            && wanted.contains(&name)
            && let Some(v) = lines
                .next()
                .and_then(|v| v.strip_prefix("version = \""))
                .and_then(|r| r.strip_suffix('"'))
        {
            versions
                .entry(name.to_string())
                .and_modify(|e| *e = json!(format!("{}, {v}", e.as_str().unwrap_or(""))))
                .or_insert(json!(v));
        }
    }
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    json!({
        "git_commit": sh("git", &["rev-parse", "HEAD"]),
        "git_dirty": !sh("git", &["status", "--porcelain", "--untracked-files=no"]).is_empty(),
        "rustc": sh("rustc", &["-V"]),
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "kernel": sh("uname", &["-r"]),
        "cpu": cpuinfo.lines().find(|l| l.starts_with("model name")).and_then(|l| l.split(": ").nth(1)).unwrap_or(""),
        "logical_cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "mem_total": meminfo.lines().next().unwrap_or(""),
        "filesystem": sh("findmnt", &["-n", "-o", "SOURCE,FSTYPE,OPTIONS", "-T", dir.to_str().unwrap_or(".")]),
        "crates": versions,
    })
}

fn median(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

fn med(samples: &[Sample], f: impl Fn(&Sample) -> f64) -> f64 {
    median(samples.iter().map(f).collect())
}

struct WriteResult {
    file: PathBuf,
    schema: SchemaRef,
    json: Json,
}

fn write_phase(fmt: Format, d: &Dataset, dir: &Path, runs: usize) -> Result<WriteResult> {
    let signal = d.signal;
    let mut prep = Vec::new();
    let mut dict_report = Json::Null;
    let batch = if matches!(fmt, Format::IpcDict(_)) {
        let mut out = None;
        for _ in 0..runs {
            drop(out.take()); // free the previous run before measuring
            let m = Meter::start();
            let r = dict_encode(&d.batch)?;
            prep.push(m.stop());
            out = Some(r);
        }
        let (b, report) = out.expect("runs > 0");
        dict_report = report;
        b
    } else {
        d.batch.clone()
    };

    let mut encode = Vec::new();
    let mut bytes = Vec::new();
    for _ in 0..runs {
        drop(std::mem::take(&mut bytes)); // free the previous run before measuring
        let m = Meter::start();
        let mut buf = Vec::new();
        encode_into(fmt, signal, &batch, &mut buf)?;
        encode.push(m.stop());
        bytes = buf;
    }

    let publish_path = dir.join(format!(
        "{}.{}.publish.{}",
        signal.table_name(),
        fmt.name(),
        fmt.ext()
    ));
    let mut publish = Vec::new();
    for _ in 0..runs {
        let m = Meter::start();
        segment::write_bytes_atomic(&publish_path, &bytes)?;
        publish.push(m.stop());
    }
    std::fs::remove_file(&publish_path)?;

    let file = dir.join(format!(
        "{}.{}.{}",
        signal.table_name(),
        fmt.name(),
        fmt.ext()
    ));
    let mut streaming = Vec::new();
    let mut crc = 0;
    for _ in 0..runs {
        let m = Meter::start();
        let written = segment::write_atomic_with(&file, |w| {
            encode_into(fmt, signal, &batch, w)
                .map_err(|e| vraxelith_storage::Error::InvalidArgument(e.to_string()))
        })?;
        streaming.push(m.stop());
        crc = written.crc32c;
    }
    let identical = crc32c::crc32c(&bytes) == crc;

    let matches_production = if fmt == Format::Parquet(Codec::Zstd3) {
        let p = dir.join("production-writer.parquet");
        let w = segment::write_parquet(signal, &batch, &p, &SegmentOptions::default())?;
        std::fs::remove_file(&p)?;
        Some(w.crc32c == crc)
    } else {
        None
    };
    let size = std::fs::metadata(&file)?.len();
    let json = json!({
        "format": fmt.name(),
        "settings": fmt.settings(),
        "file_bytes": size,
        "bytes_per_row": size as f64 / batch.num_rows() as f64,
        "encode_only_equals_streaming_bytes": identical,
        "streaming_equals_production_write_parquet": matches_production,
        "dictionary": dict_report,
        "write": {"prep": prep, "encode": encode, "publish": publish, "streaming": streaming},
    });
    Ok(WriteResult {
        file,
        schema: batch.schema(),
        json,
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if args.runs == 0 || args.write_runs == 0 {
        bail!("--runs and --write-runs must be at least 1");
    }
    if args.dir.exists() {
        std::fs::remove_dir_all(&args.dir)?;
    }
    std::fs::create_dir_all(&args.dir)?;
    if let Some(parent) = args.out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let mut plans = String::new();
    let mut signals_json = Vec::new();
    let world = World::new(&mut Rng::new(args.seed));

    for name in &args.signals {
        let signal = Signal::from_table_name(match name.as_str() {
            "traces" => "spans",
            n => n,
        })
        .with_context(|| format!("unknown signal {name}"))?;
        let t = Instant::now();
        let d = match signal {
            Signal::Logs => dataset::logs(args.rows, &world, args.seed),
            Signal::Traces => dataset::spans(args.rows, &world, args.seed),
            Signal::Metrics => dataset::metrics(args.rows, &world, args.seed),
        };
        eprintln!(
            "{}: generated {} rows in {:.1}s",
            signal.table_name(),
            d.batch.num_rows(),
            t.elapsed().as_secs_f64()
        );
        let qs = queries(signal, &d.probes);
        let mut reference: HashMap<(usize, &str), (usize, String)> = HashMap::new();
        let mut formats_json = Vec::new();
        for fmt in FORMATS {
            let w = write_phase(fmt, &d, &args.dir, args.write_runs)?;
            eprintln!("  {}: {} bytes", fmt.name(), w.json["file_bytes"]);
            let mut qjson = Vec::new();
            for &partitions in &args.partitions {
                for q in &qs {
                    let (out, plan) =
                        run_query(fmt, signal, &w.file, &w.schema, &q.sql, partitions)
                            .await
                            .with_context(|| {
                                format!("{} {} {}", signal.table_name(), fmt.name(), q.id)
                            })?;
                    let (rows, dig) = digest(&out)?;
                    drop(out);
                    let _ = writeln!(
                        plans,
                        "=== {} | {} | {} | partitions={partitions}\n{}\n{}",
                        signal.table_name(),
                        fmt.name(),
                        q.id,
                        q.sql,
                        DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true)
                    );
                    let matches = match reference.get(&(partitions, q.id)) {
                        Some(r) => *r == (rows, dig.clone()),
                        None => {
                            reference.insert((partitions, q.id), (rows, dig.clone()));
                            true
                        }
                    };
                    if !matches {
                        eprintln!("  RESULT MISMATCH: {} {} p={partitions}", fmt.name(), q.id);
                    }
                    let mut evicted = Vec::new();
                    for _ in 0..args.runs {
                        evict(&w.file)?;
                        let res = resident(&w.file)?;
                        let m = Meter::start();
                        let (out, _) =
                            run_query(fmt, signal, &w.file, &w.schema, &q.sql, partitions).await?;
                        let s = m.stop();
                        drop(out);
                        evicted.push(json!({"sample": s, "resident_after_eviction_request": res}));
                    }
                    let mut warm = Vec::new();
                    for _ in 0..args.runs {
                        let m = Meter::start();
                        let (out, _) =
                            run_query(fmt, signal, &w.file, &w.schema, &q.sql, partitions).await?;
                        warm.push(m.stop());
                        drop(out);
                    }
                    qjson.push(json!({
                        "query": q.id, "description": q.what, "sql": q.sql, "partitions": partitions,
                        "rows": rows, "digest": dig, "matches_reference": matches,
                        "evicted": evicted, "warm": warm,
                    }));
                }
            }
            let mut fj = w.json;
            fj["queries"] = Json::Array(qjson);
            formats_json.push(fj);
            std::fs::remove_file(&w.file)?;
        }
        signals_json.push(json!({
            "signal": signal.table_name(),
            "dataset": d.stats,
            "probes": format!("{:?}", d.probes),
            "formats": formats_json,
        }));
    }

    let result = json!({
        "benchmark": "segment-format",
        "version": 1,
        "started_unix": started,
        "command": std::env::args().collect::<Vec<_>>(),
        "environment": environment(&args.dir),
        "dataset": dataset::definition(),
        "config": {
            "rows_per_signal": args.rows, "partitions": args.partitions, "runs": args.runs,
            "write_runs": args.write_runs, "seed": args.seed, "datafusion_batch_size": 8192,
            "parquet_read": "pushdown_filters, reorder_filters, bloom_filter_on_read, enable_page_index all true (as the engine's ParquetSource)",
            "session": "fresh SessionContext with explicit schema per run (no metadata cache reuse)",
            "query_timing": "from session creation to the last collected batch",
        },
        "signals": signals_json,
    });
    let with_ext = |ext: &str| {
        let mut p = args.out.clone().into_os_string();
        p.push(ext);
        PathBuf::from(p)
    };
    std::fs::write(with_ext(".json"), serde_json::to_string_pretty(&result)?)?;
    std::fs::write(with_ext(".plans.txt"), plans)?;
    let md = summarize(&result)?;
    std::fs::write(with_ext(".md"), &md)?;
    println!("{md}");
    Ok(())
}

fn samples(v: &Json) -> Vec<Sample> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|s| {
                    let s = s.get("sample").unwrap_or(s);
                    let f = |k: &str| s[k].as_f64().unwrap_or(f64::NAN);
                    Sample {
                        elapsed_ms: f("elapsed_ms"),
                        cpu_ms: f("cpu_ms"),
                        peak_heap_bytes: f("peak_heap_bytes") as u64,
                        rchar: f("rchar") as u64,
                        read_bytes: f("read_bytes") as u64,
                        syscr: f("syscr") as u64,
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

const MB: f64 = 1e6;

fn summarize(r: &Json) -> Result<String> {
    let mut o = String::new();
    writeln!(o, "# Segment format benchmark summary\n")?;
    writeln!(
        o,
        "Medians of the raw samples in the matching `.json` file. MB = 10^6 bytes.\n"
    )?;
    for s in r["signals"].as_array().context("signals")? {
        let sig = s["signal"].as_str().unwrap_or("");
        writeln!(
            o,
            "## {sig}: {} rows, Arrow in memory {:.1} MB\n",
            s["dataset"]["rows"],
            s["dataset"]["arrow_bytes"].as_f64().unwrap_or(0.0) / MB
        )?;
        writeln!(
            o,
            "| format | file MB | B/row | dict prep ms | encode ms (CPU) | encode peak heap MB | publish ms (CPU) | streaming write ms (CPU) | streaming peak heap MB |"
        )?;
        writeln!(o, "|---|---|---|---|---|---|---|---|---|")?;
        for f in s["formats"].as_array().context("formats")? {
            let w = &f["write"];
            let (prep, enc, publ, st) = (
                samples(&w["prep"]),
                samples(&w["encode"]),
                samples(&w["publish"]),
                samples(&w["streaming"]),
            );
            writeln!(
                o,
                "| {} | {:.1} | {:.1} | {} | {:.0} ({:.0}) | {:.0} | {:.0} ({:.0}) | {:.0} ({:.0}) | {:.0} |",
                f["format"].as_str().unwrap_or(""),
                f["file_bytes"].as_f64().unwrap_or(0.0) / MB,
                f["bytes_per_row"].as_f64().unwrap_or(0.0),
                if prep.is_empty() {
                    "-".to_string()
                } else {
                    format!("{:.0}", med(&prep, |x| x.elapsed_ms))
                },
                med(&enc, |x| x.elapsed_ms),
                med(&enc, |x| x.cpu_ms),
                med(&enc, |x| x.peak_heap_bytes as f64) / MB,
                med(&publ, |x| x.elapsed_ms),
                med(&publ, |x| x.cpu_ms),
                med(&st, |x| x.elapsed_ms),
                med(&st, |x| x.cpu_ms),
                med(&st, |x| x.peak_heap_bytes as f64) / MB,
            )?;
        }
        let parts: Vec<u64> = r["config"]["partitions"]
            .as_array()
            .map(|a| a.iter().filter_map(|x| x.as_u64()).collect())
            .unwrap_or_default();
        for p in parts {
            writeln!(o, "\n### {sig} queries, target_partitions = {p}\n")?;
            writeln!(
                o,
                "| query | format | rows | same result | warm ms (CPU) | after eviction ms (CPU) | logical read MB | physical read MB | resident after request | peak heap MB |"
            )?;
            writeln!(o, "|---|---|---|---|---|---|---|---|---|---|")?;
            let formats = s["formats"].as_array().context("formats")?;
            let ids: Vec<String> = formats[0]["queries"]
                .as_array()
                .map(|a| {
                    let mut seen = Vec::new();
                    for q in a {
                        let id = q["query"].as_str().unwrap_or("").to_string();
                        if !seen.contains(&id) {
                            seen.push(id);
                        }
                    }
                    seen
                })
                .unwrap_or_default();
            for id in ids {
                for f in formats {
                    let Some(q) = f["queries"].as_array().and_then(|a| {
                        a.iter()
                            .find(|q| q["query"] == id.as_str() && q["partitions"] == p)
                    }) else {
                        continue;
                    };
                    let (warm, ev) = (samples(&q["warm"]), samples(&q["evicted"]));
                    let res = q["evicted"]
                        .as_array()
                        .map(|a| {
                            a.iter()
                                .filter_map(|e| e["resident_after_eviction_request"].as_f64())
                                .fold(0.0, f64::max)
                        })
                        .unwrap_or(f64::NAN);
                    writeln!(
                        o,
                        "| {id} | {} | {} | {} | {:.1} ({:.0}) | {:.1} ({:.0}) | {:.2} | {:.2} | {:.0}% | {:.1} |",
                        f["format"].as_str().unwrap_or(""),
                        q["rows"],
                        if q["matches_reference"].as_bool() == Some(true) {
                            "yes"
                        } else {
                            "NO"
                        },
                        med(&warm, |x| x.elapsed_ms),
                        med(&warm, |x| x.cpu_ms),
                        med(&ev, |x| x.elapsed_ms),
                        med(&ev, |x| x.cpu_ms),
                        med(&ev, |x| x.rchar as f64) / MB,
                        med(&ev, |x| x.read_bytes as f64) / MB,
                        res * 100.0,
                        med(&ev, |x| x.peak_heap_bytes as f64) / MB,
                    )?;
                }
            }
        }
        writeln!(o)?;
    }
    Ok(o)
}
