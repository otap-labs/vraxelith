//! Bodies of the cargo-fuzz targets in `fuzz_targets/` (PLAN step 3; table,
//! commands and results in `docs/fuzzing.md`).
//!
//! Every target calls the production decoder. A decoder returning an error
//! for malformed input is the expected outcome; the targets assert only the
//! documented invariants of accepted input. Decoders that take a path get a
//! fresh file in a per-process scratch directory under `$TMPDIR`.
//!
//! File targets read a mode byte first. With bit 0 set, the harness
//! recomputes the format's checksums before decoding, so mutations reach the
//! structural checks behind them instead of stopping at the first CRC.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use prost::Message;
use vraxelith_model::Signal;
use vraxelith_model::convert::{Converted, convert_logs, convert_metrics, convert_spans};
use vraxelith_storage::manifest::MANIFEST_FILE;
use vraxelith_storage::payload::IngestPayload;
use vraxelith_storage::{Manifest, TraceFilter, segment};
use vraxelith_wal::format::{RECORD_HEADER_LEN, SEGMENT_HEADER_LEN};
use vraxelith_wal::watermark::{self, SLOT_STRIDE};
use vraxelith_wal::{Record, ScanEnd, Wal, WalConfig, WatermarkState};

/// Largest record the WAL targets accept: the engine's default
/// `EngineConfig::max_record_bytes`.
const MAX_RECORD_BYTES: usize = 64 << 20;

fn scratch() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let d = std::env::temp_dir().join(format!("vraxelith-fuzz-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).expect("scratch directory");
        d
    })
}

/// Directory `name` inside the scratch directory, created once. Targets
/// that decode a single file overwrite it each run.
fn dir(name: &str) -> PathBuf {
    let d = scratch().join(name);
    if !d.is_dir() {
        fs::create_dir_all(&d).expect("scratch subdirectory");
    }
    d
}

/// Directory `name` emptied of files, for targets whose decoder may create
/// or rename files (recovery, manifest round trip).
fn fresh(name: &str) -> PathBuf {
    let d = dir(name);
    for e in fs::read_dir(&d).expect("read scratch directory") {
        let p = e.expect("scratch entry").path();
        if p.is_dir() {
            fs::remove_dir_all(&p).expect("clear scratch directory");
        } else {
            fs::remove_file(&p).expect("clear scratch file");
        }
    }
    d
}

fn split_mode(data: &[u8]) -> Option<(bool, Vec<u8>)> {
    let (&mode, rest) = data.split_first()?;
    Some((mode & 1 == 1, rest.to_vec()))
}

// ---------------------------------------------------------------------------
// Checksum fixers
// ---------------------------------------------------------------------------

/// Recompute the segment header CRC and every record CRC that the record
/// length fields frame.
pub fn fix_wal_segment(b: &mut [u8]) {
    if b.len() >= SEGMENT_HEADER_LEN {
        let crc = crc32c::crc32c(&b[0..28]);
        b[28..32].copy_from_slice(&crc.to_le_bytes());
    }
    let mut off = SEGMENT_HEADER_LEN;
    while off + RECORD_HEADER_LEN <= b.len() {
        let len = u32::from_le_bytes(b[off + 4..off + 8].try_into().expect("4 bytes")) as usize;
        let Some(end) = (off + RECORD_HEADER_LEN).checked_add(len) else {
            break;
        };
        if end > b.len() {
            break;
        }
        let crc = crc32c::crc32c(&b[off + 4..end]);
        b[off..off + 4].copy_from_slice(&crc.to_le_bytes());
        off = end;
    }
}

/// Recompute the CRC of each non-empty watermark slot.
pub fn fix_watermark(b: &mut [u8]) {
    for at in [0, SLOT_STRIDE as usize] {
        // Version 2 slots (magic `VRXSYNC2`) are 52 bytes with the CRC over
        // 0..48 at 48; version 1 slots are 44 bytes with the CRC at 40.
        let body = if b.len() >= at + 8 && &b[at..at + 8] == b"VRXSYNC2" { 48 } else { 40 };
        if b.len() >= at + body + 4 && b[at..at + body + 4].iter().any(|&x| x != 0) {
            let crc = crc32c::crc32c(&b[at..at + body]);
            b[at + body..at + body + 4].copy_from_slice(&crc.to_le_bytes());
        }
    }
}

/// Recompute the envelope CRC over the `body` string, keeping everything
/// else (including a mutated magic or version) as it is.
pub fn fix_manifest(b: &mut Vec<u8>) {
    let Ok(serde_json::Value::Object(mut env)) = serde_json::from_slice::<serde_json::Value>(b)
    else {
        return;
    };
    let Some(crc) = env
        .get("body")
        .and_then(|v| v.as_str())
        .map(|s| crc32c::crc32c(s.as_bytes()))
    else {
        return;
    };
    env.insert("crc32c".into(), crc.into());
    *b = serde_json::to_vec(&env).expect("serialize JSON");
}

// ---------------------------------------------------------------------------
// WAL
// ---------------------------------------------------------------------------

/// `scan_segment` on one segment file.
pub fn wal_segment(data: &[u8]) {
    let Some((fix, mut bytes)) = split_mode(data) else {
        return;
    };
    if fix {
        fix_wal_segment(&mut bytes);
    }
    let dir = dir("segment");
    let path = dir.join("00000000000000000001.wal");
    fs::write(&path, &bytes).expect("write input");
    let mut seen: Vec<(u64, usize)> = Vec::new();
    let Ok(scan) = vraxelith_wal::scan_segment(&path, MAX_RECORD_BYTES, |r: Record| {
        seen.push((r.seq, r.payload.len()));
        Ok(())
    }) else {
        return;
    };
    assert_eq!(scan.file_len, bytes.len() as u64);
    assert!(scan.valid_len <= scan.file_len);
    assert_eq!(scan.records, seen.len() as u64);
    assert_eq!(scan.last_seq, seen.last().map(|s| s.0));
    let mut expected = Some(scan.header.base_seq);
    let mut valid = SEGMENT_HEADER_LEN as u64;
    for &(seq, len) in &seen {
        assert_eq!(Some(seq), expected, "sequence numbers must be contiguous");
        assert!(len <= MAX_RECORD_BYTES);
        expected = seq.checked_add(1);
        valid += (RECORD_HEADER_LEN + len) as u64;
    }
    assert_eq!(
        scan.valid_len, valid,
        "valid prefix = header + delivered records"
    );
    match scan.end {
        ScanEnd::Clean => assert_eq!(scan.valid_len, scan.file_len),
        ScanEnd::Invalid { offset, .. } => assert_eq!(offset, scan.valid_len),
    }
}

/// Independent oracle for the watermark rules documented in
/// `vraxelith_wal::watermark`: wrong length or any damaged written slot is
/// corruption, a version 1 slot newer than a version 2 slot is corruption,
/// no written slot is `NeverWritten`, otherwise the valid slot with the
/// highest counter wins.
enum Expect {
    Corrupt,
    NeverWritten,
    Exact(Vec<(u64, u64, u64)>), // acceptable (segment_base, offset, last_seq)
}

fn watermark_oracle(b: &[u8]) -> Expect {
    if b.len() != 2 * SLOT_STRIDE as usize {
        return Expect::Corrupt;
    }
    let u = |s: &[u8], at: usize| u64::from_le_bytes(s[at..at + 8].try_into().expect("8 bytes"));
    let mut valid = Vec::new();
    let mut versions = Vec::new();
    for at in [0, SLOT_STRIDE as usize] {
        let s = &b[at..at + 52];
        if s.iter().all(|&x| x == 0) {
            continue;
        }
        let (v2, body) = match &s[0..8] {
            b"VRXSYNC2" => (true, 48),
            b"VRXSYNC1" => (false, 40),
            _ => return Expect::Corrupt,
        };
        let crc = u32::from_le_bytes(s[body..body + 4].try_into().expect("4 bytes"));
        if crc32c::crc32c(&s[0..body]) != crc {
            return Expect::Corrupt;
        }
        // A version 1 slot is 44 bytes; the rest of its area is empty.
        if !v2 && s[44..52].iter().any(|&x| x != 0) {
            return Expect::Corrupt;
        }
        // The writer can never reach counter u64::MAX (one increment per
        // commit), so such a slot counts as damaged.
        if u(s, 8) == u64::MAX {
            return Expect::Corrupt;
        }
        valid.push((u(s, 8), (u(s, 16), u(s, 24), u(s, 32))));
        versions.push((u(s, 8), v2));
    }
    // This build writes only version 2: a version 1 slot newer than a
    // version 2 slot did not come from the update protocol.
    if versions.iter().any(|&(c1, v2)| !v2 && versions.iter().any(|&(c2, w2)| w2 && c2 < c1)) {
        return Expect::Corrupt;
    }
    let Some(max) = valid.iter().map(|v| v.0).max() else {
        return Expect::NeverWritten;
    };
    Expect::Exact(
        valid
            .into_iter()
            .filter(|v| v.0 == max)
            .map(|v| v.1)
            .collect(),
    )
}

/// `watermark::read` on one `SYNCED` file, checked against the oracle.
pub fn wal_watermark(data: &[u8]) {
    let Some((fix, mut bytes)) = split_mode(data) else {
        return;
    };
    if fix {
        fix_watermark(&mut bytes);
    }
    let dir = dir("watermark");
    fs::write(dir.join(vraxelith_wal::WATERMARK_FILE), &bytes).expect("write input");
    let got = watermark::read(&dir);
    match (watermark_oracle(&bytes), got) {
        (Expect::Corrupt, Err(vraxelith_wal::WalError::Corruption { .. })) => {}
        (Expect::NeverWritten, Ok(WatermarkState::NeverWritten)) => {}
        (Expect::Exact(ok), Ok(WatermarkState::Exact(w))) => {
            assert!(
                ok.contains(&(w.segment_base, w.offset, w.last_seq)),
                "{w:?} not newest"
            );
        }
        (_, got) => panic!("watermark read disagrees with the documented rules: {got:?}"),
    }
}

fn replay_all(wal: &Wal) -> Vec<(u64, u8, Bytes)> {
    let mut v = Vec::new();
    wal.replay(1, |r| {
        v.push((r.seq, r.kind, r.payload));
        Ok(())
    })
    .expect("replay after a successful open");
    v
}

/// `Wal::open` (recovery) on a directory with an optional `SYNCED` file
/// and one segment. Mode bit 1: the first 8 KiB after the mode byte are the
/// `SYNCED` file, the rest is the segment.
pub fn wal_recovery(data: &[u8]) {
    let Some((&mode, rest)) = data.split_first() else {
        return;
    };
    let (synced, segment) = if mode & 2 == 2 {
        rest.split_at(rest.len().min(2 * SLOT_STRIDE as usize))
    } else {
        (&[][..], rest)
    };
    let (mut synced, mut segment) = (synced.to_vec(), segment.to_vec());
    if mode & 1 == 1 {
        fix_watermark(&mut synced);
        fix_wal_segment(&mut segment);
    }
    let dir = fresh("recovery");
    let base = if segment.len() >= 20 {
        u64::from_le_bytes(segment[12..20].try_into().expect("8 bytes"))
    } else {
        1
    };
    fs::write(dir.join(vraxelith_wal::segment_file_name(base)), &segment).expect("write input");
    if mode & 2 == 2 {
        fs::write(dir.join(vraxelith_wal::WATERMARK_FILE), &synced).expect("write input");
    }
    let mut cfg = WalConfig::new(&dir);
    cfg.max_record_bytes = MAX_RECORD_BYTES;
    cfg.segment_bytes = 4 << 20;
    let Ok((wal, _)) = Wal::open(cfg.clone()) else {
        return;
    };
    let first = replay_all(&wal);
    for w in first.windows(2) {
        assert_eq!(
            w[0].0.checked_add(1),
            Some(w[1].0),
            "replay must be contiguous"
        );
    }
    wal.close().expect("close a recovered WAL");
    drop(wal);
    // Recovery leaves a consistent log: reopening changes nothing.
    let (wal, report) = Wal::open(cfg).expect("a recovered WAL must reopen");
    assert_eq!(report.truncated_bytes, 0, "second recovery truncated data");
    assert_eq!(
        replay_all(&wal),
        first,
        "second recovery replays different records"
    );
}

/// The engine's replay decode chain: WAL payload envelope, then the OTLP
/// request inside it, then conversion. Input: payload kind byte, payload.
pub fn wal_payload(data: &[u8]) {
    let Some((&kind, rest)) = data.split_first() else {
        return;
    };
    let Ok(p) = IngestPayload::decode(kind, Bytes::copy_from_slice(rest)) else {
        return;
    };
    assert_eq!(p.signal.as_u8(), kind);
    assert_eq!(
        IngestPayload::decode(kind, p.encode()).expect("re-decode"),
        p
    );
    otlp(p.signal, &p.request, p.ingest_ns);
}

// ---------------------------------------------------------------------------
// Manifest and trace filter
// ---------------------------------------------------------------------------

/// `Manifest::load` on one `MANIFEST` file; accepted manifests round-trip.
pub fn manifest(data: &[u8]) {
    let Some((fix, mut bytes)) = split_mode(data) else {
        return;
    };
    if fix {
        fix_manifest(&mut bytes);
    }
    let dir = dir("manifest");
    fs::write(dir.join(MANIFEST_FILE), &bytes).expect("write input");
    let Ok(Some(m)) = Manifest::load(&dir) else {
        return;
    };
    let out = fresh("manifest-roundtrip");
    m.store(&out).expect("store a loaded manifest");
    let back = Manifest::load(&out).expect("reload").expect("present");
    assert_eq!(back, m, "manifest does not round-trip");
}

/// `TraceFilter::from_bytes` (what `TraceFilter::load` runs after its CRC
/// check) and lookups on accepted filters.
pub fn trace_filter(data: &[u8]) {
    let Ok(f) = TraceFilter::from_bytes(data.to_vec()) else {
        return;
    };
    let _ = f.size_bytes();
    for i in 0..16u64 {
        let id = format!(
            "{:032x}",
            (i as u128).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)
        );
        let _ = f.may_contain(&id);
    }
}

// ---------------------------------------------------------------------------
// OTLP decode and conversion
// ---------------------------------------------------------------------------

fn check(signal: Signal, r: Result<Converted, vraxelith_model::ConvertError>, total: u64) {
    let Ok(c) = r else { return };
    assert_eq!(
        c.accepted() + c.rejected,
        total,
        "every item is accepted or rejected"
    );
    assert_eq!(c.batch.schema(), signal.schema());
    if c.rejected > 0 {
        assert!(c.first_error.is_some());
    }
}

fn otlp(signal: Signal, b: &[u8], ingest_ns: i64) {
    match signal {
        Signal::Logs => {
            let Ok(req) = ExportLogsServiceRequest::decode(b) else {
                return;
            };
            let total = req
                .resource_logs
                .iter()
                .flat_map(|r| &r.scope_logs)
                .map(|s| s.log_records.len() as u64)
                .sum();
            check(signal, convert_logs(&req, ingest_ns), total);
        }
        Signal::Traces => {
            let Ok(req) = ExportTraceServiceRequest::decode(b) else {
                return;
            };
            let total = req
                .resource_spans
                .iter()
                .flat_map(|r| &r.scope_spans)
                .map(|s| s.spans.len() as u64)
                .sum();
            check(signal, convert_spans(&req, ingest_ns), total);
        }
        Signal::Metrics => {
            let Ok(req) = ExportMetricsServiceRequest::decode(b) else {
                return;
            };
            let total = req
                .resource_metrics
                .iter()
                .flat_map(|r| &r.scope_metrics)
                .flat_map(|s| &s.metrics)
                .map(|m| match &m.data {
                    None => 0,
                    Some(Data::Gauge(g)) => g.data_points.len(),
                    Some(Data::Sum(s)) => s.data_points.len(),
                    Some(Data::Histogram(h)) => h.data_points.len(),
                    Some(Data::ExponentialHistogram(h)) => h.data_points.len(),
                    Some(Data::Summary(s)) => s.data_points.len(),
                } as u64)
                .sum();
            check(signal, convert_metrics(&req, ingest_ns), total);
        }
    }
}

pub fn otlp_logs(data: &[u8]) {
    otlp(Signal::Logs, data, 1);
}

pub fn otlp_traces(data: &[u8]) {
    otlp(Signal::Traces, data, 1);
}

pub fn otlp_metrics(data: &[u8]) {
    otlp(Signal::Metrics, data, 1);
}

// ---------------------------------------------------------------------------
// Parquet segments
// ---------------------------------------------------------------------------

/// `segment::read_parquet` (the decoder behind compaction and `verify`) on
/// one segment file, without the CRC check that precedes it in production.
///
/// `read_parquet` turns Parquet decoder panics into corruption errors, but
/// libfuzzer-sys installs a panic hook that aborts even on caught panics;
/// this target restores the standard hook so a handled panic is a normal
/// rejection. Uncaught panics still abort (libfuzzer-sys catches the unwind
/// at the target boundary and aborts).
pub fn segment_parquet(data: &[u8]) {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| drop(std::panic::take_hook()));
    let dir = dir("parquet");
    let path = dir.join("0000000000000001.parquet");
    fs::write(&path, data).expect("write input");
    if let Ok(batches) = segment::read_parquet(&path) {
        let _ = batches.iter().map(|b| b.num_rows()).sum::<usize>();
    }
}
