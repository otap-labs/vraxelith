//! OTLP/HTTP logs replay and correctness cases for the HTTP WAL-bytes A/B
//! (bench-results/2026-12-05-ingest-profile).
//!
//! - `fixture`: write N distinct logs requests (protobuf, length-prefixed).
//! - `replay`: send fixture bodies at a fixed offered rate (open loop),
//!   signal the server (SIGUSR1 / SIGUSR2) around the measured window, and
//!   report acknowledgement latency and response classes.
//! - `cases`: send the correctness cases once each and record status,
//!   response and WAL payload bytes per case.
//! - `rows`: dump every stored log row, canonicalized, and its sha256.

use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Parser, Subcommand};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use prost::Message;
use serde_json::{Value, json};
use vraxelith_model::synth;

const SEC: u64 = 1_000_000_000;
const TENANT: &str = "bench";

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write `count` distinct requests of `records` log records each.
    Fixture {
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        records: usize,
        #[arg(long, default_value_t = 2000)]
        count: usize,
    },
    /// Replay a fixture against a server.
    Replay(ReplayArgs),
    /// Send the correctness cases once each.
    Cases {
        #[arg(long)]
        url: String,
        #[arg(long)]
        out: PathBuf,
        /// Server `max_request_bytes` (the near-limit cases use it).
        #[arg(long, default_value_t = 65536)]
        max_request_bytes: usize,
    },
    /// Dump all stored log rows (canonical JSON lines) and print their sha256.
    Rows {
        #[arg(long)]
        url: String,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(clap::Args)]
struct ReplayArgs {
    #[arg(long)]
    fixture: PathBuf,
    /// HTTP base, e.g. http://127.0.0.1:14318.
    #[arg(long)]
    url: String,
    #[arg(long)]
    server_pid: i32,
    /// Offered log records per second.
    #[arg(long, default_value_t = 50_000)]
    rate: u64,
    #[arg(long, default_value_t = 10)]
    warmup_s: u64,
    #[arg(long, default_value_t = 60)]
    window_s: u64,
    #[arg(long, default_value_t = 256)]
    max_inflight: usize,
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value = "")]
    label: String,
}

fn records_in(r: &ExportLogsServiceRequest) -> usize {
    r.resource_logs
        .iter()
        .flat_map(|rl| &rl.scope_logs)
        .map(|sl| sl.log_records.len())
        .sum()
}

fn base_ns() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    now - 3600 * SEC
}

fn read_fixture(p: &PathBuf) -> Result<Vec<Bytes>> {
    let mut buf = Vec::new();
    std::fs::File::open(p)?.read_to_end(&mut buf)?;
    let (mut out, mut i) = (Vec::new(), 0usize);
    while i + 4 <= buf.len() {
        let n = u32::from_le_bytes(buf[i..i + 4].try_into().unwrap()) as usize;
        out.push(Bytes::copy_from_slice(&buf[i + 4..i + 4 + n]));
        i += 4 + n;
    }
    Ok(out)
}

fn quantiles(v: &mut [u64]) -> Value {
    if v.is_empty() {
        return Value::Null;
    }
    v.sort_unstable();
    let p = |f: f64| v[((v.len() - 1) as f64 * f).round() as usize] as f64 / 1e3;
    let mean = v.iter().sum::<u64>() as f64 / v.len() as f64 / 1e3;
    json!({"n": v.len(), "p50_ms": p(0.5), "p90_ms": p(0.9), "p99_ms": p(0.99),
           "max_ms": p(1.0), "mean_ms": mean})
}

async fn replay(a: ReplayArgs) -> Result<()> {
    let ReplayArgs {
        fixture,
        url,
        server_pid: pid,
        rate,
        warmup_s,
        window_s,
        max_inflight,
        out,
        label,
    } = a;
    let bodies = Arc::new(read_fixture(&fixture)?);
    let per_req = records_in(&ExportLogsServiceRequest::decode(bodies[0].clone())?) as u64;
    let req_rate = rate as f64 / per_req as f64;
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(max_inflight)
        .build()?;
    let endpoint = Arc::new(format!("{url}/v1/logs"));
    let sem = Arc::new(tokio::sync::Semaphore::new(max_inflight));
    let lat = Arc::new(lat::Lat::default());
    let skipped = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let (w0, w1) = (
        Duration::from_secs(warmup_s),
        Duration::from_secs(warmup_s + window_s),
    );
    let mut signalled_start = false;
    let mut handles = Vec::new();
    let mut i = 0u64;
    loop {
        let due = t0 + Duration::from_secs_f64(i as f64 / req_rate);
        if due >= t0 + w1 {
            break;
        }
        tokio::time::sleep_until(due.into()).await;
        if !signalled_start && t0.elapsed() >= w0 {
            // SAFETY: plain kill(2).
            unsafe { libc::kill(pid, libc::SIGUSR1) };
            signalled_start = true;
        }
        let in_window = due >= t0 + w0;
        let Ok(permit) = sem.clone().try_acquire_owned() else {
            skipped.fetch_add(1, Relaxed);
            i += 1;
            continue;
        };
        let body = bodies[(i as usize) % bodies.len()].clone();
        let (client, endpoint, lat) = (client.clone(), endpoint.clone(), lat.clone());
        handles.push(tokio::spawn(async move {
            let t = Instant::now();
            let r = client
                .post(endpoint.as_str())
                .header("content-type", "application/x-protobuf")
                .header("x-tenant-id", TENANT)
                .body(body)
                .send()
                .await;
            let status = match r {
                Ok(r) => {
                    let s = r.status().as_u16();
                    let _ = r.bytes().await;
                    s
                }
                Err(_) => 0,
            };
            lat.push(in_window, status, t.elapsed().as_micros() as u64);
            drop(permit);
        }));
        i += 1;
    }
    // SAFETY: plain kill(2).
    unsafe { libc::kill(pid, libc::SIGUSR2) };
    let sent = i;
    for h in handles {
        let _ = tokio::time::timeout(Duration::from_secs(30), h).await;
    }
    let (mut win, statuses) = lat.take();
    let v = json!({
        "label": label, "fixture": fixture, "records_per_request": per_req,
        "offered_records_per_s": rate, "offered_requests_per_s": req_rate,
        "warmup_s": warmup_s, "window_s": window_s, "scheduled": sent,
        "skipped_inflight_cap": skipped.load(Relaxed),
        "statuses": statuses, "window_latency": quantiles(&mut win),
    });
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)?;
    writeln!(f, "{v}")?;
    println!("{v}");
    Ok(())
}

mod lat {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    pub struct Lat(Mutex<(Vec<u64>, BTreeMap<String, u64>)>);

    impl Lat {
        pub fn push(&self, in_window: bool, status: u16, us: u64) {
            let mut g = self.0.lock().unwrap();
            if in_window && status == 200 {
                g.0.push(us);
            }
            *g.1.entry(status.to_string()).or_default() += 1;
        }
        pub fn take(&self) -> (Vec<u64>, BTreeMap<String, u64>) {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }
}

// --- Protobuf helpers for hand-built cases ------------------------------

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn key(out: &mut Vec<u8>, field: u32, wire: u8) {
    varint(out, ((field as u64) << 3) | wire as u64);
}

fn ld(out: &mut Vec<u8>, field: u32, b: &[u8]) {
    key(out, field, 2);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// The request re-built by hand with unknown fields at every level:
/// request, resource logs, scope logs and each log record.
fn with_nested_unknown(r: &ExportLogsServiceRequest) -> Vec<u8> {
    let mut req = Vec::new();
    for rl in &r.resource_logs {
        let mut rlb = Vec::new();
        if let Some(res) = &rl.resource {
            ld(&mut rlb, 1, &res.encode_to_vec());
        }
        for sl in &rl.scope_logs {
            let mut slb = Vec::new();
            if let Some(sc) = &sl.scope {
                ld(&mut slb, 1, &sc.encode_to_vec());
            }
            for lr in &sl.log_records {
                let mut lrb = lr.encode_to_vec();
                ld(&mut lrb, 77, b"unknown-in-log-record");
                ld(&mut slb, 2, &lrb);
            }
            if !sl.schema_url.is_empty() {
                ld(&mut slb, 3, sl.schema_url.as_bytes());
            }
            ld(&mut slb, 78, b"unknown-in-scope-logs");
            ld(&mut rlb, 2, &slb);
        }
        if !rl.schema_url.is_empty() {
            ld(&mut rlb, 3, rl.schema_url.as_bytes());
        }
        ld(&mut rlb, 79, b"unknown-in-resource-logs");
        ld(&mut req, 1, &rlb);
    }
    ld(&mut req, 99, b"unknown-in-request");
    req
}

/// Each record re-encoded with explicit default values
/// (`dropped_attributes_count = 0`, `flags = 0`) and `severity_text`
/// encoded twice (the last occurrence wins).
fn with_noncanonical(r: &ExportLogsServiceRequest) -> Vec<u8> {
    let mut r2 = r.clone();
    let mut req = Vec::new();
    for rl in &mut r2.resource_logs {
        let mut rlb = Vec::new();
        if let Some(res) = &rl.resource {
            ld(&mut rlb, 1, &res.encode_to_vec());
        }
        for sl in &mut rl.scope_logs {
            let mut slb = Vec::new();
            if let Some(sc) = &sl.scope {
                ld(&mut slb, 1, &sc.encode_to_vec());
            }
            for lr in &sl.log_records {
                assert_eq!((lr.dropped_attributes_count, lr.flags), (0, 0));
                let mut lrb = lr.encode_to_vec();
                key(&mut lrb, 7, 0);
                varint(&mut lrb, 0);
                key(&mut lrb, 8, 5);
                lrb.extend_from_slice(&0u32.to_le_bytes());
                ld(&mut lrb, 3, b"FIRST");
                ld(&mut lrb, 3, b"LAST-WINS");
                ld(&mut slb, 2, &lrb);
            }
            ld(&mut rlb, 2, &slb);
        }
        ld(&mut req, 1, &rlb);
    }
    req
}

fn invalidate(r: &mut ExportLogsServiceRequest, every: usize) {
    for (i, lr) in r
        .resource_logs
        .iter_mut()
        .flat_map(|rl| rl.scope_logs.iter_mut())
        .flat_map(|sl| sl.log_records.iter_mut())
        .enumerate()
    {
        if every == 1 || i.is_multiple_of(every) {
            lr.trace_id = vec![1, 2, 3];
        }
    }
}

/// Valid request padded with a top-level unknown field to exactly `len`
/// bytes.
fn padded_to(seed: u64, len: usize, base: u64) -> Vec<u8> {
    let mut b = synth::logs_request(seed, 1, 50, base, 60 * SEC).encode_to_vec();
    assert!(b.len() + 8 < len);
    // Field 99, wire type 2: key (2 bytes) + length varint + payload.
    let room = len - b.len() - 2;
    let lenvar = |n: usize| {
        if n < 128 {
            1
        } else if n < 16384 {
            2
        } else {
            3
        }
    };
    let mut n = room - 3;
    while n + lenvar(n) < room {
        n += 1;
    }
    while n + lenvar(n) > room {
        n -= 1;
    }
    ld(&mut b, 99, &vec![b'p'; n]);
    assert_eq!(b.len(), len, "padding arithmetic");
    b
}

fn gzip(b: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(b).unwrap();
    e.finish().unwrap()
}

/// `google.rpc.Status` as returned for OTLP/HTTP errors.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

async fn engine_stats(client: &reqwest::Client, url: &str) -> Result<Value> {
    Ok(client
        .get(format!("{url}/admin/stats"))
        .header("x-tenant-id", TENANT)
        .send()
        .await?
        .json()
        .await?)
}

async fn cases(url: String, out: PathBuf, max_request_bytes: usize) -> Result<()> {
    let base = 1_764_000_000 * SEC; // fixed, so stored rows are comparable across runs
    let req = |seed: u64, n: usize| synth::logs_request(seed, 1, n, base, 60 * SEC);
    let valid = req(1, 50);
    let mut partial = req(2, 50);
    invalidate(&mut partial, 5);
    let mut all_invalid = req(3, 20);
    invalidate(&mut all_invalid, 1);
    let truncated = {
        let b = req(4, 50).encode_to_vec();
        b[..b.len() - 7].to_vec()
    };
    let unknown_top = {
        let mut b = req(5, 50).encode_to_vec();
        ld(&mut b, 99, &[b'u'; 1000]);
        key(&mut b, 100, 0);
        varint(&mut b, 12345);
        b
    };
    let unknown_nested = with_nested_unknown(&req(6, 50));
    let noncanonical = with_noncanonical(&req(7, 10));
    let cases: Vec<(&str, Vec<u8>, bool)> = vec![
        ("valid", valid.encode_to_vec(), false),
        ("partially_valid", partial.encode_to_vec(), false),
        ("all_invalid", all_invalid.encode_to_vec(), false),
        ("malformed_truncated", truncated, false),
        (
            "malformed_garbage",
            b"\xff\xff\xff\xffnot protobuf".to_vec(),
            false,
        ),
        ("unknown_fields_top_level", unknown_top.clone(), false),
        ("unknown_fields_nested", unknown_nested, false),
        ("unknown_fields_top_level_gzip", unknown_top, true),
        ("noncanonical_defaults_and_duplicate", noncanonical, false),
        (
            "at_limit_with_unknown_padding",
            padded_to(8, max_request_bytes, base),
            false,
        ),
        (
            "one_over_limit",
            padded_to(9, max_request_bytes + 1, base),
            false,
        ),
    ];
    let client = reqwest::Client::new();
    let mut f = std::fs::File::create(&out)?;
    for (name, body, gz) in cases {
        let before = engine_stats(&client, &url).await?;
        let decoded_len = ExportLogsServiceRequest::decode(body.as_slice())
            .ok()
            .map(|r| (r.encoded_len(), records_in(&r)));
        let mut rb = client
            .post(format!("{url}/v1/logs"))
            .header("content-type", "application/x-protobuf")
            .header("x-tenant-id", TENANT);
        let sent_len = body.len();
        rb = if gz {
            rb.header("content-encoding", "gzip").body(gzip(&body))
        } else {
            rb.body(body)
        };
        let resp = rb.send().await?;
        let status = resp.status().as_u16();
        let bytes = resp.bytes().await?;
        let response = if status == 200 {
            let r = ExportLogsServiceResponse::decode(bytes.as_ref())?;
            json!({"partial_success": r.partial_success.map(|p| json!({
                "rejected_log_records": p.rejected_log_records,
                "error_message": p.error_message}))})
        } else {
            let s = RpcStatus::decode(bytes.as_ref()).unwrap_or_default();
            json!({"rpc_status": {"code": s.code, "message": s.message}})
        };
        let after = engine_stats(&client, &url).await?;
        let d = |k: &str| after[k].as_u64().unwrap_or(0) - before[k].as_u64().unwrap_or(0);
        let v = json!({
            "case": name, "body_bytes": sent_len, "gzip": gz,
            "reencoded_bytes_and_records": decoded_len,
            "status": status, "response": response,
            "wal_payload_bytes": d("ingest_bytes"), "accepted_rows": d("ingested_rows"),
        });
        writeln!(f, "{v}")?;
        println!("{v}");
    }
    Ok(())
}

async fn rows(url: String, out: PathBuf) -> Result<()> {
    let client = reqwest::Client::new();
    let v: Value = client
        .post(format!("{url}/api/v1/query"))
        .header("x-tenant-id", TENANT)
        .json(&json!({"sql": "SELECT * FROM logs"}))
        .send()
        .await?
        .json()
        .await?;
    let Some(rs) = v.get("rows").and_then(|r| r.as_array()) else {
        bail!("query failed: {v}");
    };
    // serde_json maps are ordered by key: each line is canonical.
    let mut lines: Vec<String> = rs.iter().map(|r| r.to_string()).collect();
    lines.sort();
    let text = lines.join("\n") + "\n";
    std::fs::write(&out, &text)?;
    let digest = {
        use std::process::Command;
        let o = Command::new("sha256sum").arg(&out).output()?;
        String::from_utf8_lossy(&o.stdout)
            .split(' ')
            .next()
            .unwrap_or("")
            .to_string()
    };
    println!("{}", json!({"rows": lines.len(), "sha256": digest}));
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Fixture {
            out,
            records,
            count,
        } => {
            let base = base_ns();
            let mut f = std::fs::File::create(&out).with_context(|| format!("{out:?}"))?;
            for i in 0..count {
                let r = synth::logs_request(0xF1_0000 + i as u64, 1, records, base, 60 * SEC);
                let b = r.encode_to_vec();
                f.write_all(&(b.len() as u32).to_le_bytes())?;
                f.write_all(&b)?;
            }
            Ok(())
        }
        Cmd::Replay(a) => replay(a).await,
        Cmd::Cases {
            url,
            out,
            max_request_bytes,
        } => cases(url, out, max_request_bytes).await,
        Cmd::Rows { url, out } => rows(url, out).await,
    }
}
