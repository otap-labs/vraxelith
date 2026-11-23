//! Writes a wide, low-duplication logs merge fixture (PLAN step 12).
//!
//! The captured compaction merge in `bench-results/2026-11-22-compaction/`
//! comes from a workload that cycles a 64-request pool: 99% of its rows are
//! exact duplicates and its 9.1M rows carry 53,272 distinct trace ids. This
//! generator writes input segments for `merge_probe --capture` that are the
//! opposite:
//!
//! - every request has its own seed, so rows do not repeat;
//! - every record carries a random 16-byte trace id and 8-byte span id
//!   (trace-id cardinality close to the row count);
//! - every record carries `--extra-attributes` random string attributes and a
//!   longer, random body (wider rows);
//! - all inputs cover the same hour, with random timestamps, so the merge
//!   interleaves them.
//!
//! Each input is converted with the production converter, sorted by the logs
//! sort key (`segment::sort_batch`) and written with the segment writer, like
//! a flushed segment. `capture.json` lists them in the format
//! `merge_probe` reads.

use std::path::PathBuf;

use anyhow::Context;
use clap::Parser;
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use vraxelith_model::{Signal, convert_logs, synth};
use vraxelith_storage::{SegmentOptions, segment};

/// Start of the hour the fixture covers (ns since epoch, hour-aligned).
const PARTITION_START: u64 = 1_795_363_200_000_000_000;
const HOUR_NS: u64 = 3_600_000_000_000;

#[derive(Parser, Debug)]
struct Args {
    /// Output directory (must not exist).
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value_t = 4)]
    inputs: usize,
    #[arg(long, default_value_t = 1_250_000)]
    rows_per_input: usize,
    /// Rows per generated OTLP request.
    #[arg(long, default_value_t = 10_000)]
    rows_per_request: usize,
    #[arg(long, default_value_t = 8)]
    extra_attributes: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
}

fn hex(rng: &mut synth::Rng, n: usize) -> String {
    (0..n)
        .map(|_| char::from_digit(rng.below(16) as u32, 16).unwrap())
        .collect()
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(!args.out.exists(), "--out must not exist");
    std::fs::create_dir_all(&args.out)?;
    let opts = SegmentOptions::default();
    let mut inputs = Vec::new();
    let mut bytes_in = 0u64;
    for i in 0..args.inputs {
        let mut batches = Vec::new();
        let mut rows = 0;
        let mut r = 0u64;
        while rows < args.rows_per_input {
            let n = args.rows_per_request.min(args.rows_per_input - rows);
            let seed = args.seed * 1_000_000_000 + i as u64 * 1_000_000 + r;
            let mut req = synth::logs_request(seed, 4, n.div_ceil(4), PARTITION_START, HOUR_NS);
            let mut rng = synth::Rng::new(seed ^ 0x9e37_79b9_7f4a_7c15);
            for rl in &mut req.resource_logs {
                for sl in &mut rl.scope_logs {
                    for rec in &mut sl.log_records {
                        rec.trace_id = rng.bytes::<16>().to_vec();
                        rec.span_id = rng.bytes::<8>().to_vec();
                        rec.body = Some(AnyValue {
                            value: Some(Value::StringValue(format!(
                                "request {} failed after {} ms: {}",
                                hex(&mut rng, 16),
                                rng.below(10_000),
                                hex(&mut rng, 48)
                            ))),
                        });
                        for a in 0..args.extra_attributes {
                            rec.attributes
                                .push(synth::kv_str(&format!("extra.{a}"), hex(&mut rng, 24)));
                        }
                    }
                }
            }
            let b = convert_logs(&req, 0).context("convert")?.batch;
            rows += b.num_rows();
            batches.push(b);
            r += 1;
        }
        let all = arrow::compute::concat_batches(&Signal::Logs.schema(), &batches)?;
        drop(batches);
        let sorted = segment::sort_batch(Signal::Logs, &all)?;
        let arrow_bytes = sorted.get_array_memory_size();
        drop(all);
        let file = format!("{:016}.parquet", i + 1);
        let w = segment::write_parquet(Signal::Logs, &sorted, &args.out.join(&file), &opts)?;
        bytes_in += w.bytes;
        eprintln!(
            "input {i}: {} rows, {:.0} MB Arrow, {:.1} MB Parquet",
            sorted.num_rows(),
            arrow_bytes as f64 / 1e6,
            w.bytes as f64 / 1e6
        );
        inputs.push(serde_json::json!({
            "file": file,
            "id": i + 1,
            "level": 0,
            "rows": sorted.num_rows(),
            "file_bytes": w.bytes,
            "crc32c": w.crc32c,
            "arrow_bytes": arrow_bytes,
        }));
    }
    let capture = serde_json::json!({
        "stream": "bench/logs",
        "signal": "logs",
        "bytes_in": bytes_in,
        "output_level": 1,
        "generator": {
            "inputs": args.inputs,
            "rows_per_input": args.rows_per_input,
            "rows_per_request": args.rows_per_request,
            "extra_attributes": args.extra_attributes,
            "seed": args.seed,
        },
        "inputs": inputs,
    });
    std::fs::write(
        args.out.join("capture.json"),
        serde_json::to_string_pretty(&capture)?,
    )?;
    eprintln!("wrote {}", args.out.display());
    Ok(())
}
