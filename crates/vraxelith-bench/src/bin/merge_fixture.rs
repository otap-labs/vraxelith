//! Writes a wide, low-duplication merge fixture (PLAN step 12): logs (the
//! default) or, with `--signal spans`, spans (see `spans_fixture`).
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
    /// `logs` or `spans`.
    #[arg(long, default_value = "logs")]
    signal: String,
    /// Spans only: long traces (500-3,000 spans each) among the short ones.
    #[arg(long, default_value_t = 300)]
    long_traces: usize,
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
    if args.signal == "spans" {
        return spans::spans_fixture(&args);
    }
    anyhow::ensure!(args.signal == "logs", "--signal must be logs or spans");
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

/// Low-duplication spans fixture (`--signal spans`).
///
/// - Many distinct trace ids: short traces of 1-4 spans, plus
///   `--long-traces` traces of 500-3,000 spans. Each span goes to a random
///   input, so most multi-span traces are split across inputs.
/// - Wide, varied spans: random names, kinds, durations, status, 6
///   attributes of four types, 0-3 events with attributes, 0-2 links.
/// - Exact duplicates: about 1% of spans are copied unchanged into another
///   input and 0.5% into the same input.
/// - Equal sort keys with different payloads: about 3% of spans get a
///   sibling with the same `(trace_id, start_time)` but a different span id,
///   attributes, events and links, in another input.
/// - Equal-key groups across batch boundaries: for every 64K-row batch
///   boundary of every input, 10 more spans with the key of the row 5
///   before the boundary are added, so that group straddles the boundary.
///
/// `capture.json` lists the inputs and `lookup_trace_ids` (labelled in
/// `lookup_labels`): the longest trace, a 2-span trace split across 2
///   inputs, a trace with a differing equal-key pair across inputs, and two
/// boundary-straddling traces.
mod spans {
    use super::*;
    use arrow::array::{AsArray, RecordBatch};
    use arrow::datatypes::TimestampNanosecondType;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span};
    use vraxelith_model::convert_spans;

    const SERVICES: usize = 8;
    const BATCH: usize = 64 * 1024;

    fn kv(k: &str, v: Value) -> KeyValue {
        KeyValue {
            key: k.into(),
            value: Some(AnyValue { value: Some(v) }),
            ..Default::default()
        }
    }

    fn attrs(rng: &mut synth::Rng, n: usize) -> Vec<KeyValue> {
        (0..n)
            .map(|i| match i % 4 {
                0 => kv(&format!("a.s{i}"), Value::StringValue(hex(rng, 12))),
                1 => kv(
                    &format!("a.i{i}"),
                    Value::IntValue(rng.below(1_000_000) as i64),
                ),
                2 => kv(
                    &format!("a.d{i}"),
                    Value::DoubleValue(rng.below(100_000) as f64 / 7.0),
                ),
                _ => kv(&format!("a.b{i}"), Value::BoolValue(rng.below(2) == 0)),
            })
            .collect()
    }

    fn make_span(rng: &mut synth::Rng, trace_id: &[u8], start: u64, parent: &[u8]) -> Span {
        let error = rng.below(20) == 0;
        Span {
            trace_id: trace_id.to_vec(),
            span_id: rng.bytes::<8>().to_vec(),
            parent_span_id: parent.to_vec(),
            name: format!("op-{}", hex(rng, 6)),
            kind: 1 + rng.below(5) as i32,
            start_time_unix_nano: start,
            end_time_unix_nano: start + 1_000 + rng.below(50_000_000),
            attributes: attrs(rng, 6),
            events: (0..rng.below(4))
                .map(|e| span::Event {
                    time_unix_nano: start + e * 1_000,
                    name: format!("ev-{}", hex(rng, 4)),
                    attributes: attrs(rng, 2),
                    ..Default::default()
                })
                .collect(),
            links: (0..rng.below(3))
                .map(|_| span::Link {
                    trace_id: rng.bytes::<16>().to_vec(),
                    span_id: rng.bytes::<8>().to_vec(),
                    attributes: attrs(rng, 1),
                    ..Default::default()
                })
                .collect(),
            status: Some(Status {
                code: if error { 2 } else { 1 },
                message: if error { hex(rng, 10) } else { String::new() },
            }),
            ..Default::default()
        }
    }

    fn request(spans_by_svc: Vec<Vec<Span>>) -> ExportTraceServiceRequest {
        let mut req = ExportTraceServiceRequest::default();
        for (svc, spans) in spans_by_svc.into_iter().enumerate() {
            if spans.is_empty() {
                continue;
            }
            req.resource_spans.push(ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![
                        synth::kv_str("service.name", format!("svc-{svc}")),
                        synth::kv_str("host.name", format!("node-{}", svc % 3)),
                    ],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "fixture".into(),
                        version: "1".into(),
                        ..Default::default()
                    }),
                    spans,
                    ..Default::default()
                }],
                ..Default::default()
            });
        }
        req
    }

    struct Inputs {
        buf: Vec<Vec<Vec<Span>>>,
        pending: Vec<usize>,
        batches: Vec<Vec<RecordBatch>>,
        spans: Vec<usize>,
    }

    impl Inputs {
        fn push(&mut self, i: usize, svc: usize, s: Span) -> anyhow::Result<()> {
            self.buf[i][svc].push(s);
            self.pending[i] += 1;
            self.spans[i] += 1;
            if self.pending[i] >= 10_000 {
                self.flush(i)?;
            }
            Ok(())
        }
        fn flush(&mut self, i: usize) -> anyhow::Result<()> {
            let spans = std::mem::replace(&mut self.buf[i], vec![Vec::new(); SERVICES]);
            self.pending[i] = 0;
            let b = convert_spans(&request(spans), 0).context("convert")?.batch;
            self.batches[i].push(b);
            Ok(())
        }
    }

    fn key_at(b: &RecordBatch, row: usize) -> (String, i64) {
        let id = b
            .column_by_name("trace_id")
            .unwrap()
            .as_string::<i32>()
            .value(row)
            .to_string();
        let t = b
            .column_by_name("start_time")
            .unwrap()
            .as_primitive::<TimestampNanosecondType>()
            .value(row);
        (id, t)
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    pub fn spans_fixture(args: &Args) -> anyhow::Result<()> {
        std::fs::create_dir_all(&args.out)?;
        let n_in = args.inputs;
        let target = n_in * args.rows_per_input;
        let mut rng = synth::Rng::new(args.seed);
        let mut inp = Inputs {
            buf: vec![vec![Vec::new(); SERVICES]; n_in],
            pending: vec![0; n_in],
            batches: vec![Vec::new(); n_in],
            spans: vec![0; n_in],
        };
        let mut labels = serde_json::Map::new();
        let (mut longest, mut longest_n) = (String::new(), 0u64);
        let (mut dups_across, mut dups_within, mut siblings) = (0u64, 0u64, 0u64);
        let mut traces = 0u64;
        let mut long_left = args.long_traces;
        let mut total = 0usize;
        while total < target {
            let n = if long_left > 0 && rng.below(200) == 0 {
                long_left -= 1;
                500 + rng.below(2_501)
            } else {
                1 + rng.below(4)
            };
            traces += 1;
            let trace_id = rng.bytes::<16>();
            let tid = hex_bytes(&trace_id);
            if n > longest_n {
                (longest, longest_n) = (tid.clone(), n);
            }
            let start = PARTITION_START + rng.below(HOUR_NS - 120_000_000_000);
            let mut parent: Vec<u8> = Vec::new();
            let mut placed = Vec::new();
            for s in 0..n {
                let st = start + s * 1_000 + rng.below(1_000);
                let sp = make_span(&mut rng, &trace_id, st, &parent);
                parent = sp.span_id.clone();
                let i = rng.below(n_in as u64) as usize;
                let svc = rng.below(SERVICES as u64) as usize;
                placed.push(i);
                let other = (i + 1 + rng.below(n_in as u64 - 1) as usize) % n_in;
                match rng.below(1000) {
                    0..=9 => {
                        inp.push(other, svc, sp.clone())?;
                        dups_across += 1;
                        total += 1;
                    }
                    10..=14 => {
                        inp.push(i, svc, sp.clone())?;
                        dups_within += 1;
                        total += 1;
                    }
                    15..=44 => {
                        let sib = make_span(&mut rng, &trace_id, st, &parent);
                        inp.push(other, rng.below(SERVICES as u64) as usize, sib)?;
                        siblings += 1;
                        total += 1;
                        if !labels.contains_key("equal_key_pair_differing_across_inputs") && n <= 4
                        {
                            labels.insert(
                                "equal_key_pair_differing_across_inputs".into(),
                                tid.clone().into(),
                            );
                        }
                    }
                    _ => {}
                }
                inp.push(i, svc, sp)?;
                total += 1;
            }
            if n == 2
                && placed[0] != placed[1]
                && !labels.contains_key("short_trace_split_across_2_inputs")
            {
                labels.insert(
                    "short_trace_split_across_2_inputs".into(),
                    tid.clone().into(),
                );
            }
        }
        labels.insert("longest_trace".into(), longest.clone().into());
        let opts = SegmentOptions::default();
        let mut inputs = Vec::new();
        let mut bytes_in = 0u64;
        let mut straddling = 0u64;
        for i in 0..n_in {
            inp.flush(i)?;
            let parts = std::mem::take(&mut inp.batches[i]);
            let mut sorted = segment::sort_batch(
                Signal::Traces,
                &arrow::compute::concat_batches(&Signal::Traces.schema(), &parts)?,
            )?;
            drop(parts);
            // Equal-key groups across every 64K-row batch boundary.
            let mut k = 1;
            while k * BATCH < sorted.num_rows() {
                let (id, t) = key_at(&sorted, k * BATCH - 5);
                let tid = unhex(&id);
                let mut by_svc = vec![Vec::new(); SERVICES];
                for _ in 0..10 {
                    by_svc[rng.below(SERVICES as u64) as usize].push(make_span(
                        &mut rng,
                        &tid,
                        t as u64,
                        &[],
                    ));
                }
                let extra = convert_spans(&request(by_svc), 0).context("convert")?.batch;
                sorted = segment::sort_batch(
                    Signal::Traces,
                    &arrow::compute::concat_batches(&Signal::Traces.schema(), &[sorted, extra])?,
                )?;
                if k == 1 && i < 2 {
                    labels.insert(
                        format!("equal_key_group_across_batch_boundary_input_{i}"),
                        id.into(),
                    );
                }
                k += 1;
            }
            // Count the boundaries an equal-key group straddles.
            let mut k = 1;
            while k * BATCH < sorted.num_rows() {
                if key_at(&sorted, k * BATCH - 1) == key_at(&sorted, k * BATCH) {
                    straddling += 1;
                }
                k += 1;
            }
            let arrow_bytes = sorted.get_array_memory_size();
            let file = format!("{:016}.parquet", i + 1);
            let w = segment::write_parquet(Signal::Traces, &sorted, &args.out.join(&file), &opts)?;
            bytes_in += w.bytes;
            eprintln!(
                "input {i}: {} rows, {:.0} MB Arrow, {:.1} MB Parquet",
                sorted.num_rows(),
                arrow_bytes as f64 / 1e6,
                w.bytes as f64 / 1e6
            );
            inputs.push(serde_json::json!({
                "file": file, "id": i + 1, "level": 0, "rows": sorted.num_rows(),
                "file_bytes": w.bytes, "crc32c": w.crc32c, "arrow_bytes": arrow_bytes,
            }));
        }
        let lookup: Vec<serde_json::Value> = labels.values().cloned().collect();
        let capture = serde_json::json!({
            "stream": "bench/spans",
            "signal": "spans",
            "bytes_in": bytes_in,
            "output_level": 1,
            "generator": {
                "inputs": n_in, "rows_per_input": args.rows_per_input, "long_traces": args.long_traces,
                "seed": args.seed, "traces": traces, "exact_duplicates_across_inputs": dups_across,
                "exact_duplicates_within_input": dups_within,
                "equal_key_siblings_with_different_payload": siblings,
                "input_batch_boundaries_straddled_by_an_equal_key_group": straddling,
            },
            "lookup_trace_ids": lookup,
            "lookup_labels": labels,
            "inputs": inputs,
        });
        std::fs::write(
            args.out.join("capture.json"),
            serde_json::to_string_pretty(&capture)?,
        )?;
        eprintln!("wrote {} ({traces} traces)", args.out.display());
        Ok(())
    }

    fn hex_bytes(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }
}
