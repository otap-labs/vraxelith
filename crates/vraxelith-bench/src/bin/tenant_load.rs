//! Two-tenant OTLP/HTTP logs load with overlapping queries, for the memory
//! budget baseline (bench-results/2026-12-05-memory-baseline).
//!
//! Each tenant sends pre-built logs requests at its phase's offered rate
//! (open loop, a per-tenant in-flight cap; a refused or failed request is
//! counted and not retried, so offered load does not depend on the
//! server). Both tenants run a light query in a loop; the first tenant also
//! runs a heavy aggregation and the second a large-result query (both
//! reported as "heavy"). One JSON line per second per tenant.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use bytes::Bytes;
use clap::Parser;
use prost::Message;
use serde_json::json;
use vraxelith_model::synth;
use window::Stats;

const SEC: u64 = 1_000_000_000;

#[derive(Parser)]
struct Args {
    /// HTTP base, e.g. http://127.0.0.1:14318.
    #[arg(long)]
    url: String,
    #[arg(long)]
    out: PathBuf,
    /// Tenant ids; the first is the heavy one.
    #[arg(long, default_value = "noisy,steady")]
    tenants: String,
    /// Phases `name:seconds:rateA:rateB` (log records/s per tenant), comma separated.
    #[arg(long)]
    phases: String,
    #[arg(long, default_value_t = 500)]
    records: usize,
    #[arg(long, default_value_t = 512)]
    max_inflight: usize,
    /// Pause between light queries, per tenant (ms).
    #[arg(long, default_value_t = 500)]
    light_query_pause_ms: u64,
    /// Pause between heavy aggregations on the first tenant (s); 0: none.
    #[arg(long, default_value_t = 2)]
    heavy_query_pause_s: u64,
    /// Pause between large-result queries on the second tenant (s); 0: none.
    #[arg(long, default_value_t = 5)]
    result_query_pause_s: u64,
}

struct Phase {
    name: String,
    secs: u64,
    rates: [u64; 2],
}

fn parse_phases(s: &str) -> Result<Vec<Phase>> {
    s.split(',')
        .map(|p| {
            let f: Vec<&str> = p.split(':').collect();
            if f.len() != 4 {
                bail!("phase {p:?}: want name:seconds:rateA:rateB");
            }
            Ok(Phase {
                name: f[0].to_string(),
                secs: f[1].parse()?,
                rates: [f[2].parse()?, f[3].parse()?],
            })
        })
        .collect()
}

mod window {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    /// Per-second counters for one tenant.
    #[derive(Default)]
    pub struct Window {
        pub offered: u64,
        pub skipped: u64,
        pub status: BTreeMap<String, u64>,
        pub lat_us: Vec<u64>,
        pub q_status: BTreeMap<String, u64>,
        pub q_lat_ms: Vec<f64>,
        pub hq_status: BTreeMap<String, u64>,
        pub hq_lat_ms: Vec<f64>,
    }

    #[derive(Default)]
    pub struct Stats(pub Mutex<Window>);

    impl Stats {
        pub fn with<R>(&self, f: impl FnOnce(&mut Window) -> R) -> R {
            f(&mut self.0.lock().unwrap())
        }
        pub fn take(&self) -> Window {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }
}

fn q(v: &mut [u64], f: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() - 1) as f64 * f).round() as usize] as f64 / 1e3
}

fn qf(v: &mut [f64], f: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[((v.len() - 1) as f64 * f).round() as usize]
}

struct QueryJob {
    client: reqwest::Client,
    url: String,
    tenant: String,
    sql: String,
    pause: Duration,
    stats: Arc<Stats>,
    heavy: bool,
    stop: Arc<AtomicBool>,
}

async fn query_loop(j: QueryJob) {
    let QueryJob {
        client,
        url,
        tenant,
        sql,
        pause,
        stats,
        heavy,
        stop,
    } = j;
    while !stop.load(Relaxed) {
        let t = Instant::now();
        let r = client
            .post(format!("{url}/api/v1/query"))
            .header("x-tenant-id", &tenant)
            .json(&json!({ "sql": sql }))
            .send()
            .await;
        let status = match r {
            Ok(r) => {
                let s = r.status().as_u16().to_string();
                let _ = r.bytes().await;
                s
            }
            Err(_) => "error".into(),
        };
        let ms = t.elapsed().as_secs_f64() * 1e3;
        stats.with(|w| {
            let (st, lat) = if heavy {
                (&mut w.hq_status, &mut w.hq_lat_ms)
            } else {
                (&mut w.q_status, &mut w.q_lat_ms)
            };
            *st.entry(status).or_default() += 1;
            lat.push(ms);
        });
        tokio::time::sleep(pause).await;
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let tenants: Vec<String> = args.tenants.split(',').map(str::to_string).collect();
    if tenants.len() != 2 {
        bail!("want exactly two tenants");
    }
    let phases = parse_phases(&args.phases)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let base = now - 30 * SEC;
    let bodies: Vec<Arc<Vec<Bytes>>> = (0..2u64)
        .map(|t| {
            Arc::new(
                (0..64u64)
                    .map(|i| {
                        Bytes::from(
                            synth::logs_request((t << 32) | i, 1, args.records, base, 60 * SEC)
                                .encode_to_vec(),
                        )
                    })
                    .collect(),
            )
        })
        .collect();
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(2 * args.max_inflight)
        .build()?;
    let stats: Vec<Arc<Stats>> = (0..2).map(|_| Arc::new(Stats::default())).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    // Queries.
    let light = "SELECT service_name, count(*) AS n FROM logs GROUP BY service_name".to_string();
    let heavy =
        "SELECT trace_id, span_id, body, count(*) AS n FROM logs GROUP BY trace_id, span_id, body \
         ORDER BY n DESC LIMIT 10"
            .to_string();
    let results = "SELECT * FROM logs LIMIT 50000".to_string();
    for (i, t) in tenants.iter().enumerate() {
        tasks.push(tokio::spawn(query_loop(QueryJob {
            client: client.clone(),
            url: args.url.clone(),
            tenant: t.clone(),
            sql: light.clone(),
            pause: Duration::from_millis(args.light_query_pause_ms),
            stats: stats[i].clone(),
            heavy: false,
            stop: stop.clone(),
        })));
    }
    if args.heavy_query_pause_s > 0 {
        tasks.push(tokio::spawn(query_loop(QueryJob {
            client: client.clone(),
            url: args.url.clone(),
            tenant: tenants[0].clone(),
            sql: heavy,
            pause: Duration::from_secs(args.heavy_query_pause_s),
            stats: stats[0].clone(),
            heavy: true,
            stop: stop.clone(),
        })));
    }
    if args.result_query_pause_s > 0 {
        tasks.push(tokio::spawn(query_loop(QueryJob {
            client: client.clone(),
            url: args.url.clone(),
            tenant: tenants[1].clone(),
            sql: results,
            pause: Duration::from_secs(args.result_query_pause_s),
            stats: stats[1].clone(),
            heavy: true,
            stop: stop.clone(),
        })));
    }
    // Per-second reporter.
    let mut out = std::fs::File::create(&args.out)?;
    let phase_now = Arc::new(std::sync::Mutex::new(String::new()));
    let reporter = {
        let (stats, tenants, stop, phase_now) = (
            stats.clone(),
            tenants.clone(),
            stop.clone(),
            phase_now.clone(),
        );
        let t0 = Instant::now();
        std::thread::spawn(move || {
            let mut lines = Vec::new();
            while !stop.load(Relaxed) {
                std::thread::sleep(Duration::from_secs(1));
                let unix = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs_f64();
                let phase = phase_now.lock().unwrap().clone();
                let mut m = BTreeMap::new();
                for (i, t) in tenants.iter().enumerate() {
                    let mut w = stats[i].take();
                    m.insert(
                        t.clone(),
                        json!({
                            "offered": w.offered, "skipped_inflight_cap": w.skipped,
                            "status": w.status,
                            "ack_p50_ms": q(&mut w.lat_us, 0.5), "ack_p99_ms": q(&mut w.lat_us, 0.99),
                            "ack_max_ms": q(&mut w.lat_us, 1.0),
                            "light_query_status": w.q_status,
                            "light_query_p50_ms": qf(&mut w.q_lat_ms, 0.5),
                            "light_query_max_ms": qf(&mut w.q_lat_ms, 1.0),
                            "heavy_query_status": w.hq_status,
                            "heavy_query_max_ms": qf(&mut w.hq_lat_ms, 1.0),
                        }),
                    );
                }
                lines.push(json!({"t_s": t0.elapsed().as_secs_f64(), "unix_s": unix,
                                  "phase": phase, "tenants": m}));
            }
            lines
        })
    };
    // Ingest, phase by phase.
    let sems: Vec<Arc<tokio::sync::Semaphore>> = (0..2)
        .map(|_| Arc::new(tokio::sync::Semaphore::new(args.max_inflight)))
        .collect();
    let mut phase_marks = Vec::new();
    for ph in &phases {
        *phase_now.lock().unwrap() = ph.name.clone();
        let start = Instant::now();
        phase_marks.push(json!({"phase": ph.name, "start_unix_s":
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs_f64()}));
        let mut senders = Vec::new();
        for i in 0..2 {
            let rate = ph.rates[i];
            if rate == 0 {
                continue;
            }
            let req_rate = rate as f64 / args.records as f64;
            let (client, url, tenant, bodies, stats, sem) = (
                client.clone(),
                args.url.clone(),
                tenants[i].clone(),
                bodies[i].clone(),
                stats[i].clone(),
                sems[i].clone(),
            );
            let secs = ph.secs;
            senders.push(tokio::spawn(async move {
                let mut k = 0u64;
                loop {
                    let due = start + Duration::from_secs_f64(k as f64 / req_rate);
                    if due >= start + Duration::from_secs(secs) {
                        break;
                    }
                    tokio::time::sleep_until(due.into()).await;
                    stats.with(|w| w.offered += 1);
                    let Ok(permit) = sem.clone().try_acquire_owned() else {
                        stats.with(|w| w.skipped += 1);
                        k += 1;
                        continue;
                    };
                    let body = bodies[(k as usize) % bodies.len()].clone();
                    let (client, url, tenant, stats) =
                        (client.clone(), url.clone(), tenant.clone(), stats.clone());
                    tokio::spawn(async move {
                        let t = Instant::now();
                        let r = client
                            .post(format!("{url}/v1/logs"))
                            .header("content-type", "application/x-protobuf")
                            .header("x-tenant-id", &tenant)
                            .body(body)
                            .send()
                            .await;
                        let s = match r {
                            Ok(r) => {
                                let s = r.status().as_u16().to_string();
                                let _ = r.bytes().await;
                                s
                            }
                            Err(_) => "error".into(),
                        };
                        let us = t.elapsed().as_micros() as u64;
                        stats.with(|w| {
                            if s == "200" {
                                w.lat_us.push(us);
                            }
                            *w.status.entry(s).or_default() += 1;
                        });
                        drop(permit);
                    });
                    k += 1;
                }
            }));
        }
        let end = start + Duration::from_secs(ph.secs);
        for s in senders {
            s.await?;
        }
        tokio::time::sleep_until(end.into()).await;
    }
    // Let in-flight requests finish.
    for s in &sems {
        let _ = tokio::time::timeout(
            Duration::from_secs(30),
            s.acquire_many(args.max_inflight as u32),
        )
        .await;
    }
    stop.store(true, Relaxed);
    let lines = reporter.join().expect("reporter");
    writeln!(
        out,
        "{}",
        json!({"phases": phase_marks, "tenants": tenants})
    )?;
    for l in lines {
        writeln!(out, "{l}")?;
    }
    for t in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(70), t).await;
    }
    Ok(())
}
