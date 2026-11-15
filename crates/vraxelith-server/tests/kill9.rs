//! Process-level crash test: SIGKILL the real server binary while clients
//! ingest concurrently and background flush/compaction run, then restart and
//! check that every acknowledged request is fully present exactly once.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use parking_lot::Mutex;
use tonic::metadata::MetadataValue;
use vraxelith_model::{hex_lower, synth};

const SPANS_PER_TRACE: usize = 5;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn write_config(dir: &Path, grpc: u16, http: u16) -> std::path::PathBuf {
    let p = dir.join("vraxelith.toml");
    std::fs::write(
        &p,
        format!(
            r#"
data_dir = "{}"
[server]
grpc_addr = "127.0.0.1:{grpc}"
http_addr = "127.0.0.1:{http}"
[auth]
mode = "none"
[storage]
memtable_flush_bytes = 262144
maintenance_interval = "20ms"
partition_duration = "1m"
compaction_min_segments = 3
[query]
max_result_rows = 1000000
[logging]
filter = "warn"
"#,
            dir.join("data").display()
        ),
    )
    .unwrap();
    p
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn(config: &Path) -> Server {
    Server(
        Command::new(env!("CARGO_BIN_EXE_vraxelith"))
            .args(["serve", "--config"])
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

async fn wait_ready(http: &reqwest::Client, port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = http
            .get(format!("http://127.0.0.1:{port}/health/ready"))
            .send()
            .await
            && r.status() == 200
        {
            return;
        }
        assert!(Instant::now() < deadline, "server did not become ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn trace_counts(http: &reqwest::Client, port: u16) -> HashMap<String, i64> {
    let r = http
        .post(format!("http://127.0.0.1:{port}/api/v1/query"))
        .header("x-tenant-id", "crash")
        .json(&serde_json::json!({"sql": "SELECT trace_id, count(*) AS n FROM spans GROUP BY trace_id"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    v["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["trace_id"].as_str().unwrap().to_string(),
                row["n"].as_i64().unwrap(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_during_ingest_loses_no_acknowledged_data() {
    let td = tempfile::tempdir().unwrap();
    let dir = td.path().to_path_buf();
    let _cleanup = if std::env::var("VRAXELITH_KEEP").is_ok() {
        eprintln!("data dir: {}", dir.display());
        std::mem::forget(td);
        None
    } else {
        Some(td)
    };
    let (grpc, httpp) = (free_port(), free_port());
    let cfg = write_config(&dir, grpc, httpp);
    let http = reqwest::Client::new();
    let acked: Arc<Mutex<HashSet<String>>> = Arc::default();

    for (seed, round) in (0..5u64).enumerate() {
        let seed = seed as u64;
        let mut child = spawn(&cfg);
        wait_ready(&http, httpp).await;

        // Everything acknowledged so far must be present exactly once.
        let counts = trace_counts(&http, httpp).await;
        let missing: Vec<String> = acked
            .lock()
            .iter()
            .filter(|id| !counts.contains_key(*id))
            .cloned()
            .collect();
        assert!(
            missing.is_empty(),
            "round {round}: {} of {} acked traces missing (stored {}), e.g. {:?}",
            missing.len(),
            acked.lock().len(),
            counts.len(),
            &missing[..missing.len().min(3)]
        );
        for (id, n) in &counts {
            assert_eq!(
                *n, SPANS_PER_TRACE as i64,
                "round {round}: trace {id} is partial or duplicated"
            );
        }

        // Concurrent writers until the kill.
        let mut writers = Vec::new();
        for w in 0..4u64 {
            let acked = acked.clone();
            let base_seed = 1_000_000 * (round * 10 + w) + seed;
            writers.push(tokio::spawn(async move {
                let Ok(mut c) =
                    TraceServiceClient::connect(format!("http://127.0.0.1:{grpc}")).await
                else {
                    return;
                };
                for i in 0..u64::MAX {
                    let (req, ids) = synth::traces_request(
                        base_seed + i,
                        1,
                        SPANS_PER_TRACE,
                        1_700_000_000_000_000_000 + i * 7_000_000_000,
                        1_000,
                    );
                    let mut r = tonic::Request::new(req);
                    r.metadata_mut()
                        .insert("x-tenant-id", MetadataValue::from_static("crash"));
                    match c.export(r).await {
                        Ok(resp) => {
                            assert!(
                                resp.get_ref().partial_success.is_none(),
                                "unexpected rejection"
                            );
                            acked.lock().insert(hex_lower(&ids[0]));
                        }
                        Err(_) => return,
                    }
                }
            }));
        }
        let run_ms = 300 + (round * 397) % 900;
        tokio::time::sleep(Duration::from_millis(run_ms)).await;
        // SIGKILL: no shutdown hooks, no flush.
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        for w in writers {
            let _ = w.await;
        }
        assert!(!acked.lock().is_empty());
    }

    let mut child = spawn(&cfg);
    wait_ready(&http, httpp).await;
    let counts = trace_counts(&http, httpp).await;
    let acked = acked.lock().clone();
    for id in &acked {
        assert_eq!(
            counts.get(id).copied(),
            Some(SPANS_PER_TRACE as i64),
            "final: acked trace {id}"
        );
    }
    for (id, n) in &counts {
        assert_eq!(
            *n, SPANS_PER_TRACE as i64,
            "final: trace {id} partial or duplicated"
        );
    }
    eprintln!(
        "acked traces: {}, stored traces: {}",
        acked.len(),
        counts.len()
    );
    // Integrity check through the admin API.
    let r = http
        .post(format!("http://127.0.0.1:{httpp}/admin/verify"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
    // Graceful stop via SIGTERM.
    Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap();
    let status = child.0.wait().unwrap();
    assert!(status.success(), "graceful shutdown failed: {status:?}");
}
