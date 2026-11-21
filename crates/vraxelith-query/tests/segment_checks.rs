//! Queries read a segment only after checking it against the CRC32C recorded
//! in the manifest, and decode it from the same open file that was checked
//! (RISKS R-35: the Parquet decoder can spin or allocate gigabytes on
//! malformed input, so corrupt bytes must never reach it).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use vraxelith_model::{Signal, synth};
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, Error, OtlpRequest, StreamKey};

const BASE: u64 = 1_767_225_600_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Two flushed log segments: 20 rows, then 5 rows.
async fn two_segments(dir: &Path) -> (Arc<Engine>, Vec<PathBuf>) {
    let (engine, _) = Engine::open(EngineConfig::new(dir)).await.unwrap();
    for (seed, n) in [(1, 20), (2, 5)] {
        let r = synth::logs_request(seed, 1, n, BASE + seed * 1_000, 1_000_000);
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        engine.flush(true).await.unwrap();
    }
    let paths = engine
        .snapshot(&StreamKey::new("t", Signal::Logs))
        .segments
        .iter()
        .map(|s| s.path.clone())
        .collect();
    (engine, paths)
}

async fn count(q: &QueryEngine) -> Result<i64, String> {
    let b: Vec<RecordBatch> = q
        .sql("t", "SELECT count(*) FROM logs")
        .await
        .map_err(|e| e.to_string())?;
    Ok(b[0].column(0).as_primitive::<Int64Type>().value(0))
}

#[test]
fn a_corrupt_segment_fails_the_query() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, paths) = two_segments(d.path()).await;
        let mut bytes = std::fs::read(&paths[0]).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x01;
        std::fs::write(&paths[0], &bytes).unwrap();
        let q = QueryEngine::new(engine, QueryConfig::default());
        match count(&q).await {
            Err(e) => assert!(e.contains("checksum mismatch"), "{e}"),
            Ok(n) => panic!("the query must fail, not return {n} rows"),
        }
    });
}

#[test]
fn a_corrupt_footer_is_never_decoded() {
    // A 14-byte Parquet file whose footer takes seconds of CPU to reject
    // (docs/fuzzing.md, finding 4). The checksum check rejects it first.
    let footer = include_bytes!(
        "../../vraxelith-storage/tests/fixtures/fuzz/segment_parquet-slow-footer.parquet"
    );
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, paths) = two_segments(d.path()).await;
        std::fs::write(&paths[0], footer).unwrap();
        let q = QueryEngine::new(engine, QueryConfig::default());
        let t = Instant::now();
        let r = count(&q).await;
        assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
        match r {
            Err(e) => assert!(e.contains("corruption"), "{e}"),
            Ok(n) => panic!("the query must fail, not return {n} rows"),
        }
    });
}

#[test]
fn a_verified_segment_is_read_from_the_file_that_was_verified() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, paths) = two_segments(d.path()).await;
        let q = QueryEngine::new(engine.clone(), QueryConfig::default());
        assert_eq!(count(&q).await.unwrap(), 25);
        // Replace the first segment with a copy of the second (a new file,
        // renamed into place). This engine keeps reading the file it
        // verified.
        let tmp = paths[0].with_extension("replacement");
        std::fs::copy(&paths[1], &tmp).unwrap();
        std::fs::rename(&tmp, &paths[0]).unwrap();
        assert_eq!(count(&q).await.unwrap(), 25);
        drop(q);
        drop(engine);
        // A new engine instance must verify again and reject the
        // replacement, at startup (size check) or in the query.
        match Engine::open(EngineConfig::new(d.path())).await {
            Err(Error::Corruption(_)) => {}
            Err(e) => panic!("expected corruption at startup, got {e}"),
            Ok((engine, _)) => {
                let q = QueryEngine::new(engine, QueryConfig::default());
                match count(&q).await {
                    Err(e) => assert!(e.contains("checksum mismatch"), "{e}"),
                    Ok(n) => panic!("the replacement must be rejected, got {n} rows"),
                }
            }
        }
    });
}
