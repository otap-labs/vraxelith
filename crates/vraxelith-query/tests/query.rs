use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use datafusion::execution::memory_pool::MemoryConsumer;
use vraxelith_model::{hex_lower, synth};
use vraxelith_query::{QueryConfig, QueryEngine, QueryError};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest};

const BASE: u64 = 1_700_000_000_000_000_000;
const MIN: u64 = 60_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

fn count(batches: &[RecordBatch]) -> i64 {
    batches[0].column(0).as_primitive::<Int64Type>().value(0)
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

const MIB: usize = 1 << 20;

#[tokio::test]
async fn overlapping_sessions_cannot_each_take_the_same_headroom() {
    let d = tempfile::tempdir().unwrap();
    let (e, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
    let q = QueryEngine::new(
        e,
        QueryConfig {
            memory_limit_bytes: 8 * MIB,
            shared_memory_limit_bytes: 10 * MIB,
            ..Default::default()
        },
    );
    let reserve = |tenant| {
        let ctx = q.session(tenant).unwrap();
        MemoryConsumer::new("held operator").register(ctx.task_ctx().memory_pool())
    };
    let first = reserve("noisy");
    let other = reserve("quiet");
    first.try_grow(6 * MIB).unwrap();
    let result = other.try_grow(6 * MIB);
    assert!(
        result.is_err(),
        "reserved {} + {} against 10 MiB",
        first.size(),
        other.size()
    );
    assert_eq!(other.size(), 0);
    assert_eq!(q.memory().reserved_bytes, 6 * MIB);
    other.try_grow(4 * MIB).unwrap();
    let split = first.split(2 * MIB);
    assert_eq!(q.memory().reserved_bytes, 10 * MIB);
    assert!(first.try_grow(1).is_err());
    drop(split);
    drop(first);
    other.try_resize(8 * MIB).unwrap();
    assert!(other.new_empty().try_grow(1).is_err());
    assert_eq!(q.memory().reserved_bytes, 8 * MIB);
    drop(other);
    assert_eq!(q.memory().reserved_bytes, 0);
    assert_eq!(q.memory().peak_bytes, 10 * MIB);
}

#[tokio::test]
async fn competing_grants_are_atomic_and_spillable_consumers_keep_the_local_cap() {
    let d = tempfile::tempdir().unwrap();
    let (e, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
    let q = QueryEngine::new(
        e,
        QueryConfig {
            memory_limit_bytes: 8 * MIB,
            shared_memory_limit_bytes: 10 * MIB,
            ..Default::default()
        },
    );
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let racers = ["noisy", "quiet"].map(|id| {
        let ctx = q.session(id).unwrap();
        let r = MemoryConsumer::new(id).register(ctx.task_ctx().memory_pool());
        let gate = barrier.clone();
        std::thread::spawn(move || {
            gate.wait();
            (r.try_grow(6 * MIB), r)
        })
    });
    let results = racers.map(|h| h.join().unwrap());
    assert_eq!(
        results.iter().filter(|(result, _)| result.is_ok()).count(),
        1
    );
    assert_eq!(q.memory().peak_bytes, 6 * MIB);
    drop(results);

    let ctx = q.session("quiet").unwrap();
    let consumer = || {
        MemoryConsumer::new("sort")
            .with_can_spill(true)
            .register(ctx.task_ctx().memory_pool())
    };
    let a = consumer();
    a.try_grow(6 * MIB).unwrap();
    let b = consumer();
    // The late spiller's nominal 4 MiB share would exceed the 8 MiB total.
    assert!(b.try_grow(3 * MIB).is_err());
    a.shrink(4 * MIB);
    assert!(b.try_grow(5 * MIB).is_err()); // fair share, not aggregate exhaustion
    b.try_grow(4 * MIB).unwrap();
    drop((a, b));
    assert_eq!(q.memory().reserved_bytes, 0);
}

#[tokio::test]
async fn mandatory_growth_remains_visible_and_blocks_other_grants_until_released() {
    let d = tempfile::tempdir().unwrap();
    let (e, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
    let q = QueryEngine::new(
        e,
        QueryConfig {
            shared_memory_limit_bytes: 100,
            ..Default::default()
        },
    );
    let reserve = |tenant| {
        MemoryConsumer::new("join bitmap")
            .register(q.session(tenant).unwrap().task_ctx().memory_pool())
    };
    let a = reserve("a");
    let b = reserve("b");
    a.try_grow(90).unwrap();
    b.grow(20);
    assert_eq!(q.memory().forced_overruns, 1);
    assert_eq!(q.memory().reserved_bytes, 110);
    assert_eq!(q.memory().peak_bytes, 110);
    assert!(a.try_grow(1).is_err());
    drop(b);
    a.try_grow(10).unwrap();
    drop(a);
    assert_eq!(q.memory().reserved_bytes, 0);
}

#[tokio::test]
async fn mandatory_join_growth_stops_the_query_instead_of_returning_partial_rows() {
    let d = tempfile::tempdir().unwrap();
    let (e, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
    e.ingest(
        "a",
        OtlpRequest::Logs(synth::logs_request(7, 1, 50, BASE, MIN)),
    )
    .await
    .unwrap();
    let q = QueryEngine::new(
        e,
        QueryConfig {
            shared_memory_limit_bytes: 1,
            target_partitions: 1,
            ..Default::default()
        },
    );
    // DataFusion's nested-loop spill fallback force-grows its first batch.
    let err = q
        .sql(
            "a",
            "SELECT a.body FROM logs a JOIN logs b ON a.body <> b.body",
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("mandatory operator allocation"),
        "{err}"
    );
    assert!(q.memory().forced_overruns > 0);
    assert_eq!(q.memory().reserved_bytes, 0);
    assert_eq!(
        rows(&q.sql("a", "SELECT body FROM logs").await.unwrap()),
        50
    );
}

#[tokio::test]
async fn trace_lookup_uses_the_same_budget_and_releases_it_after_an_error() {
    let d = tempfile::tempdir().unwrap();
    let (e, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
    let (spans, ids) = synth::traces_request(2, 5, 100, BASE, MIN);
    e.ingest("quiet", OtlpRequest::Traces(spans)).await.unwrap();
    let id = hex_lower(&ids[0]);
    let q = QueryEngine::new(
        e,
        QueryConfig {
            shared_memory_limit_bytes: 32 * MIB,
            target_partitions: 1,
            ..Default::default()
        },
    );
    let busy = MemoryConsumer::new("other operation")
        .register(q.session("noisy").unwrap().task_ctx().memory_pool());
    busy.try_grow(32 * MIB).unwrap();
    let err = q.trace("quiet", &id).await.unwrap_err();
    assert!(matches!(err, QueryError::MemoryContention), "{err}");
    assert_eq!(q.memory().reserved_bytes, 32 * MIB);
    drop(busy);
    assert_eq!(rows(&q.trace("quiet", &id).await.unwrap()), 100);
    assert_eq!(q.memory().reserved_bytes, 0);
    assert_eq!(rows(&q.trace("noisy", &id).await.unwrap()), 0);
}

/// 4 flushed minute-partitions of spans plus one unflushed batch in the memtable.
async fn setup(dir: &std::path::Path) -> (Arc<Engine>, QueryEngine, Vec<[u8; 16]>) {
    let mut cfg = EngineConfig::new(dir);
    cfg.partition_duration = Duration::from_secs(60);
    cfg.compaction.enabled = false;
    let (engine, _) = Engine::open(cfg).await.unwrap();
    let mut ids = Vec::new();
    for m in 0..4u64 {
        let (r, t) = synth::traces_request(m, 100, 3, BASE + m * MIN, MIN / 2);
        ids.extend(t);
        engine.ingest("acme", OtlpRequest::Traces(r)).await.unwrap();
        engine
            .ingest(
                "acme",
                OtlpRequest::Logs(synth::logs_request(m, 2, 50, BASE + m * MIN, MIN / 2)),
            )
            .await
            .unwrap();
        engine.flush(true).await.unwrap();
    }
    let (r, t) = synth::traces_request(99, 10, 3, BASE + 4 * MIN, MIN / 2);
    ids.extend(t);
    engine.ingest("acme", OtlpRequest::Traces(r)).await.unwrap();
    engine
        .ingest(
            "acme",
            OtlpRequest::Metrics(synth::metrics_request(1, 3, 4, BASE, 10_000_000_000)),
        )
        .await
        .unwrap();
    engine
        .ingest(
            "other",
            OtlpRequest::Traces(synth::traces_request(5, 7, 1, BASE, 1).0),
        )
        .await
        .unwrap();
    let q = QueryEngine::new(engine.clone(), QueryConfig::default());
    (engine, q, ids)
}

#[tokio::test]
async fn projected_sql_result_keeps_input_alive_but_aggregate_does_not() {
    let d = tempfile::tempdir().unwrap();
    let req = synth::logs_request(7, 1, 500, BASE, MIN);
    let mut cfg = EngineConfig::new(d.path());
    let size = vraxelith_model::convert_logs(&req, 0)
        .unwrap()
        .batch
        .get_array_memory_size();
    cfg.memtable_hard_limit_bytes = size;
    cfg.memtable_flush_bytes = size;
    let (e, _) = Engine::open(cfg).await.unwrap();
    let q = QueryEngine::new(e.clone(), QueryConfig::default());
    e.ingest("t", OtlpRequest::Logs(req.clone())).await.unwrap();
    let key = vraxelith_storage::StreamKey::new("t", vraxelith_model::Signal::Logs);
    let input = e.snapshot(&key);
    let projected = q.sql("t", "SELECT body FROM logs LIMIT 3").await.unwrap();
    assert_eq!(
        q.memory().peak_bytes,
        0,
        "a bare projection adds no input charge"
    );
    let aggregate = q.sql("t", "SELECT count(*) FROM logs").await.unwrap();
    assert_eq!(rows(&projected), 3);
    assert_eq!(
        input.mem[0]
            .column_by_name("body")
            .unwrap()
            .as_string::<i32>()
            .values()
            .as_ptr(),
        projected[0].column(0).as_string::<i32>().values().as_ptr()
    );
    drop(input);
    assert_eq!(q.memory().reserved_bytes, 0);
    e.flush(true).await.unwrap();
    assert_eq!(e.stats().memtable_retained_bytes, size as u64);
    let err = e
        .ingest("t", OtlpRequest::Logs(req.clone()))
        .await
        .unwrap_err();
    assert!(err.is_retryable());
    assert_eq!(e.stats().wal_committed_seq, 1);
    let slice = projected[0].slice(1, 1);
    drop(projected);
    assert_eq!(e.stats().memtable_charged_bytes, size as u64);
    drop(slice);
    assert_eq!(e.stats().memtable_charged_bytes, 0);
    e.ingest("t", OtlpRequest::Logs(req)).await.unwrap();
    assert_eq!(count(&aggregate), 500);
}

#[test]
fn sql_over_memtable_and_segments() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (_e, q, _) = setup(d.path()).await;
        assert_eq!(count(&q.sql("acme", "SELECT count(*) FROM spans").await.unwrap()), 4 * 300 + 30);
        assert_eq!(count(&q.sql("acme", "SELECT count(*) FROM logs").await.unwrap()), 4 * 100);
        assert_eq!(count(&q.sql("acme", "SELECT count(*) FROM metrics").await.unwrap()), 5 * 3 * 4);
        let g = q
            .sql("acme", "SELECT service_name, count(*) AS n FROM spans GROUP BY service_name ORDER BY n DESC")
            .await
            .unwrap();
        assert!(rows(&g) > 1);
        let a = q
            .sql("acme", "SELECT count(*) FROM logs WHERE attributes['http.route'] = '/health' AND severity_number >= 9")
            .await
            .unwrap();
        assert!(count(&a) > 0);
        let h = q
            .sql("acme", "SELECT metric_name, temporality FROM metrics WHERE metric_type = 'histogram' LIMIT 1")
            .await
            .unwrap();
        assert_eq!(rows(&h), 1);
    });
}

#[test]
fn time_range_queries_are_correct_and_pruned() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (_e, q, _) = setup(d.path()).await;
        let lo = (BASE + MIN) as i64;
        let hi = (BASE + 2 * MIN) as i64;
        let sql = format!(
            "SELECT count(*) FROM spans WHERE start_time >= to_timestamp_nanos({lo}) AND start_time < to_timestamp_nanos({hi})"
        );
        // Ground truth via an unprunable predicate.
        let truth = format!(
            "SELECT count(*) FROM spans WHERE CAST(start_time AS BIGINT) + 0 >= {lo} AND CAST(start_time AS BIGINT) + 0 < {hi}"
        );
        let got = count(&q.sql("acme", &sql).await.unwrap());
        assert_eq!(got, count(&q.sql("acme", &truth).await.unwrap()));
        assert_eq!(got, 300);
        let plan = q.explain("acme", &sql).await.unwrap();
        let files = plan.matches(".parquet").count();
        assert_eq!(files, 1, "only one partition's segment should be scanned:\n{plan}");
    });
}

#[test]
fn trace_lookup_finds_spans_in_segments_and_memtable() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (_e, q, ids) = setup(d.path()).await;
        for id in [ids[0], ids[150], ids[399], ids[400], ids[409]] {
            let hex = hex_lower(&id);
            let r = q.trace("acme", &hex).await.unwrap();
            assert_eq!(rows(&r), 3, "trace {hex}");
            let tid = r[0].column_by_name("trace_id").unwrap().as_string::<i32>();
            assert_eq!(tid.value(0), hex);
        }
        // Uppercase input is normalized.
        assert_eq!(
            rows(
                &q.trace("acme", &hex_lower(&ids[1]).to_uppercase())
                    .await
                    .unwrap()
            ),
            3
        );
        assert_eq!(rows(&q.trace("acme", &"0".repeat(32)).await.unwrap()), 0);
        assert!(matches!(
            q.trace("acme", "xyz").await,
            Err(QueryError::Invalid(_))
        ));
        let plan = q
            .explain(
                "acme",
                &format!(
                    "SELECT * FROM spans WHERE trace_id = '{}'",
                    hex_lower(&ids[0])
                ),
            )
            .await
            .unwrap();
        assert!(
            plan.matches(".parquet").count() <= 2,
            "trace filter should prune segments:\n{plan}"
        );
    });
}

#[test]
fn tenants_cannot_see_each_other() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (_e, q, ids) = setup(d.path()).await;
        assert_eq!(
            count(&q.sql("other", "SELECT count(*) FROM spans").await.unwrap()),
            7
        );
        assert_eq!(
            count(&q.sql("other", "SELECT count(*) FROM logs").await.unwrap()),
            0
        );
        assert_eq!(
            rows(&q.trace("other", &hex_lower(&ids[0])).await.unwrap()),
            0
        );
        assert_eq!(
            count(&q.sql("nobody", "SELECT count(*) FROM spans").await.unwrap()),
            0
        );
        // No catalog trick exposes other tenants' tables.
        let t = q
            .sql(
                "other",
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
            )
            .await
            .unwrap();
        assert_eq!(rows(&t), 3);
        assert!(q.sql("../acme", "SELECT 1").await.is_err());
    });
}

#[test]
fn ddl_dml_and_file_access_are_rejected() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (_e, q, _) = setup(d.path()).await;
        for sql in [
            "CREATE TABLE x AS SELECT 1",
            "DROP TABLE spans",
            "INSERT INTO spans SELECT * FROM spans",
            "CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION '/etc'",
            "SET datafusion.execution.batch_size = 1",
            "COPY spans TO '/tmp/out.parquet'",
        ] {
            let r = q.sql("acme", sql).await;
            assert!(r.is_err(), "{sql} must be rejected");
            assert!(r.unwrap_err().is_client_error(), "{sql}");
        }
        assert!(q.sql("acme", "SELECT * FROM '/etc/passwd'").await.is_err());
    });
}

#[test]
fn result_size_memory_and_timeout_limits() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (e, _, _) = setup(d.path()).await;
        let q = QueryEngine::new(
            e.clone(),
            QueryConfig {
                max_result_rows: 100,
                memory_limit_bytes: 64 << 10,
                ..Default::default()
            },
        );
        assert!(matches!(
            q.sql("acme", "SELECT * FROM spans").await,
            Err(QueryError::TooManyRows(100))
        ));
        assert_eq!(
            rows(&q.sql("acme", "SELECT * FROM spans LIMIT 50").await.unwrap()),
            50
        );
        // A large sort cannot exceed the memory limit (it spills or fails cleanly).
        let r = q
            .sql(
                "acme",
                "SELECT name, attributes FROM spans ORDER BY name, start_time LIMIT 5",
            )
            .await;
        match r {
            Ok(b) => assert_eq!(rows(&b), 5),
            Err(err) => assert!(
                err.to_string()
                    .to_lowercase()
                    .contains("resources exhausted"),
                "{err}"
            ),
        }
        let q = QueryEngine::new(
            e,
            QueryConfig {
                timeout: Duration::from_millis(1),
                ..Default::default()
            },
        );
        let r = q
            .sql(
                "acme",
                "SELECT count(*) FROM spans a, spans b WHERE a.name <> b.name",
            )
            .await;
        assert!(matches!(r, Err(QueryError::Timeout(_))), "{r:?}");
        tokio::time::timeout(Duration::from_secs(5), async {
            while q.memory().reserved_bytes != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    });
}

#[test]
fn concurrency_limit_is_enforced() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (e, _, _) = setup(d.path()).await;
        let q = Arc::new(QueryEngine::new(e, QueryConfig { max_concurrent_queries: 1, ..Default::default() }));
        let slow = {
            let q = q.clone();
            tokio::spawn(async move {
                q.sql("acme", "SELECT count(*) FROM spans a, spans b, spans c WHERE a.name <> b.name AND b.kind <> c.kind").await
            })
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            while q.memory().reserved_bytes == 0 {
                assert!(!slow.is_finished());
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        assert!(!slow.is_finished(), "slow query finished too early");
        assert!(matches!(q.sql("acme", "SELECT 1").await, Err(QueryError::Overloaded)));
        slow.abort();
        let _ = slow.await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while q.memory().reserved_bytes != 0 {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        assert!(q.sql("acme", "SELECT 1").await.is_ok());
    });
}

#[test]
fn queries_see_consistent_data_during_compaction_and_retention() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (e, q, _) = setup(d.path()).await;
        let q = Arc::new(q);
        let reader = {
            let q = q.clone();
            tokio::spawn(async move {
                for _ in 0..30 {
                    let n = count(&q.sql("acme", "SELECT count(*) FROM spans").await.unwrap());
                    assert_eq!(n, 1230);
                }
            })
        };
        for _ in 0..5 {
            e.flush(true).await.unwrap();
            e.compact().await.unwrap();
        }
        reader.await.unwrap();
        let _ = e.stats().segments;
        let arr = q
            .sql("acme", "SELECT trace_id FROM spans LIMIT 1")
            .await
            .unwrap();
        assert!(!arr[0].column(0).is_null(0));
    });
}

#[test]
fn relative_data_dir_is_queryable() {
    let d = tempfile::tempdir_in(".").unwrap();
    let rel = d
        .path()
        .strip_prefix(std::env::current_dir().unwrap())
        .unwrap()
        .to_path_buf();
    assert!(rel.is_relative());
    rt().block_on(async {
        let (e, _) = Engine::open(EngineConfig::new(&rel)).await.unwrap();
        let (r, ids) = synth::traces_request(1, 3, 2, BASE, 1_000);
        e.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
        e.flush(true).await.unwrap();
        let q = QueryEngine::new(e, QueryConfig::default());
        assert_eq!(rows(&q.trace("t", &hex_lower(&ids[0])).await.unwrap()), 2);
    });
}
