//! Query layer: exposes each tenant's streams as DataFusion tables.
//!
//! Tenant isolation is structural: a [`QueryEngine::session`] for tenant `t`
//! registers only `t`'s streams, so no SQL text can reach another tenant's
//! data.
//!
//! Access-path selection (see `docs/design/query.md`):
//! 1. **Segment pruning** by the time range implied by filters on the
//!    signal's time column, using per-segment min/max time from the manifest.
//! 2. **Trace-id pruning**: `trace_id = '<hex>'` / `trace_id IN (...)` probes
//!    each remaining segment's binary fuse filter; segments that cannot
//!    contain the id are skipped without I/O.
//! 3. **Checksum check** of every surviving segment against the manifest's
//!    CRC32C (`SegmentHandle::verified_file`, once per segment instance),
//!    before any of its bytes reach the Parquet decoder. A mismatch fails the
//!    query with a corruption error; it never returns a partial result.
//!    DataFusion then reads from the verified files through
//!    `verified_store`, never by reopening the path.
//! 4. **Parquet pushdown** on surviving segments: row-group min/max
//!    statistics, page index, bloom filters, and late materialization
//!    (row-level filter pushdown) via DataFusion's `ParquetSource`.
//! 5. Committed memtable rows are scanned from memory.
//!
//! Filters are reported to DataFusion as `Inexact`, so they are always
//! re-applied above the scan; pruning only ever removes data that cannot match.

mod memory;
mod pruning;
mod verified_store;

use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::datasource::TableType;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use vraxelith_model::Signal;
use vraxelith_storage::{Engine, SegmentHandle, StreamKey};

pub use memory::QueryMemory;
use memory::{Overrun, QueryPool};
pub use pruning::{TimeRange, extract_time_range, extract_trace_ids};

#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("{0}")]
    DataFusion(#[source] DataFusionError),
    #[error("{}", memory::CONTENTION)]
    MemoryContention,
    #[error("query exceeded the {0:?} timeout")]
    Timeout(Duration),
    #[error("result exceeds {0} rows; add a LIMIT or narrow the query")]
    TooManyRows(usize),
    #[error("too many concurrent queries")]
    Overloaded,
    #[error("invalid query: {0}")]
    Invalid(String),
}

impl From<DataFusionError> for QueryError {
    fn from(error: DataFusionError) -> Self {
        match error.find_root() {
            DataFusionError::ResourcesExhausted(reason) if reason == memory::CONTENTION => {
                Self::MemoryContention
            }
            _ => Self::DataFusion(error),
        }
    }
}

impl QueryError {
    /// True for errors caused by the query itself rather than the server.
    pub fn is_client_error(&self) -> bool {
        match self {
            QueryError::DataFusion(e) => matches!(
                e.find_root(),
                DataFusionError::SQL(..)
                    | DataFusionError::Plan(_)
                    | DataFusionError::SchemaError(..)
                    | DataFusionError::ResourcesExhausted(_)
            ),
            QueryError::Invalid(_) | QueryError::TooManyRows(_) | QueryError::Timeout(_) => true,
            QueryError::Overloaded | QueryError::MemoryContention => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryConfig {
    /// Memory limit for one query's operators (sorts, aggregations, joins).
    /// Operators that support spilling spill; others fail the query.
    pub memory_limit_bytes: usize,
    /// Aggregate reservation budget for all sessions on one QueryEngine.
    pub shared_memory_limit_bytes: usize,
    pub max_concurrent_queries: usize,
    pub timeout: Duration,
    pub max_result_rows: usize,
    pub target_partitions: usize,
    pub batch_size: usize,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            memory_limit_bytes: 512 << 20,
            shared_memory_limit_bytes: 1 << 30,
            max_concurrent_queries: 16,
            timeout: Duration::from_secs(60),
            max_result_rows: 100_000,
            target_partitions: std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4),
            batch_size: 8192,
        }
    }
}

pub struct QueryEngine {
    engine: Arc<Engine>,
    cfg: QueryConfig,
    slots: Arc<Semaphore>,
    memory: Arc<Mutex<QueryMemory>>,
}

impl QueryEngine {
    pub fn new(engine: Arc<Engine>, cfg: QueryConfig) -> Self {
        let slots = Arc::new(Semaphore::new(cfg.max_concurrent_queries));
        Self {
            engine,
            cfg,
            slots,
            memory: Default::default(),
        }
    }

    pub fn config(&self) -> &QueryConfig {
        &self.cfg
    }

    /// Current and peak operator reservations across this engine's sessions.
    /// Not a measurement of live heap or the memtable charge.
    pub fn memory(&self) -> QueryMemory {
        *self.memory.lock()
    }

    /// A DataFusion session that can only see `tenant`'s data. It shares
    /// this engine's pool, but direct callers own cancellation and timeout.
    /// Reusing a session also shares its local cap across its plans.
    pub fn session(&self, tenant: &str) -> Result<SessionContext, QueryError> {
        Ok(self.new_session(tenant)?.0)
    }

    fn new_session(&self, tenant: &str) -> Result<(SessionContext, Arc<QueryPool>), QueryError> {
        vraxelith_storage::validate_tenant(tenant)
            .map_err(|e| QueryError::Invalid(e.to_string()))?;
        let pool = Arc::new(QueryPool::new(
            self.cfg.memory_limit_bytes,
            self.memory.clone(),
            self.cfg.shared_memory_limit_bytes,
        ));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .build_arc()?;
        let segments = Arc::new(verified_store::VerifiedSegments::default());
        let url = ObjectStoreUrl::parse(verified_store::URL)?;
        runtime.register_object_store(url.as_ref(), segments.clone());
        let config = SessionConfig::new()
            .with_target_partitions(self.cfg.target_partitions)
            .with_batch_size(self.cfg.batch_size)
            .with_information_schema(true);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        for signal in Signal::ALL {
            let table = TelemetryTable {
                engine: self.engine.clone(),
                key: StreamKey::new(tenant, signal),
                segments: segments.clone(),
            };
            ctx.register_table(signal.table_name(), Arc::new(table))?;
        }
        Ok((ctx, pool))
    }

    /// Run a read-only SQL query for `tenant`, enforcing the concurrency
    /// limit, timeout, memory limit, and result-size limit. Dropping the
    /// returned future cancels the query. Results sharing memtable buffers
    /// retain their source batches' admission charges until the last view drops.
    pub async fn sql(&self, tenant: &str, sql: &str) -> Result<Vec<RecordBatch>, QueryError> {
        let _slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| QueryError::Overloaded)?;
        let (ctx, pool) = self.new_session(tenant)?;
        let mut overrun = pool.overrun.subscribe();
        let max_rows = self.cfg.max_result_rows;
        let run = async {
            let df = ctx.sql_with_options(sql, read_only_options()).await?;
            let plan = df.create_physical_plan().await?;
            collect_bounded(plan, ctx.task_ctx(), max_rows).await
        };
        let cause = tokio::select! {
            result = tokio::time::timeout(self.cfg.timeout, run) => {
                // Growth and completion may occur in the same poll.
                let Some(cause) = *overrun.borrow() else {
                    return result.map_err(|_| QueryError::Timeout(self.cfg.timeout))?;
                };
                cause
            }
            _ = overrun.changed() => overrun.borrow().expect("pool signalled an overrun"),
        };
        Err(match cause {
            Overrun::Contention => QueryError::MemoryContention,
            Overrun::Limit => DataFusionError::ResourcesExhausted(
                "query memory limit exceeded by mandatory operator allocation".into(),
            )
            .into(),
        })
    }

    /// The physical plan of a query, for EXPLAIN-style introspection.
    pub async fn explain(&self, tenant: &str, sql: &str) -> Result<String, QueryError> {
        let ctx = self.session(tenant)?;
        let df = ctx.sql_with_options(sql, read_only_options()).await?;
        let plan = df.create_physical_plan().await?;
        Ok(datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string())
    }

    /// All spans of a trace, ordered by start time.
    pub async fn trace(
        &self,
        tenant: &str,
        trace_id_hex: &str,
    ) -> Result<Vec<RecordBatch>, QueryError> {
        let id = trace_id_hex.to_ascii_lowercase();
        if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(QueryError::Invalid(
                "trace id must be 32 hex characters".into(),
            ));
        }
        self.sql(
            tenant,
            &format!("SELECT * FROM spans WHERE trace_id = '{id}' ORDER BY start_time"),
        )
        .await
    }
}

fn read_only_options() -> datafusion::execution::context::SQLOptions {
    datafusion::execution::context::SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
}

async fn collect_bounded(
    plan: Arc<dyn ExecutionPlan>,
    task: Arc<datafusion::execution::TaskContext>,
    max_rows: usize,
) -> Result<Vec<RecordBatch>, QueryError> {
    let mut stream = execute_stream(plan, task)?;
    let mut out = Vec::new();
    let mut rows = 0;
    while let Some(b) = stream.next().await {
        let b = b?;
        rows += b.num_rows();
        if rows > max_rows {
            return Err(QueryError::TooManyRows(max_rows));
        }
        out.push(b);
    }
    Ok(out)
}

/// One tenant's stream as a DataFusion table.
pub struct TelemetryTable {
    engine: Arc<Engine>,
    key: StreamKey,
    /// The session's store of verified segment files.
    segments: Arc<verified_store::VerifiedSegments>,
}

impl std::fmt::Debug for TelemetryTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TelemetryTable")
            .field("key", &self.key)
            .finish()
    }
}

#[async_trait]
impl TableProvider for TelemetryTable {
    fn schema(&self) -> SchemaRef {
        self.key.signal().schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let signal = self.key.signal();
        let schema = signal.schema();
        let snap = self.engine.snapshot(&self.key);
        let range = extract_time_range(filters, signal.time_column());
        let trace_ids = match signal {
            Signal::Traces | Signal::Logs => extract_trace_ids(filters),
            Signal::Metrics => None,
        };

        let segments: Vec<_> = snap
            .segments
            .iter()
            .filter(|s| range.overlaps(s.meta.min_time, s.meta.max_time))
            .filter(|s| {
                trace_ids
                    .as_ref()
                    .is_none_or(|ids| ids.iter().any(|id| s.may_contain_trace(id)))
            })
            .collect();
        tracing::debug!(
            stream = %self.key, total = snap.segments.len(), selected = segments.len(),
            ?range, trace_ids = ?trace_ids.as_ref().map(|v| v.len()), "segment pruning"
        );

        let mut inputs: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        if !snap.mem.is_empty() {
            inputs.push(MemorySourceConfig::try_new_exec(
                std::slice::from_ref(&snap.mem),
                schema.clone(),
                projection.cloned(),
            )?);
        }
        if !segments.is_empty() {
            // Check every segment before any of its bytes are decoded; this
            // reads each one once per segment instance (blocking I/O, so off
            // the async workers).
            let handles: Vec<Arc<SegmentHandle>> = segments.iter().map(|s| Arc::clone(s)).collect();
            let verified = tokio::task::spawn_blocking(move || {
                handles
                    .into_iter()
                    .map(|h| h.verified_file().map(|f| (h, f)))
                    .collect::<Result<Vec<_>, _>>()
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let mut files = Vec::with_capacity(verified.len());
            for (h, f) in verified {
                let location = object_store::path::Path::from(h.meta.path.as_str());
                self.segments.insert(location.clone(), f, h.meta.file_bytes);
                files.push(PartitionedFile::new(
                    location.to_string(),
                    h.meta.file_bytes,
                ));
            }
            let mut source = ParquetSource::new(schema.clone())
                .with_pushdown_filters(true)
                .with_reorder_filters(true)
                .with_enable_page_index(true)
                .with_bloom_filter_on_read(true);
            if let Some(expr) = conjunction(filters.iter().cloned()) {
                let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
                let predicate = state.create_physical_expr(expr, &df_schema)?;
                source = source.with_predicate(predicate);
            }
            let n_groups = state.config().target_partitions().clamp(1, files.len());
            let mut groups: Vec<Vec<PartitionedFile>> = vec![Vec::new(); n_groups];
            for (i, f) in files.into_iter().enumerate() {
                groups[i % n_groups].push(f);
            }
            let config = FileScanConfigBuilder::new(
                ObjectStoreUrl::parse(verified_store::URL)?,
                Arc::new(source),
            )
            .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
            .with_projection_indices(projection.cloned())?
            .with_limit(limit)
            .build();
            inputs.push(DataSourceExec::from_data_source(config));
        }
        if inputs.is_empty() {
            let projected = match projection {
                Some(p) => Arc::new(schema.project(p)?),
                None => schema,
            };
            return Ok(Arc::new(EmptyExec::new(projected)));
        }
        UnionExec::try_new(inputs)
    }
}
