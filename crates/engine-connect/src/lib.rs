//! Protocolo Apache Spark Connect 4.3.0 para o runtime nativo em Rust.
//!
//! Este crate contém os tipos e stubs de transporte do contrato oficial, mais
//! a tradução de relações para `engine-sql`. Operações que dependam de bytecode
//! JVM ou de JARs legados ficam fora do motor nativo.

/// Tipos gerados dos arquivos `.proto` oficiais do Spark Connect.
pub mod proto {
    tonic::include_proto!("spark.connect");
}

pub mod plugin_proto {
    tonic::include_proto!("spark.rust.plugin.v1");
}

mod catalog;
mod duckdb_plugin;
mod jvm_plugin;
pub use jvm_plugin::register_cluster_codec as register_jvm_cluster_codec;
mod sql_params;
mod ml_command;
mod local_relation_cache;
mod python_cogroup_map;
mod python_group_map;
mod python_map_partitions;
mod file_selection;
mod binary_file;
mod commons_poisson;

/// Spark's least common type check for unpivot values: numerics widen,
/// dates and timestamps widen, NULL fits anything; nothing promotes to string.
fn unpivot_common_type(schema: &Schema, values: &[String]) -> Result<(), ConnectError> {
    use ArrowDataType as T;
    let types: Vec<(&String, &ArrowDataType)> = values
        .iter()
        .filter_map(|name| schema.field_with_name(name).ok().map(|field| (name, field.data_type())))
        .filter(|(_, data_type)| !matches!(data_type, T::Null))
        .collect();
    let numeric = |t: &ArrowDataType| t.is_numeric();
    let datetime = |t: &ArrowDataType| matches!(t, T::Date32 | T::Date64 | T::Timestamp(..));
    let text = |t: &ArrowDataType| matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View);
    let compatible = types.windows(2).all(|pair| pair[0].1 == pair[1].1)
        || types.iter().all(|(_, t)| numeric(t))
        || types.iter().all(|(_, t)| datetime(t))
        || types.iter().all(|(_, t)| text(t));
    if compatible {
        return Ok(());
    }
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for (name, data_type) in types {
        let sql = spark_simple_string(data_type)?.to_ascii_uppercase();
        let column = format!("`{}`", name.replace('`', "``"));
        match groups.iter_mut().find(|(known, _)| *known == sql) {
            Some((_, columns)) => columns.push(column),
            None => groups.push((sql, vec![column])),
        }
    }
    groups.sort();
    let shown = groups
        .iter()
        .map(|(sql, columns)| format!("\"{sql}\" ({})", columns.join(", ")))
        .collect::<Vec<_>>()
        .join(", ");
    Err(ConnectError::UnsupportedPlan(format!(
        "[UNPIVOT_VALUE_DATA_TYPE_MISMATCH] Unpivot value columns must share a least common type, some types do not: [{shown}]. SQLSTATE: 42K09"
    )))
}

/// Spark's `[PATH_ALREADY_EXISTS]` for a save in ErrorIfExists mode.
fn path_already_exists(path: &str) -> ConnectError {
    let shown = if engine_sql::is_object_store_path(path) || path.starts_with("file:") {
        path.to_owned()
    } else {
        format!(
            "file:{}",
            std::path::absolute(path).map_or_else(|_| path.to_owned(), |p| p.display().to_string())
        )
    };
    ConnectError::UnsupportedPlan(format!(
        "[PATH_ALREADY_EXISTS] Path {shown} already exists. Set mode as \"overwrite\" to overwrite the existing path. SQLSTATE: 42K04"
    ))
}

/// A local directory with a subdirectory not hidden from Spark's listing.
fn has_visible_subdirectory(path: &str) -> bool {
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    std::fs::read_dir(local).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            !name.starts_with('_') && !name.starts_with('.') && entry.path().is_dir()
        })
    })
}
mod input_file;
mod xml_source;
mod json_source;
mod csv_source;
mod python_udf;
mod rdd_accumulator_updates;
mod spark_functions;
mod spark_first_last;
mod spark_quantile;
mod streaming;

use datafusion::arrow::array::{
    Float64Array, Float64Builder, Int64Array, ListArray, ListBuilder, StringArray, UInt32Array,
    UInt64Array, new_empty_array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::expr_fn::ExprFunctionExt;
use engine_sql::{
    Expr, JoinType, NativeBatchWriteMode, NativeQuery, NativeSession, aggregate_functions, col,
    count_if, equal_null, from_base32, jaro_winkler_similarity, lit, map_concat, map_contains_key,
    nullifzero, regexp_count, regexp_extract, regexp_extract_all, regexp_like, regexp_substr,
    scalar_functions, spark_map, spark_reverse, to_base32, try_validate_utf8, validate_utf8,
    vector_avg, vector_cosine_similarity, vector_inner_product, vector_l2_distance, vector_norm,
    vector_normalize, vector_sum, zeroifnull,
};
use prost::Message;
use spark_quantile::SparkQuantileSummary;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock, RwLock};
use tokio_stream::StreamExt;
use uuid::Uuid;

const CONNECT_METADATA_JSON_KEY: &str = "spark.connect.metadata.json";
const MAX_GLOBAL_TEMP_VIEWS: usize = 512;
const MAX_GLOBAL_TEMP_PLAN_BYTES: usize = 16 * 1024 * 1024;
const MAX_LOCAL_CACHE_ROWS: usize = 1_000_000;
const MAX_LOCAL_CACHE_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_LOCAL_CACHE_BATCHES: usize = 100_000;
const MAX_SAMPLE_BY_ROWS: usize = 1_000_000;
const MAX_SAMPLE_BY_ARROW_BYTES: usize = 128 * 1024 * 1024;
const MAX_SAMPLE_BY_BATCHES: usize = 100_000;

#[derive(Default)]
struct GlobalTempViewRegistry {
    // Preserve creation order so a global view may depend on a previously
    // registered global view when another session synchronizes its catalog.
    plans: Vec<(String, proto::Relation, usize)>,
    encoded_bytes: usize,
}

fn global_temp_view_registry() -> &'static RwLock<GlobalTempViewRegistry> {
    static REGISTRY: OnceLock<RwLock<GlobalTempViewRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(GlobalTempViewRegistry::default()))
}

fn validate_global_temp_view_name(name: &str) -> Result<(), ConnectError> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(ConnectError::UnsupportedPlan(
            "global temporary view name cannot be empty".into(),
        ));
    };
    if name.len() > 128
        || !(first == '_' || first.is_ascii_alphabetic())
        || !chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "invalid global temporary view name {name:?}; expected a simple identifier"
        )));
    }
    Ok(())
}

fn configured_checkpoint_directory() -> Option<PathBuf> {
    std::env::var_os("SPARK_RUST_CHECKPOINT_DIR")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
}

#[derive(Default)]
struct LocalCacheMaterializationLimits {
    rows: usize,
    arrow_bytes: usize,
    batches: usize,
}

impl LocalCacheMaterializationLimits {
    fn check_and_add(&mut self, batch: &RecordBatch) -> Result<(), ConnectError> {
        self.rows = self
            .rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| ConnectError::UnsupportedPlan("cache row count overflow".into()))?;
        self.arrow_bytes = self
            .arrow_bytes
            .checked_add(batch.get_array_memory_size())
            .ok_or_else(|| ConnectError::UnsupportedPlan("cache byte count overflow".into()))?;
        self.batches = self
            .batches
            .checked_add(1)
            .ok_or_else(|| ConnectError::UnsupportedPlan("cache batch count overflow".into()))?;
        if self.rows > MAX_LOCAL_CACHE_ROWS
            || self.arrow_bytes > MAX_LOCAL_CACHE_ARROW_BYTES
            || self.batches > MAX_LOCAL_CACHE_BATCHES
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "local Connect cache/checkpoint exceeds limits: {MAX_LOCAL_CACHE_ROWS} rows, {MAX_LOCAL_CACHE_ARROW_BYTES} Arrow bytes, {MAX_LOCAL_CACHE_BATCHES} batches"
            )));
        }
        Ok(())
    }
}

async fn write_durable_checkpoint(
    data_path: &Path,
    schema: &datafusion::arrow::datatypes::Schema,
    query: &NativeQuery,
    retain_memory: bool,
    enforce_checkpoint_limits: bool,
) -> Result<Vec<Vec<RecordBatch>>, ConnectError> {
    let checkpoint_directory = data_path.parent().ok_or_else(|| {
        ConnectError::UnsupportedPlan("checkpoint data path has no parent directory".into())
    })?;
    std::fs::create_dir_all(
        checkpoint_directory
            .parent()
            .unwrap_or(checkpoint_directory),
    )
    .map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "could not create checkpoint directory {:?}: {error}",
            checkpoint_directory
        ))
    })?;
    let mut directory_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory_builder.mode(0o700);
    }
    directory_builder
        .create(checkpoint_directory)
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not create checkpoint path {:?}: {error}",
                checkpoint_directory
            ))
        })?;
    let write_result: Result<Vec<Vec<RecordBatch>>, ConnectError> = async {
        let mut files = Vec::new();
        let mut limits = LocalCacheMaterializationLimits::default();
        let mut memory_limits = LocalCacheMaterializationLimits::default();
        let mut memory = retain_memory.then(Vec::new);
        let mut disk_bytes = 0_usize;
        let mut written_bytes = 0_u64;
        for (index, mut stream) in query
            .execute_stream_partitioned()
            .await?
            .into_iter()
            .enumerate()
        {
            if index >= 10_000 {
                return Err(ConnectError::UnsupportedPlan(
                    "local cache/checkpoint supports at most 10000 partitions".into(),
                ));
            }
            let mut memory_partition = Vec::new();
            let name = if index == 0 {
                "data.arrow".to_owned()
            } else {
                format!("part-{index:05}.arrow")
            };
            let mut file =
                std::fs::File::create(checkpoint_directory.join(&name)).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not create checkpoint partition: {error}"
                    ))
                })?;
            {
                let mut writer =
                    datafusion::arrow::ipc::writer::FileWriter::try_new(&mut file, schema)?;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if enforce_checkpoint_limits {
                        limits.check_and_add(&batch)?;
                    }
                    disk_bytes = disk_bytes
                        .checked_add(batch.get_array_memory_size())
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan("cache byte count overflow".into())
                        })?;
                    if !enforce_checkpoint_limits && disk_bytes > 1024 * 1024 * 1024 {
                        return Err(ConnectError::UnsupportedPlan(
                            "local disk cache exceeds 1 GiB Arrow data limit".into(),
                        ));
                    }
                    if memory.is_some() {
                        if memory_limits.check_and_add(&batch).is_ok() {
                            memory_partition.push(batch.clone());
                        } else {
                            memory = None;
                            memory_partition.clear();
                        }
                    }
                    writer.write(&batch)?;
                }
                writer.finish()?;
            }
            file.sync_all().map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "could not flush checkpoint partition: {error}"
                ))
            })?;
            written_bytes = written_bytes
                .checked_add(
                    file.metadata()
                        .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?
                        .len(),
                )
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("cache file byte count overflow".into())
                })?;
            if !enforce_checkpoint_limits && written_bytes > 1024 * 1024 * 1024 {
                return Err(ConnectError::UnsupportedPlan(
                    "local disk cache exceeds 1 GiB file limit".into(),
                ));
            }
            files.push(name);
            if let Some(memory) = &mut memory {
                memory.push(memory_partition);
            }
        }
        let manifest = serde_json::json!({"version": 1, "partitions": files});
        let manifest_path = checkpoint_directory.join("_partitions.json");
        std::fs::write(
            &manifest_path,
            serde_json::to_vec(&manifest)
                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?,
        )
        .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        std::fs::File::open(&manifest_path)
            .and_then(|file| file.sync_all())
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        std::fs::File::create(checkpoint_directory.join("_SUCCESS"))
            .and_then(|file| file.sync_all())
            .map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "could not commit checkpoint marker: {error}"
                ))
            })?;
        std::fs::File::open(checkpoint_directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        Ok(memory.unwrap_or_default())
    }
    .await;
    if write_result.is_err() {
        let _ = std::fs::remove_dir_all(checkpoint_directory);
    }
    write_result
}

/// Prefix of messages Spark raises as an `AnalysisException` without an
/// error class (the prefix is not shown to clients).
pub(crate) const UNCLASSIFIED_ANALYSIS_ERROR: &str = "[_UNCLASSIFIED_ANALYSIS] ";
/// Prefix naming the JVM exception classes Spark throws for a message:
/// `[_JVM_EXCEPTION:java.lang.IllegalArgumentException] requirement failed`.
pub(crate) const JVM_EXCEPTION_PREFIX: &str = "[_JVM_EXCEPTION:";

/// Erros de adaptação entre a sessão Rust e o protocolo Connect.
#[derive(Debug)]
pub enum ConnectError {
    Sql(datafusion::error::DataFusionError),
    Arrow(datafusion::arrow::error::ArrowError),
    UnsupportedPlan(String),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(error) => write!(
                formatter,
                "Spark SQL execution failed: {}",
                engine_sql::user_error_message(error)
            ),
            Self::Arrow(error) => write!(formatter, "Arrow IPC encoding failed: {error}"),
            Self::UnsupportedPlan(reason) => {
                write!(formatter, "Unsupported Spark Connect plan: {reason}")
            }
        }
    }
}

impl std::error::Error for ConnectError {}

impl From<datafusion::error::DataFusionError> for ConnectError {
    fn from(error: datafusion::error::DataFusionError) -> Self {
        Self::Sql(error)
    }
}

impl From<datafusion::arrow::error::ArrowError> for ConnectError {
    fn from(error: datafusion::arrow::error::ArrowError) -> Self {
        Self::Arrow(error)
    }
}

/// Sessão nativa que recebe SQL e serializa resultados para clientes
/// Connect usando o formato Arrow IPC streaming.
#[derive(Clone)]
pub struct ConnectSession {
    sql: NativeSession,
    /// An ordinary user's session: only relational work on Unity Catalog
    /// tables (see [`ConnectSession::for_principal`]).
    restricted: bool,
    cached_relations: Arc<RwLock<Vec<(proto::Relation, CachedRelation)>>>,
    cached_remote_relations: Arc<RwLock<HashMap<String, CachedRelation>>>,
    local_relation_artifacts: Arc<local_relation_cache::LocalRelationCache>,
    checkpoint_directory: Arc<RwLock<Option<PathBuf>>>,
    catalog: catalog::SharedCatalog,
    /// Versão do catálogo já registrada e nomes registrados por ele nesta sessão.
    catalog_registered: Arc<std::sync::Mutex<(u64, std::collections::HashSet<String>)>>,
    /// Banco atual (`USE`); nomes sem qualificação resolvem nele.
    current_database: Arc<std::sync::Mutex<String>>,
    /// Views temporárias locais, que têm precedência sobre tabelas do catálogo.
    temp_views: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    /// Temp views over a plain local file read: `(format, path)`, so SQL's
    /// `input_file_name()` reads their files (see `catalog_tables_as_files`).
    file_views: Arc<std::sync::Mutex<HashMap<String, (String, String)>>>,
    /// Other temp views over a local file read (options, CSV, …): their
    /// relation, read file by file when SQL uses `input_file_name()`.
    file_view_relations: Arc<std::sync::Mutex<HashMap<String, proto::Relation>>>,
    /// `CREATE TEMPORARY FUNCTION`: lower-case name → class name.
    temp_functions: Arc<std::sync::Mutex<std::collections::BTreeMap<String, String>>>,
    /// Python UDTFs registered by name through Spark Connect.
    registered_udtf: Arc<RwLock<HashMap<String, python_udf::RegisteredUdtf>>>,
    /// Lowercase names of registered Python UDFs (for SQL `name => value`).
    python_udf_names: Arc<RwLock<std::collections::HashSet<String>>>,
    /// Fitted ML models by ObjectRef id (Spark Connect MLCommand cache).
    ml_models: Arc<RwLock<HashMap<String, ml_command::FittedMlModel>>>,
    /// ML summaries by ObjectRef id (Spark Connect MLCommand cache).
    ml_summaries: Arc<RwLock<HashMap<String, ml_command::MlSummaryData>>>,
    /// Active structured-streaming queries by instance id.
    streaming_queries: Arc<RwLock<HashMap<String, Arc<streaming::StreamingQueryHandle>>>>,
    /// TransformWithState per-query state snapshots:
    /// (query context, group fingerprint) -> pickled state dict bytes.
    tws_snapshots: Arc<RwLock<HashMap<(String, String), Vec<u8>>>>,
    tws_initialized: Arc<RwLock<std::collections::HashSet<String>>>,
    current_tws_query_id: Arc<std::sync::Mutex<Option<String>>>,
    current_tws_watermark_ms: Arc<std::sync::Mutex<Option<i64>>>,
    current_tws_replay: Arc<std::sync::Mutex<bool>>,
}

#[derive(Debug)]
struct CacheDirectory(PathBuf);

impl Drop for CacheDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct CachedRelation {
    schema: SchemaRef,
    query: NativeQuery,
    deferred_relation: Option<Arc<proto::Relation>>,
    materialized: Arc<tokio::sync::Mutex<Option<Vec<Vec<RecordBatch>>>>>,
    storage_level: proto::StorageLevel,
    durable_checkpoint_path: Option<PathBuf>,
    cache_directory: Option<Arc<CacheDirectory>>,
}

/// One V2 partitioning bucket transform (`bucket(n, col)`), resolved to a
/// computed hash column internally but written as `<col>_bucket(<id>)`
/// directory segments on path writes (Spark layout).
#[derive(Clone, Debug)]
struct V2Bucket {
    source: String,
    num_buckets: i32,
    computed_col: String,
}

/// One resolved V2 partitioning segment, in `partitionedBy` order.
#[derive(Clone, Debug)]
enum V2Segment {
    Column(String),
    Bucket(V2Bucket),
}

struct ResolvedV2Partitioning {
    relation: proto::Relation,
    segments: Vec<V2Segment>,
}

impl ResolvedV2Partitioning {
    fn buckets(&self) -> Vec<&V2Bucket> {
        self.segments
            .iter()
            .filter_map(|seg| match seg {
                V2Segment::Bucket(bucket) => Some(bucket),
                V2Segment::Column(_) => None,
            })
            .collect()
    }

    fn plain_columns(&self) -> Vec<String> {
        self.segments
            .iter()
            .filter_map(|seg| match seg {
                V2Segment::Column(name) => Some(name.clone()),
                V2Segment::Bucket(_) => None,
            })
            .collect()
    }
}

/// Projection mode for intercepted UDTF SQL shapes.
#[derive(Clone, Debug)]
enum UdtfProjectionMode {
    All,
    Columns(Vec<(String, String)>),
    Exprs(String),
}

fn apply_udtf_projection(
    batch: &RecordBatch,
    projection: &[(String, String)],
) -> Result<RecordBatch, ConnectError> {
    if projection.is_empty() {
        return Ok(batch.clone());
    }
    let mut fields = Vec::with_capacity(projection.len());
    let mut columns = Vec::with_capacity(projection.len());
    for (source, output_name) in projection {
        let index = batch
            .schema()
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(source))
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "UDTF output column {source:?} not found in result"
                ))
            })?;
        let field = batch.schema().field(index).clone();
        fields.push(Field::new(
            output_name.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        ));
        columns.push(batch.column(index).clone());
    }
    let schema = Arc::new(Schema::new(fields));
    Ok(RecordBatch::try_new(schema, columns)?)
}

fn parse_cdf_options(
    options: &std::collections::HashMap<String, String>,
) -> Result<engine_sql::DeltaCdfOptions, ConnectError> {
    let get = |key: &str| {
        options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.clone())
    };
    if let Some(mode) = get("deduplicationMode") {
        if !mode.eq_ignore_ascii_case("none") {
            return Err(ConnectError::UnsupportedPlan(format!(
                "changes() deduplicationMode {mode:?} is not supported by the native engine yet (none only)"
            )));
        }
    }
    let parse_version = |value: Option<String>| -> Result<Option<u64>, ConnectError> {
        match value {
            None => Ok(None),
            Some(text) => text.trim().parse::<u64>().map(Some).map_err(|_| {
                ConnectError::UnsupportedPlan(format!("invalid CDC version {text:?}"))
            }),
        }
    };
    let parse_ts = |value: Option<String>| -> Result<Option<i64>, ConnectError> {
        match value {
            None => Ok(None),
            Some(text) => parse_iso8601_or_epoch_ms(&text).map(Some).ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!("invalid CDC timestamp {text:?}"))
            }),
        }
    };
    Ok(engine_sql::DeltaCdfOptions {
        start_version: parse_version(get("startingVersion"))?,
        end_version: parse_version(get("endingVersion"))?,
        start_ts_ms: parse_ts(get("startingTimestamp"))?,
        end_ts_ms: parse_ts(get("endingTimestamp"))?,
    })
}

fn parse_iso8601_or_epoch_ms(text: &str) -> Option<i64> {
    let trimmed = text.trim();
    if let Ok(ms) = trimmed.parse::<i64>() {
        return Some(ms);
    }
    // Minimal ISO-8601: YYYY-MM-DD[ T]HH:MM:SS(.sss)?(Z|+HH:MM|-HH:MM)?
    let bytes = trimmed.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let num =
        |start: usize, len: usize| -> Option<i64> { trimmed.get(start..start + len)?.parse().ok() };
    let year = num(0, 4)?;
    if bytes[4] != b'-' {
        return None;
    }
    let month = num(5, 2)?;
    let day = num(8, 2)?;
    let hour = num(11, 2)?;
    let minute = num(14, 2)?;
    let second = num(17, 2)?;
    let mut millis: i64 = 0;
    let mut idx = 19;
    if bytes.get(19) == Some(&b'.') {
        let start = 20;
        let mut end = start;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        let frac = &trimmed[start..end];
        let padded = format!("{frac:0<3}");
        millis = padded[..3].parse().ok()?;
        idx = end;
    }
    let mut offset_ms: i64 = 0;
    match bytes.get(idx) {
        None | Some(b'Z') | Some(b'z') => {}
        Some(sign @ (b'+' | b'-')) => {
            let off_hours: i64 = num(idx + 1, 2)?;
            let off_mins: i64 = num(idx + 4, 2)?;
            offset_ms = (off_hours * 3600 + off_mins * 60) * 1000;
            if *sign == b'-' {
                offset_ms = -offset_ms;
            }
        }
        _ => return None,
    }
    // days-from-civil (Howard Hinnant)
    let y_adj = if month <= 2 { year - 1 } else { year };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(((days * 86400 + hour * 3600 + minute * 60 + second) * 1000) + millis - offset_ms)
}

struct CatalogTarget {
    /// Quoted `catalog.schema.table`.
    quoted: String,
    exists: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CatalogWrite {
    Append,
    Overwrite,
    Create,
}

fn table_exists(name: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view {name} because it already exists."
    ))
}

fn table_not_found(name: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view {name} cannot be found."
    ))
}

fn restricted_error(what: &str) -> ConnectError {
    ConnectError::UnsupportedPlan(format!(
        "[INSUFFICIENT_PERMISSIONS] {what} is not available to this user; ask an administrator"
    ))
}

/// Relations a restricted session may use: relational operators over
/// catalog tables and client-sent rows. No user code (map/apply
/// functions, ML), no path reads, no cached artifacts.
fn restricted_relation_ok(relation: &proto::Relation) -> Result<(), ConnectError> {
    use proto::relation::RelType as R;
    match relation.rel_type.as_ref() {
        Some(R::Read(read)) => match read.read_type {
            Some(proto::read::ReadType::NamedTable(_)) => Ok(()),
            _ => Err(restricted_error("reading files")),
        },
        Some(
            R::Sql(_)
            | R::Project(_)
            | R::Filter(_)
            | R::Join(_)
            | R::SetOp(_)
            | R::Sort(_)
            | R::Limit(_)
            | R::Aggregate(_)
            | R::LocalRelation(_)
            | R::Sample(_)
            | R::Offset(_)
            | R::Deduplicate(_)
            | R::Range(_)
            | R::SubqueryAlias(_)
            | R::Repartition(_)
            | R::ToDf(_)
            | R::WithColumnsRenamed(_)
            | R::ShowString(_)
            | R::Drop(_)
            | R::Tail(_)
            | R::WithColumns(_)
            | R::Hint(_)
            | R::Unpivot(_)
            | R::ToSchema(_)
            | R::RepartitionByExpression(_)
            | R::Describe(_)
            | R::Summary(_)
            | R::Crosstab(_)
            | R::Cov(_)
            | R::Corr(_)
            | R::ApproxQuantile(_)
            | R::FreqItems(_)
            | R::SampleBy(_)
            | R::DropNa(_)
            | R::FillNa(_)
            | R::Replace(_)
            | R::Transpose(_)
            | R::WithRelations(_)
            | R::LateralJoin(_),
        ) => Ok(()),
        _ => Err(restricted_error("this operation")),
    }
}

/// SQL a restricted session may run: exactly one query, or one `INSERT`
/// into a table (functions and tables are then checked by the session's
/// analyzer rule). DDL runs before the analyzer, so everything else
/// (and anything that does not parse) is refused here.
fn restricted_sql_ok(sql: &str) -> bool {
    use datafusion::sql::sqlparser::ast::{Statement, TableObject};
    use datafusion::sql::sqlparser::dialect::HiveDialect;
    use datafusion::sql::sqlparser::parser::Parser;
    let Ok(statements) = Parser::parse_sql(&HiveDialect {}, sql) else {
        return false;
    };
    match statements.as_slice() {
        [Statement::Query(query)] => !has_select_into(query),
        [Statement::Insert(insert)] => {
            matches!(insert.table, TableObject::TableName(_))
                && !insert.source.as_ref().is_some_and(|q| has_select_into(q))
        }
        _ => false,
    }
}

/// `SELECT ... INTO t` anywhere (body, set operations, CTEs): it creates a
/// table, so it is DDL even though it parses as a query.
fn has_select_into(query: &datafusion::sql::sqlparser::ast::Query) -> bool {
    use datafusion::sql::sqlparser::ast::SetExpr;
    fn body(set: &SetExpr) -> bool {
        match set {
            SetExpr::Select(select) => select.into.is_some(),
            SetExpr::Query(query) => has_select_into(query),
            SetExpr::SetOperation { left, right, .. } => body(left) || body(right),
            SetExpr::Values(_) | SetExpr::Table(_) => false,
            // Anything else (INSERT/UPDATE/DELETE/MERGE bodies, new
            // variants) is refused.
            _ => true,
        }
    }
    body(&query.body)
        || query.with.as_ref().is_some_and(|with| {
            with.cte_tables
                .iter()
                .any(|cte| has_select_into(&cte.query))
        })
}

/// `SPARK_RUST_MASTER=sr://host:7077` (like `spark.master`) runs every
/// session's queries on that cluster; unset or `local[...]` runs in-process.
fn cluster_or_local_session(principal: Option<String>) -> NativeSession {
    let mut session = NativeSession::new();
    if let Some(master) = std::env::var("SPARK_RUST_MASTER")
        .ok()
        .filter(|m| !m.is_empty() && !m.starts_with("local"))
    {
        if let Err(error) = engine_cluster::attach(&mut session, &master) {
            eprintln!("cannot use cluster master {master}: {error}; running locally");
        }
    }
    // Unity Catalog from SPARK_RUST_UC_URL (a master) or SPARK_RUST_UC_DIR;
    // with SPARK_RUST_UC_PRINCIPAL, grants are enforced for that user.
    if let Some(backend) = engine_platform::uc_catalog::UcBackend::from_env() {
        let principal = principal.or_else(|| {
            std::env::var("SPARK_RUST_UC_PRINCIPAL")
                .ok()
                .filter(|p| !p.is_empty())
        });
        if let Err(error) =
            engine_platform::uc_catalog::register_unity_catalog(&session, backend, principal)
        {
            eprintln!("cannot attach Unity Catalog: {error}");
        }
    }
    session
}

impl ConnectSession {
    pub fn new() -> Self {
        Self::for_principal(None, false)
    }

    /// A session whose Unity Catalog grants are checked for `principal`
    /// (default: `SPARK_RUST_UC_PRINCIPAL`). A `restricted` session (an
    /// ordinary user's) runs no user code and reads or writes nothing but
    /// Unity Catalog tables: allowlisted relations, commands, SQL
    /// statements and configs, plus [`RestrictedSessionRule`] on every
    /// plan.
    ///
    /// [`RestrictedSessionRule`]: engine_platform::uc_catalog::RestrictedSessionRule
    pub fn for_principal(principal: Option<String>, restricted: bool) -> Self {
        let sql = cluster_or_local_session(principal);
        if restricted {
            let rule =
                engine_platform::uc_catalog::RestrictedSessionRule::new(&sql.state_snapshot());
            sql.add_analyzer_rule(Arc::new(rule));
        }
        Self {
            sql,
            restricted,
            cached_relations: Arc::new(RwLock::new(Vec::new())),
            cached_remote_relations: Arc::new(RwLock::new(HashMap::new())),
            local_relation_artifacts: Arc::default(),
            checkpoint_directory: Arc::new(RwLock::new(configured_checkpoint_directory())),
            catalog: catalog::shared_catalog(),
            catalog_registered: Arc::default(),
            current_database: Arc::new(std::sync::Mutex::new(catalog::DEFAULT_DATABASE.to_owned())),
            temp_views: Arc::default(),
            file_views: Arc::default(),
            file_view_relations: Arc::default(),
            temp_functions: Arc::default(),
            registered_udtf: Arc::default(),
            python_udf_names: Arc::default(),
            ml_models: Arc::default(),
            ml_summaries: Arc::default(),
            streaming_queries: Arc::default(),
            tws_snapshots: Arc::default(),
            tws_initialized: Arc::default(),
            current_tws_query_id: Arc::default(),
            current_tws_watermark_ms: Arc::default(),
            current_tws_replay: Arc::default(),
        }
    }

    pub fn from_native_session(sql: NativeSession) -> Self {
        Self {
            sql,
            restricted: false,
            cached_relations: Arc::new(RwLock::new(Vec::new())),
            cached_remote_relations: Arc::new(RwLock::new(HashMap::new())),
            local_relation_artifacts: Arc::default(),
            checkpoint_directory: Arc::new(RwLock::new(configured_checkpoint_directory())),
            catalog: catalog::shared_catalog(),
            catalog_registered: Arc::default(),
            current_database: Arc::new(std::sync::Mutex::new(catalog::DEFAULT_DATABASE.to_owned())),
            temp_views: Arc::default(),
            file_views: Arc::default(),
            file_view_relations: Arc::default(),
            temp_functions: Arc::default(),
            registered_udtf: Arc::default(),
            python_udf_names: Arc::default(),
            ml_models: Arc::default(),
            ml_summaries: Arc::default(),
            streaming_queries: Arc::default(),
            tws_snapshots: Arc::default(),
            tws_initialized: Arc::default(),
            current_tws_query_id: Arc::default(),
            current_tws_watermark_ms: Arc::default(),
            current_tws_replay: Arc::default(),
        }
    }

    /// Sessão com catálogo próprio: `warehouse` equivale a `spark.sql.warehouse.dir`;
    /// `metastore` presente equivale a `spark.sql.catalogImplementation=hive`.
    pub fn with_catalog(
        warehouse: PathBuf,
        metastore: Option<PathBuf>,
    ) -> Result<Self, ConnectError> {
        let mut session = Self::new();
        session.catalog = Arc::new(std::sync::Mutex::new(catalog::SessionCatalog::open(
            warehouse, metastore,
        )?));
        Ok(session)
    }

    /// Outra sessão (mesmo servidor) que compartilha o catálogo desta.
    pub fn new_session_sharing_catalog(&self) -> Self {
        let mut session = Self::new();
        session.catalog = Arc::clone(&self.catalog);
        session
    }

    pub fn sql_session(&self) -> &NativeSession {
        &self.sql
    }

    /// `catalog.schema.table` in a catalog registered in this session other
    /// than `spark_catalog` (Unity Catalog), with whether it exists.
    fn registered_catalog_table(&self, name: &str) -> Result<Option<CatalogTarget>, ConnectError> {
        let parts = parse_name_parts(name)?;
        let [catalog, schema, table] = parts.as_slice() else {
            return Ok(None);
        };
        if catalog.eq_ignore_ascii_case("spark_catalog") {
            return Ok(None);
        }
        let Some(provider) = self.sql.state_snapshot().catalog_list().catalog(catalog) else {
            return Ok(None);
        };
        let exists = provider
            .schema(schema)
            .is_some_and(|s| s.table_exist(table));
        let quoted = [catalog, schema, table]
            .map(|p| quote_sql_identifier(p))
            .join(".");
        Ok(Some(CatalogTarget { quoted, exists }))
    }

    /// Write `input` into a catalog table with SQL (`INSERT` or CTAS), so
    /// the catalog's own checks (grants, policies) apply.
    async fn write_catalog_table(
        &self,
        input: &proto::Relation,
        target: &CatalogTarget,
        mode: CatalogWrite,
    ) -> Result<(), ConnectError> {
        if self.restricted && mode == CatalogWrite::Create {
            return Err(restricted_error("creating tables"));
        }
        let query = self.plan_relation(input).await?;
        let view = format!("__spark_rust_write_{}", uuid::Uuid::new_v4().simple());
        self.sql.register_view(&view, &query, true)?;
        let statement = match mode {
            CatalogWrite::Append => format!("INSERT INTO {} SELECT * FROM {view}", target.quoted),
            CatalogWrite::Overwrite => {
                format!("INSERT OVERWRITE {} SELECT * FROM {view}", target.quoted)
            }
            CatalogWrite::Create => {
                format!("CREATE TABLE {} AS SELECT * FROM {view}", target.quoted)
            }
        };
        let result = async { self.sql.sql(&statement).await?.collect().await }.await;
        let _ = self.sql.deregister_table(&view);
        result.map(drop).map_err(ConnectError::Sql)
    }

    /// CloneSession: copies this session's temporary views and current
    /// database into `target` (a fresh session of the same owner).
    pub async fn copy_session_state_to(&self, target: &ConnectSession) -> Result<(), ConnectError> {
        let poisoned = || ConnectError::UnsupportedPlan("session state lock is poisoned".into());
        let views: Vec<String> = self
            .temp_views
            .lock()
            .map_err(|_| poisoned())?
            .iter()
            .cloned()
            .collect();
        for name in views {
            let query = self.sql.table(&name).await.map_err(ConnectError::Sql)?;
            target
                .sql
                .register_view(&name, &query, true)
                .map_err(ConnectError::Sql)?;
            target
                .temp_views
                .lock()
                .map_err(|_| poisoned())?
                .insert(name);
        }
        let database = self.current_database.lock().map_err(|_| poisoned())?.clone();
        *target.current_database.lock().map_err(|_| poisoned())? = database;
        Ok(())
    }

    pub fn is_restricted(&self) -> bool {
        self.restricted
    }

    /// Commands a restricted session may run: SQL, temporary views and
    /// writes into catalog tables (`saveAsTable`, `insertInto`,
    /// `writeTo`), without path options.
    pub fn restricted_command_ok(command: &proto::Command) -> Result<(), ConnectError> {
        use proto::command::CommandType;
        let no_paths = |options: &HashMap<String, String>| {
            if options.keys().any(|k| {
                matches!(
                    k.to_ascii_lowercase().as_str(),
                    "path" | "paths" | "location"
                )
            }) {
                Err(restricted_error("path options"))
            } else {
                Ok(())
            }
        };
        let catalog_table = |name: &str| {
            let parts = parse_name_parts(name)?;
            if parts.len() == 3 && !parts[0].eq_ignore_ascii_case("spark_catalog") {
                Ok(())
            } else {
                Err(restricted_error(&format!(
                    "writing {name} (only catalog.schema.table)"
                )))
            }
        };
        match command.command_type.as_ref() {
            Some(CommandType::SqlCommand(_)) => Ok(()),
            // Global views are read by other sessions, including
            // administrators', so a restricted session may not create them.
            // ... and the name must be a bare identifier: a qualified one
            // would register into a catalog (creating a table).
            Some(CommandType::CreateDataframeView(view))
                if !view.is_global && parse_name_parts(&view.name).is_ok_and(|p| p.len() == 1) =>
            {
                Ok(())
            }
            Some(CommandType::WriteOperation(write)) => {
                no_paths(&option_map(&write.options))?;
                match write.save_type.as_ref() {
                    Some(proto::write_operation::SaveType::Table(table)) => {
                        catalog_table(&table.table_name)
                    }
                    _ => Err(restricted_error("writing to a path")),
                }
            }
            Some(CommandType::WriteOperationV2(write)) => {
                no_paths(&write.options)?;
                no_paths(&write.table_properties)?;
                catalog_table(&write.table_name)
            }
            _ => Err(restricted_error("this command")),
        }
    }

    /// Configures the durable directory used by reliable Spark Connect
    /// DataFrame checkpoints. The default is `SPARK_RUST_CHECKPOINT_DIR`.
    pub fn set_checkpoint_directory(&self, path: impl AsRef<Path>) -> Result<(), ConnectError> {
        let path = streaming::local_checkpoint_path(&path.as_ref().to_string_lossy())?;
        if path.as_os_str().is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "checkpoint directory cannot be empty".into(),
            ));
        }
        *self.checkpoint_directory.write().map_err(|_| {
            ConnectError::UnsupportedPlan("checkpoint directory lock is poisoned".into())
        })? = Some(path.to_path_buf());
        Ok(())
    }

    /// Read-only session metadata used by the Connect RDD checkpoint shim.
    pub fn checkpoint_config_value(&self, key: &str) -> Result<Option<String>, ConnectError> {
        if key == "spark.rust.checkpoint.dir" {
            return self
                .checkpoint_directory
                .read()
                .map(|path| {
                    path.as_ref()
                        .map(|path| path.to_string_lossy().into_owned())
                })
                .map_err(|_| {
                    ConnectError::UnsupportedPlan("checkpoint directory lock is poisoned".into())
                });
        }
        let Some(id) = key
            .strip_prefix("spark.rust.checkpoint.")
            .and_then(|s| s.strip_suffix(".status"))
        else {
            return Ok(None);
        };
        let cache = self.cached_remote_relations.read().map_err(|_| {
            ConnectError::UnsupportedPlan("checkpoint relation lock is poisoned".into())
        })?;
        let Some(cached) = cache.get(id) else {
            return Ok(None);
        };
        let materialized = cached
            .materialized
            .try_lock()
            .is_ok_and(|guard| guard.is_some());
        let path = if materialized && cached.cache_directory.is_none() {
            cached
                .durable_checkpoint_path
                .as_ref()
                .and_then(|path| path.parent())
                .map(std::fs::canonicalize)
                .transpose()
                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?
        } else {
            None
        };
        Ok(Some(serde_json::json!({"materialized": materialized, "local": cached.durable_checkpoint_path.is_none() || cached.cache_directory.is_some(), "path": path.map(|p| p.to_string_lossy().into_owned())}).to_string()))
    }

    // Infer the RDD/DataFrame checkpoint schema without invoking map workers
    // or reading a previously registered checkpoint. Execution uses the
    // original relation, stored separately, on the first consuming action.
    fn checkpoint_schema_relation(
        &self,
        relation: &proto::Relation,
    ) -> Result<proto::Relation, ConnectError> {
        if self.restricted {
            restricted_relation_ok(relation)?;
        }
        let empty = |schema: SchemaRef| -> Result<proto::Relation, ConnectError> {
            Ok(proto::Relation {
                common: relation.common.clone(),
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encode_batches(&schema, &[])?),
                        schema: None,
                    },
                )),
            })
        };
        let cached_schema = self
            .cached_relations
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
            .iter()
            .find(|(original, _)| original == relation)
            .map(|(_, cached)| cached.schema.clone());
        if let Some(schema) = cached_schema {
            return empty(schema);
        }
        if let Some(proto::relation::RelType::CachedRemoteRelation(remote)) = &relation.rel_type {
            let cache = self
                .cached_remote_relations
                .read()
                .map_err(|_| ConnectError::UnsupportedPlan("checkpoint lock is poisoned".into()))?;
            if let Some(cached) = cache.get(&remote.relation_id) {
                return empty(cached.schema.clone());
            }
        }
        if let Some(proto::relation::RelType::MapPartitions(map)) = &relation.rel_type {
            if let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
                map.func.as_ref().and_then(|f| f.function.as_ref())
            {
                if let Some(output) = &python.output_type {
                    if let ArrowDataType::Struct(fields) = connect_data_type(output)? {
                        return empty(Arc::new(Schema::new(fields)));
                    }
                }
            }
        }
        let mut result = relation.clone();
        macro_rules! input {
            ($node:expr) => {
                if let Some(input) = &mut $node.input {
                    **input = self.checkpoint_schema_relation(input)?;
                }
            };
        }
        match &mut result.rel_type {
            Some(proto::relation::RelType::Project(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Filter(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Repartition(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::RepartitionByExpression(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Sort(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Limit(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Offset(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::Aggregate(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::SubqueryAlias(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::WithColumnsRenamed(node)) => {
                input!(node);
            }
            Some(proto::relation::RelType::SetOp(node)) => {
                if let Some(input) = &mut node.left_input {
                    **input = self.checkpoint_schema_relation(input)?;
                }
                if let Some(input) = &mut node.right_input {
                    **input = self.checkpoint_schema_relation(input)?;
                }
            }
            _ => {}
        }
        Ok(result)
    }

    /// Registers a Connect relation for lazy Arrow cache materialization.
    pub async fn persist_relation(
        &self,
        relation: &proto::Relation,
        storage_level: Option<&proto::StorageLevel>,
    ) -> Result<proto::StorageLevel, ConnectError> {
        if let Some(cached) = self
            .cached_relations
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
            .iter()
            .find(|(cached_relation, _)| cached_relation == relation)
            .map(|(_, cached)| cached)
        {
            return Ok(cached.storage_level.clone());
        }
        let level = storage_level.cloned().unwrap_or(proto::StorageLevel {
            use_disk: true,
            use_memory: true,
            use_off_heap: false,
            deserialized: true,
            replication: 1,
        });
        if (!level.use_memory && !level.use_disk) || level.use_off_heap || level.replication != 1 {
            return Err(ConnectError::UnsupportedPlan(
                "native Connect cache requires memory or disk storage, on-heap data, and replication=1; off-heap and replicated levels are unsupported".into(),
            ));
        }

        let query = self
            .plan_relation(&self.checkpoint_schema_relation(relation)?)
            .await?;
        let cache_directory = level.use_disk.then(|| {
            Arc::new(CacheDirectory(
                std::env::temp_dir().join(format!("spark-rust-arrow-cache-{}", Uuid::new_v4())),
            ))
        });
        let disk_path = cache_directory
            .as_ref()
            .map(|directory| directory.0.join("data.arrow"));
        let cached = CachedRelation {
            schema: query.arrow_schema(),
            query,
            deferred_relation: Some(Arc::new(relation.clone())),
            materialized: Arc::new(tokio::sync::Mutex::new(None)),
            storage_level: level,
            durable_checkpoint_path: disk_path,
            cache_directory,
        };
        let mut cache = self
            .cached_relations
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?;
        if let Some((_, existing)) = cache
            .iter()
            .find(|(cached_relation, _)| cached_relation == relation)
        {
            Ok(existing.storage_level.clone())
        } else {
            let result = cached.storage_level.clone();
            cache.push((relation.clone(), cached));
            Ok(result)
        }
    }

    /// Removes a local cached relation. `blocking` has no effect because the
    /// local executor has no asynchronous block manager.
    pub fn unpersist_relation(&self, relation: &proto::Relation) -> Result<(), ConnectError> {
        let mut cache = self
            .cached_relations
            .write()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?;
        if let Some(index) = cache
            .iter()
            .position(|(cached_relation, _)| cached_relation == relation)
        {
            cache.remove(index);
        }
        Ok(())
    }

    /// Returns Spark's storage level for a relation, or `NONE` when absent.
    pub fn get_storage_level(
        &self,
        relation: &proto::Relation,
    ) -> Result<proto::StorageLevel, ConnectError> {
        Ok(self
            .cached_relations
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
            .iter()
            .find(|(cached_relation, _)| cached_relation == relation)
            .map(|(_, entry)| entry.storage_level.clone())
            .unwrap_or(proto::StorageLevel {
                use_disk: false,
                use_memory: false,
                use_off_heap: false,
                deserialized: false,
                replication: 1,
            }))
    }

    /// Creates a local Spark Connect checkpoint backed by the session's Arrow
    /// cache and returns its opaque remote relation reference.
    pub async fn checkpoint_relation(
        &self,
        command: &proto::CheckpointCommand,
    ) -> Result<proto::CachedRemoteRelation, ConnectError> {
        if !command.local {
            return self.reliable_checkpoint_relation(command).await;
        }
        let relation = command.relation.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("CheckpointCommand has no relation".into())
        })?;
        let default_level = proto::StorageLevel {
            use_disk: false,
            use_memory: true,
            use_off_heap: false,
            deserialized: true,
            replication: 1,
        };
        self.persist_relation(
            relation,
            Some(command.storage_level.as_ref().unwrap_or(&default_level)),
        )
        .await?;
        let cached = self
            .cached_relations
            .read()
            .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
            .iter()
            .find(|(cached_relation, _)| cached_relation == relation)
            .map(|(_, cached)| cached.clone())
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan("checkpoint cache entry was not registered".into())
            })?;
        if command.eager {
            self.materialize_cached_relation(&cached).await?;
        }
        let relation_id = Uuid::new_v4().to_string();
        self.cached_remote_relations
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("checkpoint relation lock is poisoned".into())
            })?
            .insert(relation_id.clone(), cached);
        Ok(proto::CachedRemoteRelation { relation_id })
    }

    async fn reliable_checkpoint_relation(
        &self,
        command: &proto::CheckpointCommand,
    ) -> Result<proto::CachedRemoteRelation, ConnectError> {
        let directory = self
            .checkpoint_directory
            .read()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("checkpoint directory lock is poisoned".into())
            })?
            .clone()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    // Spark's text; set SPARK_RUST_CHECKPOINT_DIR or
                    // ConnectSession::set_checkpoint_directory.
                    "Checkpoint directory has not been set in the SparkContext".into(),
                )
            })?;
        let relation = command.relation.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("CheckpointCommand has no relation".into())
        })?;
        let query = self
            .plan_relation(&self.checkpoint_schema_relation(relation)?)
            .await?;
        let schema = query.arrow_schema();
        std::fs::create_dir_all(&directory).map_err(|error| {
            ConnectError::UnsupportedPlan(format!(
                "could not create checkpoint directory {:?}: {error}",
                directory
            ))
        })?;
        let checkpoint_path = directory.join(format!("checkpoint-{}", Uuid::new_v4()));
        let arrow_path = checkpoint_path.join("data.arrow");
        let cached = CachedRelation {
            schema,
            query,
            deferred_relation: Some(Arc::new(relation.clone())),
            materialized: Arc::new(tokio::sync::Mutex::new(None)),
            storage_level: proto::StorageLevel {
                use_disk: true,
                use_memory: false,
                use_off_heap: false,
                deserialized: false,
                replication: 1,
            },
            durable_checkpoint_path: Some(arrow_path),
            cache_directory: None,
        };
        if command.eager {
            self.materialize_cached_relation(&cached).await?;
        }
        let relation_id = Uuid::new_v4().to_string();
        self.cached_remote_relations
            .write()
            .map_err(|_| {
                ConnectError::UnsupportedPlan("checkpoint relation lock is poisoned".into())
            })?
            .insert(relation_id.clone(), cached);
        Ok(proto::CachedRemoteRelation { relation_id })
    }

    async fn materialize_cached_relation(
        &self,
        cached: &CachedRelation,
    ) -> Result<Vec<Vec<RecordBatch>>, ConnectError> {
        let mut materialized = cached.materialized.lock().await;
        if materialized.is_none() {
            let query = if let Some(relation) = &cached.deferred_relation {
                // A cache entry must bypass itself; a reliable checkpoint may
                // reuse an independently persisted source instead of rerunning it.
                self.plan_relation_with_cache(
                    relation,
                    cached.durable_checkpoint_path.is_some() && cached.cache_directory.is_none(),
                )
                .await?
            } else {
                cached.query.clone()
            };
            if let Some(path) = &cached.durable_checkpoint_path {
                let memory = write_durable_checkpoint(
                    path,
                    cached.schema.as_ref(),
                    &query,
                    cached.cache_directory.is_some() && cached.storage_level.use_memory,
                    cached.cache_directory.is_none(),
                )
                .await?;
                *materialized = Some(memory.clone());
                return Ok(memory);
            }
            let mut limits = LocalCacheMaterializationLimits::default();
            let mut partitions = Vec::new();
            for mut stream in query.execute_stream_partitioned().await? {
                let mut partition = Vec::new();
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    limits.check_and_add(&batch)?;
                    partition.push(batch);
                }
                partitions.push(partition);
            }
            *materialized = Some(partitions);
        }
        materialized
            .as_ref()
            .cloned()
            .ok_or_else(|| ConnectError::UnsupportedPlan("cache materialization failed".into()))
    }

    async fn query_from_cache(&self, cached: CachedRelation) -> Result<NativeQuery, ConnectError> {
        let partitions = self.materialize_cached_relation(&cached).await?;
        if cached.storage_level.use_memory && !partitions.is_empty() {
            return self
                .sql
                .read_batches(cached.schema, partitions)
                .map_err(ConnectError::Sql);
        }
        if let Some(path) = &cached.durable_checkpoint_path {
            let directory = path
                .parent()
                .ok_or_else(|| ConnectError::UnsupportedPlan("checkpoint has no parent".into()))?;
            let bytes = std::fs::read(directory.join("_partitions.json"))
                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            if bytes.len() > 16 * 1024 * 1024 {
                return Err(ConnectError::UnsupportedPlan(
                    "checkpoint manifest exceeds 16 MiB".into(),
                ));
            }
            let manifest: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            let files = manifest
                .get("partitions")
                .and_then(serde_json::Value::as_array)
                .filter(|_| manifest.get("version").and_then(serde_json::Value::as_u64) == Some(1))
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("invalid checkpoint partition manifest".into())
                })?;
            let paths = files
                .iter()
                .map(|file| {
                    let name = file.as_str().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("invalid checkpoint file name".into())
                    })?;
                    if name != "data.arrow"
                        && !(name.starts_with("part-")
                            && name.ends_with(".arrow")
                            && name[5..name.len() - 6].bytes().all(|b| b.is_ascii_digit()))
                    {
                        return Err(ConnectError::UnsupportedPlan(
                            "invalid checkpoint partition path".into(),
                        ));
                    }
                    Ok(directory.join(name))
                })
                .collect::<Result<Vec<_>, ConnectError>>()?;
            return self
                .sql
                .read_arrow_partitions_with_owner(
                    cached.schema,
                    &paths,
                    cached
                        .cache_directory
                        .map(|owner| owner as Arc<dyn std::fmt::Debug + Send + Sync>),
                )
                .map_err(ConnectError::Sql);
        }
        self.sql
            .read_batches(cached.schema, partitions)
            .map_err(ConnectError::Sql)
    }

    /// Executa um plano Connect e retorna dados Arrow IPC e quantidade de linhas.
    pub async fn execute_plan_arrow_response(
        &self,
        plan: &proto::Plan,
    ) -> Result<(Vec<u8>, i64), ConnectError> {
        let (data, row_count, _) = self.execute_plan_arrow_response_with_metrics(plan).await?;
        Ok((data, row_count))
    }

    /// Executes a root plan for `ExecutePlan`: Arrow IPC chunks of about
    /// `spark.connect.grpc.arrow.maxBatchSize` (4 MiB) each, with their row
    /// counts, as Spark streams results (one message per chunk keeps large
    /// results under the client's 128 MiB message limit).
    pub async fn execute_plan_arrow_chunks(
        &self,
        plan: &proto::Plan,
    ) -> Result<
        (
            Vec<(Vec<u8>, i64)>,
            Vec<proto::execute_plan_response::ObservedMetrics>,
        ),
        ConnectError,
    > {
        const MAX_CHUNK_BYTES: usize = 4 * 1024 * 1024;
        if let Some(proto::plan::OpType::Root(relation)) = plan.op_type.as_ref() {
            if matches!(
                relation.rel_type.as_ref(),
                Some(proto::relation::RelType::CollectMetrics(_))
            ) {
                let (data, rows, metrics) =
                    self.execute_plan_arrow_response_with_metrics(plan).await?;
                return Ok((vec![(data, rows)], metrics));
            }
        }
        let query = self.query_for_plan(plan).await?;
        let schema = query.arrow_schema();
        reject_nanosecond_timestamps(&schema)?;
        let batches = query.collect().await?;
        let mut chunks = Vec::new();
        let mut pending: Vec<RecordBatch> = Vec::new();
        let mut pending_bytes = 0_usize;
        let mut flush = |pending: &mut Vec<RecordBatch>| -> Result<(), ConnectError> {
            let batch = datafusion::arrow::compute::concat_batches(&schema, pending.iter())
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            let rows = batch.num_rows() as i64;
            chunks.push((encode_batches(schema.as_ref(), &[batch])?, rows));
            pending.clear();
            Ok(())
        };
        for batch in batches {
            let rows = batch.num_rows();
            if rows == 0 {
                continue;
            }
            let row_bytes = (batch.get_array_memory_size() / rows).max(1);
            let mut offset = 0;
            while offset < rows {
                let room = MAX_CHUNK_BYTES.saturating_sub(pending_bytes) / row_bytes;
                let take = room.max(1).min(rows - offset);
                pending.push(batch.slice(offset, take));
                pending_bytes += take * row_bytes;
                offset += take;
                if pending_bytes >= MAX_CHUNK_BYTES {
                    flush(&mut pending)?;
                    pending_bytes = 0;
                }
            }
        }
        if !pending.is_empty() {
            flush(&mut pending)?;
        }
        if chunks.is_empty() {
            chunks.push((encode_batches(schema.as_ref(), &[RecordBatch::new_empty(schema.clone())])?, 0));
        }
        Ok((chunks, Vec::new()))
    }

    /// Executes a Connect plan and returns Arrow IPC data, row count, and
    /// metrics for a root CollectMetrics relation.
    pub async fn execute_plan_arrow_response_with_metrics(
        &self,
        plan: &proto::Plan,
    ) -> Result<
        (
            Vec<u8>,
            i64,
            Vec<proto::execute_plan_response::ObservedMetrics>,
        ),
        ConnectError,
    > {
        if let Some(proto::plan::OpType::Root(relation)) = plan.op_type.as_ref() {
            if let Some(proto::relation::RelType::CollectMetrics(metrics)) =
                relation.rel_type.as_ref()
            {
                let plan_id = relation
                    .common
                    .as_ref()
                    .and_then(|common| common.plan_id)
                    .unwrap_or_default();
                let (data, row_count, observed) =
                    self.execute_root_collect_metrics(metrics, plan_id).await?;
                return Ok((data, row_count, vec![observed]));
            }
        }
        let query = self.query_for_plan(plan).await?;
        let schema = query.arrow_schema();
        reject_nanosecond_timestamps(&schema)?;
        let batches = query.collect().await?;
        let row_count = batches.iter().map(|batch| batch.num_rows() as i64).sum();
        // Spark Connect clients validate that each ArrowBatch response
        // stream contains exactly row_count rows in a single record
        // batch; coalesce multi-batch results (e.g. MemTable scans
        // returning many small batches) before encoding.
        let batches = if batches.is_empty() {
            vec![RecordBatch::new_empty(schema.clone())]
        } else if batches.len() > 1 {
            vec![
                datafusion::arrow::compute::concat_batches(&schema, &batches)
                    .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?,
            ]
        } else {
            batches
        };
        let data = encode_batches(schema.as_ref(), &batches)?;
        Ok((data, row_count, Vec::new()))
    }

    async fn execute_root_collect_metrics(
        &self,
        metrics: &proto::CollectMetrics,
        plan_id: i64,
    ) -> Result<(Vec<u8>, i64, proto::execute_plan_response::ObservedMetrics), ConnectError> {
        const MAX_OBSERVE_EXPRESSIONS: usize = 256;
        const MAX_OBSERVE_ROWS: usize = 1_000_000;
        const MAX_OBSERVE_ARROW_BYTES: usize = 64 * 1024 * 1024;

        if metrics.name.trim().is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "CollectMetrics name cannot be empty".into(),
            ));
        }
        if metrics.metrics.is_empty() || metrics.metrics.len() > MAX_OBSERVE_EXPRESSIONS {
            return Err(ConnectError::UnsupportedPlan(format!(
                "CollectMetrics requires between 1 and {MAX_OBSERVE_EXPRESSIONS} expressions"
            )));
        }
        let input = metrics.input.as_deref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("CollectMetrics has no input relation".into())
        })?;
        let query = self.plan_relation(input).await?;
        let schema = query.arrow_schema();
        let bounded_query = query
            .limit(0, Some(MAX_OBSERVE_ROWS + 1))
            .map_err(ConnectError::Sql)?;
        let partitions = bounded_query.collect_partitioned().await?;
        let mut batches = Vec::new();
        let mut row_count = 0_usize;
        let mut arrow_bytes = 0_usize;
        for batch in partitions.into_iter().flatten() {
            row_count = row_count.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("CollectMetrics row count overflow".into())
            })?;
            arrow_bytes = arrow_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("CollectMetrics byte count overflow".into())
                })?;
            if row_count > MAX_OBSERVE_ROWS || arrow_bytes > MAX_OBSERVE_ARROW_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "CollectMetrics local input exceeds {MAX_OBSERVE_ROWS} rows or {MAX_OBSERVE_ARROW_BYTES} Arrow bytes"
                )));
            }
            batches.push(batch);
        }

        let mut names = Vec::with_capacity(metrics.metrics.len());
        let mut aggregates = Vec::with_capacity(metrics.metrics.len());
        for (index, expression) in metrics.metrics.iter().enumerate() {
            names.push(observed_metric_name(expression, index)?);
            aggregates.push(connect_expression(expression, &self.sql)?);
        }
        let metrics_input = self
            .sql
            .read_batches(Arc::clone(&schema), vec![batches.clone()])
            .map_err(ConnectError::Sql)?;
        let aggregate_query = metrics_input
            .aggregate(Vec::new(), aggregates)
            .map_err(ConnectError::Sql)?;
        let metric_batches = aggregate_query.collect().await?;
        let result = metric_batches
            .iter()
            .find(|batch| batch.num_rows() > 0)
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "CollectMetrics aggregate returned no result row".into(),
                )
            })?;
        if result.num_rows() != 1 || result.num_columns() != names.len() {
            return Err(ConnectError::UnsupportedPlan(
                "CollectMetrics requires scalar aggregate expressions".into(),
            ));
        }
        let values = (0..names.len())
            .map(|index| {
                let value = ScalarValue::try_from_array(result.column(index), 0)?;
                scalar_to_connect_literal(value)
            })
            .collect::<Result<Vec<_>, ConnectError>>()?;
        let observed = proto::execute_plan_response::ObservedMetrics {
            name: metrics.name.clone(),
            values,
            keys: names,
            plan_id,
            root_error_idx: None,
            errors: Vec::new(),
        };
        let row_count = i64::try_from(row_count).map_err(|_| {
            ConnectError::UnsupportedPlan("CollectMetrics row count exceeds i64".into())
        })?;
        // The client reads one Arrow batch per response.
        let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
        let data = encode_batches(schema.as_ref(), &[batch])?;
        Ok((data, row_count, observed))
    }

    /// Executa o plano Connect e serializa seus lotes em Arrow IPC streaming.
    pub async fn execute_plan_arrow_stream(
        &self,
        request: &proto::ExecutePlanRequest,
    ) -> Result<Vec<u8>, ConnectError> {
        let plan = request
            .plan
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("request has no plan".into()))?;
        Ok(self.execute_plan_arrow_response(plan).await?.0)
    }

    /// Executa o plano Connect e devolve os lotes Arrow diretamente.
    pub async fn execute_plan_batches(
        &self,
        request: &proto::ExecutePlanRequest,
    ) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, ConnectError> {
        let plan = request
            .plan
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("request has no plan".into()))?;
        let query = self.query_for_plan(plan).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await?;
        if batches.is_empty() {
            Ok(vec![RecordBatch::new_empty(schema)])
        } else {
            Ok(batches)
        }
    }

    /// Executa um plano como JSON lines por partição, para adapters locais de
    /// `DataFrame.toJSON`. O protocolo Spark Connect não possui uma resposta
    /// `RDD[str]`; este helper preserva partições para a ponte client-side.
    pub async fn execute_plan_json_partitions(
        &self,
        plan: &proto::Plan,
    ) -> Result<Vec<Vec<String>>, ConnectError> {
        const MAX_ROWS: usize = 1_000_000;
        const MAX_BATCHES: usize = 100_000;
        const MAX_ARROW_BYTES: usize = 128 * 1024 * 1024;
        const MAX_JSON_BYTES: usize = 128 * 1024 * 1024;

        let query = self.query_for_plan(plan).await?;
        let mut streams = query.execute_stream_partitioned().await?;
        let mut rows = 0_usize;
        let mut batches = 0_usize;
        let mut arrow_bytes = 0_usize;
        let mut json_bytes = 0_usize;
        let mut output = Vec::with_capacity(streams.len());

        for stream in &mut streams {
            let mut encoded = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(ConnectError::Sql)?;
                rows = rows.checked_add(batch.num_rows()).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("toJSON row count overflow".into())
                })?;
                batches = batches.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("toJSON batch count overflow".into())
                })?;
                arrow_bytes = arrow_bytes
                    .checked_add(batch.get_array_memory_size())
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan("toJSON Arrow byte count overflow".into())
                    })?;
                if rows > MAX_ROWS || batches > MAX_BATCHES || arrow_bytes > MAX_ARROW_BYTES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local toJSON exceeds limits: {MAX_ROWS} rows, {MAX_BATCHES} batches, {MAX_ARROW_BYTES} Arrow bytes"
                    )));
                }

                {
                    let builder =
                        arrow_json::writer::WriterBuilder::new().with_explicit_nulls(true);
                    let mut writer =
                        builder.build::<_, arrow_json::writer::LineDelimited>(&mut encoded);
                    writer.write(&batch).map_err(ConnectError::Arrow)?;
                    writer.finish().map_err(ConnectError::Arrow)?;
                }
                json_bytes = json_bytes.checked_add(encoded.len()).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("toJSON output byte count overflow".into())
                })?;
                if json_bytes > MAX_JSON_BYTES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local toJSON output exceeds {MAX_JSON_BYTES} UTF-8 bytes"
                    )));
                }
            }

            let encoded = String::from_utf8(encoded).map_err(|error| {
                ConnectError::UnsupportedPlan(format!("toJSON produced invalid UTF-8: {error}"))
            })?;
            output.push(encoded.split_terminator('\n').map(str::to_owned).collect());
        }
        Ok(output)
    }

    /// Executa comandos de sessão suportados pelo motor nativo. Views locais
    /// preservam o plano lógico como um provider lazy; demais comandos não
    /// relacionais continuam fora desta rota.
    pub async fn execute_command(&self, command: &proto::Command) -> Result<(), ConnectError> {
        if self.restricted {
            Self::restricted_command_ok(command)?;
        }
        self.sync_catalog_tables().await?;
        match command.command_type.as_ref() {
            Some(proto::command::CommandType::RegisterFunction(function)) => {
                if let Some(proto::common_inline_user_defined_function::Function::JavaUdf(java)) =
                    function.function.as_ref()
                {
                    let output_type = java
                        .output_type
                        .as_ref()
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "registered Java UDF has no output type".into(),
                            )
                        })
                        .and_then(connect_data_type)?;
                    let endpoint = jvm_plugin::bridge_endpoint();
                    jvm_plugin::check_bridge(&endpoint).await.map_err(|error| {
                        ConnectError::UnsupportedPlan(format!(
                            "JVM bridge unavailable at {endpoint}: {error}"
                        ))
                    })?;
                    if java.aggregate {
                        let udaf =
                            std::sync::Arc::new(datafusion::logical_expr::AggregateUDF::new_from_impl(
                                jvm_plugin::JvmAggregateUdfFunction::new(
                                    function.function_name.clone(),
                                    java.class_name.clone(),
                                    output_type,
                                    endpoint,
                                ),
                            ));
                        self.sql
                            .register_aggregate_udf((*udaf).clone())
                            .map_err(ConnectError::Sql)?;
                        return Ok(());
                    }
                    let udf =
                        std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                            jvm_plugin::JvmScalarUdfFunction::new(
                                function.function_name.clone(),
                                java.class_name.clone(),
                                output_type,
                                endpoint,
                            ),
                        ));
                    self.sql
                        .register_scalar_udf((*udf).clone())
                        .map_err(ConnectError::Sql)?;
                    return Ok(());
                }
                if let Some(proto::common_inline_user_defined_function::Function::ScalarScalaUdf(scala)) =
                    function.function.as_ref()
                {
                    if scala.aggregate {
                        return Err(ConnectError::UnsupportedPlan(
                            "serialized Scala aggregate UDFs are not supported by the native engine yet; scalar Scala UDFs and Java UDFs/aggregates run through the JVM bridge (plugins/jvm-bridge)"
                                .into(),
                        ));
                    }
                    let output_type = scala
                        .output_type
                        .as_ref()
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "registered Scala UDF has no output type".into(),
                            )
                        })
                        .and_then(connect_data_type)?;
                    if scala.payload.is_empty() {
                        return Err(ConnectError::UnsupportedPlan(
                            "registered Scala UDF has an empty payload".into(),
                        ));
                    }
                    let endpoint = jvm_plugin::bridge_endpoint();
                    jvm_plugin::check_bridge(&endpoint).await.map_err(|error| {
                        ConnectError::UnsupportedPlan(format!(
                            "JVM bridge unavailable at {endpoint}: {error}"
                        ))
                    })?;
                    let udf =
                        std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                            jvm_plugin::JvmScalaUdfFunction::new(
                                function.function_name.clone(),
                                scala.payload.clone(),
                                output_type,
                                endpoint,
                            ),
                        ));
                    self.sql
                        .register_scalar_udf((*udf).clone())
                        .map_err(ConnectError::Sql)?;
                    return Ok(());
                }
                let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
                    function.function.as_ref()
                else {
                    return Err(ConnectError::UnsupportedPlan(
                        "inline Java/Scala UDF registration requires the postponed JVM bridge"
                            .into(),
                    ));
                };
                if !matches!(python.eval_type, 100 | 101 | 200 | 250) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "Python UDF eval_type {} cannot be registered by name yet; SQL_BATCHED_UDF (100), SQL_ARROW_BATCHED_UDF (101), SQL_SCALAR_PANDAS_UDF (200), and SQL_SCALAR_ARROW_UDF (250) are supported",
                        python.eval_type
                    )));
                }
                if !python.additional_includes.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "Python UDF additional_includes are not supported by the local worker yet"
                            .into(),
                    ));
                }
                let output_type = python
                    .output_type
                    .as_ref()
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "registered Python UDF has no output type".into(),
                        )
                    })
                    .and_then(connect_data_type)?;
                let udf = std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                    python_udf::PythonUdfFunction::new(
                        function.function_name.clone(),
                        python.command.clone(),
                        output_type,
                        python.python_ver.clone(),
                        usize::MAX,
                        python.eval_type,
                        function.deterministic,
                    ),
                ));
                self.sql
                    .register_scalar_udf((*udf).clone())
                    .map_err(ConnectError::Sql)?;
                if let Ok(mut names) = self.python_udf_names.write() {
                    names.insert(function.function_name.to_ascii_lowercase());
                }
                Ok(())
            }
            Some(proto::command::CommandType::RegisterTableFunction(function)) => {
                let Some(proto::common_inline_user_defined_table_function::Function::PythonUdtf(
                    python,
                )) = function.function.as_ref()
                else {
                    return Err(ConnectError::UnsupportedPlan(
                        "only Python UDTFs can be registered by the native Connect engine".into(),
                    ));
                };
                if !matches!(python.eval_type, 300 | 301 | 302) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "Python UDTF eval_type {} is not supported by the local worker; SQL_TABLE_UDF (300, row-based), SQL_ARROW_TABLE_UDF (301, Arrow transport with row semantics), and SQL_ARROW_UDTF (302) are supported",
                        python.eval_type
                    )));
                }
                let return_type = python
                    .return_type
                    .as_ref()
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "registered Python UDTF has no return type (dynamic analyze() return types are not resolved server-side; Spark 4.3.0 Connect clients block analyze() for Arrow UDTFs, SPARK-53286)".into(),
                        )
                    })
                    .and_then(connect_data_type)?;
                let registered = python_udf::RegisteredUdtf {
                    command: python.command.clone(),
                    python_ver: python.python_ver.clone(),
                    eval_type: python.eval_type,
                    return_type,
                };
                self.registered_udtf
                    .write()
                    .map_err(|_| {
                        ConnectError::UnsupportedPlan("UDTF registry lock is poisoned".into())
                    })?
                    .insert(function.function_name.to_ascii_lowercase(), registered);
                Ok(())
            }
            Some(proto::command::CommandType::SqlCommand(sql_command)) => {
                if let Some(input) = &sql_command.input {
                    self.plan_relation(input)
                        .await?
                        .collect()
                        .await
                        .map_err(ConnectError::Sql)?;
                } else if !sql_command.sql.trim().is_empty() {
                    self.sql
                        .sql(&sql_command.sql)
                        .await
                        .map_err(ConnectError::Sql)?
                        .collect()
                        .await
                        .map_err(ConnectError::Sql)?;
                }
                Ok(())
            }
            Some(proto::command::CommandType::MlCommand(ml_command)) => match &ml_command.command {
                Some(proto::ml_command::Command::CleanCache(_)) => {
                    self.ml_clean_cache()?;
                    Ok(())
                }
                Some(proto::ml_command::Command::Delete(delete)) => {
                    self.ml_delete(&delete.obj_refs)?;
                    Ok(())
                }
                _ => Err(ConnectError::UnsupportedPlan(
                    "ML commands other than Fit/Transform/Delete/CleanCache are not implemented by the native Connect engine yet".into(),
                )),
            },
            Some(proto::command::CommandType::CreateDataframeView(view)) => {
                if view.name.trim().is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "temporary view name cannot be empty".into(),
                    ));
                }
                if view.is_global {
                    self.sync_global_temp_views().await?;
                }
                let input = view.input.as_ref().ok_or_else(|| {
                    ConnectError::UnsupportedPlan("CreateDataFrameView has no input".into())
                })?;
                let query = self.plan_relation(input).await?;
                if !view.is_global {
                    let key = view.name.to_lowercase();
                    let exists = self
                        .temp_views
                        .lock()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                        })?
                        .contains(&key)
                        && self.sql.table(&key).await.is_ok();
                    if exists && !view.replace {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view {} because it already exists. Choose a different name, drop or replace the existing view.",
                            quote_sql_identifier(&view.name)
                        )));
                    }
                    let shadows_catalog_table = self
                        .catalog_registered
                        .lock()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan("catalog lock is poisoned".into())
                        })?
                        .1
                        .remove(&key);
                    if shadows_catalog_table {
                        // A view temporária oculta a tabela de mesmo nome do banco atual.
                        self.sql
                            .sql(&format!(
                                "DROP VIEW IF EXISTS {}",
                                quote_sql_identifier(&key)
                            ))
                            .await?
                            .collect()
                            .await?;
                    }
                    self.sql
                        .register_view(&view.name, &query, view.replace)
                        .map_err(ConnectError::Sql)?;
                    let plain = plain_file_read(input);
                    if let Ok(mut views) = self.file_view_relations.lock() {
                        match plain.is_none() && input_file::reads_files(input) {
                            true => views.insert(key.clone(), input.clone()),
                            false => views.remove(&key),
                        };
                    }
                    if let Ok(mut views) = self.file_views.lock() {
                        match plain {
                            Some(source) => views.insert(key.clone(), source),
                            None => views.remove(&key),
                        };
                    }
                    self.temp_views
                        .lock()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                        })?
                        .insert(key);
                    return Ok(());
                }
                validate_global_temp_view_name(&view.name)?;
                self.ensure_global_temp_schema().await?;
                let qualified_name = format!("global_temp.{}", view.name);
                let plan_size = input.encoded_len();
                let mut registry = global_temp_view_registry().write().map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "global temporary view registry lock is poisoned".into(),
                    )
                })?;
                let key = view.name.to_ascii_lowercase();
                let existing_index = registry.plans.iter().position(|(name, _, _)| name == &key);
                if !view.replace && existing_index.is_some() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view {} because it already exists.",
                        quote_sql_identifier(&view.name)
                    )));
                }
                let old_size = existing_index
                    .and_then(|index| registry.plans.get(index).map(|(_, _, size)| *size))
                    .unwrap_or(0);
                let new_total = registry
                    .encoded_bytes
                    .saturating_sub(old_size)
                    .saturating_add(plan_size);
                let new_count = registry.plans.len() + usize::from(existing_index.is_none());
                if new_count > MAX_GLOBAL_TEMP_VIEWS
                    || plan_size > MAX_GLOBAL_TEMP_PLAN_BYTES
                    || new_total > MAX_GLOBAL_TEMP_PLAN_BYTES
                {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "global temporary views exceed native registry bounds ({MAX_GLOBAL_TEMP_VIEWS} views, {MAX_GLOBAL_TEMP_PLAN_BYTES} bytes of plans)"
                    )));
                }
                self.sql
                    .register_view(&qualified_name, &query, view.replace)
                    .map_err(ConnectError::Sql)?;
                registry.encoded_bytes = new_total;
                if let Some(index) = existing_index {
                    registry.plans.remove(index);
                }
                registry.plans.push((key, input.clone(), plan_size));
                Ok(())
            }
            Some(proto::command::CommandType::WriteOperation(write)) => {
                self.execute_write_operation(write).await
            }
            Some(proto::command::CommandType::WriteOperationV2(write)) => {
                self.execute_write_operation_v2(write).await
            }
            Some(proto::command::CommandType::MergeIntoTableCommand(merge)) => {
                // Tabelas do catálogo de sessão são V1: o Spark resolve o alvo e o
                // `SparkStrategies` recusa `MergeIntoTable` com TABLE_OPERATION.
                let name = match self
                    .resolve_catalog_object(&merge.target_table_name, None)
                    .await?
                {
                    Some(CatalogObject::Table(table)) => table.quoted_name(),
                    Some(CatalogObject::TempView(name, _)) => quote_sql_identifier(&name),
                    None => {
                        return Err(Self::catalog_object_not_found(
                            &merge.target_table_name,
                            None,
                        ));
                    }
                };
                Err(ConnectError::UnsupportedPlan(format!(
                    "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table {name} does not support MERGE INTO TABLE. Please check the current catalog and namespace to make sure the qualified table name is expected, and also check the catalog implementation which is configured by \"spark.sql.catalog\"."
                )))
            }
            _ => Err(ConnectError::UnsupportedPlan(
                "native Connect command is not implemented".into(),
            )),
        }
    }

    /// `DataFrameWriterV2` no catálogo de sessão (`spark_catalog`). As tabelas
    /// de arquivo são `V1Table`s sem capacidades V2: o Spark 4.3 aceita
    /// CTAS/RTAS, mas rejeita `append`/`overwrite`/`overwritePartitions`
    /// no `TableCapabilityCheck`.
    /// OVERWRITE_BY_FILTER core: existing rows kept are those for which
    /// the overwrite condition is not true (`NOT condition`, matching
    /// Spark semantics where NULL/false keep the row), followed by all
    /// input rows. As in Spark, the input schema must match the
    /// existing schema (names and types).
    async fn overwrite_filtered_batches(
        &self,
        existing: NativeQuery,
        condition: &proto::Expression,
        input: NativeQuery,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), ConnectError> {
        let existing_schema = existing.arrow_schema();
        let input_schema = input.arrow_schema();
        // Spark types: Utf8/Utf8View/LargeUtf8 are all StringType; parquet
        // reads produce Utf8View while inputs arrive as Utf8.
        fn normalize_type(dt: &ArrowDataType) -> ArrowDataType {
            match dt {
                ArrowDataType::Utf8View | ArrowDataType::LargeUtf8 => ArrowDataType::Utf8,
                ArrowDataType::Struct(fields) => ArrowDataType::Struct(
                    fields
                        .iter()
                        .map(|field| {
                            Field::new(
                                field.name().clone(),
                                normalize_type(field.data_type()),
                                field.is_nullable(),
                            )
                        })
                        .collect::<Vec<_>>()
                        .into(),
                ),
                ArrowDataType::List(item) => ArrowDataType::List(Arc::new(Field::new(
                    item.name().clone(),
                    normalize_type(item.data_type()),
                    item.is_nullable(),
                ))),
                ArrowDataType::FixedSizeList(item, size) => ArrowDataType::FixedSizeList(
                    Arc::new(Field::new(
                        item.name().clone(),
                        normalize_type(item.data_type()),
                        item.is_nullable(),
                    )),
                    *size,
                ),
                other => other.clone(),
            }
        }
        let signature = |schema: &SchemaRef| {
            schema
                .fields()
                .iter()
                .map(|field| (field.name().clone(), normalize_type(field.data_type())))
                .collect::<Vec<_>>()
        };
        if signature(&existing_schema) != signature(&input_schema) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[SCHEMA_MISMATCH] overwrite by filter requires the input schema to match the existing table schema; existing: {:?}, input: {:?}",
                signature(&existing_schema),
                signature(&input_schema)
            )));
        }
        let condition_expr = connect_expression(condition, &self.sql)?;
        let kept_raw = existing
            .filter(Expr::Not(Box::new(condition_expr)))
            .map_err(ConnectError::Sql)?
            .collect()
            .await
            .map_err(ConnectError::Sql)?;
        // Cast kept batches to the exact input schema (e.g. Utf8View -> Utf8).
        let mut kept = Vec::with_capacity(kept_raw.len());
        for batch in &kept_raw {
            if batch.schema() == input_schema {
                kept.push(batch.clone());
            } else {
                let columns = input_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        datafusion::arrow::compute::cast(batch.column(index), field.data_type())
                            .map_err(|e| {
                                ConnectError::Sql(datafusion::error::DataFusionError::from(e))
                            })
                    })
                    .collect::<Result<Vec<_>, ConnectError>>()?;
                kept.push(
                    RecordBatch::try_new(input_schema.clone(), columns).map_err(|e| {
                        ConnectError::Sql(datafusion::error::DataFusionError::from(e))
                    })?,
                );
            }
        }
        let new_batches = input.collect().await.map_err(ConnectError::Sql)?;
        kept.extend(new_batches);
        if kept.is_empty() {
            kept.push(RecordBatch::new_empty(input_schema.clone()));
        }
        Ok((input_schema, kept))
    }

    async fn execute_catalog_write_v2(
        &self,
        write: &proto::WriteOperationV2,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;
        use proto::write_operation_v2::Mode;

        let mode = Mode::try_from(write.mode).map_err(|_| {
            ConnectError::UnsupportedPlan(format!("unknown DataFrameWriterV2 mode {}", write.mode))
        })?;
        let (database, name) =
            catalog::parse_table_identifier(&write.table_name, &self.current_database()?)?;
        let existing = self.catalog_table(&database, &name)?;
        let unsupported = |operation: &str| {
            ConnectError::UnsupportedPlan(format!(
                "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table `spark_catalog`.`{database}`.`{name}` does not support {operation}. Please check the current catalog and namespace to make sure the qualified table name is expected, and also check the catalog implementation which is configured by \"spark.sql.catalog\"."
            ))
        };
        let not_found = || {
            ConnectError::UnsupportedPlan(format!(
                "[TABLE_OR_VIEW_NOT_FOUND] The table or view {} cannot be found. Verify the spelling and correctness of the schema and catalog.",
                quote_name_parts(&write.table_name)
            ))
        };
        let save_mode = match mode {
            Mode::Append | Mode::OverwritePartitions => {
                if existing.is_none() {
                    return Err(not_found());
                }
                return Err(match mode {
                    Mode::Append => unsupported("append in batch mode"),
                    _ => unsupported("dynamic overwrite in batch mode"),
                });
            }
            Mode::Overwrite => {
                let Some(table) = existing.as_ref() else {
                    return Err(not_found());
                };
                // Spark's session catalog serves file-format tables as V1,
                // which reject writeTo(..).overwrite; Delta/Iceberg are V2.
                if !matches!(
                    table.provider.to_ascii_lowercase().as_str(),
                    "delta" | "iceberg"
                ) {
                    return Err(
                        if write.overwrite_condition.is_none()
                            || is_literal_true(write.overwrite_condition.as_ref())
                        {
                            unsupported("truncate in batch mode")
                        } else {
                            unsupported("overwrite by filter in batch mode")
                        },
                    );
                }
                // Plain overwrite / truncate(lit(true)): full rewrite via
                // the legacy writer. A non-trivial condition is handled
                // below as overwrite-by-filter.
                SaveMode::Overwrite
            }
            Mode::Create => SaveMode::ErrorIfExists,
            Mode::CreateOrReplace => SaveMode::Overwrite,
            Mode::Replace => {
                if existing.is_none() {
                    return Err(not_found());
                }
                SaveMode::Overwrite
            }
            Mode::Unspecified => {
                return Err(ConnectError::UnsupportedPlan(
                    "DataFrameWriterV2 mode must be specified".into(),
                ));
            }
        };
        if write.with_schema_evolution {
            return Err(ConnectError::UnsupportedPlan(
                "[UNSUPPORTED_FEATURE.SCHEMA_EVOLUTION] withSchemaEvolution is not supported for create/replace table writes".into(),
            ));
        }

        let resolved = self.resolve_v2_partitioning(write).await?;
        let buckets = resolved.buckets();
        let (input_relation, partitioning_columns, bucket_by) = if buckets.len() > 1 {
            return Err(ConnectError::UnsupportedPlan(
                "multiple bucket partitioning transforms are not supported by the native table writer yet"
                    .into(),
            ));
        } else if let Some(bucket) = buckets.first() {
            // Strip the computed bucket-id column and route through the
            // legacy bucket_by machinery (Spark bucketed table files).
            let stripped = self
                .strip_relation_columns(resolved.relation.clone(), &[bucket.computed_col.clone()])
                .await?;
            (
                stripped,
                resolved.plain_columns(),
                Some(proto::write_operation::BucketBy {
                    num_buckets: bucket.num_buckets,
                    bucket_column_names: vec![bucket.source.clone()],
                    ..Default::default()
                }),
            )
        } else {
            (resolved.relation.clone(), resolved.plain_columns(), None)
        };
        let input_relation = if mode == Mode::Overwrite
            && write.overwrite_condition.is_some()
            && !is_literal_true(write.overwrite_condition.as_ref())
        {
            // OVERWRITE_BY_FILTER: keep existing rows that do NOT match
            // the condition, then append the new rows (full rewrite).
            let condition = write.overwrite_condition.as_ref().expect("checked above");
            let existing_relation = self
                .table_read_relation(&format!("{database}.{name}"))
                .await?;
            let existing_query = self.plan_relation(&existing_relation).await?;
            let input_query = self.plan_relation(&input_relation).await?;
            let (schema, batches) = self
                .overwrite_filtered_batches(existing_query, condition, input_query)
                .await?;
            let encoded = encode_batches(&schema, &batches)?;
            proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encoded),
                        schema: None,
                    },
                )),
            }
        } else {
            input_relation
        };
        let legacy = proto::WriteOperation {
            input: Some(input_relation),
            source: write.provider.clone(),
            mode: save_mode as i32,
            partitioning_columns,
            options: ordered_options(&write.options),
            bucket_by,
            clustering_columns: write.clustering_columns.clone(),
            ..Default::default()
        };
        // Existing delta/iceberg catalog tables are written through the
        // provider path writer (save_as_table only handles file formats
        // and would corrupt a delta/iceberg location with parquet).
        let wrote_via_provider_path = match (&existing, save_mode) {
            (Some(existing_table), SaveMode::Overwrite)
                if matches!(
                    existing_table.provider.to_ascii_lowercase().as_str(),
                    "delta" | "iceberg"
                ) =>
            {
                let location = existing_table.location.to_string_lossy().into_owned();
                let provider_path_write = proto::WriteOperation {
                    input: legacy.input.clone(),
                    source: Some(existing_table.provider.clone()),
                    save_type: Some(proto::write_operation::SaveType::Path(location)),
                    mode: SaveMode::Overwrite as i32,
                    partitioning_columns: legacy.partitioning_columns.clone(),
                    clustering_columns: write.clustering_columns.clone(),
                    bucket_by: legacy.bucket_by.clone(),
                    ..Default::default()
                };
                self.execute_write_operation(&provider_path_write).await?;
                true
            }
            _ => false,
        };
        if !wrote_via_provider_path {
            self.save_as_table(&legacy, save_mode, &database, &name)
                .await?;
        }
        if !write.table_properties.is_empty() {
            self.update_catalog(|catalog| {
                let mut table = catalog
                    .get(&database, &name)
                    .cloned()
                    .ok_or_else(not_found)?;
                table.properties = write
                    .table_properties
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                catalog.put(table)
            })?;
        }
        Ok(())
    }

    async fn execute_write_operation_v2(
        &self,
        write: &proto::WriteOperationV2,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;
        use proto::write_operation_v2::Mode;

        if let Some(target) = self.registered_catalog_table(&write.table_name)? {
            let input = write
                .input
                .as_ref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("write has no input".into()))?;
            let mode = Mode::try_from(write.mode).unwrap_or(Mode::Unspecified);
            let write_mode = match (mode, target.exists) {
                (Mode::Append, true) => CatalogWrite::Append,
                (
                    Mode::Overwrite
                    | Mode::OverwritePartitions
                    | Mode::Replace
                    | Mode::CreateOrReplace,
                    true,
                ) => CatalogWrite::Overwrite,
                (Mode::Create | Mode::CreateOrReplace, false) => CatalogWrite::Create,
                (Mode::Create, true) => return Err(table_exists(&write.table_name)),
                (_, false) => return Err(table_not_found(&write.table_name)),
                (_, true) => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "writeTo mode {mode:?} is not supported for {}",
                        write.table_name
                    )));
                }
            };
            return self.write_catalog_table(input, &target, write_mode).await;
        }

        let local_path = write
            .table_name
            .strip_prefix("file://")
            .unwrap_or(&write.table_name);
        let is_local_path =
            std::path::Path::new(local_path).is_absolute() && !local_path.contains("://");
        if !is_local_path {
            if write.table_name.contains("://") {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "native DataFrameWriterV2 does not support remote destinations: {:?}",
                    write.table_name
                )));
            }
            return Box::pin(self.execute_catalog_write_v2(write)).await;
        }

        if !write.table_properties.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "native path-backed DataFrameWriterV2 does not support table properties".into(),
            ));
        }
        if write.with_schema_evolution {
            return Err(ConnectError::UnsupportedPlan(
                "native path-backed DataFrameWriterV2 does not support schema evolution".into(),
            ));
        }
        if !write.options.is_empty() {
            let mut options = write.options.keys().cloned().collect::<Vec<_>>();
            options.sort();
            return Err(ConnectError::UnsupportedPlan(format!(
                "native DataFrameWriterV2 path writes do not support options: {}",
                options.join(", ")
            )));
        }
        let mode = Mode::try_from(write.mode).map_err(|_| {
            ConnectError::UnsupportedPlan(format!("unknown DataFrameWriterV2 mode {}", write.mode))
        })?;
        let save_mode = match mode {
            Mode::Create => SaveMode::ErrorIfExists,
            Mode::CreateOrReplace | Mode::Overwrite => SaveMode::Overwrite,
            Mode::Append => SaveMode::Append,
            Mode::OverwritePartitions => {
                return Err(ConnectError::UnsupportedPlan(
                    "DataFrameWriterV2 overwritePartitions requires table partition metadata"
                        .into(),
                ));
            }
            Mode::Replace => {
                return Err(ConnectError::UnsupportedPlan(
                    "DataFrameWriterV2 replace has table-catalog semantics and is not supported for paths"
                        .into(),
                ));
            }
            Mode::Unspecified => {
                return Err(ConnectError::UnsupportedPlan(
                    "DataFrameWriterV2 mode must be specified".into(),
                ));
            }
        };
        let resolved = self.resolve_v2_partitioning(write).await?;
        if !resolved.buckets().is_empty() {
            return self
                .execute_bucketed_path_write_v2(write, &resolved, save_mode)
                .await;
        }
        let input_relation = if mode == Mode::Overwrite
            && write.overwrite_condition.is_some()
            && !is_literal_true(write.overwrite_condition.as_ref())
            && std::path::Path::new(local_path).exists()
        {
            // OVERWRITE_BY_FILTER on an existing path: keep rows not
            // matching the condition, append new rows (full rewrite).
            // On a nonexistent path the condition is vacuous (create).
            let condition = write.overwrite_condition.as_ref().expect("checked above");
            let format = match write.provider.as_deref() {
                Some(provider) if !provider.trim().is_empty() => provider.to_ascii_lowercase(),
                _ => "parquet".to_owned(),
            };
            let existing_query = self
                .read_data_source(&format, local_path, &HashMap::new(), None)
                .await?;
            let input_query = self.plan_relation(&resolved.relation).await?;
            let (schema, batches) = self
                .overwrite_filtered_batches(existing_query, condition, input_query)
                .await?;
            let encoded = encode_batches(&schema, &batches)?;
            proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encoded),
                        schema: None,
                    },
                )),
            }
        } else {
            resolved.relation.clone()
        };
        let legacy_write = proto::WriteOperation {
            input: Some(input_relation),
            source: write.provider.clone(),
            save_type: Some(proto::write_operation::SaveType::Path(
                write.table_name.clone(),
            )),
            mode: save_mode as i32,
            sort_column_names: Vec::new(),
            partitioning_columns: resolved.plain_columns(),
            bucket_by: None,
            options: Vec::new(),
            clustering_columns: write.clustering_columns.clone(),
            with_schema_evolution: false,
        };
        self.execute_write_operation(&legacy_write).await
    }

    /// Resolve DataFrameWriterV2 partitioning specifications: plain
    /// columns pass through; partitioning transforms
    /// (years/months/days/hours) materialize computed columns via a
    /// LocalRelation so the legacy writer sees plain partition names.
    async fn resolve_v2_partitioning(
        &self,
        write: &proto::WriteOperationV2,
    ) -> Result<ResolvedV2Partitioning, ConnectError> {
        enum V2Transform {
            Extract {
                fn_name: String,
                source: String,
                computed: String,
            },
            Bucket(V2Bucket),
        }
        let mut segments: Vec<V2Segment> = Vec::new();
        let mut transforms: Vec<V2Transform> = Vec::new();
        for expression in &write.partitioning_columns {
            match expression.expr_type.as_ref() {
                Some(proto::expression::ExprType::UnresolvedFunction(function))
                    if matches!(
                        function.function_name.to_ascii_lowercase().as_str(),
                        "years" | "months" | "days" | "hours"
                    ) =>
                {
                    let fn_name = function.function_name.to_ascii_lowercase();
                    let computed = match fn_name.as_str() {
                        "years" => "year",
                        "months" => "month",
                        "days" => "day",
                        _ => "hour",
                    }
                    .to_string();
                    let Some(argument) = function.arguments.first() else {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "{fn_name} partitioning transform requires one argument"
                        )));
                    };
                    let Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) =
                        argument.expr_type.as_ref()
                    else {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "{fn_name} partitioning transform requires a column reference"
                        )));
                    };
                    let source = attribute
                        .unparsed_identifier
                        .rsplit('.')
                        .next()
                        .unwrap_or(&attribute.unparsed_identifier)
                        .trim_matches('`')
                        .to_string();
                    transforms.push(V2Transform::Extract {
                        fn_name,
                        source,
                        computed: computed.clone(),
                    });
                    segments.push(V2Segment::Column(computed));
                }
                Some(proto::expression::ExprType::UnresolvedFunction(function))
                    if function.function_name.eq_ignore_ascii_case("bucket") =>
                {
                    let mut num_buckets: Option<i32> = None;
                    let mut source: Option<String> = None;
                    for argument in &function.arguments {
                        match argument.expr_type.as_ref() {
                            Some(proto::expression::ExprType::Literal(literal)) => {
                                match literal.literal_type.as_ref() {
                                    Some(proto::expression::literal::LiteralType::Integer(
                                        value,
                                    )) => {
                                        num_buckets = Some(*value);
                                    }
                                    Some(proto::expression::literal::LiteralType::Long(value)) => {
                                        num_buckets = i32::try_from(*value).ok();
                                    }
                                    _ => {}
                                }
                            }
                            Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
                                source = Some(
                                    attribute
                                        .unparsed_identifier
                                        .rsplit('.')
                                        .next()
                                        .unwrap_or(&attribute.unparsed_identifier)
                                        .trim_matches('`')
                                        .to_string(),
                                );
                            }
                            _ => {}
                        }
                    }
                    let (Some(num_buckets), Some(source)) = (num_buckets, source) else {
                        return Err(ConnectError::UnsupportedPlan(
                            "bucket partitioning transform requires (numBuckets, column)".into(),
                        ));
                    };
                    if !(1..=100_000).contains(&num_buckets) {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[INVALID_BUCKET_COUNT] Number of buckets should be greater than 0. Got `{num_buckets}`."
                        )));
                    }
                    let computed_col = format!("__spark_bucket_{source}");
                    let bucket = V2Bucket {
                        source,
                        num_buckets,
                        computed_col,
                    };
                    transforms.push(V2Transform::Bucket(bucket.clone()));
                    segments.push(V2Segment::Bucket(bucket));
                }
                _ => segments.push(V2Segment::Column(connect_named_column(expression)?)),
            }
        }
        let Some(input) = write.input.clone() else {
            return Err(ConnectError::UnsupportedPlan(
                "DataFrameWriterV2 write has no input".into(),
            ));
        };
        if transforms.is_empty() {
            return Ok(ResolvedV2Partitioning {
                relation: input,
                segments,
            });
        }
        let mut query = self.plan_relation(&input).await?;
        for transform in &transforms {
            if let V2Transform::Extract {
                fn_name,
                source,
                computed,
            } = transform
            {
                let column_expr = Expr::Column(datafusion::common::Column::new_unqualified(source));
                // Partitioning transforms share semantics with the
                // extraction functions (years == year, etc.).
                let extract_name = match fn_name.as_str() {
                    "years" => "year",
                    "months" => "month",
                    "days" => "day",
                    _ => "hour",
                };
                let expr = self
                    .sql
                    .call_native_function(extract_name, vec![column_expr])
                    .map_err(ConnectError::Sql)?;
                query = query
                    .with_column(computed, expr)
                    .map_err(ConnectError::Sql)?;
            }
        }
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let bucket_specs: Vec<&V2Bucket> = transforms
            .iter()
            .filter_map(|t| match t {
                V2Transform::Bucket(bucket) => Some(bucket),
                V2Transform::Extract { .. } => None,
            })
            .collect();
        let (schema, batches) = if bucket_specs.is_empty() {
            (schema, batches)
        } else {
            // Append computed bucket-id columns: Spark HashPartitioning
            // semantics, Pmod(Murmur3Hash(col, seed=42), numBuckets).
            use datafusion::arrow::array::Int32Array;
            let mut fields: Vec<Field> =
                schema.fields().iter().map(|f| f.as_ref().clone()).collect();
            for bucket in &bucket_specs {
                fields.push(Field::new(
                    bucket.computed_col.clone(),
                    ArrowDataType::Int32,
                    false,
                ));
            }
            let new_schema = Arc::new(Schema::new(fields));
            let mut new_batches = Vec::with_capacity(batches.len());
            for batch in &batches {
                let mut columns: Vec<datafusion::arrow::array::ArrayRef> = batch.columns().to_vec();
                for bucket in &bucket_specs {
                    let index = schema.index_of(&bucket.source)?;
                    let mut ids = Vec::with_capacity(batch.num_rows());
                    for row in 0..batch.num_rows() {
                        let scalar = ScalarValue::try_from_array(batch.column(index), row)
                            .map_err(ConnectError::Sql)?;
                        let hash = spark_murmur3_hash(&scalar, 42)?;
                        ids.push(hash.rem_euclid(bucket.num_buckets));
                    }
                    columns.push(Arc::new(Int32Array::from(ids)));
                }
                new_batches.push(RecordBatch::try_new(Arc::clone(&new_schema), columns)?);
            }
            (new_schema, new_batches)
        };
        let encoded = encode_batches(&schema, &batches)?;
        Ok(ResolvedV2Partitioning {
            relation: proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encoded),
                        schema: None,
                    },
                )),
            },
            segments,
        })
    }

    /// Drop the named columns from a relation's batches and re-encode it
    /// as a LocalRelation (used to strip computed bucket-id columns).
    async fn strip_relation_columns(
        &self,
        relation: proto::Relation,
        drop: &[String],
    ) -> Result<proto::Relation, ConnectError> {
        let query = self.plan_relation(&relation).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let keep: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !drop.iter().any(|name| name == field.name()))
            .map(|(index, _)| index)
            .collect();
        let new_schema = Arc::new(Schema::new(
            keep.iter()
                .map(|&i| schema.field(i).clone())
                .collect::<Vec<_>>(),
        ));
        let mut new_batches = Vec::with_capacity(batches.len());
        for batch in &batches {
            let columns: Vec<datafusion::arrow::array::ArrayRef> =
                keep.iter().map(|&i| batch.column(i).clone()).collect();
            new_batches.push(RecordBatch::try_new(Arc::clone(&new_schema), columns)?);
        }
        let encoded = encode_batches(&new_schema, &new_batches)?;
        Ok(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LocalRelation(
                proto::LocalRelation {
                    data: Some(encoded),
                    schema: None,
                },
            )),
        })
    }

    /// Path-based V2 write with `bucket(n, col)` transforms: rows are
    /// routed into `<col>_bucket(<id>)` directories (Spark layout) with
    /// the bucket-id columns dropped from the files. Parquet only.
    async fn execute_bucketed_path_write_v2(
        &self,
        write: &proto::WriteOperationV2,
        resolved: &ResolvedV2Partitioning,
        save_mode: proto::write_operation::SaveMode,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;
        let provider = write.provider.as_deref().unwrap_or("").trim();
        if !provider.is_empty() && !provider.eq_ignore_ascii_case("parquet") {
            return Err(ConnectError::UnsupportedPlan(format!(
                "bucket partitioning transform is supported for parquet path writes, got provider {provider:?}"
            )));
        }
        let root = std::path::PathBuf::from(
            write
                .table_name
                .strip_prefix("file://")
                .unwrap_or(&write.table_name),
        );
        match save_mode {
            SaveMode::ErrorIfExists => {
                if root.exists()
                    && std::fs::read_dir(&root)
                        .map(|mut entries| entries.next().is_some())
                        .unwrap_or(false)
                {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "path already exists: {}",
                        root.display()
                    )));
                }
            }
            SaveMode::Overwrite => {
                if root.exists() {
                    std::fs::remove_dir_all(&root).map_err(|e| {
                        ConnectError::UnsupportedPlan(format!(
                            "failed to remove existing path {}: {e}",
                            root.display()
                        ))
                    })?;
                }
            }
            _ => {}
        }
        let query = self.plan_relation(&resolved.relation).await?;
        let schema = query.arrow_schema();
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let buckets = resolved.buckets();
        let computed_cols: Vec<String> = buckets.iter().map(|b| b.computed_col.clone()).collect();
        let plain_cols = resolved.plain_columns();
        // Materialize all batches concatenated for take() by global row id.
        use datafusion::arrow::compute::{concat_batches, take};
        let full = concat_batches(&schema, &batches)?;
        let drop_names: std::collections::BTreeSet<&str> = computed_cols
            .iter()
            .map(|s| s.as_str())
            .chain(plain_cols.iter().map(|s| s.as_str()))
            .collect();
        let keep: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !drop_names.contains(field.name().as_str()))
            .map(|(index, _)| index)
            .collect();
        let out_schema = Arc::new(Schema::new(
            keep.iter()
                .map(|&i| schema.field(i).clone())
                .collect::<Vec<_>>(),
        ));
        let mut row_offset = 0_u32;
        // groups were built per-batch rows; rebuild global indices.
        let mut groups: std::collections::BTreeMap<Vec<String>, Vec<u32>> =
            std::collections::BTreeMap::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let mut segments = Vec::with_capacity(resolved.segments.len());
                for segment in &resolved.segments {
                    match segment {
                        V2Segment::Column(name) => {
                            let index = schema.index_of(name)?;
                            let scalar = ScalarValue::try_from_array(batch.column(index), row)
                                .map_err(ConnectError::Sql)?;
                            segments.push(format!("{name}={}", partition_dir_value(&scalar)));
                        }
                        V2Segment::Bucket(bucket) => {
                            let index = schema.index_of(&bucket.computed_col)?;
                            let scalar = ScalarValue::try_from_array(batch.column(index), row)
                                .map_err(ConnectError::Sql)?;
                            let id = match scalar {
                                ScalarValue::Int32(Some(id)) => id,
                                _ => {
                                    return Err(ConnectError::UnsupportedPlan(
                                        "bucket id column has unexpected type".into(),
                                    ));
                                }
                            };
                            segments.push(format!("{}_bucket({id})", bucket.source));
                        }
                    }
                }
                groups
                    .entry(segments)
                    .or_default()
                    .push(row_offset + row as u32);
            }
            row_offset += batch.num_rows() as u32;
        }
        let io_error = |path: &std::path::Path, error: std::io::Error| {
            ConnectError::UnsupportedPlan(format!(
                "bucketed path write failed at {}: {error}",
                path.display()
            ))
        };
        for (segments, indices) in &groups {
            let mut dir = root.clone();
            for segment in segments {
                dir.push(segment);
            }
            std::fs::create_dir_all(&dir).map_err(|e| io_error(&dir, e))?;
            let indices_arr = UInt32Array::from(indices.clone());
            let columns: Vec<datafusion::arrow::array::ArrayRef> = keep
                .iter()
                .map(|&i| take(full.column(i), &indices_arr, None))
                .collect::<Result<Vec<_>, _>>()?;
            let part = RecordBatch::try_new(Arc::clone(&out_schema), columns)?;
            self.execute_write_operation(&proto::WriteOperation {
                input: Some(proto::Relation {
                    common: None,
                    rel_type: Some(proto::relation::RelType::LocalRelation(
                        proto::LocalRelation {
                            data: Some(encode_batches(&out_schema, &[part])?),
                            schema: None,
                        },
                    )),
                }),
                source: Some("parquet".to_string()),
                save_type: Some(proto::write_operation::SaveType::Path(
                    dir.to_string_lossy().into_owned(),
                )),
                mode: SaveMode::Overwrite as i32,
                partitioning_columns: Vec::new(),
                options: Vec::new(),
                ..Default::default()
            })
            .await?;
        }
        std::fs::create_dir_all(&root).map_err(|e| io_error(&root, e))?;
        std::fs::write(root.join("_SUCCESS"), []).map_err(|e| io_error(&root, e))?;
        Ok(())
    }

    fn current_database(&self) -> Result<String, ConnectError> {
        Ok(self
            .current_database
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("current database lock is poisoned".into()))?
            .clone())
    }

    /// Finish an intercepted UDTF result batch: identity, plain-column
    /// projection, or arbitrary SELECT expressions evaluated over a
    /// temporary view of the full result.
    async fn finish_udtf_batch(
        &self,
        batch: RecordBatch,
        projection: &UdtfProjectionMode,
    ) -> Result<NativeQuery, ConnectError> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static VIEW_COUNTER: AtomicUsize = AtomicUsize::new(0);
        match projection {
            UdtfProjectionMode::All => self
                .sql
                .read_batches(batch.schema(), vec![vec![batch]])
                .map_err(ConnectError::Sql),
            UdtfProjectionMode::Columns(columns) => {
                let projected = apply_udtf_projection(&batch, columns)?;
                let schema = projected.schema();
                self.sql
                    .read_batches(schema, vec![vec![projected]])
                    .map_err(ConnectError::Sql)
            }
            UdtfProjectionMode::Exprs(select_list) => {
                let view = format!(
                    "__spark_udtf_result_{}",
                    VIEW_COUNTER.fetch_add(1, Ordering::Relaxed)
                );
                self.sql
                    .register_batch(&view, batch)
                    .map_err(ConnectError::Sql)?;
                self.sql
                    .sql(&format!("SELECT {select_list} FROM {view}"))
                    .await
                    .map_err(ConnectError::Sql)
            }
        }
    }

    /// Execute a registered UDTF call through the local Python worker.
    /// Supported SQL shapes:
    /// - `SELECT <cols|*> FROM <udtf>(<literal args>)` (300/301 row/arrow, 302 Arrow)
    /// - `SELECT * FROM <udtf>(TABLE <relation>)` /
    ///   `TABLE (<subquery>)`, optionally with `PARTITION BY <cols>` as the
    ///   last argument (per-group fresh UDTF instance + `terminate()`),
    ///   optionally mixed with literal arguments
    /// - lateral: `SELECT <cols|*> FROM <src> [,|CROSS JOIN|LATERAL JOIN]
    ///   <udtf>(<args>)` with literal and source-column arguments
    async fn try_run_registered_udtf_sql(
        &self,
        query: &str,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        use datafusion::arrow::array::{
            ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        fn split_top_level_args(args: &str) -> Option<Vec<String>> {
            let mut parts = Vec::new();
            let mut depth = 0_i32;
            let mut in_string = false;
            let mut current = String::new();
            let mut chars = args.chars().peekable();
            while let Some(ch) = chars.next() {
                if in_string {
                    current.push(ch);
                    if ch == '\'' {
                        if chars.peek() == Some(&'\'') {
                            current.push(chars.next().unwrap());
                        } else {
                            in_string = false;
                        }
                    }
                    continue;
                }
                match ch {
                    '\'' => {
                        in_string = true;
                        current.push(ch);
                    }
                    '(' | '[' => {
                        depth += 1;
                        current.push(ch);
                    }
                    ')' | ']' => {
                        depth -= 1;
                        current.push(ch);
                    }
                    ',' if depth == 0 => {
                        parts.push(current.trim().to_string());
                        current = String::new();
                    }
                    _ => current.push(ch),
                }
            }
            if in_string || depth != 0 {
                return None;
            }
            let trimmed = current.trim();
            if !trimmed.is_empty() {
                parts.push(trimmed.to_string());
            }
            Some(parts)
        }

        fn parse_literal(token: &str) -> Option<serde_json::Value> {
            let token = token.trim();
            if token.len() >= 2 && token.starts_with('\'') && token.ends_with('\'') {
                let inner = &token[1..token.len() - 1];
                return Some(serde_json::Value::String(inner.replace("''", "'")));
            }
            match token.to_ascii_lowercase().as_str() {
                "null" => return Some(serde_json::Value::Null),
                "true" => return Some(serde_json::Value::Bool(true)),
                "false" => return Some(serde_json::Value::Bool(false)),
                _ => {}
            }
            if let Ok(value) = token.parse::<i64>() {
                return Some(serde_json::json!(value));
            }
            if let Ok(value) = token.parse::<f64>() {
                return serde_json::Number::from_f64(value).map(serde_json::Value::Number);
            }
            None
        }

        fn find_matching_paren(text: &str, open: usize) -> Option<usize> {
            let mut depth = 0_i32;
            let mut in_string = false;
            let mut chars = text[open..].char_indices().peekable();
            while let Some((offset, ch)) = chars.next() {
                if in_string {
                    if ch == '\'' {
                        if chars.peek().map(|(_, c)| *c) == Some('\'') {
                            chars.next();
                        } else {
                            in_string = false;
                        }
                    }
                    continue;
                }
                match ch {
                    '\'' => in_string = true,
                    '(' | '[' => depth += 1,
                    ')' | ']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(open + offset);
                        }
                    }
                    _ => {}
                }
            }
            None
        }

        fn scalar_to_json(value: &ScalarValue) -> Result<serde_json::Value, ConnectError> {
            use serde_json::Value;
            let unsupported = |detail: &str| {
                ConnectError::UnsupportedPlan(format!(
                    "UDTF argument conversion does not support {detail} yet"
                ))
            };
            Ok(match value {
                ScalarValue::Null => Value::Null,
                ScalarValue::Boolean(Some(v)) => Value::Bool(*v),
                ScalarValue::Int8(Some(v)) => serde_json::json!(*v),
                ScalarValue::Int16(Some(v)) => serde_json::json!(*v),
                ScalarValue::Int32(Some(v)) => serde_json::json!(*v),
                ScalarValue::Int64(Some(v)) => serde_json::json!(*v),
                ScalarValue::UInt8(Some(v)) => serde_json::json!(*v),
                ScalarValue::UInt16(Some(v)) => serde_json::json!(*v),
                ScalarValue::UInt32(Some(v)) => serde_json::json!(*v),
                ScalarValue::UInt64(Some(v)) => serde_json::json!(*v),
                ScalarValue::Float32(Some(v)) => {
                    serde_json::Number::from_f64(f64::from(*v)).map_or(Value::Null, Value::Number)
                }
                ScalarValue::Float64(Some(v)) => {
                    serde_json::Number::from_f64(*v).map_or(Value::Null, Value::Number)
                }
                ScalarValue::Utf8(Some(v))
                | ScalarValue::Utf8View(Some(v))
                | ScalarValue::LargeUtf8(Some(v)) => Value::String(v.clone()),
                ScalarValue::Date32(_)
                | ScalarValue::TimestampSecond(_, _)
                | ScalarValue::TimestampMillisecond(_, _)
                | ScalarValue::TimestampMicrosecond(_, _)
                | ScalarValue::TimestampNanosecond(_, _) => Value::String(value.to_string()),
                ScalarValue::Boolean(None)
                | ScalarValue::Int8(None)
                | ScalarValue::Int16(None)
                | ScalarValue::Int32(None)
                | ScalarValue::Int64(None)
                | ScalarValue::UInt8(None)
                | ScalarValue::UInt16(None)
                | ScalarValue::UInt32(None)
                | ScalarValue::UInt64(None)
                | ScalarValue::Float32(None)
                | ScalarValue::Float64(None)
                | ScalarValue::Utf8(None)
                | ScalarValue::Utf8View(None)
                | ScalarValue::LargeUtf8(None) => Value::Null,
                other => return Err(unsupported(&format!("{:?}", other.data_type()))),
            })
        }

        fn udtf_output_columns(
            fields: &Fields,
            rows: &[Vec<serde_json::Value>],
        ) -> Result<Vec<ArrayRef>, ConnectError> {
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
            for (index, field) in fields.iter().enumerate() {
                let column: ArrayRef = match field.data_type() {
                    DataType::Int32 => Arc::new(Int32Array::from(
                        rows.iter()
                            .map(|row| row.get(index).and_then(|v| v.as_i64()).map(|v| v as i32))
                            .collect::<Vec<_>>(),
                    )),
                    DataType::Int64 => Arc::new(Int64Array::from(
                        rows.iter()
                            .map(|row| row.get(index).and_then(|v| v.as_i64()))
                            .collect::<Vec<_>>(),
                    )),
                    DataType::Float64 => Arc::new(Float64Array::from(
                        rows.iter()
                            .map(|row| row.get(index).and_then(|v| v.as_f64()))
                            .collect::<Vec<_>>(),
                    )),
                    DataType::Utf8 => Arc::new(StringArray::from(
                        rows.iter()
                            .map(|row| row.get(index).and_then(|v| v.as_str()).map(str::to_owned))
                            .collect::<Vec<_>>(),
                    )),
                    DataType::Boolean => Arc::new(BooleanArray::from(
                        rows.iter()
                            .map(|row| row.get(index).and_then(|v| v.as_bool()))
                            .collect::<Vec<_>>(),
                    )),
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "Python UDTF output field {} has unsupported type {other}",
                            field.name()
                        )));
                    }
                };
                columns.push(column);
            }
            Ok(columns)
        }

        fn udtf_schema(fields: &Fields) -> Arc<Schema> {
            Arc::new(Schema::new(
                fields
                    .iter()
                    .map(|field| {
                        Field::new(field.name(), field.data_type().clone(), field.is_nullable())
                    })
                    .collect::<Vec<_>>(),
            ))
        }

        #[derive(Clone, Debug)]
        enum ArgToken {
            Literal(serde_json::Value),
            Table {
                sql: String,
                partition_cols: Vec<String>,
                single_partition: bool,
            },
            Column(String),
        }

        fn classify_token(token: &str) -> Result<ArgToken, ConnectError> {
            let trimmed = token.trim();
            let lower = trimmed.to_ascii_lowercase();
            if lower == "table" || lower.starts_with("table ") || lower.starts_with("table(") {
                let rest = trimmed[5..].trim();
                if rest.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "TABLE UDTF argument requires a relation".into(),
                    ));
                }
                if !rest.starts_with('(') {
                    let name = rest.split_whitespace().next().unwrap_or(rest);
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES] Invalid SQL syntax: Syntax error: call to table-valued function is invalid because parentheses are missing around the provided TABLE argument `{name}`; please surround this with parentheses and try again. SQLSTATE: 42000"
                    )));
                }
                let spec = parse_table_argument(rest);
                // Rows reach the worker grouped by the partition columns and
                // in the requested order, as Spark's repartition + sort.
                let mut sort_keys = spec.partition_cols.clone();
                sort_keys.extend(spec.order_by.iter().cloned());
                let sql = if sort_keys.is_empty() {
                    spec.relation_sql
                } else {
                    format!(
                        "SELECT * FROM ({}) __udtf_table_arg ORDER BY {}",
                        spec.relation_sql,
                        sort_keys.join(", ")
                    )
                };
                return Ok(ArgToken::Table {
                    sql,
                    partition_cols: spec.partition_cols,
                    single_partition: spec.single_partition,
                });
            }
            if let Some(value) = parse_literal(trimmed) {
                return Ok(ArgToken::Literal(value));
            }
            let col = trimmed
                .rsplit('.')
                .next()
                .unwrap_or(trimmed)
                .trim_matches('`')
                .to_string();
            if !col.is_empty()
                && col
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
            {
                return Ok(ArgToken::Column(col));
            }
            Err(ConnectError::UnsupportedPlan(format!(
                "unsupported UDTF argument {token:?} (only literals, column references, and TABLE relations are supported)"
            )))
        }

        struct TableArgument {
            relation_sql: String,
            partition_cols: Vec<String>,
            single_partition: bool,
            order_by: Vec<String>,
        }

        /// `TABLE(name)` / `TABLE(<query>)`, then optional
        /// `WITH SINGLE PARTITION` or `PARTITION BY x | (x, y)`, then optional
        /// `ORDER BY s | (s, t)`.
        fn parse_table_argument(rest: &str) -> TableArgument {
            let (relation, tail) = match find_matching_paren(rest, 0) {
                Some(close) => (rest[1..close].trim(), rest[close + 1..].trim()),
                None => (rest, ""),
            };
            let first_word = relation
                .split(|ch: char| ch.is_whitespace() || ch == '(')
                .next()
                .unwrap_or("")
                .to_ascii_lowercase();
            let relation_sql = if matches!(
                first_word.as_str(),
                "select" | "with" | "values" | "from" | "table"
            ) {
                relation.to_string()
            } else {
                format!("SELECT * FROM {relation}")
            };
            let list = |text: &str| -> Vec<String> {
                let text = text.trim();
                let inner = if text.starts_with('(') && find_matching_paren(text, 0) == Some(text.len() - 1) {
                    &text[1..text.len() - 1]
                } else {
                    text
                };
                split_top_level_args(inner)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|item| item.trim().to_string())
                    .filter(|item| !item.is_empty())
                    .collect()
            };
            let lower = tail.to_ascii_lowercase();
            let order_at = lower.find("order by").or_else(|| lower.find("sort by"));
            let (partition_text, order_by) = match order_at {
                Some(at) => {
                    let keyword = if lower[at..].starts_with("order") { "order by" } else { "sort by" };
                    (&tail[..at], list(&tail[at + keyword.len()..]))
                }
                None => (tail, Vec::new()),
            };
            let partition_lower = partition_text.trim().to_ascii_lowercase();
            let single_partition = partition_lower.starts_with("with single partition");
            let partition_cols = ["partition by", "distribute by"]
                .iter()
                .find_map(|keyword| {
                    partition_lower
                        .strip_prefix(keyword)
                        .map(|_| list(&partition_text.trim()[keyword.len()..]))
                })
                .unwrap_or_default()
                .into_iter()
                .map(|col| {
                    col.rsplit('.')
                        .next()
                        .unwrap_or(&col)
                        .trim_matches('`')
                        .to_string()
                })
                .collect();
            TableArgument {
                relation_sql,
                partition_cols,
                single_partition,
                order_by,
            }
        }

        /// Parse a SELECT list into (source_column, output_name) projections.
        /// Returns None for `*` (identity). Unsupported items yield an error
        /// only when the caller decides the shape matches a UDTF call.
        fn parse_projection(select_list: &str) -> Option<Vec<(String, String)>> {
            let trimmed = select_list.trim();
            if trimmed == "*" {
                return Some(Vec::new());
            }
            let items = split_top_level_args(trimmed)?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let item = item.trim();
                // Split trailing AS alias at top level (simple last-AS scan
                // outside quotes/parens is sufficient for plain column refs).
                let lower = item.to_ascii_lowercase();
                let (col_text, alias) = match lower.rfind(" as ") {
                    Some(at) => (
                        item[..at].trim().to_string(),
                        item[at + 4..].trim().trim_matches('`').to_string(),
                    ),
                    None => (item.to_string(), String::new()),
                };
                let col = col_text
                    .rsplit('.')
                    .next()
                    .unwrap_or(&col_text)
                    .trim_matches('`')
                    .to_string();
                if col.is_empty()
                    || !col
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                {
                    return None;
                }
                out.push((col.clone(), if alias.is_empty() { col } else { alias }));
            }
            Some(out)
        }

        async fn batches_to_rows(
            session: &ConnectSession,
            sql: &str,
        ) -> Result<(Arc<Schema>, Vec<Vec<serde_json::Value>>, Vec<usize>), ConnectError> {
            // Nested UDTF calls inside TABLE subqueries recurse through the
            // same interception (the subquery text is strictly smaller).
            let query =
                match Box::pin(session.try_run_registered_udtf_sql(sql)).await? {
                    Some(nested) => nested,
                    None => session.sql.sql(sql).await.map_err(|e| {
                        ConnectError::Sql(datafusion::error::DataFusionError::from(e))
                    })?,
                };
            let schema = query.arrow_schema();
            let partitions = query.collect_partitioned().await.map_err(ConnectError::Sql)?;
            let sizes = partitions
                .iter()
                .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
                .collect();
            let mut rows = Vec::new();
            for batch in partitions.iter().flatten() {
                for row in 0..batch.num_rows() {
                    let mut values = Vec::with_capacity(batch.num_columns());
                    for col in 0..batch.num_columns() {
                        let scalar = ScalarValue::try_from_array(batch.column(col), row)
                            .map_err(ConnectError::Sql)?;
                        values.push(scalar_to_json(&scalar)?);
                    }
                    rows.push(values);
                }
            }
            Ok((schema, rows, sizes))
        }

        let registered_for =
            |name: &str| -> Result<Option<python_udf::RegisteredUdtf>, ConnectError> {
                let registry = self.registered_udtf.read().map_err(|_| {
                    ConnectError::UnsupportedPlan("UDTF registry lock is poisoned".into())
                })?;
                Ok(registry.get(&name.to_ascii_lowercase()).map(|udtf| {
                    python_udf::RegisteredUdtf {
                        command: udtf.command.clone(),
                        python_ver: udtf.python_ver.clone(),
                        eval_type: udtf.eval_type,
                        return_type: udtf.return_type.clone(),
                    }
                }))
            };

        let trimmed = query.trim().trim_end_matches(';').trim();
        let lower = trimmed.to_ascii_lowercase();
        let Some(from_at) = lower.find(" from ") else {
            return Ok(None);
        };
        let select_list = trimmed["select".len()..from_at].trim();
        if select_list.eq_ignore_ascii_case("distinct") {
            return Ok(None);
        }
        let projection = match parse_projection(select_list) {
            Some(cols) if cols.is_empty() => UdtfProjectionMode::All,
            Some(cols) => UdtfProjectionMode::Columns(cols),
            None => UdtfProjectionMode::Exprs(select_list.trim().to_string()),
        };
        let after_from = &trimmed[from_at + " from ".len()..];
        let after_from_lower = &lower[from_at + " from ".len()..];

        // ---- Head form: SELECT <list> FROM <udtf>(<args>) ----
        if let Some((open, close)) = after_from
            .find('(')
            .and_then(|open| find_matching_paren(after_from, open).map(|close| (open, close)))
        {
            let name = after_from[..open].trim();
            // Whatever follows the call (alias, WHERE, ORDER BY, LIMIT) runs
            // over the UDTF result.
            let tail = after_from[close + 1..].trim();
            if !name.is_empty()
                && name
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
            {
                if let Some(udtf) = registered_for(name)? {
                    let projection = projection.clone();
                    let args_text = &after_from[open + 1..close];
                    let tokens = split_top_level_args(args_text).ok_or_else(|| {
                        ConnectError::UnsupportedPlan("malformed UDTF arguments in SQL".into())
                    })?;
                    // A TABLE ... PARTITION BY tail may have been split into
                    // several tokens by commas: rejoin a trailing
                    // "TABLE ... PARTITION BY a" + "b" sequence.
                    let tokens = Self::rejoin_partition_by_tokens(tokens);
                    let mut classified = Vec::with_capacity(tokens.len());
                    for token in &tokens {
                        classified.push(match classify_token(token) {
                            Ok(token) => token,
                            // A constant expression (`1 + 1`, `upper('a')`)
                            // is evaluated once.
                            Err(error) => match self.sql.sql(&format!("SELECT {token}")).await {
                                Ok(query) => {
                                    let batches =
                                        query.collect().await.map_err(ConnectError::Sql)?;
                                    match batches.iter().find(|batch| batch.num_rows() > 0) {
                                        Some(batch) => ArgToken::Literal(scalar_to_json(
                                            &ScalarValue::try_from_array(batch.column(0), 0)
                                                .map_err(ConnectError::Sql)?,
                                        )?),
                                        None => return Err(error),
                                    }
                                }
                                Err(_) => return Err(error),
                            },
                        });
                    }
                    if classified.iter().any(|t| matches!(t, ArgToken::Column(_))) {
                        return Err(ConnectError::UnsupportedPlan(
                            "column references in UDTF arguments require a lateral FROM source"
                                .into(),
                        ));
                    }
                    if !matches!(udtf.eval_type, 300 | 301 | 302) {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "Python UDTF eval_type {} is not supported by the local worker",
                            udtf.eval_type
                        )));
                    }
                    let table_positions: Vec<usize> = classified
                        .iter()
                        .enumerate()
                        .filter_map(|(i, t)| matches!(t, ArgToken::Table { .. }).then_some(i))
                        .collect();
                    let partition_cols: Vec<String> = classified
                        .iter()
                        .find_map(|t| match t {
                            ArgToken::Table { partition_cols, .. }
                                if !partition_cols.is_empty() =>
                            {
                                Some(partition_cols.clone())
                            }
                            _ => None,
                        })
                        .unwrap_or_default();
                    let single_partition = classified.iter().any(|t| {
                        matches!(t, ArgToken::Table { single_partition: true, .. })
                    });
                    let (arg_rows, partitions) = if table_positions.is_empty() {
                        (
                            vec![
                                classified
                                    .iter()
                                    .map(|t| match t {
                                        ArgToken::Literal(v) => v.clone(),
                                        _ => unreachable!(),
                                    })
                                    .collect(),
                            ],
                            None,
                        )
                    } else {
                        let mut table_rows: Vec<Vec<Vec<serde_json::Value>>> = Vec::new();
                        let mut table_schemas: Vec<Arc<Schema>> = Vec::new();
                        let mut table_partition_sizes: Vec<Vec<usize>> = Vec::new();
                        for token in &classified {
                            if let ArgToken::Table { sql, .. } = token {
                                let (schema, rows, sizes) = batches_to_rows(self, sql).await?;
                                table_schemas.push(schema);
                                table_rows.push(rows);
                                table_partition_sizes.push(sizes);
                            }
                        }
                        let row_count = table_rows.first().map(|rows| rows.len()).unwrap_or(0);
                        if table_rows.iter().any(|rows| rows.len() != row_count) {
                            return Err(ConnectError::UnsupportedPlan(
                                "multiple TABLE UDTF arguments must have the same row count".into(),
                            ));
                        }
                        // Partition groups: consecutive runs of equal
                        // partition-column values in the (first) table arg.
                        let partitions: Option<Vec<(usize, usize)>> = if single_partition {
                            Some(vec![(0, row_count)])
                        } else if partition_cols.is_empty() {
                            // One UDTF instance per input partition, as
                            // Spark evaluates the TABLE argument's partitions.
                            let mut groups = Vec::new();
                            let mut start = 0_usize;
                            // ponytail: empty partitions skip terminate (Spark 4.3
                            // fails on them with a NullPointerException).
                            for size in table_partition_sizes.first().into_iter().flatten() {
                                if *size > 0 {
                                    groups.push((start, start + size));
                                }
                                start += size;
                            }
                            Some(groups)
                        } else {
                            let schema = &table_schemas[0];
                            let rows0 = &table_rows[0];
                            let col_indexes: Vec<usize> = partition_cols
                                    .iter()
                                    .map(|name| {
                                        schema
                                            .fields()
                                            .iter()
                                            .position(|f| f.name().eq_ignore_ascii_case(name))
                                            .ok_or_else(|| {
                                                ConnectError::UnsupportedPlan(format!(
                                                    "PARTITION BY column {name:?} not found in TABLE argument"
                                                ))
                                            })
                                    })
                                    .collect::<Result<Vec<_>, _>>()?;
                            let mut groups: Vec<(usize, usize)> = Vec::new();
                            let mut start = 0_usize;
                            for i in 1..=rows0.len() {
                                let boundary = i == rows0.len()
                                    || col_indexes
                                        .iter()
                                        .any(|&ci| rows0[i][ci] != rows0[start][ci]);
                                if boundary {
                                    groups.push((start, i));
                                    start = i;
                                }
                            }
                            Some(groups)
                        };
                        let mut rows = Vec::with_capacity(row_count);
                        for row_idx in 0..row_count {
                            let mut row = Vec::new();
                            let mut table_ordinal = 0_usize;
                            for token in &classified {
                                match token {
                                    ArgToken::Literal(v) => row.push(v.clone()),
                                    ArgToken::Table { .. } => {
                                        let table = &table_rows[table_ordinal];
                                        let schema = &table_schemas[table_ordinal];
                                        table_ordinal += 1;
                                        // One argument per TABLE, partition
                                        // columns included as in Spark: the
                                        // worker turns it into a Row (or an
                                        // Arrow batch for eval_type 302).
                                        let mut obj = serde_json::Map::new();
                                        for (field, value) in
                                            schema.fields().iter().zip(&table[row_idx])
                                        {
                                            obj.insert(field.name().clone(), value.clone());
                                        }
                                        row.push(serde_json::Value::Object(obj));
                                    }
                                    ArgToken::Column(_) => unreachable!(),
                                }
                            }
                            rows.push(row);
                        }
                        (rows, partitions)
                    };
                    let table_args_for_worker = table_positions.clone();
                    let grouped = python_udf::run_python_udtf_rows_grouped(
                        &udtf,
                        &arg_rows,
                        &table_args_for_worker,
                        partitions.as_deref().unwrap_or(&[]),
                    )
                    .map_err(ConnectError::Sql)?;
                    let output_rows: Vec<Vec<serde_json::Value>> =
                        grouped.into_iter().flatten().collect();
                    let DataType::Struct(fields) = &udtf.return_type else {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "Python UDTF return type must be a struct, got {}",
                            udtf.return_type
                        )));
                    };
                    let fields: Fields = fields.clone();
                    let columns = udtf_output_columns(&fields, &output_rows)?;
                    let schema = udtf_schema(&fields);
                    let batch =
                        RecordBatch::try_new(Arc::clone(&schema), columns).map_err(|error| {
                            ConnectError::Sql(datafusion::common::DataFusionError::Execution(
                                format!("build Python UDTF output batch: {error}"),
                            ))
                        })?;
                    if !tail.is_empty() {
                        use std::sync::atomic::{AtomicUsize, Ordering};
                        static TAIL_VIEW: AtomicUsize = AtomicUsize::new(0);
                        let view = format!(
                            "__spark_udtf_head_{}",
                            TAIL_VIEW.fetch_add(1, Ordering::Relaxed)
                        );
                        self.sql
                            .register_batch(&view, batch)
                            .map_err(ConnectError::Sql)?;
                        return self
                            .sql
                            .sql(&format!("SELECT {select_list} FROM {view} {tail}"))
                            .await
                            .map(Some)
                            .map_err(ConnectError::Sql);
                    }
                    let query = self.finish_udtf_batch(batch, &projection).await?;
                    return Ok(Some(query));
                }
            }
        }

        // ---- Lateral form:
        // SELECT <list> FROM <src> [,|CROSS JOIN|LATERAL JOIN|JOIN LATERAL|, LATERAL] <udtf>(<args>)
        let names: Vec<String> = {
            let registry = self.registered_udtf.read().map_err(|_| {
                ConnectError::UnsupportedPlan("UDTF registry lock is poisoned".into())
            })?;
            registry.keys().cloned().collect()
        };
        for name in &names {
            let needle = format!("{name}(");
            let Some(open_rel) = after_from_lower.find(&needle) else {
                continue;
            };
            let before = after_from_lower[..open_rel].trim_end();
            let sep_len = if before.ends_with(',') {
                Some(1)
            } else if before.ends_with("cross join lateral") {
                Some("cross join lateral".len())
            } else if before.ends_with("cross join") {
                Some("cross join".len())
            } else if before.ends_with("lateral join") {
                Some("lateral join".len())
            } else if before.ends_with("join lateral") {
                Some("join lateral".len())
            } else if before.ends_with("lateral") {
                Some("lateral".len())
            } else {
                None
            };
            let Some(sep_len) = sep_len else {
                continue;
            };
            let src_end = after_from[..open_rel]
                .trim_end()
                .len()
                .saturating_sub(sep_len);
            let src_text = after_from[..src_end].trim();
            if src_text.is_empty() {
                continue;
            }
            let open = open_rel + name.len();
            let Some(close) = find_matching_paren(after_from, open) else {
                continue;
            };
            if !after_from[close + 1..].trim().is_empty() {
                continue;
            }
            let projection = projection.clone();
            let udtf = registered_for(name)?.expect("registered name from registry scan");
            let args_text = &after_from[open + 1..close];
            let tokens = split_top_level_args(args_text).ok_or_else(|| {
                ConnectError::UnsupportedPlan("malformed UDTF arguments in SQL".into())
            })?;
            let mut classified = Vec::with_capacity(tokens.len());
            for token in &tokens {
                classified.push(classify_token(token)?);
            }
            if classified
                .iter()
                .any(|t| matches!(t, ArgToken::Table { .. }))
            {
                return Err(ConnectError::UnsupportedPlan(
                    "TABLE arguments are not supported in lateral UDTF calls by the local worker"
                        .into(),
                ));
            }
            let src_sql = if src_text.starts_with('(') {
                let already_aliased = match find_matching_paren(src_text, 0) {
                    Some(close) => !src_text[close + 1..].trim().is_empty(),
                    None => false,
                };
                if already_aliased {
                    format!("SELECT * FROM {src_text}")
                } else {
                    format!("SELECT * FROM {src_text} AS __udtf_src")
                }
            } else {
                format!("SELECT * FROM {src_text}")
            };
            let (src_schema, src_rows, _) = batches_to_rows(self, &src_sql).await?;
            let mut arg_rows: Vec<Vec<serde_json::Value>> = Vec::with_capacity(src_rows.len());
            for row in &src_rows {
                let mut values = Vec::with_capacity(classified.len());
                for token in &classified {
                    match token {
                        ArgToken::Literal(v) => values.push(v.clone()),
                        ArgToken::Column(col) => {
                            let index = src_schema
                                .fields()
                                .iter()
                                .position(|f| f.name().eq_ignore_ascii_case(col))
                                .ok_or_else(|| {
                                    ConnectError::UnsupportedPlan(format!(
                                        "lateral UDTF column {col:?} not found in source"
                                    ))
                                })?;
                            values.push(row[index].clone());
                        }
                        ArgToken::Table { .. } => unreachable!(),
                    }
                }
                arg_rows.push(values);
            }
            let grouped = python_udf::run_python_udtf_rows_grouped(&udtf, &arg_rows, &[], &[])
                .map_err(ConnectError::Sql)?;
            let DataType::Struct(fields) = &udtf.return_type else {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "Python UDTF return type must be a struct, got {}",
                    udtf.return_type
                )));
            };
            let fields: Fields = fields.clone();
            let mut out_src_rows: Vec<usize> = Vec::new();
            let mut produced_rows: Vec<Vec<serde_json::Value>> = Vec::new();
            for (input_index, produced) in grouped.iter().enumerate() {
                for row in produced {
                    out_src_rows.push(input_index);
                    produced_rows.push(row.clone());
                }
            }
            // Qualify colliding source fields with their alias so the
            // Arrow schema stays valid (Spark allows duplicate names).
            let src_alias = {
                let text = src_text.trim();
                let after_paren = if text.starts_with('(') {
                    find_matching_paren(text, 0)
                        .map(|close| text[close + 1..].trim().to_string())
                        .unwrap_or_default()
                } else {
                    text.to_string()
                };
                let after_as = after_paren
                    .to_ascii_lowercase()
                    .strip_prefix("as ")
                    .map(|rest| rest.trim().to_string());
                let alias = after_as
                    .or_else(|| {
                        if text.starts_with('(') {
                            None
                        } else {
                            Some(
                                text.rsplit('.')
                                    .next()
                                    .unwrap_or(text)
                                    .trim_matches('`')
                                    .to_string(),
                            )
                        }
                    })
                    .unwrap_or_else(|| "__udtf_src".to_string());
                alias
                    .split_whitespace()
                    .next()
                    .unwrap_or("__udtf_src")
                    .trim_matches('`')
                    .to_string()
            };
            let collides = fields.iter().any(|f| {
                src_schema
                    .fields()
                    .iter()
                    .any(|sf| sf.name().eq_ignore_ascii_case(f.name()))
            });
            let mut out_fields: Vec<Field> = src_schema
                .fields()
                .iter()
                .map(|f| {
                    let f = f.as_ref();
                    if collides {
                        Field::new(
                            format!("{src_alias}.{}", f.name()),
                            f.data_type().clone(),
                            f.is_nullable(),
                        )
                    } else {
                        f.clone()
                    }
                })
                .collect();
            out_fields.extend(
                fields
                    .iter()
                    .map(|f| Field::new(f.name(), f.data_type().clone(), f.is_nullable())),
            );
            let out_schema = Arc::new(Schema::new(out_fields));
            let src_query = self.sql.sql(&src_sql).await.map_err(ConnectError::Sql)?;
            let src_batches = src_query.collect().await.map_err(ConnectError::Sql)?;
            let src_full = datafusion::arrow::compute::concat_batches(&src_schema, &src_batches)?;
            let indices = datafusion::arrow::array::UInt32Array::from(
                out_src_rows.iter().map(|i| *i as u32).collect::<Vec<_>>(),
            );
            let mut columns: Vec<ArrayRef> = Vec::new();
            for field in src_schema.fields() {
                let idx = src_schema.index_of(field.name())?;
                columns.push(datafusion::arrow::compute::take(
                    src_full.column(idx),
                    &indices,
                    None,
                )?);
            }
            columns.extend(udtf_output_columns(&fields, &produced_rows)?);
            let batch =
                RecordBatch::try_new(Arc::clone(&out_schema), columns).map_err(|error| {
                    ConnectError::Sql(datafusion::common::DataFusionError::Execution(format!(
                        "build lateral UDTF output batch: {error}"
                    )))
                })?;
            let query = self.finish_udtf_batch(batch, &projection).await?;
            return Ok(Some(query));
        }
        Ok(None)
    }

    fn rejoin_partition_by_tokens(tokens: Vec<String>) -> Vec<String> {
        // `TABLE t PARTITION BY a, b` arrives split at the comma after `a`:
        // rejoin trailing plain-identifier tokens into the TABLE token when
        // an earlier token contains a top-level PARTITION BY.
        let mut out: Vec<String> = Vec::new();
        let mut i = 0;
        while i < tokens.len() {
            let token = tokens[i].clone();
            let lower = token.to_ascii_lowercase();
            let is_table = lower.starts_with("table ") || lower.starts_with("table(");
            if is_table && lower.contains("partition by") {
                let mut joined = token;
                i += 1;
                while i < tokens.len() {
                    let next = tokens[i].trim();
                    let simple_ident = !next.is_empty()
                        && next.chars().all(|ch| {
                            ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' || ch == '`'
                        });
                    if simple_ident {
                        joined = format!("{joined}, {next}");
                        i += 1;
                    } else {
                        break;
                    }
                }
                out.push(joined);
            } else {
                out.push(token);
                i += 1;
            }
        }
        out
    }

    /// `spark.sql`: comandos de catálogo rodam no catálogo de sessão; o resto
    /// segue ao DataFusion.
    async fn run_sql(&self, query: &str) -> Result<NativeQuery, ConnectError> {
        match self.run_sql_unmapped(query).await {
            Err(error) => Err(self.user_function_error(error, query)),
            ok => ok,
        }
    }

    /// A call to a `CREATE FUNCTION` function: its JVM class cannot be loaded
    /// here, as Spark reports for a class missing from the classpath.
    fn user_function_error(&self, error: ConnectError, query: &str) -> ConnectError {
        let text = error.to_string();
        let Some(name) = text
            .split_once("[UNRESOLVED_ROUTINE] Cannot resolve routine `")
            .and_then(|(_, rest)| rest.split_once('`'))
            .map(|(name, _)| name.to_owned())
        else {
            return error;
        };
        // `db.f(...)` arrives as one dotted name.
        let (qualifier, lower) = match name.to_ascii_lowercase().rsplit_once('.') {
            Some((qualifier, bare)) => (Some(qualifier.to_owned()), bare.to_owned()),
            None => (None, name.to_ascii_lowercase()),
        };
        let temporary = qualifier.is_none().then(|| {
            self.temp_functions
                .lock()
                .ok()
                .and_then(|functions| functions.get(&lower).cloned())
        });
        let temporary = temporary.flatten();
        let database = match &qualifier {
            Some(qualifier) => qualifier.rsplit('.').next().unwrap_or_default().to_owned(),
            None => self.current_database().unwrap_or_default(),
        };
        let (class_name, shown) = match temporary {
            Some(class_name) => (class_name, format!("`{lower}`")),
            None => match self
                .catalog
                .lock()
                .ok()
                .and_then(|catalog| catalog.function(&database, &lower).cloned())
            {
                Some(function) => (
                    function.class_name,
                    format!("`spark_catalog`.`{database}`.`{lower}`"),
                ),
                None => return error,
            },
        };
        let called = name.to_ascii_lowercase();
        let position = query
            .to_ascii_lowercase()
            .match_indices(&called)
            .find(|(at, _)| {
                query[at + called.len()..].trim_start().starts_with('(')
                    && !query[..*at].ends_with(|c: char| c.is_alphanumeric() || c == '_')
            })
            .map(|(at, _)| {
                let before = &query[..at];
                format!(
                    "; line {} pos {}",
                    before.matches('\n').count() + 1,
                    before.rsplit('\n').next().unwrap_or(before).chars().count()
                )
            })
            .unwrap_or_default();
        ConnectError::UnsupportedPlan(format!(
            "[CANNOT_LOAD_FUNCTION_CLASS] Cannot load class {class_name} when registering the function {shown}, please make sure it is on the classpath. SQLSTATE: 46103{position}"
        ))
    }

    async fn run_sql_unmapped(&self, query: &str) -> Result<NativeQuery, ConnectError> {
        if mentions_nanosecond_timestamp_type(query)
            && self
                .sql
                .get_spark_config("spark.sql.timestampNanosTypes.enabled")
                .is_none_or(|v| !v.eq_ignore_ascii_case("true"))
        {
            return Err(ConnectError::UnsupportedPlan(NANOS_FEATURE_NOT_ENABLED.into()));
        }
        let rewritten = self
            .python_udf_names
            .read()
            .ok()
            .filter(|names| !names.is_empty() && query.contains("=>"))
            .and_then(|names| python_udf::mark_sql_keyword_arguments(query, &names));
        let query = rewritten.as_deref().unwrap_or(query);
        if self.restricted && !restricted_sql_ok(query) {
            return Err(restricted_error("this SQL statement"));
        }
        let file_tables = self.catalog_tables_as_files(query).await?;
        let query = file_tables.as_deref().unwrap_or(query);
        let binary_tables = self.binary_file_tables(query).await?;
        let query = binary_tables.as_deref().unwrap_or(query);
        if let Some(view) = parse_temp_view_sql(query) {
            if view.if_not_exists
                && self.sql.table(&view.name.to_lowercase()).await.is_ok()
            {
                return Ok(self.sql.read_batches(
                    Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                    vec![Vec::new()],
                )?);
            }
            let body = match &view.columns {
                Some(columns) => format!("SELECT * FROM ({}) AS __spark_view({columns})", view.body),
                None => view.body.clone(),
            };
            if view.persistent {
                return self.create_catalog_view(&view.name, &body, view.replace).await;
            }
            let command = proto::Command {
                command_type: Some(proto::command::CommandType::CreateDataframeView(
                    proto::CreateDataFrameViewCommand {
                        input: Some(proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                query: body,
                                ..Default::default()
                            })),
                        }),
                        name: view.name,
                        is_global: view.global,
                        replace: view.replace,
                    },
                )),
            };
            Box::pin(self.execute_command(&command)).await?;
            return Ok(self.sql.read_batches(
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                vec![Vec::new()],
            )?);
        }
        if let Some(create) = parse_managed_create_table(query) {
            // LOCATION without a query registers the existing files (Spark
            // never writes here; an empty write would replace the data).
            if create.query.is_none() && create.options.contains_key("path") {
                return self.create_table_over_location(create).await;
            }
            // `CREATE TABLE t (...) USING fmt [AS SELECT ...]` without LOCATION:
            // a managed table, written like `saveAsTable`.
            let create_options = create.ordered_options();
            let body = match create.query {
                Some(query) => query,
                None => format!(
                    "SELECT {} WHERE 1 = 0",
                    create
                        .columns
                        .iter()
                        .map(|(name, data_type)| format!(
                            "CAST(NULL AS {data_type}) AS {}",
                            quote_sql_identifier(name)
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            };
            use proto::write_operation::{SaveMode, SaveTable, save_table::TableSaveMethod};
            let mode = if create.replace {
                SaveMode::Overwrite
            } else if create.if_not_exists {
                SaveMode::Ignore
            } else {
                SaveMode::ErrorIfExists
            };
            let command = proto::Command {
                command_type: Some(proto::command::CommandType::WriteOperation(
                    proto::WriteOperation {
                        input: Some(proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                                query: body,
                                ..Default::default()
                            })),
                        }),
                        source: Some(create.format),
                        save_type: Some(proto::write_operation::SaveType::Table(SaveTable {
                            table_name: create.name.clone(),
                            save_method: TableSaveMethod::SaveAsTable as i32,
                        })),
                        mode: mode as i32,
                        options: create_options,
                        partitioning_columns: create.partition_by,
                        ..Default::default()
                    },
                )),
            };
            Box::pin(self.execute_command(&command)).await?;
            if !create.properties.is_empty() {
                self.update_table_properties(&create.name, |properties| {
                    properties.extend(create.properties.clone());
                    Ok(())
                })
                .await?;
            }
            if !create.column_comments.is_empty() {
                let mut table = self
                    .resolve_table_only(&create.name, "CREATE TABLE")
                    .await?;
                let schema = parse_spark_schema(&table.schema_ddl)?;
                let fields = schema
                    .fields()
                    .iter()
                    .map(|field| {
                        let comment = create
                            .column_comments
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(field.name()))
                            .map(|(_, comment)| comment.as_str());
                        Arc::new(with_field_comment(field.as_ref().clone(), comment))
                    })
                    .collect::<datafusion::arrow::datatypes::Fields>();
                table.schema_ddl = schema_fields_to_ddl(&fields)?;
                self.update_catalog(|catalog| catalog.put(table))?;
            }
            return Ok(self.sql.read_batches(
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                vec![Vec::new()],
            )?);
        }
        if let Some(result) = self.try_catalog_sql(query).await? {
            return Ok(result);
        }
        if let Some(created) =
            engine_platform::uc_catalog::try_create_external_table(&self.sql, query).await
        {
            created?;
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
            return Ok(self.sql.read_batches(schema, vec![Vec::new()])?);
        }
        if let Some(udtf_query) = self.try_run_registered_udtf_sql(query).await? {
            return Ok(udtf_query);
        }
        if self.try_insert_into_catalog_table(query).await? {
            return Ok(self.sql.read_batches(
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                vec![Vec::new()],
            )?);
        }
        if let Some(statement) = parse_set_sql(query) {
            // SET / SET k / SET k=v / RESET [k]: Spark answers (key, value) rows.
            let mut rows: Vec<(String, String)> = Vec::new();
            match statement {
                SetSql::List => {
                    for key in [
                        "spark.sql.ansi.enabled",
                        "spark.sql.caseSensitive",
                        "spark.sql.session.timeZone",
                        "spark.sql.shuffle.partitions",
                    ] {
                        if let Some(value) = self.sql.get_spark_config(key) {
                            rows.push((key.to_owned(), value));
                        }
                    }
                }
                SetSql::Get(key) => {
                    let value = self
                        .sql
                        .get_spark_config(&key)
                        .unwrap_or_else(|| "<undefined>".to_owned());
                    rows.push((key, value));
                }
                SetSql::Set(key, value) => {
                    if let Err(error) = self.sql.set_spark_config(&key, &value) {
                        // Like spark.conf.set: only SQL configs must be understood.
                        if key.starts_with("spark.sql.") {
                            return Err(ConnectError::Sql(error));
                        }
                    }
                    rows.push((key, value));
                }
                SetSql::Reset(keys) => {
                    let fresh = ConnectSession::new();
                    for key in keys {
                        if let Some(value) = fresh.sql_session().get_spark_config(&key) {
                            self.sql.set_spark_config(&key, &value)?;
                        }
                    }
                    return Ok(self.sql.read_batches(
                        Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                        vec![Vec::new()],
                    )?);
                }
            }
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                datafusion::arrow::datatypes::Field::new("key", datafusion::arrow::datatypes::DataType::Utf8, false),
                datafusion::arrow::datatypes::Field::new("value", datafusion::arrow::datatypes::DataType::Utf8, false),
            ]));
            let (keys, values): (Vec<String>, Vec<String>) = rows.into_iter().unzip();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(datafusion::arrow::array::StringArray::from(keys)),
                    Arc::new(datafusion::arrow::array::StringArray::from(values)),
                ],
            )
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            return Ok(self.sql.read_batches(schema, vec![vec![batch]])?);
        }
        if let Some((inner, mode)) = explain_sql_body(query) {
            // Spark answers EXPLAIN with one `plan` string column.
            let text = self.sql.sql(inner).await?.spark_explain_string(mode).await?;
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                datafusion::arrow::datatypes::Field::new(
                    "plan",
                    datafusion::arrow::datatypes::DataType::Utf8,
                    true,
                ),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(datafusion::arrow::array::StringArray::from(vec![text]))],
            )
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            return Ok(self.sql.read_batches(schema, vec![vec![batch]])?);
        }
        let Some(statement) = catalog::parse_catalog_statement(query) else {
            let result = self.sql.sql(query).await?;
            // DataFusion DML answers with a `count: UInt64` row; Spark's
            // INSERT runs eagerly and returns no columns.
            let schema = result.arrow_schema();
            if query
                .trim_start()
                .get(..6)
                .is_some_and(|w| w.eq_ignore_ascii_case("INSERT"))
                && schema.fields().len() == 1
                && schema.field(0).name() == "count"
                && schema.field(0).data_type() == &datafusion::arrow::datatypes::DataType::UInt64
            {
                result.collect().await?;
                let empty = Arc::new(datafusion::arrow::datatypes::Schema::empty());
                return Ok(self.sql.read_batches(empty, vec![Vec::new()])?);
            }
            return Ok(result);
        };
        let batch = self.execute_catalog_statement(statement?).await?;
        self.sync_catalog_tables().await?;
        if batch.num_columns() == 0 {
            // Arrow IPC cannot carry a batch without columns.
            return Ok(self.sql.read_batches(batch.schema(), vec![Vec::new()])?);
        }
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LocalRelation(
                proto::LocalRelation {
                    data: Some(encode_batches(&batch.schema(), &[batch])?),
                    schema: None,
                },
            )),
        };
        self.plan_relation(&relation).await
    }

    async fn execute_catalog_statement(
        &self,
        statement: catalog::CatalogStatement,
    ) -> Result<RecordBatch, ConnectError> {
        use catalog::CatalogStatement;
        use datafusion::arrow::array::{BooleanArray, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let empty = || RecordBatch::new_empty(Arc::new(Schema::empty()));
        match statement {
            CatalogStatement::CreateDatabase {
                name,
                if_not_exists,
                comment,
                location,
            } => {
                let location =
                    location.map(|path| PathBuf::from(path.strip_prefix("file:").unwrap_or(&path)));
                self.update_catalog(|catalog| {
                    catalog.create_database(&name, location, comment, if_not_exists)
                })?;
                Ok(empty())
            }
            CatalogStatement::DropDatabase {
                name,
                if_exists,
                cascade,
            } => {
                self.update_catalog(|catalog| catalog.drop_database(&name, if_exists, cascade))?;
                Ok(empty())
            }
            CatalogStatement::DropTable { name, if_exists } => {
                let temporary = name.len() == 1
                    && self
                        .temp_views
                        .lock()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                        })?
                        .remove(&name[0]);
                if temporary {
                    // DROP TABLE também remove views temporárias (`DropTableCommand`).
                    self.sql
                        .sql(&format!(
                            "DROP VIEW IF EXISTS {}",
                            quote_sql_identifier(&name[0])
                        ))
                        .await?
                        .collect()
                        .await?;
                    return Ok(empty());
                }
                let current = self.current_database()?;
                let (database, table) = match name.as_slice() {
                    [table] => (current, table.clone()),
                    [database, table] => (database.clone(), table.clone()),
                    [catalog, database, table] if catalog == "spark_catalog" => {
                        (database.clone(), table.clone())
                    }
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[_LEGACY_ERROR_TEMP_1310] Couldn't find a catalog to handle the identifier {}.",
                            name.join(".")
                        )));
                    }
                };
                let Some(existing) = self.catalog_table(&database, &table)? else {
                    if if_exists {
                        return Ok(empty());
                    }
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table or view {} cannot be found. Verify the spelling and correctness of the schema and catalog.",
                        name.iter()
                            .map(|part| format!("`{part}`"))
                            .collect::<Vec<_>>()
                            .join(".")
                    )));
                };
                self.update_catalog(|catalog| catalog.remove(&database, &table))?;
                if existing.managed {
                    catalog::remove_dir_if_exists(&existing.location)?;
                }
                Ok(empty())
            }
            CatalogStatement::ShowInCatalog {
                catalog,
                schema,
                pattern,
            } => {
                let state = self.sql.state_snapshot();
                let provider = state.catalog_list().catalog(&catalog).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "[CATALOG_NOT_FOUND] The catalog `{catalog}` not found."
                    ))
                })?;
                let names = match &schema {
                    None => provider.schema_names(),
                    Some(name) => provider
                        .schema(name)
                        .ok_or_else(|| catalog::schema_not_found(name))?
                        .table_names(),
                };
                let mut names = match pattern {
                    Some(pattern) => catalog::filter_pattern(&names, &pattern),
                    None => names,
                };
                names.sort();
                let rows = names.len();
                match schema {
                    None => Ok(RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new(
                            "namespace",
                            DataType::Utf8,
                            false,
                        )])),
                        vec![Arc::new(StringArray::from(names))],
                    )?),
                    Some(schema) => Ok(RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("namespace", DataType::Utf8, false),
                            Field::new("tableName", DataType::Utf8, false),
                            Field::new("isTemporary", DataType::Boolean, false),
                        ])),
                        vec![
                            Arc::new(StringArray::from(vec![schema; rows])),
                            Arc::new(StringArray::from(names)),
                            Arc::new(datafusion::arrow::array::BooleanArray::from(vec![
                                false;
                                rows
                            ])),
                        ],
                    )?),
                }
            }
            CatalogStatement::ShowDatabases { pattern } => {
                let names = self
                    .catalog
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                    .database_names();
                let names = match pattern {
                    Some(pattern) => catalog::filter_pattern(&names, &pattern),
                    None => names,
                };
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "namespace",
                    DataType::Utf8,
                    false,
                )]));
                Ok(RecordBatch::try_new(
                    schema,
                    vec![Arc::new(StringArray::from(names))],
                )?)
            }
            // `DescribeTableCommand` sem detalhes: `describeSchema` e, se houver,
            // `describePartitionInfo`; os tipos saem em `simpleString`.
            CatalogStatement::ShowViews { pattern } => {
                let temporary = self
                    .temp_views
                    .lock()
                    .map_err(|_| {
                        ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                    })?
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>();
                let mut names = Vec::new();
                for view in temporary {
                    if self.sql.table(&view).await.is_ok() {
                        names.push(view);
                    }
                }
                names.sort();
                if let Some(pattern) = &pattern {
                    names = catalog::filter_pattern(&names, pattern);
                }
                let rows = names.len();
                Ok(RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("namespace", DataType::Utf8, false),
                        Field::new("viewName", DataType::Utf8, false),
                        Field::new("isTemporary", DataType::Boolean, false),
                    ])),
                    vec![
                        Arc::new(StringArray::from(vec![""; rows])),
                        Arc::new(StringArray::from(names)),
                        Arc::new(datafusion::arrow::array::BooleanArray::from(vec![true; rows])),
                    ],
                )?)
            }
            CatalogStatement::DescribeTable {
                name,
                extended,
                column,
            } => {
                // Views temporárias são procuradas pelo nome sem crases.
                let name = match name.as_slice() {
                    [single] => single.clone(),
                    parts => parts
                        .iter()
                        .map(|part| format!("`{}`", part.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join("."),
                };
                let relation = self.table_read_relation(&name).await?;
                let schema = self.plan_relation(&relation).await?.arrow_schema();
                let catalog_table = match self.resolve_catalog_object(&name, None).await? {
                    Some(CatalogObject::Table(table)) => Some(table),
                    _ => None,
                };
                let partitions = catalog_table
                    .as_ref()
                    .map(|table| table.partition_columns.clone())
                    .unwrap_or_default();
                // Column comments live in the catalog schema.
                let catalog_schema = match &catalog_table {
                    Some(table) => Some(parse_spark_schema(&table.schema_ddl)?),
                    None => None,
                };
                let comment_of = |field: &Field| {
                    catalog_schema.as_ref().and_then(|schema| {
                        schema
                            .fields()
                            .iter()
                            .find(|f| f.name().eq_ignore_ascii_case(field.name()))
                            .and_then(|f| field_comment(f))
                    })
                    .or_else(|| field_comment(field))
                };
                if let Some(column) = column {
                    let field = schema
                        .fields()
                        .iter()
                        .find(|field| field.name().eq_ignore_ascii_case(&column))
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan(format!(
                                "[COLUMN_NOT_FOUND] The column `{column}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config \"spark.sql.caseSensitive\". SQLSTATE: 42703"
                            ))
                        })?;
                    let mut info = vec![
                        ("col_name".to_owned(), field.name().clone()),
                        ("data_type".to_owned(), spark_simple_string(field.data_type())?),
                        (
                            "comment".to_owned(),
                            comment_of(field).unwrap_or_else(|| "NULL".into()),
                        ),
                    ];
                    if extended {
                        for key in [
                            "min",
                            "max",
                            "num_nulls",
                            "distinct_count",
                            "avg_col_len",
                            "max_col_len",
                            "histogram",
                        ] {
                            info.push((key.to_owned(), "NULL".to_owned()));
                        }
                    }
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("info_name", DataType::Utf8, false),
                        Field::new("info_value", DataType::Utf8, false),
                    ]));
                    return Ok(RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(StringArray::from_iter_values(
                                info.iter().map(|row| row.0.as_str()),
                            )),
                            Arc::new(StringArray::from_iter_values(
                                info.iter().map(|row| row.1.as_str()),
                            )),
                        ],
                    )?);
                }
                let mut rows: Vec<(String, String, Option<String>)> = Vec::new();
                let describe = |rows: &mut Vec<_>, field: &Field| -> Result<(), ConnectError> {
                    rows.push((
                        field.name().clone(),
                        spark_simple_string(field.data_type())?,
                        comment_of(field),
                    ));
                    Ok(())
                };
                for field in schema.fields() {
                    describe(&mut rows, field)?;
                }
                if !partitions.is_empty() {
                    rows.push((
                        "# Partition Information".into(),
                        String::new(),
                        Some(String::new()),
                    ));
                    rows.push((
                        "# col_name".into(),
                        "data_type".into(),
                        Some("comment".into()),
                    ));
                    for column in &partitions {
                        let field = schema
                            .fields()
                            .iter()
                            .find(|field| field.name().eq_ignore_ascii_case(column))
                            .ok_or_else(|| {
                                ConnectError::UnsupportedPlan(format!(
                                    "partition column {column} is missing from the table schema"
                                ))
                            })?;
                        describe(&mut rows, field)?;
                    }
                }
                if let (true, Some(table)) = (extended, &catalog_table) {
                    let mut detail = |key: &str, value: String| {
                        rows.push((key.into(), value, Some(String::new())));
                    };
                    detail("", String::new());
                    detail("# Detailed Table Information", String::new());
                    detail("Catalog", "spark_catalog".into());
                    detail("Database", table.database.clone());
                    detail("Table", table.name.clone());
                    detail("Created Time", spark_created_time(&table.location));
                    detail("Last Access", "UNKNOWN".into());
                    detail("Created By", "Spark 4.3.0".into());
                    detail(
                        "Type",
                        if table.managed { "MANAGED" } else { "EXTERNAL" }.into(),
                    );
                    detail("Provider", table.provider.clone());
                    if let Some(bucket) = &table.bucket_spec {
                        let quoted = |columns: &[String]| {
                            format!(
                                "[{}]",
                                columns
                                    .iter()
                                    .map(|c| format!("`{}`", c.replace('`', "``")))
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            )
                        };
                        detail("Num Buckets", bucket.num_buckets.to_string());
                        detail("Bucket Columns", quoted(&bucket.bucket_columns));
                        detail("Sort Columns", quoted(&bucket.sort_columns));
                    }
                    if let Some(comment) = table.properties.get(TABLE_COMMENT_PROPERTY) {
                        detail("Comment", comment.clone());
                    }
                    let properties = visible_table_properties(&table.properties);
                    if !properties.is_empty() {
                        detail(
                            "Table Properties",
                            format!(
                                "[{}]",
                                properties
                                    .iter()
                                    .map(|(k, v)| format!("{k}={v}"))
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            ),
                        );
                    }
                    detail(
                        "Location",
                        if catalog::is_remote(&table.location) {
                            table.location.display().to_string()
                        } else {
                            format!("file:{}", table.location.display())
                        },
                    );
                    let storage = table
                        .spark_ordered_options()
                        .into_iter()
                        .map(|(key, value)| {
                            // Spark's default redaction (`spark.redaction.regex`
                            // and `spark.sql.redaction.options.regex`).
                            let lower = key.to_ascii_lowercase();
                            let secret = ["secret", "password", "token", "accesskey", "access.key", "url"]
                                .iter()
                                .any(|word| lower.contains(word));
                            if secret {
                                format!("{key}=*********(redacted)")
                            } else {
                                format!("{key}={value}")
                            }
                        })
                        .collect::<Vec<_>>();
                    if !storage.is_empty() {
                        detail("Storage Properties", format!("[{}]", storage.join(", ")));
                    }
                    if !partitions.is_empty() {
                        detail("Partition Provider", "Catalog".into());
                    }
                }
                let schema = Arc::new(Schema::new(vec![
                    Field::new("col_name", DataType::Utf8, false),
                    Field::new("data_type", DataType::Utf8, false),
                    Field::new("comment", DataType::Utf8, true),
                ]));
                Ok(RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from_iter_values(
                            rows.iter().map(|r| r.0.as_str()),
                        )),
                        Arc::new(StringArray::from_iter_values(
                            rows.iter().map(|r| r.1.as_str()),
                        )),
                        Arc::new(StringArray::from_iter(rows.iter().map(|r| r.2.as_deref()))),
                    ],
                )?)
            }
            CatalogStatement::ShowTables { database, pattern } => {
                let database = match database {
                    Some(database) => database,
                    None => self.current_database()?,
                };
                let names = {
                    let catalog = self.catalog.lock().map_err(|_| {
                        ConnectError::UnsupportedPlan("catalog lock is poisoned".into())
                    })?;
                    if !catalog.database_exists(&database) {
                        return Err(catalog::schema_not_found(&database));
                    }
                    catalog
                        .tables_in(&database)
                        .into_iter()
                        .map(|table| table.name)
                        .collect::<Vec<_>>()
                };
                let temporary = self
                    .temp_views
                    .lock()
                    .map_err(|_| {
                        ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                    })?
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>();
                let mut live_temporary = Vec::new();
                for view in temporary {
                    if self.sql.table(&view).await.is_ok() {
                        live_temporary.push(view);
                    }
                }
                let filter = |mut names: Vec<String>| match &pattern {
                    Some(pattern) => catalog::filter_pattern(&names, pattern),
                    None => {
                        names.sort();
                        names
                    }
                };
                let tables = filter(names);
                let views = filter(live_temporary);
                let mut namespaces = vec![database; tables.len()];
                namespaces.extend(std::iter::repeat_n(String::new(), views.len()));
                let temporary = std::iter::repeat_n(false, tables.len())
                    .chain(std::iter::repeat_n(true, views.len()))
                    .collect::<Vec<_>>();
                let schema = Arc::new(Schema::new(vec![
                    Field::new("namespace", DataType::Utf8, false),
                    Field::new("tableName", DataType::Utf8, false),
                    Field::new("isTemporary", DataType::Boolean, false),
                ]));
                Ok(RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(namespaces)),
                        Arc::new(StringArray::from([tables, views].concat())),
                        Arc::new(BooleanArray::from(temporary)),
                    ],
                )?)
            }
            CatalogStatement::Use { name } => {
                if name == "global_temp" {
                    return Err(ConnectError::UnsupportedPlan(
                        "[_LEGACY_ERROR_TEMP_1068] global_temp is a system preserved database, you cannot use it as current database. To access global temporary views, you should use qualified name with the GLOBAL_TEMP_DATABASE, e.g. SELECT * FROM global_temp.viewName.".into(),
                    ));
                }
                let exists = self
                    .catalog
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                    .database_exists(&name);
                if !exists {
                    return Err(catalog::schema_not_found(&name));
                }
                *self.current_database.lock().map_err(|_| {
                    ConnectError::UnsupportedPlan("current database lock is poisoned".into())
                })? = name;
                // Força nova sincronização dos nomes sem qualificação.
                self.catalog_registered
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                    .0 = u64::MAX;
                Ok(empty())
            }
        }
    }

    /// Resolve um nome de `spark.catalog.*`: view temporária primeiro, depois o catálogo.
    async fn resolve_catalog_object(
        &self,
        table_name: &str,
        database: Option<&str>,
    ) -> Result<Option<CatalogObject>, ConnectError> {
        if database.is_none() && !table_name.contains('.') {
            let key = table_name.to_lowercase();
            let temporary = self
                .temp_views
                .lock()
                .map_err(|_| ConnectError::UnsupportedPlan("temp view lock is poisoned".into()))?
                .contains(&key);
            if temporary {
                if let Ok(query) = self.sql.table(&key).await {
                    return Ok(Some(CatalogObject::TempView(key, query.arrow_schema())));
                }
            }
        }
        let (database, name) = match database {
            Some(database) => (database.to_lowercase(), table_name.to_lowercase()),
            None => catalog::parse_table_identifier(table_name, &self.current_database()?)?,
        };
        Ok(self
            .catalog_table(&database, &name)?
            .map(CatalogObject::Table))
    }

    /// `UnresolvedTable` do Spark: views falham com `EXPECT_TABLE_NOT_VIEW`.
    async fn resolve_table_only(
        &self,
        table_name: &str,
        command: &str,
    ) -> Result<catalog::CatalogTable, ConnectError> {
        match self.resolve_catalog_object(table_name, None).await? {
            Some(CatalogObject::Table(table)) => Ok(table),
            Some(CatalogObject::TempView(..)) => Err(ConnectError::UnsupportedPlan(format!(
                "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] '{command}' expects a table. `{table_name}` is a view."
            ))),
            None => Err(Self::catalog_object_not_found(table_name, None)),
        }
    }

    /// Relação de `spark.table(name)`; falha como o Spark se o nome não existe.
    async fn table_read_relation(&self, table_name: &str) -> Result<proto::Relation, ConnectError> {
        if self
            .resolve_catalog_object(table_name, None)
            .await?
            .is_none()
        {
            return Err(Self::catalog_object_not_found(table_name, None));
        }
        Ok(proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Read(proto::Read {
                read_type: Some(proto::read::ReadType::NamedTable(proto::read::NamedTable {
                    unparsed_identifier: table_name.to_owned(),
                    options: Default::default(),
                })),
                is_streaming: false,
            })),
        })
    }

    fn is_builtin_function(name: &str) -> bool {
        spark_functions::builtin(name).is_some()
    }

    fn catalog_object_not_found(table_name: &str, database: Option<&str>) -> ConnectError {
        let name = match database {
            Some(database) => format!("`spark_catalog`.`{database}`.`{table_name}`"),
            None => quote_name_parts(table_name),
        };
        ConnectError::UnsupportedPlan(format!(
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view {name} cannot be found. Verify the spelling and correctness of the schema and catalog."
        ))
    }

    fn catalog_database_row(&self, name: &str) -> Result<Option<CatalogDatabaseRow>, ConnectError> {
        let catalog = self
            .catalog
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?;
        if !catalog.database_exists(name) {
            return Ok(None);
        }
        let description = if name == catalog::DEFAULT_DATABASE {
            // `SharedState` cria o banco padrão com esta descrição.
            Some("default database".to_owned())
        } else {
            catalog.database_description(name)
        };
        Ok(Some(CatalogDatabaseRow {
            name: name.to_owned(),
            description,
            location: format!("file:{}", catalog.database_location(name).display()),
        }))
    }

    /// Relação Connect `Catalog` (`spark.catalog.*`), como o `SparkConnectPlanner`.
    async fn plan_catalog(&self, request: &proto::Catalog) -> Result<NativeQuery, ConnectError> {
        use datafusion::arrow::array::{BooleanArray, ListBuilder, StringArray, StringBuilder};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use proto::catalog::CatType;

        let string_value = |value: Option<String>| -> Result<RecordBatch, ConnectError> {
            let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
            Ok(RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(vec![value]))],
            )?)
        };
        let boolean_value = |value: bool| -> Result<RecordBatch, ConnectError> {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Boolean,
                false,
            )]));
            Ok(RecordBatch::try_new(
                schema,
                vec![Arc::new(BooleanArray::from(vec![value]))],
            )?)
        };
        // `emptyLocalRelation` do planner.
        let empty = || {
            RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Utf8,
                false,
            )])))
        };
        let databases_batch = |rows: Vec<CatalogDatabaseRow>| -> Result<RecordBatch, ConnectError> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("catalog", DataType::Utf8, true),
                Field::new("description", DataType::Utf8, true),
                Field::new("locationUri", DataType::Utf8, true),
            ]));
            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|row| row.name.as_str()),
                    )),
                    Arc::new(StringArray::from(vec![Some("spark_catalog"); rows.len()])),
                    Arc::new(StringArray::from_iter(
                        rows.iter().map(|row| row.description.as_deref()),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|row| row.location.as_str()),
                    )),
                ],
            )?)
        };
        // (name, catalog/namespace for persistent ones, description, class, temporary)
        type FunctionRow = (String, Option<String>, Option<String>, Option<String>, bool);
        let functions_batch = |functions: Vec<FunctionRow>| -> Result<RecordBatch, ConnectError> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("catalog", DataType::Utf8, true),
                Field::new(
                    "namespace",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                Field::new("description", DataType::Utf8, true),
                Field::new("className", DataType::Utf8, true),
                Field::new("isTemporary", DataType::Boolean, false),
            ]));
            let mut namespaces = ListBuilder::new(StringBuilder::new());
            for (_, database, ..) in &functions {
                match database {
                    Some(database) => {
                        namespaces.values().append_value(database);
                        namespaces.append(true);
                    }
                    None => namespaces.append_null(),
                }
            }
            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(
                        functions.iter().map(|f| f.0.clone()).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        functions
                            .iter()
                            .map(|f| f.1.as_ref().map(|_| "spark_catalog"))
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(namespaces.finish()),
                    Arc::new(StringArray::from(
                        functions.iter().map(|f| f.2.clone()).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        functions.iter().map(|f| f.3.clone()).collect::<Vec<_>>(),
                    )),
                    Arc::new(BooleanArray::from(
                        functions.iter().map(|f| f.4).collect::<Vec<_>>(),
                    )),
                ],
            )?)
        };
        // Builtins, then this session's temporary functions, then the
        // persistent ones of `database` (Spark's resolution order).
        let lookup_function = |name: &str, database: Option<&str>| -> Result<Option<FunctionRow>, ConnectError> {
            let lower = name.to_ascii_lowercase();
            if database.is_none() {
                if let Some(builtin) = spark_functions::builtin(&lower) {
                    return Ok(Some((
                        builtin.name.clone(),
                        None,
                        builtin.description.clone(),
                        builtin.class_name.clone(),
                        true,
                    )));
                }
                if let Some(class_name) = self
                    .temp_functions
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("function registry lock is poisoned".into()))?
                    .get(&lower)
                {
                    return Ok(Some((lower, None, Some("N/A.".into()), Some(class_name.clone()), true)));
                }
            }
            let database = match database {
                Some(database) => database.to_ascii_lowercase(),
                None => self.current_database()?,
            };
            let function = self
                .catalog
                .lock()
                .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                .function(&database, &lower)
                .cloned();
            Ok(function.map(|function| {
                (lower, Some(database), Some("N/A.".into()), Some(function.class_name), false)
            }))
        };
        let tables_batch = |objects: Vec<CatalogObject>| -> Result<RecordBatch, ConnectError> {
            let mut names = Vec::new();
            let mut catalogs = Vec::new();
            let mut namespaces = ListBuilder::new(StringBuilder::new());
            let mut types = Vec::new();
            let mut temporary = Vec::new();
            for object in &objects {
                match object {
                    CatalogObject::Table(table) => {
                        names.push(table.name.clone());
                        catalogs.push(Some("spark_catalog"));
                        namespaces.values().append_value(&table.database);
                        namespaces.append(true);
                        types.push(if table.provider == CATALOG_VIEW_PROVIDER {
                            "VIEW"
                        } else if table.managed {
                            "MANAGED"
                        } else {
                            "EXTERNAL"
                        });
                        temporary.push(false);
                    }
                    CatalogObject::TempView(name, _) => {
                        names.push(name.clone());
                        catalogs.push(None);
                        namespaces.append(true);
                        types.push("TEMPORARY");
                        temporary.push(true);
                    }
                }
            }
            let schema = Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("catalog", DataType::Utf8, true),
                Field::new(
                    "namespace",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    true,
                ),
                Field::new("description", DataType::Utf8, true),
                Field::new("tableType", DataType::Utf8, true),
                Field::new("isTemporary", DataType::Boolean, false),
            ]));
            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(names)),
                    Arc::new(StringArray::from(catalogs)),
                    Arc::new(namespaces.finish()),
                    Arc::new(StringArray::from(vec![None::<&str>; objects.len()])),
                    Arc::new(StringArray::from(types)),
                    Arc::new(BooleanArray::from(temporary)),
                ],
            )?)
        };

        let cat_type = request
            .cat_type
            .as_ref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("catalog operation is unset".into()))?;
        let statement = |statement| async move {
            self.execute_catalog_statement(statement).await?;
            self.sync_catalog_tables().await
        };
        let batch = match cat_type {
            CatType::CurrentDatabase(_) => string_value(Some(self.current_database()?))?,
            CatType::SetCurrentDatabase(request) => {
                let name = catalog::parse_table_identifier(&request.db_name, "")?.1;
                statement(catalog::CatalogStatement::Use { name }).await?;
                empty()
            }
            CatType::ListDatabases(request) => {
                let names = self
                    .catalog
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                    .database_names();
                let names = match &request.pattern {
                    Some(pattern) => catalog::filter_pattern(&names, pattern),
                    None => names,
                };
                let rows = names
                    .iter()
                    .map(|name| self.catalog_database_row(name))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten()
                    .collect();
                databases_batch(rows)?
            }
            CatType::GetDatabase(request) => {
                let name = catalog::parse_table_identifier(&request.db_name, "")?.1;
                let row = self
                    .catalog_database_row(&name)?
                    .ok_or_else(|| catalog::schema_not_found(&name))?;
                databases_batch(vec![row])?
            }
            CatType::DatabaseExists(request) => {
                let name = catalog::parse_table_identifier(&request.db_name, "")?.1;
                boolean_value(self.catalog_database_row(&name)?.is_some())?
            }
            CatType::ListTables(request) => {
                let database = match &request.db_name {
                    Some(database) => catalog::parse_table_identifier(database, "")?.1,
                    None => self.current_database()?,
                };
                let shown = self
                    .execute_catalog_statement(catalog::CatalogStatement::ShowTables {
                        database: Some(database.clone()),
                        pattern: request.pattern.clone(),
                    })
                    .await?;
                let names = shown
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("SHOW TABLES tableName column");
                let temporary = shown
                    .column(2)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("SHOW TABLES isTemporary column");
                let mut objects = Vec::new();
                for row in 0..shown.num_rows() {
                    let name = names.value(row);
                    let object = if temporary.value(row) {
                        self.resolve_catalog_object(name, None).await?
                    } else {
                        self.catalog_table(&database, name)?
                            .map(CatalogObject::Table)
                    };
                    objects.extend(object);
                }
                tables_batch(objects)?
            }
            CatType::GetTable(request) => {
                let object = self
                    .resolve_catalog_object(&request.table_name, request.db_name.as_deref())
                    .await?
                    .ok_or_else(|| {
                        Self::catalog_object_not_found(
                            &request.table_name,
                            request.db_name.as_deref(),
                        )
                    })?;
                tables_batch(vec![object])?
            }
            CatType::TableExists(request) => boolean_value(
                self.resolve_catalog_object(&request.table_name, request.db_name.as_deref())
                    .await?
                    .is_some(),
            )?,
            CatType::ListColumns(request) => {
                let object = self
                    .resolve_catalog_object(&request.table_name, request.db_name.as_deref())
                    .await?
                    .ok_or_else(|| {
                        Self::catalog_object_not_found(
                            &request.table_name,
                            request.db_name.as_deref(),
                        )
                    })?;
                let (schema, partitions, buckets) = match &object {
                    CatalogObject::Table(table) => (
                        parse_spark_schema(&table.schema_ddl)?,
                        table.partition_columns.clone(),
                        table
                            .bucket_spec
                            .as_ref()
                            .map(|spec| spec.bucket_columns.clone())
                            .unwrap_or_default(),
                    ),
                    CatalogObject::TempView(_, schema) => (schema.clone(), Vec::new(), Vec::new()),
                };
                let fields = schema.fields();
                let output = Arc::new(Schema::new(vec![
                    Field::new("name", DataType::Utf8, true),
                    Field::new("description", DataType::Utf8, true),
                    Field::new("dataType", DataType::Utf8, true),
                    Field::new("nullable", DataType::Boolean, false),
                    Field::new("isPartition", DataType::Boolean, false),
                    Field::new("isBucket", DataType::Boolean, false),
                    Field::new("isCluster", DataType::Boolean, false),
                ]));
                let types = fields
                    .iter()
                    .map(|field| spark_simple_string(field.data_type()))
                    .collect::<Result<Vec<_>, _>>()?;
                RecordBatch::try_new(
                    output,
                    vec![
                        Arc::new(StringArray::from_iter_values(
                            fields.iter().map(|field| field.name().as_str()),
                        )),
                        Arc::new(StringArray::from(vec![None::<&str>; fields.len()])),
                        Arc::new(StringArray::from(types)),
                        Arc::new(BooleanArray::from_iter(
                            fields.iter().map(|field| Some(field.is_nullable())),
                        )),
                        Arc::new(BooleanArray::from_iter(
                            fields
                                .iter()
                                .map(|field| Some(partitions.contains(field.name()))),
                        )),
                        Arc::new(BooleanArray::from_iter(
                            fields
                                .iter()
                                .map(|field| Some(buckets.contains(field.name()))),
                        )),
                        Arc::new(BooleanArray::from(vec![false; fields.len()])),
                    ],
                )?
            }
            // Partitions are discovered from the table directory on each read.
            CatType::RecoverPartitions(request) => {
                self.resolve_table_only(&request.table_name, "Catalog.recoverPartitions")
                    .await?;
                empty()
            }
            CatType::DropGlobalTempView(request) => {
                let key = request.view_name.to_lowercase();
                let existed = {
                    let mut registry = global_temp_view_registry().write().map_err(|_| {
                        ConnectError::UnsupportedPlan(
                            "global temporary view registry lock is poisoned".into(),
                        )
                    })?;
                    let before = registry.plans.len();
                    let mut freed = 0;
                    registry.plans.retain(|(name, _, bytes)| {
                        let keep = name.to_lowercase() != key;
                        if !keep {
                            freed += *bytes;
                        }
                        keep
                    });
                    registry.encoded_bytes = registry.encoded_bytes.saturating_sub(freed);
                    registry.plans.len() != before
                };
                if existed {
                    // ponytail: other sessions keep their registered copy until restart.
                    self.sql
                        .sql(&format!(
                            "DROP VIEW IF EXISTS global_temp.{}",
                            quote_sql_identifier(&key)
                        ))
                        .await?
                        .collect()
                        .await?;
                }
                boolean_value(existed)?
            }
            CatType::DropTempView(request) => {
                let key = request.view_name.to_lowercase();
                let existed = self
                    .temp_views
                    .lock()
                    .map_err(|_| {
                        ConnectError::UnsupportedPlan("temp view lock is poisoned".into())
                    })?
                    .remove(&key)
                    && self.sql.table(&key).await.is_ok();
                if existed {
                    self.sql
                        .sql(&format!(
                            "DROP VIEW IF EXISTS {}",
                            quote_sql_identifier(&key)
                        ))
                        .await?
                        .collect()
                        .await?;
                    // Uma tabela de mesmo nome volta a ficar visível.
                    self.catalog_registered
                        .lock()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan("catalog lock is poisoned".into())
                        })?
                        .0 = u64::MAX;
                    self.sync_catalog_tables().await?;
                }
                boolean_value(existed)?
            }
            CatType::DropTable(request) => {
                let name = parse_name_parts(&request.table_name)?;
                statement(catalog::CatalogStatement::DropTable {
                    name,
                    if_exists: request.if_exists,
                })
                .await?;
                empty()
            }
            CatType::CreateDatabase(request) => {
                let name = catalog::parse_table_identifier(&request.db_name, "")?.1;
                let mut location = None;
                let mut comment = None;
                for (key, value) in &request.properties {
                    match key.to_ascii_lowercase().as_str() {
                        "location" => location = Some(value.clone()),
                        "comment" => comment = Some(value.clone()),
                        _ => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "database property {key:?} is not supported by the native catalog yet"
                            )));
                        }
                    }
                }
                statement(catalog::CatalogStatement::CreateDatabase {
                    name,
                    if_not_exists: request.if_not_exists,
                    comment,
                    location,
                })
                .await?;
                empty()
            }
            CatType::DropDatabase(request) => {
                let name = catalog::parse_table_identifier(&request.db_name, "")?.1;
                statement(catalog::CatalogStatement::DropDatabase {
                    name,
                    if_exists: request.if_exists,
                    cascade: request.cascade,
                })
                .await?;
                empty()
            }
            CatType::RefreshTable(request) => {
                if self
                    .resolve_catalog_object(&request.table_name, None)
                    .await?
                    .is_none()
                {
                    return Err(Self::catalog_object_not_found(&request.table_name, None));
                }
                self.update_catalog(|catalog| {
                    catalog.touch();
                    Ok(())
                })?;
                self.sync_catalog_tables().await?;
                empty()
            }
            CatType::TruncateTable(request) => {
                let Some(CatalogObject::Table(table)) = self
                    .resolve_catalog_object(&request.table_name, None)
                    .await?
                else {
                    return Err(Self::catalog_object_not_found(&request.table_name, None));
                };
                if !table.managed {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: {}.",
                        table.quoted_name()
                    )));
                }
                catalog::remove_dir_if_exists(&table.location)?;
                std::fs::create_dir_all(&table.location).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not recreate table directory {}: {error}",
                        table.location.display()
                    ))
                })?;
                self.update_catalog(|catalog| {
                    catalog.touch();
                    Ok(())
                })?;
                self.sync_catalog_tables().await?;
                empty()
            }
            CatType::GetTableProperties(request) => {
                let object = self
                    .resolve_catalog_object(&request.table_name, None)
                    .await?
                    .ok_or_else(|| Self::catalog_object_not_found(&request.table_name, None))?;
                let properties = match object {
                    CatalogObject::Table(table) => table.properties,
                    CatalogObject::TempView(..) => Default::default(),
                };
                let schema = Arc::new(Schema::new(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ]));
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from_iter_values(properties.keys())),
                        Arc::new(StringArray::from_iter_values(properties.values())),
                    ],
                )?
            }
            CatType::CurrentCatalog(_) => string_value(Some("spark_catalog".into()))?,
            CatType::SetCurrentCatalog(request) => {
                if !request.catalog_name.eq_ignore_ascii_case("spark_catalog") {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[CATALOG_NOT_FOUND] The catalog `{0}` not found. Consider to set the SQL config `spark.sql.catalog.{0}` to a catalog plugin.",
                        request.catalog_name
                    )));
                }
                empty()
            }
            CatType::ListCatalogs(request) => {
                let names = vec!["spark_catalog".to_owned()];
                let names = match &request.pattern {
                    Some(pattern) => catalog::filter_pattern(&names, pattern),
                    None => names,
                };
                let schema = Arc::new(Schema::new(vec![
                    Field::new("name", DataType::Utf8, true),
                    Field::new("description", DataType::Utf8, true),
                ]));
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(names.clone())),
                        Arc::new(StringArray::from(vec![None::<&str>; names.len()])),
                    ],
                )?
            }
            // `SHOW VIEWS`: o catálogo nativo não tem views persistentes, então
            // só as views temporárias aparecem (`tableType = TEMPORARY`).
            CatType::ListViews(request) => {
                let database = match &request.db_name {
                    Some(database) => catalog::parse_table_identifier(database, "")?.1,
                    None => self.current_database()?,
                };
                let shown = self
                    .execute_catalog_statement(catalog::CatalogStatement::ShowTables {
                        database: Some(database),
                        pattern: request.pattern.clone(),
                    })
                    .await?;
                let names = shown
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("SHOW TABLES tableName column");
                let temporary = shown
                    .column(2)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("SHOW TABLES isTemporary column");
                let mut objects = Vec::new();
                for row in (0..shown.num_rows()).filter(|row| temporary.value(*row)) {
                    objects.extend(self.resolve_catalog_object(names.value(row), None).await?);
                }
                tables_batch(objects)?
            }
            // `CacheManager` do Spark guarda o plano de `spark.table(name)`; aqui
            // o cache é indexado pela relação Connect `Read` equivalente.
            CatType::IsCached(request) => {
                let relation = self.table_read_relation(&request.table_name).await?;
                boolean_value(self.get_storage_level(&relation)?.use_memory)?
            }
            CatType::CacheTable(request) => {
                let relation = self.table_read_relation(&request.table_name).await?;
                self.persist_relation(&relation, request.storage_level.as_ref())
                    .await?;
                empty()
            }
            CatType::UncacheTable(request) => {
                let relation = self.table_read_relation(&request.table_name).await?;
                self.unpersist_relation(&relation)?;
                empty()
            }
            CatType::ClearCache(_) => {
                self.cached_relations
                    .write()
                    .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
                    .clear();
                empty()
            }
            CatType::GetCreateTableString(request) => {
                let table = match self
                    .resolve_catalog_object(&request.table_name, None)
                    .await?
                {
                    Some(CatalogObject::Table(table)) => table,
                    Some(CatalogObject::TempView(..)) => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[UNSUPPORTED_SHOW_CREATE_TABLE.ON_TEMPORARY_VIEW] Unsupported SHOW CREATE TABLE command. The command is not supported on a temporary view `{}`.",
                            request.table_name
                        )));
                    }
                    None => {
                        return Err(Self::catalog_object_not_found(&request.table_name, None));
                    }
                };
                if request.as_serde {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[UNSUPPORTED_SHOW_CREATE_TABLE.ON_DATA_SOURCE_TABLE_WITH_AS_SERDE] Unsupported SHOW CREATE TABLE command. The table {} is a Spark data source table. Please use SHOW CREATE TABLE without AS SERDE instead.",
                        table.quoted_name()
                    )));
                }
                let schema = parse_spark_schema(&table.schema_ddl)?;
                string_value(Some(catalog::show_create_table(
                    &table,
                    &schema,
                    &spark_type_name,
                )))?
            }
            // O motor não usa estatísticas de tabela: só valida o alvo como o
            // `UnresolvedTable` do Spark e devolve `emptyLocalRelation`.
            CatType::AnalyzeTable(request) => {
                self.resolve_table_only(&request.table_name, "Catalog.analyzeTable")
                    .await?;
                empty()
            }
            CatType::ListPartitions(request) => {
                let table = self
                    .resolve_table_only(&request.table_name, "Catalog.listPartitions")
                    .await?;
                if table.partition_columns.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] The partition command is invalid. Table {} is not partitioned.",
                        table.quoted_name()
                    )));
                }
                let names = catalog::partition_names(&table)?;
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "partition",
                    DataType::Utf8,
                    true,
                )]));
                RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(names))])?
            }
            // Builtins come as Spark's `makeFunction` returns them (no
            // catalog/namespace, `isTemporary = true`, usage and class from
            // the embedded Spark 4.3.0 registry); `CREATE FUNCTION` ones
            // carry `spark_catalog`.`db`, "N/A." and their class.
            CatType::FunctionExists(request) => boolean_value(
                lookup_function(&request.function_name, request.db_name.as_deref())?.is_some(),
            )?,
            CatType::GetFunction(request) => {
                match lookup_function(&request.function_name, request.db_name.as_deref())? {
                    Some(row) => functions_batch(vec![row])?,
                    None => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[UNRESOLVED_ROUTINE] Cannot resolve routine `{}` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`{}`]. SQLSTATE: 42883;",
                            request.function_name,
                            self.current_database()?
                        )));
                    }
                }
            }
            CatType::ListFunctions(request) => {
                if let Some(database) = &request.db_name {
                    let name = catalog::parse_table_identifier(database, "")?.1;
                    if self.catalog_database_row(&name)?.is_none() {
                        return Err(catalog::schema_not_found(&name));
                    }
                }
                let database = match &request.db_name {
                    Some(database) => catalog::parse_table_identifier(database, "")?.1,
                    None => self.current_database()?,
                };
                let mut names = spark_functions::builtins()
                    .iter()
                    .map(|function| function.name.clone())
                    .collect::<Vec<_>>();
                names.extend(
                    self.temp_functions
                        .lock()
                        .map_err(|_| ConnectError::UnsupportedPlan("function registry lock is poisoned".into()))?
                        .keys()
                        .cloned(),
                );
                let persistent = self
                    .catalog
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
                    .functions_in(&database);
                let filter = |names: Vec<String>| match &request.pattern {
                    Some(pattern) => catalog::filter_pattern(&names, pattern),
                    None => names,
                };
                let mut rows = Vec::new();
                for name in filter(names) {
                    rows.extend(lookup_function(&name, None)?);
                }
                for name in filter(persistent) {
                    rows.extend(lookup_function(&name, Some(&database))?);
                }
                functions_batch(rows)?
            }
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "catalog operation {other:?} is not supported by the native catalog yet"
                )));
            }
        };
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LocalRelation(
                proto::LocalRelation {
                    data: Some(encode_batches(&batch.schema(), &[batch])?),
                    schema: None,
                },
            )),
        };
        self.plan_relation(&relation).await
    }

    /// `StatFunctions.summary` do Spark 4.3: agregações por coluna numérica ou
    /// string, valores formatados como `CAST(x AS STRING)`/`ToPrettyString`.
    async fn spark_summary(
        &self,
        query: NativeQuery,
        statistics: &[String],
    ) -> Result<NativeQuery, ConnectError> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let statistics: Vec<String> = if statistics.is_empty() {
            ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"]
                .map(str::to_owned)
                .to_vec()
        } else {
            statistics.to_vec()
        };
        let unrecognized = |statistic: &str| {
            ConnectError::UnsupportedPlan(format!(
                "[UNRECOGNIZED_STATISTIC] The statistic '{statistic}' is not recognized. Valid statistics include `count`, `count_distinct`, `approx_count_distinct`, `mean`, `stddev`, `min`, `max`, and percentile values. Percentile must be a numeric value followed by '%', within the range 0% to 100%."
            ))
        };
        let mut percentiles = Vec::new();
        for statistic in statistics
            .iter()
            .filter(|statistic| statistic.ends_with('%'))
        {
            let value = statistic
                .trim_end_matches('%')
                .trim()
                .parse::<f64>()
                .map_err(|_| unrecognized(statistic))?
                / 100.0;
            percentiles.push(value);
        }
        if percentiles.iter().any(|p| !(0.0..=1.0).contains(p)) {
            return Err(ConnectError::UnsupportedPlan(
                "requirement failed: Percentiles must be in the range [0, 1]".into(),
            ));
        }

        let schema = query.arrow_schema();
        let selected = schema
            .fields()
            .iter()
            .filter(|field| {
                field.data_type().is_numeric()
                    || matches!(
                        field.data_type(),
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    )
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut fields = vec![Field::new("summary", DataType::Utf8, selected.is_empty())];
        let mut columns: Vec<datafusion::arrow::array::ArrayRef> = Vec::new();
        columns.push(Arc::new(StringArray::from(statistics.clone())));
        if !selected.is_empty() {
            let call = |name: &str, arguments: Vec<Expr>| {
                self.sql
                    .call_native_function(name, arguments)
                    .map_err(ConnectError::Sql)
            };
            let mut aggregates = Vec::new();
            for (column_index, field) in selected.iter().enumerate() {
                let column = datafusion::prelude::ident(field.name());
                let casted = if field.data_type().is_numeric() {
                    column.clone()
                } else {
                    datafusion::logical_expr::expr_fn::try_cast(column.clone(), DataType::Float64)
                };
                let mut percentile = percentiles.iter();
                for (statistic_index, statistic) in statistics.iter().enumerate() {
                    let expression = match statistic.to_ascii_lowercase().as_str() {
                        "count" => call("count", vec![column.clone()])?,
                        "count_distinct" => {
                            datafusion::functions_aggregate::expr_fn::count_distinct(column.clone())
                        }
                        "approx_count_distinct" => {
                            call("approx_count_distinct", vec![column.clone()])?
                        }
                        "mean" => call("avg", vec![casted.clone()])?,
                        "stddev" => call("stddev", vec![casted.clone()])?,
                        "min" => call("min", vec![column.clone()])?,
                        "max" => call("max", vec![column.clone()])?,
                        other if other.ends_with('%') => call(
                            "percentile_approx",
                            vec![
                                casted.clone(),
                                lit(*percentile.next().expect("parsed percentile")),
                                // ApproximatePercentile.DEFAULT_PERCENTILE_ACCURACY
                                lit(10_000_i32),
                            ],
                        )?,
                        _ => return Err(unrecognized(statistic)),
                    };
                    aggregates
                        .push(expression.alias(format!("__s{column_index}_{statistic_index}")));
                }
            }
            let batches = query.aggregate(vec![], aggregates)?.collect().await?;
            let row = batches
                .iter()
                .find(|batch| batch.num_rows() > 0)
                .ok_or_else(|| ConnectError::UnsupportedPlan("summary produced no rows".into()))?;
            for (column_index, field) in selected.iter().enumerate() {
                let values = (0..statistics.len())
                    .map(|statistic_index| {
                        let value = row.column(column_index * statistics.len() + statistic_index);
                        if value.is_null(0) {
                            Ok(None)
                        } else {
                            spark_pretty_string(value, 0).map(Some)
                        }
                    })
                    .collect::<Result<Vec<_>, ConnectError>>()?;
                fields.push(Field::new(field.name(), DataType::Utf8, true));
                columns.push(Arc::new(StringArray::from(values)));
            }
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        self.sql.read_batch(batch).map_err(ConnectError::Sql)
    }

    /// Registra as tabelas do catálogo compartilhado nesta sessão quando ele muda.
    async fn sync_catalog_tables(&self) -> Result<(), ConnectError> {
        let poisoned = || ConnectError::UnsupportedPlan("catalog lock is poisoned".into());
        let (first_sync, version, tables) = {
            let catalog = self.catalog.lock().map_err(|_| poisoned())?;
            let mut registered = self.catalog_registered.lock().map_err(|_| poisoned())?;
            if registered.0 == catalog.version() {
                return Ok(());
            }
            let first_sync = registered.0 == 0;
            // Marca antes de registrar para evitar reentrância.
            registered.0 = catalog.version();
            (
                first_sync,
                catalog.version(),
                catalog.tables().cloned().collect::<Vec<_>>(),
            )
        };
        if first_sync {
            // Spark relista os arquivos de uma tabela após cada escrita
            // (`refreshTable`); o cache de listagem do DataFusion manteria
            // listas antigas de diretórios já lidos.
            self.sql
                .sql("SET datafusion.runtime.list_files_cache_limit = '0'")
                .await?
                .collect()
                .await?;
        }
        let previous = self
            .catalog_registered
            .lock()
            .map_err(|_| poisoned())?
            .1
            .clone();
        let current_database = self.current_database()?;
        let mut registered = std::collections::HashSet::new();
        for table in tables {
            // One unreadable table must not break statements on the others.
            let query = match self.read_catalog_table(&table).await {
                Ok(query) => query,
                Err(error) => {
                    eprintln!(
                        "skipping catalog table {}.{}: {error}",
                        table.database,
                        table.name
                    );
                    continue;
                }
            };
            let schema = table.database.clone();
            self.sql
                .sql(&format!("CREATE SCHEMA IF NOT EXISTS `{schema}`"))
                .await?
                .collect()
                .await?;
            let qualified = format!("{}.{}", table.database, table.name);
            self.sql
                .register_view(&qualified, &query, previous.contains(&qualified))
                .map_err(ConnectError::Sql)?;
            registered.insert(qualified);
            if table.database == current_database {
                // Views temporárias têm precedência sobre tabelas do catálogo.
                let bare = table.name.clone();
                let ours = previous.contains(&bare);
                let temporary = self
                    .temp_views
                    .lock()
                    .map_err(|_| poisoned())?
                    .contains(&bare);
                if ours || (!temporary && self.sql.table(&bare).await.is_err()) {
                    self.sql
                        .register_view(&bare, &query, ours)
                        .map_err(ConnectError::Sql)?;
                    registered.insert(bare);
                }
            }
        }
        // Remove views de tabelas apagadas ou de outro banco atual.
        for stale in previous.difference(&registered) {
            let name = stale
                .split('.')
                .map(quote_sql_identifier)
                .collect::<Vec<_>>()
                .join(".");
            self.sql
                .sql(&format!("DROP VIEW IF EXISTS {name}"))
                .await?
                .collect()
                .await?;
        }
        let mut state = self.catalog_registered.lock().map_err(|_| poisoned())?;
        if state.0 == version {
            state.1 = registered;
        }
        Ok(())
    }

    /// Plano de leitura de uma tabela do catálogo, incluindo colunas de partição Hive.
    async fn read_catalog_table(
        &self,
        table: &catalog::CatalogTable,
    ) -> Result<NativeQuery, ConnectError> {
        self.read_catalog_table_with(table, false).await
    }

    /// One local directory of a catalog table: read whole, or (`tag`)
    /// file by file with the input-file columns `input_file_name()` reads.
    async fn read_table_directory(
        &self,
        provider: &str,
        directory: &std::path::Path,
        options: &HashMap<String, String>,
        schema: Option<&str>,
        tag: bool,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        if !tag {
            return Ok(Some(
                self.read_data_source(provider, &directory.to_string_lossy(), options, schema).await?,
            ));
        }
        let mut files = std::fs::read_dir(directory)
            .map_err(|error| ConnectError::UnsupportedPlan(format!("{}: {error}", directory.display())))?
            .flatten()
            .filter(|entry| {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                !name.starts_with('_') && !name.starts_with('.') && entry.path().is_file()
            })
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        files.sort();
        // Per-file readers each keep their result in memory: same limit
        // as the DataFrame path's input_file rewrite.
        input_file::check_total_bytes(files.iter().filter_map(|file| std::fs::metadata(file).ok()).map(|meta| meta.len()).sum())?;
        let mut result: Option<NativeQuery> = None;
        for file in files {
            let read = self.read_data_source(provider, &file.to_string_lossy(), options, schema).await?;
            let read = engine_sql::spark_input_file::tag_input_file(read, &file)?;
            result = Some(match result {
                None => read,
                Some(previous) => previous.union(&read)?,
            });
        }
        Ok(result)
    }

    async fn read_catalog_table_with(
        &self,
        table: &catalog::CatalogTable,
        tag: bool,
    ) -> Result<NativeQuery, ConnectError> {
        use datafusion::arrow::datatypes::Fields;
        use datafusion::common::ScalarValue;
        use datafusion::prelude::{cast, lit};

        if table.provider == CATALOG_VIEW_PROVIDER {
            let text = table.options.get("viewText").cloned().unwrap_or_default();
            return Box::pin(self.run_sql(&text)).await;
        }
        let schema = parse_spark_schema(&table.schema_ddl)?;
        let data_fields = schema
            .fields()
            .iter()
            .filter(|field| {
                !table
                    .partition_columns
                    .iter()
                    .any(|column| column.eq_ignore_ascii_case(field.name()))
            })
            .cloned()
            .collect::<Fields>();
        let data_ddl = schema_fields_to_ddl(&data_fields)?;
        let options = table
            .options
            .iter()
            .filter(|(key, _)| !key.eq_ignore_ascii_case("path"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        let explicit_schema = (table.provider != "text").then_some(data_ddl.as_str());
        let mut parts = Vec::new();
        if catalog::is_remote(&table.location) {
            // Object store: one listing read; the reader discovers `k=v`
            // partition directories itself. No objects yet = empty table.
            let explicit = if table.partition_columns.is_empty() { explicit_schema } else { None };
            match self
                .read_data_source(
                    &table.provider,
                    &table.location.to_string_lossy(),
                    &options,
                    explicit,
                )
                .await
            {
                Ok(query) => parts.push(query),
                Err(error) if error.to_string().contains("[PATH_NOT_FOUND]") => {}
                Err(error) => return Err(error),
            }
        } else if table.partition_columns.is_empty() {
            if catalog::has_data_files(&table.location) {
                parts.extend(
                    self.read_table_directory(&table.provider, &table.location, &options, explicit_schema, tag)
                        .await?,
                );
            }
        } else {
            let leaves = catalog::partition_leaves(&table.location, &table.partition_columns)?;
            if tag {
                let bytes = leaves
                    .iter()
                    .flat_map(|(leaf, _)| std::fs::read_dir(leaf).into_iter().flatten().flatten())
                    .filter_map(|entry| entry.metadata().ok())
                    .filter(|meta| meta.is_file())
                    .map(|meta| meta.len())
                    .sum();
                input_file::check_total_bytes(bytes)?;
            }
            for (leaf, values) in leaves {
                if !catalog::has_data_files(&leaf) {
                    continue;
                }
                let Some(query) = self
                    .read_table_directory(&table.provider, &leaf, &options, explicit_schema, tag)
                    .await?
                else {
                    continue;
                };
                let mut columns = Vec::new();
                for (column, value) in table.partition_columns.iter().zip(values) {
                    let field = schema.field_with_name(column)?;
                    let expression = match value {
                        Some(value) => cast(lit(value), field.data_type().clone()),
                        None => lit(ScalarValue::try_from(field.data_type())?),
                    };
                    columns.push((field.name().clone(), expression));
                }
                parts.push(query.with_columns(columns)?);
            }
        }
        let mut parts = parts.into_iter();
        let Some(first) = parts.next() else {
            let relation = proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::LocalRelation(
                    proto::LocalRelation {
                        data: Some(encode_batches(&schema, &[])?),
                        schema: None,
                    },
                )),
            };
            return self.plan_relation(&relation).await;
        };
        parts.try_fold(first, |union, next| {
            union.union(&next).map_err(ConnectError::Sql)
        })
    }

    /// `saveAsTable`/`insertInto` (`WriteOperation.SaveTable`) com a semântica do
    /// `SessionCatalog` V1 do Spark 4.3.
    async fn execute_save_table(
        &self,
        write: &proto::WriteOperation,
        table: &proto::write_operation::SaveTable,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;
        use proto::write_operation::save_table::TableSaveMethod;

        let method = TableSaveMethod::try_from(table.save_method).map_err(|_| {
            ConnectError::UnsupportedPlan(format!(
                "unknown table save method {}",
                table.save_method
            ))
        })?;
        let mode = match SaveMode::try_from(write.mode).map_err(|_| {
            ConnectError::UnsupportedPlan(format!(
                "unknown DataFrameWriter save mode {}",
                write.mode
            ))
        })? {
            SaveMode::Unspecified => SaveMode::ErrorIfExists,
            mode => mode,
        };
        if method == TableSaveMethod::InsertInto {
            assert_not_bucketed(write, "insertInto")?;
        }
        requested_bucket_spec(write)?;
        if write.with_schema_evolution {
            return Err(ConnectError::UnsupportedPlan(
                "schema evolution is not supported by the native table writer yet".into(),
            ));
        }
        if let Some(target) = self.registered_catalog_table(&table.table_name)? {
            let input = write
                .input
                .as_ref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("write has no input".into()))?;
            let write_mode = match (method, mode, target.exists) {
                (TableSaveMethod::InsertInto, _, false) => {
                    return Err(table_not_found(&table.table_name));
                }
                (TableSaveMethod::InsertInto, SaveMode::Overwrite, true) => CatalogWrite::Overwrite,
                (TableSaveMethod::InsertInto, _, true) => CatalogWrite::Append,
                (_, _, false) => CatalogWrite::Create,
                (_, SaveMode::Append, true) => CatalogWrite::Append,
                (_, SaveMode::Overwrite, true) => CatalogWrite::Overwrite,
                (_, SaveMode::Ignore, true) => return Ok(()),
                (_, _, true) => return Err(table_exists(&table.table_name)),
            };
            return self.write_catalog_table(input, &target, write_mode).await;
        }
        match method {
            TableSaveMethod::SaveAsTable => {
                let (database, name) =
                    catalog::parse_table_identifier(&table.table_name, &self.current_database()?)?;
                self.save_as_table(write, mode, &database, &name).await
            }
            TableSaveMethod::InsertInto => {
                if !write.partitioning_columns.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[PARTITION_BY_NOT_ALLOWED_WITH_INSERT_INTO] partitionBy() cannot be used with insertInto(). Partition columns for table {} are determined by the table definition.",
                        table.table_name
                    )));
                }
                self.insert_into(write, mode, &table.table_name).await
            }
            TableSaveMethod::Unspecified => Err(ConnectError::UnsupportedPlan(
                "table save method must be specified".into(),
            )),
        }
    }

    /// `input` (a USING join's output, possibly under filters, sorts,
    /// limits and projections) also carrying `side`'s own key `inner` from
    /// inside the join, and the column reading it as `key`. `None` when the
    /// join is not reached through those nodes.
    fn with_hidden_join_key(
        &self,
        input: &NativeQuery,
        side: &str,
        inner: &str,
        key: &str,
    ) -> Result<Option<(NativeQuery, Expr)>, ConnectError> {
        use datafusion::common::{Column, TableReference};
        use datafusion::logical_expr::{LogicalPlan, Projection};
        let hidden = format!("__spark_using_{side}_{inner}");
        // The plan with the hidden column added, and its qualifier.
        fn carry(
            plan: &LogicalPlan,
            side: &str,
            inner: &str,
            hidden: &str,
        ) -> datafusion::common::Result<Option<(LogicalPlan, Option<TableReference>)>> {
            match plan {
                LogicalPlan::Projection(projection) => {
                    if let Some(qualifier) = plan.schema().iter().find_map(|(qualifier, field)| {
                        (field.name() == hidden).then(|| qualifier.cloned())
                    }) {
                        return Ok(Some((plan.clone(), qualifier)));
                    }
                    let joined = projection.input.schema().iter().find(|(qualifier, field)| {
                        qualifier.is_some_and(|q| q.table() == side) && field.name() == inner
                    });
                    let (new_input, extra, qualifier) = match joined {
                        // The join's own output projection.
                        Some((qualifier, field)) => (
                            Arc::clone(&projection.input),
                            Expr::Column(Column::from((qualifier, field)))
                                .alias_qualified(qualifier.cloned(), hidden),
                            qualifier.cloned(),
                        ),
                        None => {
                            let Some((input, qualifier)) = carry(&projection.input, side, inner, hidden)? else {
                                return Ok(None);
                            };
                            let column = Expr::Column(Column::new(qualifier.clone(), hidden));
                            (Arc::new(input), column, qualifier)
                        }
                    };
                    let mut expressions = projection.expr.clone();
                    expressions.push(extra);
                    let plan = LogicalPlan::Projection(Projection::try_new(expressions, new_input)?);
                    Ok(Some((plan, qualifier)))
                }
                LogicalPlan::Filter(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Repartition(_) => {
                    let Some((input, qualifier)) = carry(plan.inputs()[0], side, inner, hidden)? else {
                        return Ok(None);
                    };
                    Ok(Some((plan.with_new_exprs(plan.expressions(), vec![input])?, qualifier)))
                }
                _ => Ok(None),
            }
        }
        let Some((plan, qualifier)) =
            carry(input.logical_plan(), side, inner, &hidden).map_err(ConnectError::Sql)?
        else {
            return Ok(None);
        };
        let column = Expr::Column(Column::new(qualifier, hidden)).alias(key);
        Ok(Some((self.sql.query_from_plan(plan), column)))
    }

    /// `input_file_name()` / `_metadata` over a catalog table or temp view
    /// of local files read with default options: read as its file table
    /// (engine-sql tags each file).
    /// `` binaryFile.`path` `` in SQL reads through the binaryFile source,
    /// registered under one view name per path.
    async fn binary_file_tables(&self, query: &str) -> Result<Option<String>, ConnectError> {
        if !query.to_ascii_lowercase().contains("binaryfile") {
            return Ok(None);
        }
        let binary_path = |parts: &[String]| match parts {
            [format, path] if format.eq_ignore_ascii_case("binaryfile") => Some(path.clone()),
            _ => None,
        };
        let view_name = |path: &str| {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            path.hash(&mut hasher);
            format!("__spark_binary_file_{:016x}", hasher.finish())
        };
        let paths = std::sync::Mutex::new(Vec::new());
        engine_sql::spark_input_file::rewrite_tables(query, |parts| {
            if let (Some(path), Ok(mut paths)) = (binary_path(parts), paths.lock()) {
                paths.push(path);
            }
            None
        })?;
        let paths = paths.into_inner().unwrap_or_default();
        if paths.is_empty() {
            return Ok(None);
        }
        // The read is eager (file bytes into memory), before the restricted
        // analyzer rule could see a file scan.
        if self.restricted {
            return Err(restricted_error("reading files"));
        }
        for path in &paths {
            let read = self.read_data_source("binaryfile", path, &HashMap::new(), None).await?;
            self.sql.register_view(&view_name(path), &read, true)?;
        }
        Ok(engine_sql::spark_input_file::rewrite_tables(query, |parts| {
            binary_path(parts).map(|path| (String::new(), view_name(&path)))
        })?)
    }

    async fn catalog_tables_as_files(&self, query: &str) -> Result<Option<String>, ConnectError> {
        if !engine_sql::spark_input_file::mentions_file_expressions(query) {
            return Ok(None);
        }
        // Local file tables the file-table read cannot take (CSV, options,
        // partitions, buckets) read file by file into a tagged view.
        let mut views = HashMap::new();
        let referenced = std::sync::Mutex::new(Vec::new());
        let _ = self.catalog_tables_as_files_with(query, &HashMap::new(), |source| {
            if let Ok(mut referenced) = referenced.lock() {
                referenced.push(source);
            }
        });
        let referenced = referenced.into_inner().unwrap_or_default();
        // Every source below is read eagerly into memory, which would get
        // past the restricted analyzer's file-scan check.
        if self.restricted && !referenced.is_empty() {
            return Err(restricted_error("reading files"));
        }
        for source in referenced {
            let key = match &source {
                TaggedSource::Table(table) => (table.database.clone(), table.name.clone()),
                TaggedSource::View(view) => (String::new(), view.clone()),
                TaggedSource::Path(format, path) => (format!("{format}."), path.clone()),
            };
            if views.contains_key(&key) {
                continue;
            }
            let read = match source {
                TaggedSource::Table(table) if catalog::is_remote(&table.location) => {
                    // Object storage: the DataFrame path's per-file rewrite.
                    let declared = !table.schema_ddl.trim().is_empty();
                    let relation = data_source_relation(
                        &table.provider,
                        &table.location.to_string_lossy(),
                        table.options.iter().filter(|(key, _)| !key.eq_ignore_ascii_case("path")),
                        declared.then(|| table.schema_ddl.clone()),
                    );
                    match self.tagged_view_read(relation).await? {
                        Some(read) => read,
                        None => continue,
                    }
                }
                TaggedSource::Path(format, path) => {
                    let relation = data_source_relation(&format, &path, std::iter::empty(), None);
                    match self.tagged_read(relation, true).await? {
                        Some(read) => read,
                        None => continue,
                    }
                }
                TaggedSource::Table(table) => self.read_catalog_table_with(&table, true).await?,
                TaggedSource::View(view) => {
                    let Some(relation) = self
                        .file_view_relations
                        .lock()
                        .ok()
                        .and_then(|views| views.get(&view).cloned())
                    else {
                        continue;
                    };
                    match self.tagged_view_read(relation).await? {
                        Some(read) => read,
                        None => continue,
                    }
                }
            };
            // One name per table: each query replaces its registration (a
            // temp view's rewritten body may still read it), none pile up.
            let view = {
                use std::hash::{Hash, Hasher};
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                key.hash(&mut hasher);
                format!("__spark_tagged_table_{:016x}", hasher.finish())
            };
            self.sql.register_view(&view, &read, true)?;
            views.insert(key, view);
        }
        self.catalog_tables_as_files_with(query, &views, |_| {})
    }

    /// A temp view's relation read file by file with the input-file
    /// columns (a view hides `_metadata`, so only `input_file_*()`).
    async fn tagged_view_read(&self, relation: proto::Relation) -> Result<Option<NativeQuery>, ConnectError> {
        self.tagged_read(relation, false).await
    }

    /// [`Self::tagged_view_read`]; `metadata` also carries `_metadata` (a
    /// `format.\`path\`` read shows it, a view does not).
    async fn tagged_read(
        &self,
        relation: proto::Relation,
        metadata: bool,
    ) -> Result<Option<NativeQuery>, ConnectError> {
        use proto::expression::ExprType;
        let expression = |expr_type| proto::Expression { common: None, expr_type: Some(expr_type) };
        let call = |name: &str, column: &str| {
            expression(ExprType::Alias(Box::new(proto::expression::Alias {
                expr: Some(Box::new(expression(ExprType::UnresolvedFunction(
                    proto::expression::UnresolvedFunction { function_name: name.into(), ..Default::default() },
                )))),
                name: vec![column.into()],
                metadata: None,
            })))
        };
        let projected = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Project(Box::new(proto::Project {
                input: Some(Box::new(relation)),
                expressions: vec![
                    expression(ExprType::UnresolvedStar(proto::expression::UnresolvedStar {
                        unparsed_target: None,
                        plan_id: None,
                    })),
                    call("input_file_name", "__spark_view_file"),
                    call("input_file_block_start", "__spark_view_start"),
                    call("input_file_block_length", "__spark_view_length"),
                ]
                .into_iter()
                .chain(metadata.then(|| {
                    expression(ExprType::Alias(Box::new(proto::expression::Alias {
                        expr: Some(Box::new(expression(ExprType::UnresolvedAttribute(
                            proto::expression::UnresolvedAttribute {
                                unparsed_identifier: "_metadata".into(),
                                ..Default::default()
                            },
                        )))),
                        name: vec!["__spark_view_metadata".into()],
                        metadata: None,
                    })))
                }))
                .collect(),
            }))),
        };
        let Some(rewritten) = input_file::rewrite(self, &projected).await? else {
            return Ok(None);
        };
        // The rewrite keeps its own tag columns out of the output: the
        // view's carry the names SQL's rewrite reads.
        let mut read = Box::pin(self.plan_relation(&rewritten)).await?;
        for (from, to) in [
            ("__spark_view_file", engine_sql::spark_input_file::FILE),
            ("__spark_view_start", engine_sql::spark_input_file::START),
            ("__spark_view_length", engine_sql::spark_input_file::LENGTH),
        ] {
            read = read.with_column_renamed(from, to)?;
        }
        // A view hides `_metadata`; `*` still leaves its column out.
        let read = match metadata {
            true => read.with_column_renamed("__spark_view_metadata", engine_sql::spark_input_file::METADATA)?,
            false => read.with_column(
                engine_sql::spark_input_file::METADATA,
                datafusion::prelude::lit(datafusion::common::ScalarValue::Null),
            )?,
        };
        Ok(Some(read))
    }

    /// [`Self::catalog_tables_as_files`] with the tagged `views` built so
    /// far; `other` sees each local file table that needs one.
    fn catalog_tables_as_files_with(
        &self,
        query: &str,
        views: &HashMap<(String, String), String>,
        other: impl Fn(TaggedSource),
    ) -> Result<Option<String>, ConnectError> {
        let Some(current) = self.current_database().ok() else {
            return Ok(None);
        };
        let temp_views = self.temp_views.lock().map(|views| views.clone()).unwrap_or_default();
        // A view hides `_metadata` in Spark; only `input_file_*()` reads through.
        let metadata = query.to_ascii_lowercase().contains("_metadata");
        let file_views = match metadata {
            true => HashMap::new(),
            false => self.file_views.lock().map(|views| views.clone()).unwrap_or_default(),
        };
        let relation_views = self
            .file_view_relations
            .lock()
            .map(|views| views.keys().cloned().collect::<std::collections::HashSet<_>>())
            .unwrap_or_default();
        // Spark's output names from the query as written, before the rewrite.
        let named = engine_sql::spark_name_select_items(query);
        let query = named.as_deref().unwrap_or(query);
        engine_sql::spark_input_file::read_tables_as_files(query, |parts| {
            let (database, name) = match parts {
                [name] if temp_views.contains(&name.to_lowercase()) => {
                    let key = name.to_lowercase();
                    if let Some(plain) = file_views.get(&key) {
                        return Some(plain.clone());
                    }
                    if let Some(view) = views.get(&(String::new(), key.clone())) {
                        return Some((String::new(), view.clone()));
                    }
                    if !metadata && relation_views.contains(&key) {
                        other(TaggedSource::View(key));
                    }
                    return None;
                }
                [name] => (current.clone(), name),
                [format, path]
                    if engine_sql::is_object_store_path(path)
                        && input_file::FILE_FORMATS.contains(&format.to_ascii_lowercase().as_str()) =>
                {
                    let format = format.to_ascii_lowercase();
                    if let Some(view) = views.get(&(format!("{format}."), path.clone())) {
                        return Some((String::new(), view.clone()));
                    }
                    other(TaggedSource::Path(format, path.clone()));
                    return None;
                }
                [database, name] => (database.clone(), name),
                [catalog, database, name] if catalog.eq_ignore_ascii_case("spark_catalog") => {
                    (database.clone(), name)
                }
                _ => return None,
            };
            let table = self.catalog_table(&database.to_lowercase(), &name.to_lowercase()).ok()??;
            let format = table.provider.to_ascii_lowercase();
            // ponytail: the file read infers its schema; a json table declared
            // with other types reads inferred ones here. CSV (named `_c0`...
            // unless declared) stays on the table read.
            let plain = matches!(format.as_str(), "json" | "parquet" | "orc" | "text")
                && table.partition_columns.is_empty()
                && table.bucket_spec.is_none()
                && table.options.keys().all(|key| key.eq_ignore_ascii_case("path"))
                && !catalog::is_remote(&table.location)
                && table.location.exists();
            if plain {
                return Some((format, table.location.to_string_lossy().into_owned()));
            }
            if let Some(view) = views.get(&(table.database.clone(), table.name.clone())) {
                return Some((String::new(), view.clone()));
            }
            let files = matches!(format.as_str(), "json" | "parquet" | "orc" | "text" | "csv" | "avro" | "xml")
                && (catalog::is_remote(&table.location) || table.location.exists());
            // A view hides `_metadata`; remote reads take `input_file_*()` only.
            if files && !(metadata && catalog::is_remote(&table.location)) {
                other(TaggedSource::Table(table));
            }
            None
        })
        .map_err(ConnectError::Sql)
    }

    fn catalog_table(
        &self,
        database: &str,
        name: &str,
    ) -> Result<Option<catalog::CatalogTable>, ConnectError> {
        Ok(self
            .catalog
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
            .get(database, name)
            .cloned())
    }

    /// One-column result of a function command (`function`, `function_desc`).
    fn function_rows(&self, column: &str, rows: Vec<String>) -> Result<NativeQuery, ConnectError> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            column,
            datafusion::arrow::datatypes::DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(rows)) as datafusion::arrow::array::ArrayRef],
        )?;
        Ok(self.sql.read_batches(schema, vec![vec![batch]])?)
    }

    /// The database a function qualifier names (current one when absent);
    /// it must exist.
    fn function_database(&self, qualifier: &[String]) -> Result<String, ConnectError> {
        let database = match qualifier.last() {
            Some(database) => database.to_ascii_lowercase(),
            None => self.current_database()?,
        };
        if self.catalog_database_row(&database)?.is_none() {
            return Err(catalog::schema_not_found(&database));
        }
        Ok(database)
    }

    /// `CREATE/DROP FUNCTION`, `SHOW FUNCTIONS` and `DESCRIBE FUNCTION` as
    /// Spark's session catalog runs them. Persistent functions live in the
    /// shared catalog, temporary ones in the session; neither can run here
    /// (their JVM classes are not loadable), as calls report.
    async fn run_function_statement(
        &self,
        statement: spark_functions::FunctionStatement,
    ) -> Result<NativeQuery, ConnectError> {
        use spark_functions::{FunctionStatement, ShowScope};
        let poisoned = || ConnectError::UnsupportedPlan("function registry lock is poisoned".into());
        let empty = || -> Result<NativeQuery, ConnectError> {
            Ok(self.sql.read_batches(Arc::new(Schema::empty()), vec![Vec::new()])?)
        };
        match statement {
            FunctionStatement::Create {
                replace,
                temporary: true,
                name,
                class_name,
                ..
            } => {
                let _ = replace;
                let endpoint = jvm_plugin::bridge_endpoint();
                if jvm_plugin::check_bridge(&endpoint).await.is_err() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[CANNOT_LOAD_FUNCTION_CLASS] Cannot load class {class_name} when registering the function `{}`, please make sure it is on the classpath. SQLSTATE: 46103",
                        name.to_ascii_lowercase()
                    )));
                }
                self.temp_functions
                    .lock()
                    .map_err(|_| poisoned())?
                    .insert(name.to_ascii_lowercase(), class_name);
                empty()
            }
            FunctionStatement::Create {
                replace,
                if_not_exists,
                qualifier,
                name,
                class_name,
                resources,
                ..
            } => {
                let database = self.function_database(&qualifier)?;
                let exists = self
                    .catalog
                    .lock()
                    .map_err(|_| poisoned())?
                    .function(&database, &name)
                    .is_some();
                if exists && if_not_exists {
                    return empty();
                }
                if exists && !replace {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `{database}`.`{}` because a routine of that name already exists.",
                        name.to_ascii_lowercase()
                    )));
                }
                self.update_catalog(|catalog| {
                    catalog.put_function(
                        &database,
                        &name,
                        catalog::CatalogFunction {
                            class_name,
                            resources,
                        },
                    )
                })?;
                empty()
            }
            FunctionStatement::Drop {
                temporary: true,
                if_exists,
                name,
                ..
            } => {
                let removed = self
                    .temp_functions
                    .lock()
                    .map_err(|_| poisoned())?
                    .remove(&name.to_ascii_lowercase())
                    .is_some();
                if !removed && !if_exists {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[ROUTINE_NOT_FOUND] The routine `{}` cannot be found. Verify the spelling and correctness of the schema and catalog.",
                        name.to_ascii_lowercase()
                    )));
                }
                empty()
            }
            FunctionStatement::Drop {
                if_exists,
                qualifier,
                name,
                ..
            } => {
                if qualifier.is_empty() && spark_functions::builtin(&name).is_some() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[FORBIDDEN_OPERATION] The operation DROP is not allowed on the FUNCTION: `{}`. SQLSTATE: 42809",
                        name.to_ascii_lowercase()
                    )));
                }
                let database = self.function_database(&qualifier)?;
                let exists = self
                    .catalog
                    .lock()
                    .map_err(|_| poisoned())?
                    .function(&database, &name)
                    .is_some();
                if !exists {
                    if if_exists {
                        return empty();
                    }
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[ROUTINE_NOT_FOUND] The routine `{database}`.`{}` cannot be found. Verify the spelling and correctness of the schema and catalog.",
                        name.to_ascii_lowercase()
                    )));
                }
                self.update_catalog(|catalog| catalog.remove_function(&database, &name).map(|_| ()))?;
                empty()
            }
            FunctionStatement::Show {
                scope,
                database,
                pattern,
            } => {
                let database = self.function_database(database.as_slice())?;
                let filter = |names: Vec<String>| match &pattern {
                    Some(pattern) => catalog::filter_pattern(&names, pattern),
                    None => names,
                };
                let mut rows = Vec::new();
                if scope != ShowScope::User {
                    rows.extend(filter(
                        spark_functions::builtins()
                            .iter()
                            .map(|function| function.name.clone())
                            .collect(),
                    ));
                }
                if scope != ShowScope::System {
                    let persistent = self
                        .catalog
                        .lock()
                        .map_err(|_| poisoned())?
                        .functions_in(&database);
                    rows.extend(
                        filter(persistent)
                            .into_iter()
                            .map(|name| format!("spark_catalog.{database}.{name}")),
                    );
                    let mut temporary = self
                        .temp_functions
                        .lock()
                        .map_err(|_| poisoned())?
                        .keys()
                        .cloned()
                        .collect::<Vec<_>>();
                    if let Ok(names) = self.python_udf_names.read() {
                        temporary.extend(names.iter().map(|name| name.to_ascii_lowercase()));
                    }
                    rows.extend(filter(temporary));
                }
                rows.sort();
                rows.dedup();
                self.function_rows("function", rows)
            }
            FunctionStatement::Describe {
                extended,
                qualifier,
                name,
                position,
            } => {
                let lower = name.to_ascii_lowercase();
                let user_rows = |shown: String, class_name: String| {
                    let mut rows = vec![
                        format!("Function: {shown}"),
                        format!("Class: {class_name}"),
                        "Usage: N/A.".to_owned(),
                    ];
                    if extended {
                        rows.push(format!("Extended Usage:\n    No example/argument for {lower}.\n"));
                    }
                    rows
                };
                if qualifier.is_empty() {
                    if let Some(function) = spark_functions::builtin(&name) {
                        let rows = function
                            .describe
                            .iter()
                            .filter(|row| extended || !row.starts_with("Extended Usage:"))
                            .cloned()
                            .collect();
                        return self.function_rows("function_desc", rows);
                    }
                    let temporary = self
                        .temp_functions
                        .lock()
                        .map_err(|_| poisoned())?
                        .get(&lower)
                        .cloned();
                    if let Some(class_name) = temporary {
                        return self.function_rows("function_desc", user_rows(lower.clone(), class_name));
                    }
                }
                let database = self.function_database(&qualifier)?;
                let persistent = self
                    .catalog
                    .lock()
                    .map_err(|_| poisoned())?
                    .function(&database, &name)
                    .cloned();
                match persistent {
                    Some(function) => self.function_rows(
                        "function_desc",
                        user_rows(format!("spark_catalog.{database}.{lower}"), function.class_name),
                    ),
                    None => Err(ConnectError::UnsupportedPlan(format!(
                        "[UNRESOLVED_ROUTINE] Cannot resolve routine {} on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`{}`]. SQLSTATE: 42883; line 1 pos {position};",
                        qualifier
                            .iter()
                            .chain(std::iter::once(&name))
                            .map(|part| format!("`{part}`"))
                            .collect::<Vec<_>>()
                            .join("."),
                        self.current_database()?
                    ))),
                }
            }
        }
    }

    /// `CREATE TABLE t USING fmt LOCATION 'path'`: an external table over the
    /// existing files, its schema inferred from them (nothing is written).
    async fn create_table_over_location(
        &self,
        create: ManagedCreateTable,
    ) -> Result<NativeQuery, ConnectError> {
        let (database, bare) =
            catalog::parse_table_identifier(&create.name, &self.current_database()?)?;
        if self.catalog_table(&database, &bare)?.is_some() {
            if create.if_not_exists {
                return Ok(self.sql.read_batches(
                    Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                    vec![Vec::new()],
                )?);
            }
            if !create.replace {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `spark_catalog`.`{database}`.`{bare}` because it already exists. SQLSTATE: 42P07"
                )));
            }
        }
        let path = create.options.get("path").cloned().unwrap_or_default();
        let options = create
            .options
            .iter()
            .filter(|(key, _)| !key.eq_ignore_ascii_case("path"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        let fields = if create.columns.is_empty() {
            let query = self
                .read_data_source(&create.format.to_ascii_lowercase(), &path, &options, None)
                .await?;
            query
                .arrow_schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_nullable(true))
                .collect::<datafusion::arrow::datatypes::Fields>()
        } else {
            // Declared columns; partition columns go last, as Spark stores them.
            let (data, partitions): (Vec<_>, Vec<_>) = create.columns.iter().partition(|(name, _)| {
                !create.partition_by.iter().any(|part| part.eq_ignore_ascii_case(name))
            });
            let ddl = data
                .into_iter()
                .chain(partitions)
                .map(|(name, data_type)| format!("{} {data_type}", quote_sql_identifier(name)))
                .collect::<Vec<_>>()
                .join(", ");
            parse_spark_schema(&ddl)?.fields().clone()
        };
        let table = catalog::CatalogTable {
            database,
            name: bare,
            provider: create.format.to_ascii_lowercase(),
            location: std::path::PathBuf::from(path.strip_prefix("file:").unwrap_or(&path)),
            managed: false,
            schema_ddl: schema_fields_to_ddl(&fields)?,
            partition_columns: create.partition_by,
            option_order: create.option_order.clone(),
            options: create.options.into_iter().collect(),
            properties: create.properties.into_iter().collect(),
            bucket_spec: None,
        };
        self.update_catalog(|catalog| catalog.put(table))?;
        self.sync_catalog_tables().await?;
        Ok(self.sql.read_batches(
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            vec![Vec::new()],
        )?)
    }

    /// `CREATE [OR REPLACE] VIEW`: stored in the shared catalog (listed as VIEW).
    async fn create_catalog_view(
        &self,
        name: &str,
        body: &str,
        replace: bool,
    ) -> Result<NativeQuery, ConnectError> {
        let (database, bare) = catalog::parse_table_identifier(name, &self.current_database()?)?;
        if !replace && self.catalog_table(&database, &bare)?.is_some() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `spark_catalog`.`{database}`.`{bare}` because it already exists. SQLSTATE: 42P07"
            )));
        }
        let query = Box::pin(self.run_sql(body)).await?;
        let fields = query
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect::<datafusion::arrow::datatypes::Fields>();
        let table = catalog::CatalogTable {
            database,
            name: bare,
            provider: CATALOG_VIEW_PROVIDER.to_owned(),
            location: std::path::PathBuf::new(),
            managed: false,
            schema_ddl: schema_fields_to_ddl(&fields)?,
            partition_columns: Vec::new(),
            options: [("viewText".to_owned(), body.to_owned())].into_iter().collect(),
            option_order: Vec::new(),
            properties: Default::default(),
            bucket_spec: None,
        };
        self.update_catalog(|catalog| catalog.put(table))?;
        self.sync_catalog_tables().await?;
        Ok(self.sql.read_batches(
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            vec![Vec::new()],
        )?)
    }

    async fn update_table_properties(
        &self,
        table_name: &str,
        update: impl FnOnce(&mut std::collections::BTreeMap<String, String>) -> Result<(), ConnectError>,
    ) -> Result<(), ConnectError> {
        let mut table = self
            .resolve_table_only(table_name, "ALTER TABLE ... SET TBLPROPERTIES")
            .await?;
        update(&mut table.properties)?;
        self.update_catalog(|catalog| catalog.put(table))
    }

    /// Spark SQL catalog commands DataFusion does not know: SHOW TBLPROPERTIES /
    /// CREATE TABLE / PARTITIONS / COLUMNS and ALTER TABLE [UN]SET TBLPROPERTIES.
    async fn try_catalog_sql(&self, query: &str) -> Result<Option<NativeQuery>, ConnectError> {
        let text = query.trim().trim_end_matches(';').trim();
        if let Some(statement) = spark_functions::parse(text) {
            let statement = statement.map_err(ConnectError::UnsupportedPlan)?;
            return self.run_function_statement(statement).await.map(Some);
        }
        let upper = text.to_ascii_uppercase();
        let rest_after = |prefix: &str| -> Option<&str> {
            upper
                .starts_with(prefix)
                .then(|| text[prefix.len()..].trim())
        };
        let table_word = |rest: &str| -> String {
            rest.split(|c: char| c.is_whitespace() || c == '(')
                .next()
                .unwrap_or("")
                .replace('`', "")
        };
        let rows = |columns: &[&str], rows: Vec<Vec<String>>| -> Result<NativeQuery, ConnectError> {
            if columns.is_empty() {
                return Ok(self.sql.read_batches(Arc::new(Schema::empty()), vec![Vec::new()])?);
            }
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|name| Field::new(*name, datafusion::arrow::datatypes::DataType::Utf8, false))
                    .collect::<Vec<_>>(),
            ));
            let arrays = (0..columns.len())
                .map(|index| {
                    Arc::new(StringArray::from(
                        rows.iter().map(|row| row[index].clone()).collect::<Vec<_>>(),
                    )) as datafusion::arrow::array::ArrayRef
                })
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
            Ok(self.sql.read_batches(schema, vec![vec![batch]])?)
        };
        if let Some(rest) = rest_after("DROP VIEW ") {
            let (if_exists, rest) = match rest.get(..10) {
                Some(head) if head.eq_ignore_ascii_case("IF EXISTS ") => (true, rest[10..].trim()),
                _ => (false, rest),
            };
            let name = table_word(rest);
            let (database, bare) = catalog::parse_table_identifier(&name, &self.current_database()?)?;
            let is_view = self
                .catalog_table(&database, &bare)?
                .is_some_and(|table| table.provider == CATALOG_VIEW_PROVIDER);
            if is_view {
                self.update_catalog(|catalog| catalog.remove(&database, &bare))?;
                self.sync_catalog_tables().await?;
                return rows(&[], Vec::new()).map(Some);
            }
            if !if_exists && self.sql.table(&name).await.is_err() {
                return Err(Self::catalog_object_not_found(&bare, Some(&database)));
            }
        }
        if let Some(rest) = rest_after("SHOW TBLPROPERTIES ") {
            let name = table_word(rest);
            let table = self.resolve_table_only(&name, "SHOW TBLPROPERTIES").await?;
            let wanted = rest.find('(').map(|open| {
                parse_sql_properties(rest[open + 1..].trim_end().trim_end_matches(')'))
            });
            let listed = match wanted {
                Some(keys) => keys
                    .into_iter()
                    .map(|(key, _)| {
                        let value = table.properties.get(&key).cloned().unwrap_or_else(|| {
                            format!(
                                "Table {} does not have property: {key}",
                                table.quoted_name().replace('`', "")
                            )
                        });
                        vec![key, value]
                    })
                    .collect(),
                None => visible_table_properties(&table.properties)
                    .into_iter()
                    .map(|(key, value)| vec![key.clone(), value.clone()])
                    .collect(),
            };
            return rows(&["key", "value"], listed).map(Some);
        }
        if let Some(rest) = rest_after("COMMENT ON TABLE ") {
            let name = table_word(rest);
            let after = rest[rest.find(|c: char| c.is_whitespace()).unwrap_or(rest.len())..].trim();
            let Some(value) = after
                .get(..2)
                .filter(|is| is.eq_ignore_ascii_case("IS"))
                .map(|_| after[2..].trim())
            else {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input. SQLSTATE: 42601"
                )));
            };
            let comment = (!value.eq_ignore_ascii_case("NULL"))
                .then(|| value.trim_matches(['\'', '"']).replace("''", "'"));
            self.update_table_properties(&name, |properties| {
                match comment {
                    Some(comment) => {
                        properties.insert(TABLE_COMMENT_PROPERTY.into(), comment);
                    }
                    None => {
                        properties.remove(TABLE_COMMENT_PROPERTY);
                    }
                }
                Ok(())
            })
            .await?;
            return rows(&[], Vec::new()).map(Some);
        }
        if let Some(rest) = rest_after("TRUNCATE TABLE ") {
            let name = table_word(rest);
            if let Ok(table) = self.resolve_table_only(&name, "TRUNCATE TABLE").await {
                if table.location.is_dir() {
                    let io = |error: std::io::Error| {
                        ConnectError::UnsupportedPlan(format!(
                            "could not truncate {}: {error}",
                            table.location.display()
                        ))
                    };
                    std::fs::remove_dir_all(&table.location).map_err(io)?;
                    std::fs::create_dir_all(&table.location).map_err(io)?;
                }
                self.update_catalog(|catalog| {
                    catalog.touch();
                    Ok(())
                })?;
                return rows(&[], Vec::new()).map(Some);
            }
        }
        if let Some(rest) = rest_after("ALTER VIEW ") {
            // `ALTER VIEW v AS query` replaces the view's query.
            let upper_rest = rest.to_ascii_uppercase();
            if let Some(at) = upper_rest.find(" AS ") {
                let name = rest[..at].trim();
                let body = rest[at + 4..].trim();
                let is_temp = self
                    .temp_views
                    .lock()
                    .map_err(|_| ConnectError::UnsupportedPlan("temp view lock is poisoned".into()))?
                    .contains(&name.replace('`', "").to_lowercase());
                let kind = if is_temp { "TEMPORARY VIEW" } else { "VIEW" };
                Box::pin(self.run_sql(&format!("CREATE OR REPLACE {kind} {name} AS {body}"))).await?;
                return rows(&[], Vec::new()).map(Some);
            }
        }
        if let Some(rest) = rest_after("SHOW CREATE TABLE ") {
            let name = table_word(rest);
            let table = self.resolve_table_only(&name, "SHOW CREATE TABLE").await?;
            let schema = parse_spark_schema(&table.schema_ddl)?;
            let statement = catalog::show_create_table(&table, &schema, &spark_type_name);
            return rows(&["createtab_stmt"], vec![vec![statement]]).map(Some);
        }
        if let Some(rest) = rest_after("SHOW PARTITIONS ") {
            let name = table_word(rest);
            let table = self.resolve_table_only(&name, "SHOW PARTITIONS").await?;
            if table.partition_columns.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] The partition command is invalid. Table {} is not partitioned.",
                    table.quoted_name()
                )));
            }
            let names = catalog::partition_names(&table)?;
            return rows(&["partition"], names.into_iter().map(|n| vec![n]).collect()).map(Some);
        }
        let columns_rest = rest_after("SHOW COLUMNS IN ").or_else(|| rest_after("SHOW COLUMNS FROM "));
        if let Some(rest) = columns_rest {
            let mut words = rest.split_whitespace();
            let mut name = words.next().unwrap_or("").replace('`', "");
            if let (Some(kw), Some(db)) = (words.next(), words.next()) {
                if kw.eq_ignore_ascii_case("IN") || kw.eq_ignore_ascii_case("FROM") {
                    name = format!("{}.{name}", db.replace('`', ""));
                }
            }
            let names = self.sql.table(&name).await.map(|q| q.column_names());
            let names = match names {
                Ok(names) => names,
                Err(_) => return Err(Self::catalog_object_not_found(&name, None)),
            };
            return rows(&["col_name"], names.into_iter().map(|n| vec![n]).collect()).map(Some);
        }
        if let Some(rest) = rest_after("ALTER TABLE ") {
            let name = table_word(rest);
            let rest_upper = rest.to_ascii_uppercase();
            let clause = |keyword: &str| {
                rest_upper.find(keyword).map(|at| {
                    let tail = &rest[at + keyword.len()..];
                    let open = tail.find('(').map_or(0, |i| i + 1);
                    tail[open..].trim_end().trim_end_matches(')').to_owned()
                })
            };
            if let Some(clause) = clause("UNSET TBLPROPERTIES") {
                let keys = parse_sql_properties(&clause);
                self.update_table_properties(&name, |properties| {
                    for (key, _) in keys {
                        properties.remove(&key);
                    }
                    Ok(())
                })
                .await?;
                return rows(&[], Vec::new()).map(Some);
            }
            if let Some(clause) = clause("SET TBLPROPERTIES") {
                let pairs = parse_sql_properties(&clause);
                self.update_table_properties(&name, |properties| {
                    properties.extend(pairs);
                    Ok(())
                })
                .await?;
                return rows(&[], Vec::new()).map(Some);
            }
            let after_name = rest[rest.find(|c: char| c.is_whitespace()).unwrap_or(rest.len())..]
                .trim_start();
            let after_upper = after_name.to_ascii_uppercase();
            if after_upper.starts_with("RENAME COLUMN ") {
                let table = self.resolve_table_only(&name, "ALTER TABLE ... RENAME COLUMN").await?;
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table {} does not support RENAME COLUMN. Please check the current catalog and namespace to make sure the qualified table name is expected, and also check the catalog implementation which is configured by \"spark.sql.catalog\". SQLSTATE: 0A000",
                    table.quoted_name()
                )));
            }
            if let Some(clause) = clause("ADD COLUMNS") {
                let mut table = self.resolve_table_only(&name, "ALTER TABLE ... ADD COLUMNS").await?;
                let current = parse_spark_schema(&table.schema_ddl)?;
                let added = parse_spark_schema(&clause)?;
                for field in added.fields() {
                    if current
                        .fields()
                        .iter()
                        .any(|f| f.name().eq_ignore_ascii_case(field.name()))
                    {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[COLUMN_ALREADY_EXISTS] The column `{}` already exists. Choose another name or rename the existing column. SQLSTATE: 42711",
                            field.name()
                        )));
                    }
                }
                // New data columns go before the partition columns.
                let is_partition = |f: &datafusion::arrow::datatypes::FieldRef| {
                    table
                        .partition_columns
                        .iter()
                        .any(|p| p.eq_ignore_ascii_case(f.name()))
                };
                let fields = current
                    .fields()
                    .iter()
                    .filter(|f| !is_partition(f))
                    .chain(added.fields().iter())
                    .chain(current.fields().iter().filter(|f| is_partition(f)))
                    .cloned()
                    .collect::<datafusion::arrow::datatypes::Fields>();
                table.schema_ddl = schema_fields_to_ddl(&fields)?;
                self.update_catalog(|catalog| catalog.put(table))?;
                return rows(&[], Vec::new()).map(Some);
            }
            let column_change = ["ALTER COLUMN ", "CHANGE COLUMN ", "ALTER ", "CHANGE "]
                .into_iter()
                .find(|prefix| after_upper.starts_with(prefix));
            if let Some(prefix) = column_change {
                let is_change = prefix.starts_with("CHANGE");
                let (body, comment) = split_ddl_comment(after_name[prefix.len()..].trim());
                let words = body.split_whitespace().collect::<Vec<_>>();
                let unquote = |word: &str| word.trim_matches('`').replace("``", "`");
                let Some(column) = words.first().map(|word| unquote(word)) else {
                    return Err(ConnectError::UnsupportedPlan(
                        "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input. SQLSTATE: 42601".into(),
                    ));
                };
                // ALTER c TYPE t | CHANGE c TYPE t | CHANGE c c2 t
                let (new_name, new_type) = match &words[1..] {
                    [] => (None, None),
                    [kw, ty @ ..] if kw.eq_ignore_ascii_case("TYPE") => (None, Some(ty.join(" "))),
                    [name, ty @ ..] if is_change && !ty.is_empty() => {
                        (Some(unquote(name)), Some(ty.join(" ")))
                    }
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[PARSE_SYNTAX_ERROR] Syntax error at or near '{}'. SQLSTATE: 42601",
                            words[1]
                        )));
                    }
                };
                let mut table = self.resolve_table_only(&name, "ALTER TABLE ... ALTER COLUMN").await?;
                let schema = parse_spark_schema(&table.schema_ddl)?;
                let Some(field) = schema
                    .fields()
                    .iter()
                    .find(|field| field.name().eq_ignore_ascii_case(&column))
                else {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[COLUMN_NOT_FOUND] The column `{column}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config \"spark.sql.caseSensitive\". SQLSTATE: 42703"
                    )));
                };
                if let Some(new_type) = &new_type {
                    let target = parse_spark_ddl_type(new_type)?;
                    let new_name = new_name.clone().unwrap_or_else(|| field.name().clone());
                    if &target != field.data_type() || !new_name.eq_ignore_ascii_case(field.name()) {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[NOT_SUPPORTED_CHANGE_COLUMN] ALTER TABLE ALTER/CHANGE COLUMN is not supported for changing {}'s column `{}` with type \"{}\" to `{new_name}` with type \"{}\". SQLSTATE: 0A000; line 1 pos 0",
                            table.quoted_name(),
                            field.name(),
                            spark_simple_string(field.data_type())?.to_ascii_uppercase(),
                            spark_simple_string(&target)?.to_ascii_uppercase(),
                        )));
                    }
                }
                if comment.is_some() {
                    let fields = schema
                        .fields()
                        .iter()
                        .map(|f| {
                            if f.name().eq_ignore_ascii_case(&column) {
                                Arc::new(with_field_comment(f.as_ref().clone(), comment.as_deref()))
                            } else {
                                Arc::clone(f)
                            }
                        })
                        .collect::<datafusion::arrow::datatypes::Fields>();
                    table.schema_ddl = schema_fields_to_ddl(&fields)?;
                    self.update_catalog(|catalog| catalog.put(table))?;
                }
                return rows(&[], Vec::new()).map(Some);
            }
            let partition_op = if after_upper.starts_with("DROP ") {
                Some(false)
            } else if after_upper.starts_with("ADD ") && after_upper.contains("PARTITION") {
                Some(true)
            } else {
                None
            };
            if let Some(add) = partition_op {
                let table = self.resolve_table_only(&name, "ALTER TABLE ... PARTITION").await?;
                let tolerant = after_upper.contains(if add { "IF NOT EXISTS" } else { "IF EXISTS" });
                let mut dirs = Vec::new();
                let mut rest = after_name;
                while let Some(open) = rest.find('(') {
                    let close = rest[open..].find(')').map_or(rest.len(), |i| open + i);
                    let spec = parse_sql_properties(&rest[open + 1..close]);
                    rest = &rest[(close + 1).min(rest.len())..];
                    let mut dir = table.location.clone();
                    for (column, value) in &spec {
                        if !table.partition_columns.iter().any(|p| p.eq_ignore_ascii_case(column)) {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (`{column}` = {value}) cannot be found in table `{}`.`{}`.",
                                table.database, table.name
                            )));
                        }
                        dir = dir.join(format!(
                            "{column}={}",
                            engine_sql::spark_escape_path_name(value)
                        ));
                    }
                    let shown = spec
                        .iter()
                        .map(|(column, value)| format!("`{column}` = {value}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    dirs.push((dir, shown));
                }
                for (dir, shown) in dirs {
                    if !dir.starts_with(&table.location) || dir == table.location {
                        continue;
                    }
                    let io = |error: std::io::Error| {
                        ConnectError::UnsupportedPlan(format!("{}: {error}", dir.display()))
                    };
                    if add {
                        std::fs::create_dir_all(&dir).map_err(io)?;
                    } else if dir.is_dir() {
                        std::fs::remove_dir_all(&dir).map_err(io)?;
                    } else if !tolerant {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[PARTITIONS_NOT_FOUND] The partition(s) PARTITION ({shown}) cannot be found in table `{}`.`{}`.\nVerify the partition specification and table name.\nTo tolerate the error on drop use ALTER TABLE … DROP IF EXISTS PARTITION. SQLSTATE: 428FT",
                            table.database, table.name
                        )));
                    }
                }
                self.update_catalog(|catalog| {
                    catalog.touch();
                    Ok(())
                })?;
                return rows(&[], Vec::new()).map(Some);
            }
            if after_upper.starts_with("RENAME TO ") {
                let mut table = self.resolve_table_only(&name, "ALTER TABLE ... RENAME TO").await?;
                let target = after_name["RENAME TO ".len()..].trim().replace('`', "");
                let (database, new_name) =
                    catalog::parse_table_identifier(&target, &table.database)?;
                if self.catalog_table(&database, &new_name)?.is_some() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot rename {} to `spark_catalog`.`{database}`.`{new_name}` because it already exists. Choose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects. SQLSTATE: 42P07",
                        table.quoted_name()
                    )));
                }
                let (old_database, old_name) = (table.database.clone(), table.name.clone());
                if table.managed {
                    let location = self.update_catalog(|catalog| {
                        Ok(catalog.default_table_path(&database, &new_name))
                    })?;
                    if table.location.exists() {
                        std::fs::rename(&table.location, &location).map_err(|error| {
                            ConnectError::UnsupportedPlan(format!(
                                "could not move table data to {}: {error}",
                                location.display()
                            ))
                        })?;
                    }
                    table.location = location;
                }
                table.database = database;
                table.name = new_name;
                self.update_catalog(|catalog| {
                    catalog.remove(&old_database, &old_name)?;
                    catalog.put(table)
                })?;
                return rows(&[], Vec::new()).map(Some);
            }
        }
        Ok(None)
    }

    fn update_catalog<T>(
        &self,
        update: impl FnOnce(&mut catalog::SessionCatalog) -> Result<T, ConnectError>,
    ) -> Result<T, ConnectError> {
        let mut catalog = self
            .catalog
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?;
        update(&mut catalog)
    }

    /// Spark rejeita sobrescrever uma tabela lida pela própria consulta
    /// (`UNSUPPORTED_OVERWRITE.TABLE`); sem isso os dados seriam apagados antes da leitura.
    fn ensure_not_reading_table(
        query: &NativeQuery,
        table: &catalog::CatalogTable,
    ) -> Result<(), ConnectError> {
        use datafusion::common::tree_node::TreeNode;
        use datafusion::logical_expr::LogicalPlan;
        let location = table.location.to_string_lossy().into_owned();
        let reads_target = query.logical_plan().exists(|node| {
            let LogicalPlan::TableScan(scan) = node else {
                return Ok(false);
            };
            let by_name = scan.table_name.table() == table.name
                && match scan.table_name.schema() {
                    Some(schema) => schema == table.database,
                    None => table.database == catalog::DEFAULT_DATABASE,
                };
            // Views são expandidas no plano: compara também os arquivos lidos.
            let by_files = datafusion::datasource::source_as_provider(&scan.source)
                .ok()
                .and_then(|provider| {
                    provider
                        .downcast_ref::<datafusion::datasource::listing::ListingTable>()
                        .map(|listing| {
                            listing.table_paths().iter().any(|url| {
                                let path = url.prefix().to_string();
                                let path = format!("/{}", path.trim_start_matches('/'));
                                path.trim_end_matches('/') == location.trim_end_matches('/')
                                    || path.starts_with(&format!(
                                        "{}/",
                                        location.trim_end_matches('/')
                                    ))
                            })
                        })
                })
                .unwrap_or(false);
            Ok(by_name || by_files)
        })?;
        if reads_target {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[UNSUPPORTED_OVERWRITE.TABLE] Can't overwrite the target that is also being read from. The target table is {}.",
                table.quoted_name()
            )));
        }
        Ok(())
    }

    async fn save_as_table(
        &self,
        write: &proto::WriteOperation,
        mode: proto::write_operation::SaveMode,
        database: &str,
        name: &str,
    ) -> Result<(), ConnectError> {
        let write_options = option_map(&write.options);
        use proto::write_operation::SaveMode;

        let (database_exists, default_location) = {
            let catalog = self
                .catalog
                .lock()
                .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?;
            (
                catalog.database_exists(database),
                catalog.default_table_path(database, name),
            )
        };
        if !database_exists {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[SCHEMA_NOT_FOUND] The schema `spark_catalog`.`{database}` cannot be found. Verify the spelling and correctness of the schema and catalog."
            )));
        }
        // spark.sql.sources.default
        let source = write
            .source
            .as_deref()
            .unwrap_or("parquet")
            .to_ascii_lowercase();
        if !["parquet", "csv", "json", "text", "orc"].contains(&source.as_str()) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "native table writer supports parquet, csv, json, text and orc; got {source:?}"
            )));
        }
        let explicit_location = write_options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("path"))
            .map(|(_, value)| {
                let path = PathBuf::from(value.strip_prefix("file://").unwrap_or(value));
                if path.is_absolute() || catalog::is_remote(&path) {
                    path
                } else {
                    std::env::current_dir().unwrap_or_default().join(path)
                }
            });
        let table_name = format!("{database}.{name}");
        let input = write.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
        })?;
        let existing = self.catalog_table(database, name)?;

        if let Some(existing) = &existing {
            match mode {
                SaveMode::Ignore => return Ok(()),
                SaveMode::ErrorIfExists | SaveMode::Unspecified => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view {} because it already exists. Choose a different name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate pre-existing objects.",
                        existing.quoted_name()
                    )));
                }
                SaveMode::Append => {
                    if existing.provider != source {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[_LEGACY_ERROR_TEMP_1159] The format of the existing table {table_name} is `{}`. It doesn't match the specified format `{}`.",
                            file_format_class(&existing.provider),
                            file_format_class(&source)
                        )));
                    }
                    if let Some(location) = &explicit_location {
                        if location != &existing.location {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "[_LEGACY_ERROR_TEMP_1160] The location of the existing table `{database}`.`{name}` is `file:{}`. It doesn't match the specified location `file:{}`.",
                                existing.location.display(),
                                location.display()
                            )));
                        }
                    }
                    let query = self.plan_relation(input).await?;
                    let input_schema = query.arrow_schema();
                    let target = parse_spark_schema(&existing.schema_ddl)?;
                    if input_schema.fields().len() != target.fields().len() {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[_LEGACY_ERROR_TEMP_1161] The column number of the existing table {table_name} ({}) doesn't match the data schema ({}).",
                            catalog_string(target.fields())?,
                            catalog_string(input_schema.fields())?
                        )));
                    }
                    for field in target.fields() {
                        if !input_schema
                            .fields()
                            .iter()
                            .any(|input| input.name().eq_ignore_ascii_case(field.name()))
                        {
                            let inputs = input_schema
                                .fields()
                                .iter()
                                .map(|field| field.name().as_str())
                                .collect::<Vec<_>>()
                                .join(", ");
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "[_LEGACY_ERROR_TEMP_1162] Cannot resolve '{}' given input columns: [{inputs}].",
                                field.name()
                            )));
                        }
                    }
                    let specified = normalize_partition_columns(
                        &table_name,
                        target.fields(),
                        &write.partitioning_columns,
                    )?;
                    if specified != existing.partition_columns {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[_LEGACY_ERROR_TEMP_1163] Specified partitioning does not match that of the existing table {table_name}. Specified partition columns: [{}]. Existing partition columns: [{}].",
                            specified.join(", "),
                            existing.partition_columns.join(", ")
                        )));
                    }
                    let specified = normalize_bucket_spec(
                        &table_name,
                        target.fields(),
                        requested_bucket_spec(write)?,
                    )?;
                    if specified != existing.bucket_spec {
                        let describe = |spec: &Option<catalog::BucketSpec>| {
                            spec.as_ref()
                                .map_or_else(|| "not bucketed".to_owned(), ToString::to_string)
                        };
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[_LEGACY_ERROR_TEMP_1164] Specified bucketing does not match that of the existing table {table_name}. Specified bucketing: {}. Existing bucketing: {}.",
                            describe(&specified),
                            describe(&existing.bucket_spec)
                        )));
                    }
                    return self
                        .append_to_catalog_table(existing, &query, true, false)
                        .await;
                }
                SaveMode::Overwrite => {}
            }
        }

        let query = self.plan_relation(input).await?;
        let input_schema = query.arrow_schema();
        let partition_columns = normalize_partition_columns(
            &table_name,
            input_schema.fields(),
            &write.partitioning_columns,
        )?;
        if !partition_columns.is_empty() && partition_columns.len() == input_schema.fields().len() {
            return Err(ConnectError::UnsupportedPlan(
                "[ALL_PARTITION_COLUMNS_NOT_ALLOWED] Cannot use all columns for partition columns."
                    .into(),
            ));
        }
        let bucket_spec = normalize_bucket_spec(
            &table_name,
            input_schema.fields(),
            requested_bucket_spec(write)?,
        )?;
        if let Some(spec) = &bucket_spec {
            let partitions = partition_columns.join(", ");
            if let Some(column) = spec
                .bucket_columns
                .iter()
                .find(|column| partition_columns.contains(column))
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[_LEGACY_ERROR_TEMP_1166] Bucketing column '{column}' should not be part of partition columns '{partitions}'."
                )));
            }
            if let Some(column) = spec
                .sort_columns
                .iter()
                .find(|column| partition_columns.contains(column))
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[_LEGACY_ERROR_TEMP_1167] Bucket sorting column '{column}' should not be part of partition columns '{partitions}'."
                )));
            }
        }
        if let Some(existing) = &existing {
            // Overwrite: DROP TABLE seguido de CTAS; gerenciada apaga os dados.
            Self::ensure_not_reading_table(&query, existing)?;
            self.update_catalog(|catalog| catalog.remove(database, name))?;
            if existing.managed && existing.location.exists() {
                std::fs::remove_dir_all(&existing.location).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not drop managed table data at {}: {error}",
                        existing.location.display()
                    ))
                })?;
            }
        }
        let managed = explicit_location.is_none();
        let location = explicit_location.unwrap_or(default_location);
        let remote = catalog::is_remote(&location);
        let non_empty = if remote {
            // Any readable object under the prefix counts as existing data.
            self.read_data_source(&source, &location.to_string_lossy(), &HashMap::new(), None)
                .await
                .is_ok()
        } else {
            location.is_dir()
                && std::fs::read_dir(&location).is_ok_and(|mut entries| entries.next().is_some())
        };
        let shown = if remote {
            location.display().to_string()
        } else {
            format!("file:{}", location.display())
        };
        if managed && non_empty {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[LOCATION_ALREADY_EXISTS] Cannot name the managed table as `spark_catalog`.`{database}`.`{name}`, as its associated location '{shown}' already exists. Please pick a different table name, or remove the existing location first."
            )));
        }
        if !managed && non_empty && matches!(mode, SaveMode::ErrorIfExists | SaveMode::Ignore) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[_LEGACY_ERROR_TEMP_1241] CREATE-TABLE-AS-SELECT cannot create table with location to a non-empty directory {shown}. To allow overwriting the existing non-empty directory, set 'spark.sql.legacy.allowNonEmptyLocationInCTAS' to true."
            )));
        }
        let options = write_options
            .iter()
            .filter(|(key, _)| !key.eq_ignore_ascii_case("path"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<_, _>>();
        if bucket_spec.is_none() {
            self.execute_write_operation(&proto::WriteOperation {
                input: write.input.clone(),
                source: Some(source.clone()),
                save_type: Some(proto::write_operation::SaveType::Path(
                    location.to_string_lossy().into_owned(),
                )),
                mode: SaveMode::Overwrite as i32,
                partitioning_columns: partition_columns.clone(),
                options: ordered_options(&options),
                ..Default::default()
            })
            .await?;
        }
        // Schema da tabela: colunas de dados e depois as de partição, todas nullable.
        let mut fields = input_schema
            .fields()
            .iter()
            .filter(|field| !partition_columns.contains(field.name()))
            .cloned()
            .collect::<Vec<_>>();
        for column in &partition_columns {
            fields.push(Arc::new(input_schema.field_with_name(column)?.clone()));
        }
        // Spark's `schema.asNullable`, nested fields included.
        let fields = fields
            .into_iter()
            .map(|field| engine_sql::as_nullable_field(&field))
            .collect::<datafusion::arrow::datatypes::Fields>();
        let table = catalog::CatalogTable {
            database: database.to_owned(),
            name: name.to_owned(),
            provider: source,
            location,
            managed,
            schema_ddl: schema_fields_to_ddl(&fields)?,
            partition_columns,
            options: options.into_iter().collect(),
            option_order: write.options.pairs().into_iter().map(|(key, _)| key).collect(),
            properties: Default::default(),
            bucket_spec,
        };
        if table.bucket_spec.is_some() {
            let batches = collect_memory_table_partitions(&query)
                .await?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            self.write_bucketed_files(&table, input_schema, batches, true)
                .await?;
        }
        self.update_catalog(|catalog| catalog.put(table))
    }

    /// SQL `INSERT INTO|OVERWRITE [TABLE] t <query>` into a table of the
    /// session catalog, which is registered as a read-only view: runs the
    /// query through `insertInto`. Column lists and PARTITION clauses are
    /// left to the SQL engine.
    async fn try_insert_into_catalog_table(&self, sql: &str) -> Result<bool, ConnectError> {
        use proto::write_operation::SaveMode;
        use datafusion::sql::sqlparser::ast::{Statement, TableObject};
        use datafusion::sql::sqlparser::dialect::HiveDialect;
        use datafusion::sql::sqlparser::parser::Parser;
        if !sql
            .trim_start()
            .get(..6)
            .is_some_and(|w| w.eq_ignore_ascii_case("INSERT"))
        {
            return Ok(false);
        }
        let Ok(statements) = Parser::parse_sql(&HiveDialect {}, sql) else {
            return Ok(false);
        };
        let [Statement::Insert(insert)] = statements.as_slice() else {
            return Ok(false);
        };
        let (TableObject::TableName(table), Some(source)) = (&insert.table, &insert.source) else {
            return Ok(false);
        };
        let column_list = insert
            .columns
            .iter()
            .map(|column| column.to_string().replace('`', ""))
            .collect::<Vec<_>>();
        // `PARTITION (p = 'x')`: static values follow the data columns, as
        // Spark's positional insert; a bare `PARTITION (p)` is dynamic.
        let static_partitions = insert
            .partitioned
            .iter()
            .flatten()
            .filter_map(|expr| match expr {
                datafusion::sql::sqlparser::ast::Expr::BinaryOp { left, op, right }
                    if *op == datafusion::sql::sqlparser::ast::BinaryOperator::Eq =>
                {
                    Some(format!("{right} AS {left}"))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let source_sql = if !column_list.is_empty() {
            // `INSERT INTO t (cols)`: other columns take their DEFAULT, else NULL.
            let (db, bare) =
                catalog::parse_table_identifier(&table.to_string(), &self.current_database()?)?;
            let Some(target) = self.catalog_table(&db, &bare)? else {
                return Ok(false);
            };
            let schema = parse_spark_schema(&target.schema_ddl)?;
            let aliases = (0..column_list.len())
                .map(|i| format!("__c{i}"))
                .collect::<Vec<_>>();
            let mut select = Vec::new();
            for field in schema.fields() {
                let position = column_list
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(field.name()));
                let static_value = static_partitions.iter().any(|p| {
                    p.rsplit(" AS ")
                        .next()
                        .is_some_and(|n| n.trim_matches('`').eq_ignore_ascii_case(field.name()))
                });
                if static_value {
                    continue;
                }
                let expr = match position {
                    Some(i) => aliases[i].clone(),
                    None => target
                        .properties
                        .get(&format!("{COLUMN_DEFAULT_PREFIX}{}", field.name().to_lowercase()))
                        .cloned()
                        .unwrap_or_else(|| "NULL".into()),
                };
                select.push(format!("{expr} AS {}", quote_sql_identifier(field.name())));
            }
            select.extend(static_partitions.iter().cloned());
            format!(
                "SELECT {} FROM ({source}) AS __spark_insert_source({})",
                select.join(", "),
                aliases.join(", ")
            )
        } else if static_partitions.is_empty() {
            source.to_string()
        } else {
            format!(
                "SELECT *, {} FROM ({source}) AS __spark_insert_source",
                static_partitions.join(", ")
            )
        };
        let table_name = table.to_string();
        let (database, name) =
            catalog::parse_table_identifier(&table_name, &self.current_database()?)?;
        let is_temp_view = self
            .temp_views
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("temp view lock is poisoned".into()))?
            .contains(&name.to_lowercase());
        if is_temp_view || self.catalog_table(&database, &name)?.is_none() {
            return Ok(false);
        }
        let write = proto::WriteOperation {
            input: Some(proto::Relation {
                common: None,
                rel_type: Some(proto::relation::RelType::Sql(proto::Sql {
                    query: source_sql,
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        let static_values = insert
            .partitioned
            .iter()
            .flatten()
            .filter_map(|expr| match expr {
                datafusion::sql::sqlparser::ast::Expr::BinaryOp { left, op, right }
                    if *op == datafusion::sql::sqlparser::ast::BinaryOperator::Eq =>
                {
                    Some((
                        left.to_string().trim_matches('`').to_owned(),
                        right.to_string().trim_matches(['\'', '"']).to_owned(),
                    ))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let mode = if insert.overwrite && !static_values.is_empty() {
            // Static `PARTITION (p = v)`: only that partition is replaced.
            let table = self.catalog_table(&database, &name)?.expect("checked above");
            let mut dir = table.location.clone();
            for column in &table.partition_columns {
                let Some((_, value)) = static_values
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(column))
                else {
                    break;
                };
                dir = dir.join(format!(
                    "{column}={}",
                    engine_sql::spark_escape_path_name(value)
                ));
            }
            if dir != table.location && dir.starts_with(&table.location) && dir.is_dir() {
                std::fs::remove_dir_all(&dir).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not overwrite partition {}: {error}",
                        dir.display()
                    ))
                })?;
            }
            SaveMode::Append
        } else if insert.overwrite {
            SaveMode::Overwrite
        } else {
            SaveMode::Append
        };
        self.insert_into(&write, mode, &table_name).await?;
        Ok(true)
    }

    async fn insert_into(
        &self,
        write: &proto::WriteOperation,
        mode: proto::write_operation::SaveMode,
        table_name: &str,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;

        let input = write.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
        })?;
        let (database, name) =
            catalog::parse_table_identifier(table_name, &self.current_database()?)?;
        let unqualified = !table_name.contains('.');
        let registered_by_catalog = self
            .catalog_registered
            .lock()
            .map_err(|_| ConnectError::UnsupportedPlan("catalog lock is poisoned".into()))?
            .1
            .contains(&name);
        // Views temporárias e tabelas de sessão resolvem antes do catálogo.
        if unqualified && !registered_by_catalog {
            if let Ok(session_table) = self.sql.table(table_name).await {
                let query = self.plan_relation(input).await?;
                let target = session_table.arrow_schema();
                let partitions = collect_memory_table_partitions(&query).await?;
                let partitions = conform_to_table_schema(
                    &format!("`{table_name}`"),
                    &query.arrow_schema(),
                    partitions,
                    &target,
                    false,
                )?;
                let batch_mode = if mode == SaveMode::Overwrite {
                    NativeBatchWriteMode::Overwrite
                } else {
                    NativeBatchWriteMode::Append
                };
                self.sql
                    .write_table_batches(table_name, target, partitions, batch_mode)
                    .await?;
                return Ok(());
            }
        }
        let Some(table) = self.catalog_table(&database, &name)? else {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[TABLE_OR_VIEW_NOT_FOUND] The table or view {} cannot be found. Verify the spelling and correctness of the schema and catalog.",
                quote_name_parts(table_name)
            )));
        };
        let query = self.plan_relation(input).await?;
        self.append_to_catalog_table(&table, &query, false, mode == SaveMode::Overwrite)
            .await
    }

    /// Acrescenta (ou sobrescreve) os dados de uma tabela do catálogo aplicando
    /// a resolução de colunas e os casts ANSI de store assignment.
    async fn append_to_catalog_table(
        &self,
        table: &catalog::CatalogTable,
        query: &NativeQuery,
        by_name: bool,
        overwrite: bool,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;

        if overwrite {
            Self::ensure_not_reading_table(query, table)?;
        }
        let target = parse_spark_schema(&table.schema_ddl)?;
        let partitions = collect_memory_table_partitions(query).await?;
        let partitions = conform_to_table_schema(
            &table.quoted_name(),
            &query.arrow_schema(),
            partitions,
            &target,
            by_name,
        )?;
        let batches = partitions.into_iter().flatten().collect::<Vec<_>>();
        if table.bucket_spec.is_some() {
            self.write_bucketed_files(table, target, batches, overwrite)
                .await?;
            return self.update_catalog(|catalog| {
                catalog.touch();
                Ok(())
            });
        }
        let relation = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::LocalRelation(
                proto::LocalRelation {
                    data: Some(encode_batches(&target, &batches)?),
                    schema: None,
                },
            )),
        };
        // An object-store location always appends: no local directory to test
        // (treating it as absent overwrote the existing data).
        let exists = catalog::is_remote(&table.location) || table.location.exists();
        self.execute_write_operation(&proto::WriteOperation {
            input: Some(relation),
            source: Some(table.provider.clone()),
            save_type: Some(proto::write_operation::SaveType::Path(
                table.location.to_string_lossy().into_owned(),
            )),
            mode: if overwrite || !exists {
                SaveMode::Overwrite
            } else {
                SaveMode::Append
            } as i32,
            partitioning_columns: table.partition_columns.clone(),
            options: ordered_options(&table.options.clone().into_iter().collect::<HashMap<_, _>>()),
            ..Default::default()
        })
        .await?;
        self.update_catalog(|catalog| {
            catalog.touch();
            Ok(())
        })
    }

    /// Grava uma tabela com `bucketBy` como o `FileFormatWriter` do Spark: um arquivo
    /// por bucket (e partição), bucket = `pmod(murmur3(colunas, 42), n)`, linhas
    /// ordenadas pelas colunas de `sortBy` e o id no nome (`_00003`).
    async fn write_bucketed_files(
        &self,
        table: &catalog::CatalogTable,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        overwrite: bool,
    ) -> Result<(), ConnectError> {
        use datafusion::arrow::compute::{SortColumn, concat_batches, lexsort_to_indices, take};

        let spec = table
            .bucket_spec
            .as_ref()
            .expect("write_bucketed_files requires a bucketed table");
        // ponytail: junta tudo em memória; escrita por streaming se tabelas grandes importarem.
        let batch = concat_batches(&schema, &batches)?;
        let bucket_indices = spec
            .bucket_columns
            .iter()
            .map(|column| schema.index_of(column))
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows = std::collections::BTreeMap::<usize, Vec<u32>>::new();
        for row in 0..batch.num_rows() {
            let mut hash = 42_i32;
            for index in &bucket_indices {
                let value = ScalarValue::try_from_array(batch.column(*index), row)
                    .map_err(ConnectError::Sql)?;
                hash = spark_murmur3_hash(&value, hash)?;
            }
            let bucket = (hash as i64).rem_euclid(spec.num_buckets as i64) as usize;
            rows.entry(bucket).or_default().push(row as u32);
        }
        if overwrite {
            catalog::remove_dir_if_exists(&table.location)?;
        }
        let io_error = |path: &std::path::Path, error: std::io::Error| {
            ConnectError::UnsupportedPlan(format!(
                "bucketed write failed at {}: {error}",
                path.display()
            ))
        };
        std::fs::create_dir_all(&table.location)
            .map_err(|error| io_error(&table.location, error))?;
        let staging = table.location.with_file_name(format!(
            ".{}-bucket-staging-{}",
            table.name,
            uuid::Uuid::new_v4()
        ));
        let job = uuid::Uuid::new_v4();
        let result = async {
            let mut file_index = 0_usize;
            for (bucket, selected) in rows {
                let indices = UInt32Array::from(selected);
                let columns = batch
                    .columns()
                    .iter()
                    .map(|column| take(column.as_ref(), &indices, None))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut part = RecordBatch::try_new(Arc::clone(&schema), columns)?;
                if !spec.sort_columns.is_empty() {
                    let keys = spec
                        .sort_columns
                        .iter()
                        .map(|column| {
                            Ok(SortColumn {
                                values: Arc::clone(part.column(schema.index_of(column)?)),
                                options: None,
                            })
                        })
                        .collect::<Result<Vec<_>, ConnectError>>()?;
                    let order = lexsort_to_indices(&keys, None)?;
                    let columns = part
                        .columns()
                        .iter()
                        .map(|column| take(column.as_ref(), &order, None))
                        .collect::<Result<Vec<_>, _>>()?;
                    part = RecordBatch::try_new(Arc::clone(&schema), columns)?;
                }
                let directory = staging.join(bucket.to_string());
                Box::pin(
                    self.execute_write_operation(&proto::WriteOperation {
                        input: Some(proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::LocalRelation(
                                proto::LocalRelation {
                                    data: Some(encode_batches(&schema, &[part])?),
                                    schema: None,
                                },
                            )),
                        }),
                        source: Some(table.provider.clone()),
                        save_type: Some(proto::write_operation::SaveType::Path(
                            directory.to_string_lossy().into_owned(),
                        )),
                        mode: proto::write_operation::SaveMode::Overwrite as i32,
                        partitioning_columns: table.partition_columns.clone(),
                        options: ordered_options(
                            &table.options.clone().into_iter().collect::<HashMap<_, _>>(),
                        ),
                        ..Default::default()
                    }),
                )
                .await?;
                let mut pending = vec![directory.clone()];
                while let Some(current) = pending.pop() {
                    let entries =
                        std::fs::read_dir(&current).map_err(|error| io_error(&current, error))?;
                    for entry in entries {
                        let path = entry.map_err(|error| io_error(&current, error))?.path();
                        if path.is_dir() {
                            pending.push(path);
                            continue;
                        }
                        let file_name = path
                            .file_name()
                            .unwrap_or_default()
                            .to_string_lossy()
                            .into_owned();
                        if file_name.starts_with('.') || file_name.starts_with('_') {
                            continue;
                        }
                        let extension = file_name
                            .split_once('.')
                            .map_or(String::new(), |(_, rest)| format!(".{rest}"));
                        let relative = path
                            .parent()
                            .and_then(|parent| parent.strip_prefix(&directory).ok())
                            .unwrap_or(std::path::Path::new(""));
                        let target_directory = table.location.join(relative);
                        std::fs::create_dir_all(&target_directory)
                            .map_err(|error| io_error(&target_directory, error))?;
                        let target = target_directory.join(format!(
                            "part-{file_index:05}-{job}_{bucket:05}.c000{extension}"
                        ));
                        file_index += 1;
                        std::fs::rename(&path, &target)
                            .map_err(|error| io_error(&target, error))?;
                    }
                }
            }
            Ok::<_, ConnectError>(())
        }
        .await;
        catalog::remove_dir_if_exists(&staging)?;
        result
    }

    async fn execute_jdbc_write(&self, write: &proto::WriteOperation) -> Result<(), ConnectError> {
        use proto::write_operation::SaveMode;
        let options_ci: std::collections::HashMap<String, String> = option_map(&write.options)
            .iter()
            .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
            .collect();
        let get = |key: &str| options_ci.get(key).cloned();
        let url = get("url").ok_or_else(|| {
            ConnectError::UnsupportedPlan("JDBC writer requires the url option".into())
        })?;
        let dbtable = get("dbtable").ok_or_else(|| {
            ConnectError::UnsupportedPlan("JDBC writer requires the dbtable option".into())
        })?;
        let mode = match SaveMode::try_from(write.mode).unwrap_or(SaveMode::ErrorIfExists) {
            SaveMode::Overwrite => "overwrite",
            SaveMode::Append => "append",
            SaveMode::Ignore => "ignore",
            _ => "errorifexists",
        };
        let config = serde_json::json!({
            "url": url,
            "dbtable": dbtable,
            "user": get("user"),
            "password": get("password"),
            "driver": get("driver"),
            "mode": mode,
        });
        let endpoint = jvm_plugin::bridge_endpoint();
        jvm_plugin::check_bridge(&endpoint).await.map_err(|error| {
            ConnectError::UnsupportedPlan(format!("JVM bridge unavailable at {endpoint}: {error}"))
        })?;
        let input = write.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("JDBC write has no input relation".into())
        })?;
        let query = self.plan_relation(input).await?;
        let batches = query.collect().await.map_err(ConnectError::Sql)?;
        let schema = query.arrow_schema();
        let mut ipc = Vec::new();
        {
            use datafusion::arrow::ipc::writer::StreamWriter;
            let mut writer = StreamWriter::try_new(&mut ipc, &schema)
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            for batch in &batches {
                writer
                    .write(batch)
                    .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            }
            writer
                .finish()
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
        }
        jvm_plugin::invoke_bridge_aux(
            &endpoint,
            "jdbc_write:",
            ipc,
            serde_json::to_vec(&config).unwrap_or_default(),
        )
        .await
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!("JVM bridge JDBC write failed: {error}"))
        })?;
        Ok(())
    }

    async fn execute_write_operation(
        &self,
        write: &proto::WriteOperation,
    ) -> Result<(), ConnectError> {
        use proto::write_operation::{SaveMode, SaveType};
        let write_options = option_map(&write.options);

        if write
            .source
            .as_deref()
            .is_some_and(|source| source.eq_ignore_ascii_case("jdbc"))
        {
            return self.execute_jdbc_write(write).await;
        }
        let path = match write.save_type.as_ref() {
            Some(SaveType::Path(path)) => path,
            Some(SaveType::Table(table)) => {
                return Box::pin(self.execute_save_table(write, table)).await;
            }
            None => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{JVM_EXCEPTION_PREFIX}java.lang.IllegalArgumentException] 'path' is not specified."
                )));
            }
        };
        let local_path = path.strip_prefix("file://").unwrap_or(path);
        let remote = engine_sql::is_object_store_path(local_path);
        let delta_on_object_store = remote
            && write
                .source
                .as_deref()
                .is_some_and(|source| source.eq_ignore_ascii_case("delta"));
        if local_path.is_empty() || (local_path.contains("://") && !remote) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "native DataFrameWriter only supports local filesystem paths, got {path:?}"
            )));
        }
        assert_not_bucketed(write, "save")?;
        if write.with_schema_evolution {
            return Err(ConnectError::UnsupportedPlan(
                "schema evolution requires a table writer".into(),
            ));
        }
        let format = write.source.as_deref().unwrap_or("parquet");
        let format = format.to_ascii_lowercase();
        if format == "binaryfile" {
            return Err(ConnectError::UnsupportedPlan(format!(
                "{JVM_EXCEPTION_PREFIX}org.apache.spark.SparkUnsupportedOperationException,java.lang.UnsupportedOperationException] [UNSUPPORTED_FEATURE.WRITE_FOR_BINARY_SOURCE] The feature is not supported: Write for the binary file data source. SQLSTATE: 0A000"
            )));
        }
        if !["parquet", "csv", "json", "text", "orc", "delta", "iceberg", "xml"]
            .iter()
            .any(|supported| format == *supported)
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "native file writer supports parquet, csv, json, text, orc, xml, delta, and iceberg; got {format:?}"
            )));
        }

        let csv_options = if format == "csv" {
            Some(csv_writer_options(&write_options)?)
        } else {
            None
        };

        let (text_line_sep, text_compression) = if format == "text" {
            for key in write_options.keys() {
                if !key.eq_ignore_ascii_case("lineSep") && !key.eq_ignore_ascii_case("compression")
                {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "native text writer does not support option {key:?}"
                    )));
                }
            }
            let line_sep = write_options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("lineSep"))
                .map(|(_, value)| value.as_str())
                .unwrap_or("\n");
            let compression = write_options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("compression"))
                .map(|(_, value)| value.as_str());
            (line_sep, compression)
        } else if format == "csv" {
            ("\n", None)
        } else {
            // Spark ignores options a format does not use (`header` on a
            // Parquet write). Parquet/ORC options only pick codecs and
            // encodings (ponytail: accepted, written with the default codec);
            // JSON options that change the text written are refused.
            let mut names = write_options
                .keys()
                .filter(|key| {
                    format == "json"
                        && [
                            "dateformat",
                            "timestampformat",
                            "timestampntzformat",
                            "linesep",
                            "encoding",
                            "charset",
                            "pretty",
                        ]
                        .contains(&key.to_ascii_lowercase().as_str())
                })
                .cloned()
                .collect::<Vec<_>>();
            if !names.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "native file writer does not yet support per-write options: {}",
                    names.join(", ")
                )));
            }
            ("\n", None)
        };
        if format == "text"
            && (!write.partitioning_columns.is_empty() || !write.sort_column_names.is_empty())
        {
            return Err(ConnectError::UnsupportedPlan(
                "native text writer does not yet support partitionBy or sortBy".into(),
            ));
        }
        if format == "orc"
            && (!write.sort_column_names.is_empty()
                || (remote && !write.partitioning_columns.is_empty()))
        {
            return Err(ConnectError::UnsupportedPlan(
                "native ORC writer does not yet support sortBy or partitionBy on object storage"
                    .into(),
            ));
        }

        let mode = SaveMode::try_from(write.mode).map_err(|_| {
            ConnectError::UnsupportedPlan(format!(
                "unknown DataFrameWriter save mode {}",
                write.mode
            ))
        })?;
        let mode = match mode {
            SaveMode::Unspecified | SaveMode::ErrorIfExists => SaveMode::ErrorIfExists,
            mode => mode,
        };
        if format == "iceberg" {
            if !write_options.is_empty() {
                return Err(ConnectError::UnsupportedPlan(
                    "native Iceberg writer does not yet support per-write options".into(),
                ));
            }
            let exists = if remote {
                self.sql
                    .object_store_exists(local_path)
                    .await
                    .map_err(ConnectError::Sql)?
            } else {
                std::path::Path::new(local_path).exists()
            };
            match mode {
                SaveMode::ErrorIfExists if exists => {
                    return Err(path_already_exists(local_path));
                }
                SaveMode::Ignore if exists => return Ok(()),
                _ => {}
            }
            let input = write.input.as_ref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
            })?;
            let query = self.plan_relation(input).await?;
            let schema = Arc::new(query.schema().as_arrow().clone());
            let mut batches = query.collect().await.map_err(ConnectError::Sql)?;
            // An empty DataFrame still creates the table, as in Spark.
            if batches.is_empty() {
                batches.push(RecordBatch::new_empty(schema));
            }
            self.sql
                .write_iceberg_batches(
                    local_path,
                    &batches,
                    &write.partitioning_columns,
                    &write.clustering_columns,
                    mode == SaveMode::Overwrite,
                )
                .await
                .map_err(ConnectError::Sql)?;
            return Ok(());
        }
        if format == "delta" {
            if !write_options.is_empty() {
                return Err(ConnectError::UnsupportedPlan(
                    "native Delta writer does not yet support per-write options".into(),
                ));
            }
            let exists = if delta_on_object_store {
                self.sql
                    .is_delta_table(local_path)
                    .await
                    .map_err(ConnectError::Sql)?
            } else {
                std::path::Path::new(local_path).exists()
            };
            match mode {
                SaveMode::ErrorIfExists if exists => {
                    return Err(path_already_exists(local_path));
                }
                SaveMode::Ignore if exists => return Ok(()),
                _ => {}
            }
            let input = write.input.as_ref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
            })?;
            let query = self.plan_relation(input).await?;
            let batches = query.collect().await.map_err(ConnectError::Sql)?;
            self.sql
                .write_delta_batches(
                    local_path,
                    &batches,
                    &write.partitioning_columns,
                    &write.clustering_columns,
                    mode == SaveMode::Overwrite,
                )
                .await
                .map_err(ConnectError::Sql)?;
            return Ok(());
        }
        let path_obj = std::path::Path::new(local_path);
        let exists = if remote {
            self.sql
                .object_store_exists(local_path)
                .await
                .map_err(ConnectError::Sql)?
        } else {
            path_obj.exists()
        };
        match mode {
            SaveMode::Ignore if exists => return Ok(()),
            SaveMode::ErrorIfExists if exists => {
                return Err(path_already_exists(local_path));
            }
            SaveMode::Overwrite if exists && remote => {
                self.sql
                    .object_store_delete(local_path)
                    .await
                    .map_err(ConnectError::Sql)?;
            }
            SaveMode::Overwrite if exists => {
                if path_obj.is_dir() {
                    std::fs::remove_dir_all(path_obj).map_err(|error| {
                        ConnectError::UnsupportedPlan(format!(
                            "could not remove existing output directory {local_path}: {error}"
                        ))
                    })?;
                } else {
                    std::fs::remove_file(path_obj).map_err(|error| {
                        ConnectError::UnsupportedPlan(format!(
                            "could not remove existing output file {local_path}: {error}"
                        ))
                    })?;
                }
            }
            SaveMode::Append if exists && !remote && !path_obj.is_dir() => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "append output path must be a directory: {local_path}"
                )));
            }
            _ => {}
        }

        let input = write.input.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("WriteOperation has no input relation".into())
        })?;
        let query = self.plan_relation(input).await?;
        if format == "xml" {
            if remote {
                return Err(ConnectError::UnsupportedPlan(
                    "native XML writer only supports local paths".into(),
                ));
            }
            let options = write_options
                .iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                .collect::<HashMap<_, _>>();
            let xml_options = xml_source::XmlOptions::parse(&options, true)
                .map_err(ConnectError::UnsupportedPlan)?;
            let batches = query.collect().await.map_err(ConnectError::Sql)?;
            let text =
                xml_source::write_xml(&batches, &xml_options).map_err(ConnectError::UnsupportedPlan)?;
            let io = |error: std::io::Error| {
                ConnectError::UnsupportedPlan(format!("could not write XML to {local_path:?}: {error}"))
            };
            std::fs::create_dir_all(path_obj).map_err(io)?;
            let file = path_obj.join(format!("part-00000-{}-c000.xml", uuid::Uuid::new_v4()));
            std::fs::write(&file, text).map_err(io)?;
            engine_sql::write_hadoop_crc(&file).map_err(ConnectError::Sql)?;
            let success = path_obj.join("_SUCCESS");
            std::fs::write(&success, []).map_err(io)?;
            engine_sql::write_hadoop_crc(&success).map_err(ConnectError::Sql)?;
            return Ok(());
        }
        let explicit_nulls = format == "json"
            && write_options.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case("ignoreNullFields") && value.eq_ignore_ascii_case("false")
            });
        if explicit_nulls {
            if remote || !write.partitioning_columns.is_empty() {
                return Err(ConnectError::UnsupportedPlan(
                    "native JSON writer supports ignoreNullFields=false only for unpartitioned local paths".into(),
                ));
            }
            let batches = query.collect().await.map_err(ConnectError::Sql)?;
            let mut writer = arrow_json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow_json::writer::LineDelimited>(Vec::new());
            for batch in &batches {
                writer
                    .write(batch)
                    .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            }
            writer
                .finish()
                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
            let io = |error: std::io::Error| {
                ConnectError::UnsupportedPlan(format!("could not write JSON to {local_path:?}: {error}"))
            };
            std::fs::create_dir_all(path_obj).map_err(io)?;
            let file = path_obj.join(format!("part-00000-{}-c000.json", uuid::Uuid::new_v4()));
            std::fs::write(&file, writer.into_inner()).map_err(io)?;
            engine_sql::write_hadoop_crc(&file).map_err(ConnectError::Sql)?;
            let success = path_obj.join("_SUCCESS");
            std::fs::write(&success, []).map_err(io)?;
            engine_sql::write_hadoop_crc(&success).map_err(ConnectError::Sql)?;
            return Ok(());
        }
        if format == "text" {
            if mode == SaveMode::Append && exists && !remote {
                let output_name = path_obj
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("text-output");
                let parent = path_obj
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new("."));
                let temporary_path = parent.join(format!(
                    ".{output_name}.spark-rust-text-{}",
                    uuid::Uuid::new_v4()
                ));
                query
                    .write_text_with_options(
                        &temporary_path.to_string_lossy(),
                        text_line_sep,
                        text_compression,
                    )
                    .await?;
                // The part file name is unique (job uuid): it moves as is.
                let moved = engine_sql::text_part_file(&temporary_path)
                    .ok_or_else(|| std::io::Error::other("no text part file written"))
                    .and_then(|file| {
                        std::fs::rename(&file, path_obj.join(file.file_name().expect("part file")))
                    });
                if let Err(error) = moved {
                    let _ = std::fs::remove_dir_all(&temporary_path);
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "could not append native text output to {local_path:?}: {error}"
                    )));
                }
                let _ = std::fs::remove_dir_all(&temporary_path);
                let success_marker = path_obj.join("_SUCCESS");
                if !success_marker.exists() {
                    std::fs::File::create(&success_marker).map_err(|error| {
                        ConnectError::UnsupportedPlan(format!(
                            "could not create text output success marker in {local_path:?}: {error}"
                        ))
                    })?;
                }
            } else {
                query
                    .write_text_with_options(local_path, text_line_sep, text_compression)
                    .await?;
            }
        } else if format != "orc" {
            // The write option wins over spark.sql.parquet.compression.codec.
            let text_codec = (format == "csv" || format == "json")
                .then(|| {
                    write_options
                        .iter()
                        .find(|(key, _)| {
                            key.eq_ignore_ascii_case("compression")
                                || key.eq_ignore_ascii_case("codec")
                        })
                        .map(|(_, value)| value.clone())
                })
                .flatten();
            let compression: Option<String> = (format == "parquet")
                .then(|| {
                    write_options
                        .iter()
                        .find(|(key, _)| {
                            key.eq_ignore_ascii_case("compression")
                                || key.eq_ignore_ascii_case("parquet.compression")
                        })
                        .map(|(_, value)| value.clone())
                        .or_else(|| {
                            self.sql
                                .get_spark_config("spark.sql.parquet.compression.codec")
                        })
                })
                .flatten()
                .or(text_codec);
            query
                .write_to_path_with_codec(
                    &format,
                    local_path,
                    write.partitioning_columns.clone(),
                    write.sort_column_names.clone(),
                    csv_options,
                    compression.as_deref(),
                )
                .await?;
        }
        if format == "orc" && remote {
            let file = format!(
                "{}/part-{}.orc",
                local_path.trim_end_matches('/'),
                uuid::Uuid::new_v4()
            );
            query.write_orc(&file).await?;
            return Ok(());
        }
        if format == "orc" {
            std::fs::create_dir_all(path_obj).map_err(|error| {
                ConnectError::UnsupportedPlan(format!(
                    "could not create ORC output directory {local_path:?}: {error}"
                ))
            })?;
            // `compression` wins over `orc.compress`, then the session codec.
            let option = |name: &str| {
                write_options
                    .iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value.clone())
            };
            let codec = option("compression")
                .or_else(|| option("orc.compress"))
                .or_else(|| self.sql.get_spark_config("spark.sql.orc.compression.codec"))
                .unwrap_or_else(|| engine_sql::orc_writer::DEFAULT_ORC_CODEC.to_owned());
            if !write.partitioning_columns.is_empty() {
                query
                    .write_orc_partitioned(path_obj, &write.partitioning_columns, &codec)
                    .await?;
            } else {
                query.write_orc_dir(path_obj, &codec).await?;
            }
            let success_marker = path_obj.join("_SUCCESS");
            if !success_marker.exists() {
                std::fs::File::create(&success_marker).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "could not create ORC output success marker in {local_path:?}: {error}"
                    ))
                })?;
            }
        }
        Ok(())
    }

    /// Analisa um plano sem materializar seu resultado.
    pub async fn analyze_plan_schema(
        &self,
        plan: &proto::Plan,
    ) -> Result<datafusion::arrow::datatypes::SchemaRef, ConnectError> {
        let mut schema_plan = plan.clone();
        if let Some(proto::plan::OpType::Root(root)) = &mut schema_plan.op_type {
            *root = self.checkpoint_schema_relation(root)?;
        }
        let schema = self
            .query_for_plan(&schema_plan)
            .await?
            .checked_arrow_schema()
            .map_err(ConnectError::Sql)?;
        reject_nanosecond_timestamps(&schema)?;
        Ok(schema)
    }

    /// Resolve a plan to physical metadata without scanning any input rows.
    pub async fn analyze_plan_partition_count(
        &self,
        plan: &proto::Plan,
    ) -> Result<usize, ConnectError> {
        self.query_for_plan(plan)
            .await?
            .output_partition_count()
            .await
            .map_err(ConnectError::Sql)
    }

    /// `AnalyzePlan.TreeString` (`printSchema`): `StructType.treeString(level)` do Spark.
    pub async fn analyze_plan_tree_string(
        &self,
        plan: &proto::Plan,
        level: Option<i32>,
    ) -> Result<String, ConnectError> {
        let schema = self
            .query_for_plan(plan)
            .await?
            .checked_arrow_schema()
            .map_err(ConnectError::Sql)?;
        let depth = level.filter(|level| *level > 0).unwrap_or(i32::MAX);
        let mut tree = String::from("root\n");
        for field in schema.fields() {
            spark_tree_field(
                &mut tree,
                " |",
                field.name(),
                field.data_type(),
                Some(field.is_nullable()),
                "nullable",
                depth,
            )?;
        }
        Ok(tree)
    }

    /// Retorna o plano de execução planejado pelo backend Rust.
    pub async fn explain_plan(
        &self,
        plan: &proto::Plan,
        mode: i32,
    ) -> Result<String, ConnectError> {
        Ok(self
            .query_for_plan(plan)
            .await?
            .spark_explain_string(mode)
            .await?)
    }

    pub fn parse_schema_ddl(&self, ddl: &str) -> Result<SchemaRef, ConnectError> {
        parse_spark_schema(ddl)
    }

    /// Spark's `DataType.fromDDL`: a bare type (`int`, `array<string>`)
    /// first, then a field list as a struct.
    pub fn parse_type_ddl(&self, ddl: &str) -> Result<ArrowDataType, ConnectError> {
        parse_spark_ddl_type(ddl).or_else(|type_error| match parse_spark_schema(ddl) {
            Ok(schema) => Ok(ArrowDataType::Struct(schema.fields().clone())),
            Err(_) => Err(type_error),
        })
    }

    pub fn schema_json_to_ddl(&self, json: &str) -> Result<String, ConnectError> {
        let schema = parse_spark_schema_json(json)?;
        schema_fields_to_ddl(schema.fields())
    }

    async fn stat_approx_quantile(
        &self,
        input: &proto::Relation,
        columns: &[String],
        probabilities: &[f64],
        relative_error: f64,
    ) -> Result<NativeQuery, ConnectError> {
        if relative_error.is_nan() || relative_error < 0.0 {
            return Err(ConnectError::UnsupportedPlan(
                "approxQuantile relativeError must be non-negative".into(),
            ));
        }
        if let Some(probability) = probabilities
            .iter()
            .copied()
            .find(|probability| !probability.is_finite() || !(0.0..=1.0).contains(probability))
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "approxQuantile probability must be between 0 and 1, received {probability}"
            )));
        }

        let query = self.plan_relation(input).await?;
        let input_schema = query.arrow_schema();
        let case_sensitive = self
            .sql
            .get_spark_config("spark.sql.caseSensitive")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let resolved_columns =
            resolve_approx_quantile_columns(&input_schema, columns, case_sensitive)?;
        for (name, resolved_name) in columns.iter().zip(&resolved_columns) {
            let field = input_schema
                .field_with_name(resolved_name)
                .map_err(ConnectError::Arrow)?;
            if !field.data_type().is_numeric() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "approxQuantile column {name} must be numeric, received {:?}",
                    field.data_type()
                )));
            }
        }

        let accuracy = if relative_error == 0.0 {
            i32::MAX
        } else {
            (1.0 / relative_error)
                .ceil()
                .clamp(1.0, f64::from(i32::MAX)) as i32
        };
        let summary_error = 1.0 / f64::from(accuracy);
        let mut summaries = (0..columns.len())
            .map(|_| SparkQuantileSummary::new(summary_error))
            .collect::<Vec<_>>();
        if !resolved_columns.is_empty() && !probabilities.is_empty() {
            let projection = query.select(resolved_columns.iter().map(|name| {
                datafusion::logical_expr::expr_fn::cast(col(name), ArrowDataType::Float64)
                    .alias(name)
            }))?;
            for batch in projection.collect().await? {
                for (index, summary) in summaries.iter_mut().enumerate() {
                    let casted = datafusion::arrow::compute::cast(
                        batch.column(index).as_ref(),
                        &ArrowDataType::Float64,
                    )?;
                    let array =
                        casted
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "approxQuantile could not convert values to DOUBLE".into(),
                                )
                            })?;
                    for value in array.iter().flatten().filter(|value| !value.is_nan()) {
                        summary.insert(value);
                    }
                }
            }
        }

        let quantiles = summaries
            .iter_mut()
            .map(|summary| summary.query(probabilities))
            .collect::<Vec<_>>();

        let inner_type =
            ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Float64, true)));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "approx_quantile",
            ArrowDataType::List(Arc::new(Field::new("item", inner_type, true))),
            false,
        )]));
        let mut outer = ListBuilder::new(ListBuilder::new(Float64Builder::new()));
        for column_values in quantiles {
            for value in column_values {
                outer.values().values().append_value(value);
            }
            outer.values().append(true);
        }
        outer.append(true);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(outer.finish())])?;
        self.sql.read_batch(batch).map_err(ConnectError::Sql)
    }

    async fn stat_sample_by(
        &self,
        input: &proto::Relation,
        column: &proto::Expression,
        fractions: &[proto::stat_sample_by::Fraction],
        seed: Option<i64>,
    ) -> Result<NativeQuery, ConnectError> {
        use datafusion::arrow::array::UInt32Array;
        use datafusion::arrow::compute::take;

        let query = self.plan_relation(input).await?;
        let schema = query.arrow_schema();
        let stratum_expression = connect_expression(column, &self.sql)?;
        let mut expressions = schema
            .fields()
            .iter()
            .map(|field| col(field.name()).alias(field.name()))
            .collect::<Vec<_>>();
        let stratum_index = expressions.len();
        expressions.push(stratum_expression.alias("__spark_sample_by_stratum"));
        let projected = query.select(expressions)?;
        let stratum_type = projected.arrow_schema().field(stratum_index).data_type().clone();

        let mut fraction_by_stratum = HashMap::<ScalarValue, f64>::new();
        for entry in fractions {
            let stratum = entry.stratum.as_ref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("SampleBy fraction has no stratum".into())
            })?;
            if !entry.fraction.is_finite() || !(0.0..=1.0).contains(&entry.fraction) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "SampleBy fraction must be between 0 and 1, received {}",
                    entry.fraction
                )));
            }
            // Scala's Map[Any, Double] matches numbers across widths (1 == 1L).
            let key = connect_literal_scalar(stratum)?;
            let key = key.cast_to(&stratum_type).unwrap_or(key);
            fraction_by_stratum.insert(key, entry.fraction);
        }

        let seed = seed.unwrap_or_else(|| rand::random::<i64>());
        let mut output_partitions = Vec::new();
        let mut total_rows = 0usize;
        let mut total_arrow_bytes = 0usize;
        let mut total_batches = 0usize;
        let mut retained_output_bytes = 0usize;
        for (partition_index, mut stream) in projected
            .execute_stream_partitioned()
            .await?
            .into_iter()
            .enumerate()
        {
            let partition_seed = seed.wrapping_add(partition_index as i64);
            let mut rng = SparkXorShiftRandom::new(partition_seed);
            let mut output_batches = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                total_rows = total_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("SampleBy row count overflow".into())
                })?;
                total_arrow_bytes = total_arrow_bytes
                    .checked_add(batch.get_array_memory_size())
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan("SampleBy Arrow byte count overflow".into())
                    })?;
                total_batches = total_batches.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("SampleBy batch count overflow".into())
                })?;
                if total_rows > MAX_SAMPLE_BY_ROWS
                    || total_arrow_bytes > MAX_SAMPLE_BY_ARROW_BYTES
                    || total_batches > MAX_SAMPLE_BY_BATCHES
                {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local Connect sampleBy exceeds limits: {MAX_SAMPLE_BY_ROWS} rows, {MAX_SAMPLE_BY_BATCHES} batches, {MAX_SAMPLE_BY_ARROW_BYTES} Arrow bytes"
                    )));
                }
                let strata = batch.column(stratum_index);
                let mut selected_rows = Vec::new();
                for row in 0..batch.num_rows() {
                    let stratum = ScalarValue::try_from_array(strata, row)?;
                    let fraction = fraction_by_stratum.get(&stratum).copied().unwrap_or(0.0);
                    if rng.next_double() < fraction {
                        selected_rows.push(u32::try_from(row).map_err(|_| {
                            ConnectError::UnsupportedPlan(
                                "SampleBy batch exceeds Arrow index range".into(),
                            )
                        })?);
                    }
                }
                if selected_rows.is_empty() {
                    continue;
                }
                let indices = UInt32Array::from(selected_rows);
                let columns = (0..schema.fields().len())
                    .map(|index| take(batch.column(index).as_ref(), &indices, None))
                    .collect::<Result<Vec<_>, _>>()?;
                let output_batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
                retained_output_bytes = retained_output_bytes
                    .checked_add(output_batch.get_array_memory_size())
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "SampleBy retained Arrow byte count overflow".into(),
                        )
                    })?;
                if retained_output_bytes > MAX_SAMPLE_BY_ARROW_BYTES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local Connect sampleBy retained output exceeds {MAX_SAMPLE_BY_ARROW_BYTES} Arrow bytes"
                    )));
                }
                output_batches.push(output_batch);
            }
            output_partitions.push(output_batches);
        }

        self.sql
            .read_batches(schema, output_partitions)
            .map_err(ConnectError::Sql)
    }

    async fn stat_crosstab(
        &self,
        input: &proto::Relation,
        col1: &str,
        col2: &str,
    ) -> Result<NativeQuery, ConnectError> {
        let query = self.plan_relation(input).await?;
        let schema = query.arrow_schema();
        let left_index = schema.index_of(col1).map_err(|_| {
            ConnectError::UnsupportedPlan(format!("crosstab column {col1} does not exist"))
        })?;
        let right_index = schema.index_of(col2).map_err(|_| {
            ConnectError::UnsupportedPlan(format!("crosstab column {col2} does not exist"))
        })?;
        let batches = query.collect().await?;
        let mut row_values = std::collections::BTreeSet::new();
        let mut column_values = std::collections::BTreeSet::new();
        let mut frequencies = HashMap::<(String, String), i64>::new();
        // Crosstab is necessarily wide. These local-engine caps keep a query
        // with adversarial cardinality from allocating an unbounded pivot map.
        const MAX_ROW_VALUES: usize = 100_000;
        const MAX_CELLS: usize = 5_000_000;

        for batch in &batches {
            let left = batch.column(left_index);
            let right = batch.column(right_index);
            for row in 0..batch.num_rows() {
                let row_value = crosstab_string(&ScalarValue::try_from_array(left, row)?, false)?;
                let column_value =
                    crosstab_string(&ScalarValue::try_from_array(right, row)?, true)?;
                row_values.insert(row_value.clone());
                column_values.insert(column_value.clone());
                if row_values.len() > MAX_ROW_VALUES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "crosstab has more than {MAX_ROW_VALUES} distinct values in {col1}"
                    )));
                }
                if column_values.len() > 10_000 {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "crosstab has more than 10000 distinct values in {col2}; the default Spark limit is 10000"
                    )));
                }
                let pair = (row_value, column_value);
                if !frequencies.contains_key(&pair) && frequencies.len() >= MAX_CELLS {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "crosstab exceeds the local pivot cell limit of {MAX_CELLS}"
                    )));
                }
                let frequency = frequencies.entry(pair).or_default();
                *frequency = frequency.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("crosstab count exceeds BIGINT range".into())
                })?;
            }
        }

        // Spark's default spark.sql.pivotMaxValues is 10,000.
        let first_column_name = format!("{col1}_{col2}");
        if column_values.contains(&first_column_name) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "crosstab output column name {first_column_name} is duplicated"
            )));
        }
        let mut output_names = std::collections::HashSet::new();
        for column in &column_values {
            if !output_names.insert(column) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "crosstab values in {col2} produce duplicate output column {column}"
                )));
            }
        }

        let output_schema = Arc::new(Schema::new(
            std::iter::once(Field::new(&first_column_name, ArrowDataType::Utf8, false))
                .chain(
                    column_values
                        .iter()
                        .map(|column| Field::new(column, ArrowDataType::Int64, false)),
                )
                .collect::<Vec<_>>(),
        ));
        let row_values = row_values.into_iter().collect::<Vec<_>>();
        let columns =
            std::iter::once(Arc::new(StringArray::from(row_values.clone()))
                as datafusion::arrow::array::ArrayRef)
            .chain(column_values.iter().map(|column| {
                Arc::new(Int64Array::from(
                    row_values
                        .iter()
                        .map(|row| {
                            frequencies
                                .get(&(row.clone(), column.clone()))
                                .copied()
                                .unwrap_or(0)
                        })
                        .collect::<Vec<_>>(),
                )) as datafusion::arrow::array::ArrayRef
            }))
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(Arc::clone(&output_schema), columns)?;
        self.sql.read_batch(batch).map_err(ConnectError::Sql)
    }

    async fn stat_freq_items(
        &self,
        input: &proto::Relation,
        columns: &[String],
        support: Option<f64>,
    ) -> Result<NativeQuery, ConnectError> {
        let support = support.unwrap_or(0.01);
        if !support.is_finite() || support <= 1e-4 || support > 1.0 {
            return Err(ConnectError::UnsupportedPlan(format!(
                "freqItems support must be greater than 1e-4 and at most 1, received {support}"
            )));
        }
        let capacity = (1.0 / support) as usize;
        let query = self.plan_relation(input).await?;
        let input_schema = query.arrow_schema();
        let indices = columns
            .iter()
            .map(|name| {
                input_schema.index_of(name).map_err(|_| {
                    ConnectError::UnsupportedPlan(format!("freqItems column {name} does not exist"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut counters = vec![HashMap::<ScalarValue, i64>::new(); columns.len()];
        // Largest size each counter reached: sizes Spark's hash table.
        let mut peaks = vec![0_usize; columns.len()];

        // Spark's CollectFrequentItems uses the Karp-Schenker-Papadimitriou
        // frequent-elements counter. It keeps floor(1 / support) candidates,
        // includes null as a value, and may return false positives.
        for batch in query.collect().await? {
            for row in 0..batch.num_rows() {
                for ((counter, column_index), peak) in
                    counters.iter_mut().zip(&indices).zip(peaks.iter_mut())
                {
                    let value = ScalarValue::try_from_array(batch.column(*column_index), row)?;
                    frequent_item_add(counter, value, 1, capacity)?;
                    *peak = (*peak).max(counter.len());
                }
            }
        }

        let mut output_fields = Vec::with_capacity(columns.len());
        let mut output_arrays = Vec::with_capacity(columns.len());
        for (((name, input_index), counter), peak) in
            columns.iter().zip(indices).zip(counters).zip(peaks)
        {
            let input_field = input_schema.field(input_index);
            let item_field = Arc::new(Field::new(
                "item",
                input_field.data_type().clone(),
                input_field.is_nullable(),
            ));
            let mut values = counter.into_keys().collect::<Vec<_>>();
            scala_hash_map_order(&mut values, peak);
            let values_array = if values.is_empty() {
                new_empty_array(input_field.data_type())
            } else {
                ScalarValue::iter_to_array(values.drain(..))?
            };
            let list_array = ListArray::new(
                Arc::clone(&item_field),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, values_array.len() as i32])),
                values_array,
                None,
            );
            output_fields.push(Field::new(
                format!("{name}_freqItems"),
                ArrowDataType::List(item_field),
                false,
            ));
            output_arrays.push(Arc::new(list_array) as datafusion::arrow::array::ArrayRef);
        }

        let schema = Arc::new(Schema::new(output_fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), output_arrays)?;
        self.sql.read_batch(batch).map_err(ConnectError::Sql)
    }

    async fn ensure_global_temp_schema(&self) -> Result<(), ConnectError> {
        let command = self
            .sql
            .sql("CREATE SCHEMA IF NOT EXISTS global_temp")
            .await?;
        command.collect().await?;
        Ok(())
    }

    async fn sync_global_temp_views(&self) -> Result<(), ConnectError> {
        let plans = {
            let registry = global_temp_view_registry().read().map_err(|_| {
                ConnectError::UnsupportedPlan(
                    "global temporary view registry lock is poisoned".into(),
                )
            })?;
            registry
                .plans
                .iter()
                .map(|(name, plan, _)| (name.clone(), plan.clone()))
                .collect::<Vec<_>>()
        };
        if plans.is_empty() {
            return Ok(());
        }
        self.ensure_global_temp_schema().await?;
        for (name, plan) in plans {
            let query = self.plan_relation(&plan).await?;
            self.sql
                .register_view(&format!("global_temp.{name}"), &query, true)
                .map_err(ConnectError::Sql)?;
        }
        Ok(())
    }

    async fn query_for_plan(&self, plan: &proto::Plan) -> Result<NativeQuery, ConnectError> {
        self.sync_catalog_tables().await?;
        self.sync_global_temp_views().await?;
        match plan.op_type.as_ref() {
            Some(proto::plan::OpType::Root(root)) => self.plan_relation(root).await,
            Some(proto::plan::OpType::Command(_)) => Err(ConnectError::UnsupportedPlan(
                "commands are not implemented in the native Connect session yet".into(),
            )),
            Some(proto::plan::OpType::CompressedOperation(_)) => {
                Err(ConnectError::UnsupportedPlan(
                    "compressed operations are not implemented yet".into(),
                ))
            }
            None => Err(ConnectError::UnsupportedPlan(
                "plan operation is unset".into(),
            )),
        }
    }

    /// Permite ao host registrar tabelas Arrow na sessão atendida pelo Connect.
    pub fn register_batch(
        &self,
        table: &str,
        batch: datafusion::arrow::record_batch::RecordBatch,
    ) -> Result<(), ConnectError> {
        self.sql
            .register_batch(table, batch)
            .map_err(ConnectError::Sql)
    }

    /// Permite ao host registrar um conjunto particionado de tabelas Arrow.
    pub fn register_batches(
        &self,
        table: &str,
        schema: datafusion::arrow::datatypes::SchemaRef,
        partitions: Vec<Vec<datafusion::arrow::record_batch::RecordBatch>>,
    ) -> Result<(), ConnectError> {
        self.sql
            .register_batches(table, schema, partitions)
            .map_err(ConnectError::Sql)
    }

    pub(crate) fn resolve_changes_root(
        &self,
        identifier: &str,
    ) -> Result<std::path::PathBuf, ConnectError> {
        let trimmed = identifier.trim();
        if trimmed.contains('/') || trimmed.contains('\\') {
            let path = trimmed.strip_prefix("file://").unwrap_or(trimmed);
            return Ok(std::path::PathBuf::from(path));
        }
        let (database, name) = catalog::parse_table_identifier(trimmed, &self.current_database()?)?;
        let table = self
            .catalog_table(&database, &name)?
            .ok_or_else(|| Self::catalog_object_not_found(trimmed, None))?;
        Ok(table.location)
    }

    async fn plan_relation_changes(
        &self,
        changes: &proto::RelationChanges,
    ) -> Result<NativeQuery, ConnectError> {
        let root = self.resolve_changes_root(&changes.unparsed_identifier)?;
        let options = parse_cdf_options(&changes.options)?;
        let (schema, batches, _latest) = self
            .sql
            .read_delta_cdf(&root.to_string_lossy(), &options)
            .await
            .map_err(ConnectError::Sql)?;
        Ok(self.sql.read_batches(schema, vec![batches])?)
    }

    async fn read_jdbc(
        &self,
        source: &proto::read::DataSource,
    ) -> Result<NativeQuery, ConnectError> {
        let options_ci: std::collections::HashMap<String, String> = source
            .options
            .iter()
            .map(|(key, value)| (key.to_ascii_lowercase(), value.clone()))
            .collect();
        let get = |key: &str| options_ci.get(key).cloned();
        let url = get("url").ok_or_else(|| {
            ConnectError::UnsupportedPlan("JDBC data source requires the url option".into())
        })?;
        let dbtable = get("dbtable").ok_or_else(|| {
            ConnectError::UnsupportedPlan("JDBC data source requires the dbtable option".into())
        })?;
        let config = serde_json::json!({
            "url": url,
            "dbtable": dbtable,
            "user": get("user"),
            "password": get("password"),
            "driver": get("driver"),
            "predicates": source.predicates.clone(),
        });
        let endpoint = jvm_plugin::bridge_endpoint();
        jvm_plugin::check_bridge(&endpoint).await.map_err(|error| {
            ConnectError::UnsupportedPlan(format!("JVM bridge unavailable at {endpoint}: {error}"))
        })?;
        let empty_schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let mut ipc = Vec::new();
        {
            use datafusion::arrow::ipc::writer::StreamWriter;
            let mut writer = StreamWriter::try_new(&mut ipc, &empty_schema)
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
            writer
                .finish()
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
        }
        let output_ipc = jvm_plugin::invoke_bridge_aux(
            &endpoint,
            "jdbc_read:",
            ipc,
            serde_json::to_vec(&config).unwrap_or_default(),
        )
        .await
        .map_err(|error| {
            ConnectError::UnsupportedPlan(format!("JVM bridge JDBC read failed: {error}"))
        })?;
        let reader = datafusion::arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(output_ipc),
            None,
        )
        .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch in reader {
            batches.push(
                batch
                    .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?,
            );
        }
        Ok(self.sql.read_batches(schema, vec![batches])?)
    }


    /// Files chosen by the file-selection options, read one by one with
    /// their `k=v` directory values as columns (typed as Spark infers
    /// partition values), then unioned by name.
    async fn read_selected_files(
        &self,
        format_name: &str,
        files: Vec<file_selection::SelectedFile>,
        schema: Option<SchemaRef>,
    ) -> Result<NativeQuery, ConnectError> {
        if files.is_empty() {
            if let Some(schema) = schema {
                return self
                    .sql
                    .read_batches(schema, vec![Vec::new()])
                    .map_err(ConnectError::Sql);
            }
            return Err(ConnectError::UnsupportedPlan(format!(
                "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for {format_name}. It must be specified manually. SQLSTATE: 42KD9"
            )));
        }
        let mut columns: Vec<String> = Vec::new();
        for file in &files {
            for (key, _) in &file.partitions {
                if !columns.contains(key) {
                    columns.push(key.clone());
                }
            }
        }
        let types = columns
            .iter()
            .map(|column| {
                if let Some(field) = schema.as_ref().and_then(|s| s.field_with_name(column).ok()) {
                    return field.data_type().clone();
                }
                file_selection::partition_type(&files, column)
            })
            .collect::<Vec<_>>();
        let file_schema = schema.map(|schema| {
            Arc::new(Schema::new(
                schema
                    .fields()
                    .iter()
                    .filter(|field| !columns.contains(field.name()))
                    .cloned()
                    .collect::<Vec<_>>(),
            ))
        });
        let mut result: Option<NativeQuery> = None;
        for file in files {
            let mut query = if format_name == "ORC" {
                self.sql.read_orc(&file.path)?
            } else if format_name == "Avro" {
                self.sql.read_avro_with_schema(&file.path, file_schema.clone()).await?
            } else if let Some(whole) = format_name.strip_prefix("Text") {
                self.sql
                    .read_text_with_wholetext(&file.path, whole == "Whole")
                    .map_err(ConnectError::Sql)?
            } else {
                self.sql
                    .read_parquet_with_schema(&file.path, file_schema.clone())
                    .await?
            };
            for (column, data_type) in columns.iter().zip(&types) {
                let value = file
                    .partitions
                    .iter()
                    .find(|(key, _)| key == column)
                    .and_then(|(_, value)| value.clone());
                let value = Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(lit(ScalarValue::Utf8(value))),
                    data_type.clone(),
                ));
                query = query.with_column(column, value)?;
            }
            result = Some(match result {
                None => query,
                Some(previous) => previous.union_by_name(&query)?,
            });
        }
        Ok(result.expect("at least one file"))
    }
    async fn read_data_source(
        &self,
        format: &str,
        path: &str,
        options: &HashMap<String, String>,
        schema: Option<&str>,
    ) -> Result<NativeQuery, ConnectError> {
        // Spark checks the path first: `[PATH_NOT_FOUND]` (globs excluded).
        let not_found = || {
            let shown = if engine_sql::is_object_store_path(path) || path.starts_with("file:") {
                path.to_owned()
            } else {
                format!("file:{path}")
            };
            ConnectError::UnsupportedPlan(format!(
                "[PATH_NOT_FOUND] Path does not exist: {shown}. SQLSTATE: 42K03"
            ))
        };
        let glob = path.contains(['*', '?', '[', '{']);
        if !glob && !engine_sql::is_object_store_path(path) {
            let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:"));
            if !std::path::Path::new(local.unwrap_or(path)).exists() {
                return Err(not_found());
            }
            let structured = !options.keys().any(|key| {
                key.eq_ignore_ascii_case("basePath")
                    || key.eq_ignore_ascii_case("recursiveFileLookup")
            });
            if structured
                && matches!(
                    format.to_ascii_lowercase().as_str(),
                    "parquet" | "csv" | "json" | "text" | "orc" | "avro" | "binaryfile" | "xml"
                )
            {
                file_selection::check_directory_structure(path)
                    .map_err(ConnectError::UnsupportedPlan)?;
            }
        }
        if !glob && matches!(format.to_ascii_lowercase().as_str(), "csv" | "json" | "text") {
            let standard = format.eq_ignore_ascii_case("text");
            if let Some(copy) = self.sql.decompress_hadoop_input(path, standard).await? {
                let read = async {
                    let copy_path = copy.path().display().to_string();
                    let query = Box::pin(self.read_data_source(format, &copy_path, options, schema)).await?;
                    let schema = query.arrow_schema();
                    let batches = query.collect().await?;
                    Ok::<_, ConnectError>(self.sql.read_batches(schema, vec![batches])?)
                }
                .await;
                drop(copy);
                return read;
            }
        }
        match self.read_data_source_unchecked(format, path, options, schema).await {
            // An existing directory without data files: Spark cannot infer a schema.
            Err(error)
                if !glob
                    && !engine_sql::is_object_store_path(path)
                    && error.to_string().contains("No files found at ") =>
            {
                let name = match format.to_ascii_lowercase().as_str() {
                    "parquet" => "Parquet".to_owned(),
                    "orc" => "ORC".to_owned(),
                    "avro" => "Avro".to_owned(),
                    other => other.to_ascii_uppercase(),
                };
                Err(ConnectError::UnsupportedPlan(format!(
                    "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for {name}. It must be specified manually. SQLSTATE: 42KD9"
                )))
            }
            Err(error) if !glob && error.to_string().contains("No files found at ") => {
                Err(not_found())
            }
            other => other,
        }
    }

    async fn read_data_source_unchecked(
        &self,
        format: &str,
        path: &str,
        options: &HashMap<String, String>,
        schema: Option<&str>,
    ) -> Result<NativeQuery, ConnectError> {
        match format {
            "csv" => {
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let header = option_bool(&options, "header")?.unwrap_or(false);
                let infer_schema = option_bool(&options, "inferschema")?.unwrap_or(false);
                let delimiter = option_char(&options, &["sep", "delimiter"], b',')?;
                let quote = option_char(&options, &["quote"], b'"')?;
                let escape = match options.get("escape") {
                    Some(value) => parse_option_char("escape", value)?,
                    None => Some(b'\\'),
                };
                let comment = option_char_optional(&options, "comment")?;
                let multiline = option_bool(&options, "multiline")?.unwrap_or(false);
                let terminator = option_char_optional(&options, "linesep")?;
                if let Some(encoding) = options.get("encoding") {
                    if !encoding.eq_ignore_ascii_case("utf-8")
                        && !encoding.eq_ignore_ascii_case("utf8")
                    {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "native CSV reader only supports UTF-8 encoding, received {encoding}"
                        )));
                    }
                }
                let options = without_foreign_options("csv", &options);
                validate_csv_options(&options)?;
                let schema = schema.map(parse_spark_schema).transpose()?;
                // Empty unquoted fields are null whatever `nullValue` is.
                let null_value = options.get("nullvalue").copied().unwrap_or("");
                let null_regex = Some(format!("^(?:{})?$", escape_regex(null_value)));
                let local = path.strip_prefix("file://").unwrap_or(path);
                // ponytail: the native reader streams the files but keeps the
                // Arrow result in memory; inputs above the limit stream through
                // DataFusion, where malformed rows fail the read. A streaming
                // TableProvider would lift the limit.
                let native_csv_max_bytes: u64 = std::env::var("SPARK_RUST_NATIVE_CSV_MAX_BYTES")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(2 * 1024 * 1024 * 1024);
                if !engine_sql::is_object_store_path(path) && std::path::Path::new(local).exists() {
                    let listed = file_selection::list_files(path, &options)
                        .map_err(ConnectError::UnsupportedPlan)?;
                    let bytes: u64 = listed
                        .iter()
                        .filter_map(|file| std::fs::metadata(&file.path).ok())
                        .map(|meta| meta.len())
                        .sum();
                    let compressed =
                        listed.iter().any(|file| engine_sql::compressed_text_file(&file.path));
                    if bytes <= native_csv_max_bytes && !compressed {
                        let csv_options = csv_source::CsvOptions {
                            header,
                            infer_schema,
                            delimiter,
                            quote,
                            escape,
                            comment,
                            terminator,
                            null_value: null_value.to_string(),
                            prefers_decimal: option_bool(&options, "prefersdecimal")?
                                .unwrap_or(false),
                            mode: csv_source::Mode::parse(options.get("mode").copied()),
                            corrupt_column: options
                                .get("columnnameofcorruptrecord")
                                .map_or("_corrupt_record".into(), |v| v.to_string()),
                            multi_line: multiline,
                        };
                        let time_zone = self
                            .sql
                            .get_spark_config("spark.sql.session.timeZone")
                            .unwrap_or_else(|| "UTC".into());
                        // Parsed at scan time, only the projected columns.
                        let output_schema =
                            csv_source::csv_schema(&listed, &csv_options, schema.clone(), &time_zone)
                                .map_err(ConnectError::UnsupportedPlan)?;
                        let table = csv_source::CsvTable {
                            files: listed,
                            options: csv_options,
                            schema,
                            output_schema,
                            time_zone,
                        };
                        return Ok(self.sql.read_table_provider(Arc::new(table))?);
                    }
                }
                let files = file_selection::select_files(path, &options)
                    .map_err(ConnectError::UnsupportedPlan)?
                    .map(|files| files.into_iter().map(|file| file.path).collect::<Vec<_>>());
                if files.as_ref().is_some_and(Vec::is_empty) {
                    if let Some(schema) = schema {
                        return self
                            .sql
                            .read_batches(schema, vec![Vec::new()])
                            .map_err(ConnectError::Sql);
                    }
                    return Err(ConnectError::UnsupportedPlan(
                        "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for CSV. It must be specified manually. SQLSTATE: 42KD9".into(),
                    ));
                }
                Ok(self
                    .sql
                    .read_csv_files_with_settings(
                        path,
                        files,
                        schema,
                        header,
                        delimiter,
                        quote,
                        escape,
                        comment,
                        terminator,
                        multiline,
                        infer_schema,
                        null_regex,
                    )
                    .await?)
            }
            "json" => {
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let options = without_foreign_options("json", &options);
                let local = path.strip_prefix("file://").unwrap_or(path);
                // ponytail: whole input in memory; larger inputs stream
                // through DataFusion without corrupt-record handling.
                const NATIVE_JSON_MAX_BYTES: u64 = 256 * 1024 * 1024;
                if !engine_sql::is_object_store_path(path)
                    && std::path::Path::new(local).exists()
                    && options.keys().all(|key| {
                        json_source::JsonOptions::KEYS.contains(&key.as_str())
                            || file_selection::FILE_SELECTION_OPTIONS.contains(&key.as_str())
                    })
                {
                    let files = file_selection::list_files(path, &options)
                        .map_err(ConnectError::UnsupportedPlan)?;
                    let bytes: u64 = files
                        .iter()
                        .filter_map(|file| std::fs::metadata(&file.path).ok())
                        .map(|meta| meta.len())
                        .sum();
                    let compressed =
                        files.iter().any(|file| engine_sql::compressed_text_file(&file.path));
                    if bytes <= NATIVE_JSON_MAX_BYTES && !compressed {
                        let mut json_options = json_source::JsonOptions::parse(&options)
                            .map_err(ConnectError::UnsupportedPlan)?;
                        json_options.case_sensitive = self
                            .sql
                            .get_spark_config("spark.sql.caseSensitive")
                            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                        let schema = schema.map(parse_spark_schema).transpose()?;
                        let time_zone = self
                            .sql
                            .get_spark_config("spark.sql.session.timeZone")
                            .unwrap_or_else(|| "UTC".into());
                        let (schema, batches) =
                            json_source::read_json(&files, &json_options, schema, &time_zone)
                                .map_err(ConnectError::UnsupportedPlan)?;
                        return Ok(self.sql.read_batches(schema, vec![batches])?);
                    }
                }
                validate_json_options(&options)?;
                let multiline = option_bool(&options, "multiline")?.unwrap_or(false);
                let infer_schema = option_bool(&options, "inferschema")?.unwrap_or(true);
                if multiline {
                    return Err(ConnectError::UnsupportedPlan(
                        "native JSON reader only supports Spark JSON Lines; multiLine=true expects one JSON record per file and is not supported by the DataFusion JSON array reader".into(),
                    ));
                }
                let schema = schema.map(parse_spark_schema).transpose()?;
                Ok(self
                    .sql
                    .read_json_with_settings(path, schema, false, infer_schema)
                    .await?)
            }
            "parquet" => {
                let lowered = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                // Spark ignores unknown options; refuse only known ones whose
                // effect is not implemented (legacy calendar rebasing).
                let unsupported = without_foreign_options("parquet", &lowered)
                    .into_iter()
                    .filter(|(key, value)| {
                        matches!(key.as_str(), "datetimerebasemode" | "int96rebasemode")
                            && !value.eq_ignore_ascii_case("CORRECTED")
                    })
                    .map(|(key, _)| key)
                    .collect::<Vec<_>>();
                if !unsupported.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "native Parquet reader does not yet support options: {}",
                        unsupported.join(", ")
                    )));
                }
                let schema = schema.map(parse_spark_schema).transpose()?;
                // Spark's first task reads the largest file.
                let largest = schema.as_ref().and_then(|_| {
                    file_selection::list_files(path, &lowered)
                        .ok()?
                        .into_iter()
                        .filter_map(|file| {
                            let path = std::path::PathBuf::from(&file.path);
                            Some((std::fs::metadata(&path).ok()?.len(), path))
                        })
                        .rev()
                        .max_by_key(|(size, _)| *size)
                });
                let mismatch = schema.as_ref().zip(largest.as_ref()).and_then(|(schema, (_, file))| {
                    engine_sql::parquet_user_schema::mismatch(file, schema)
                });
                // Columns Spark reinterprets are read as the file stores them.
                // ponytail: decided on the largest file; per-file types would
                // need a per-file scan.
                let reinterpret = match (&schema, &largest, &mismatch) {
                    (Some(schema), Some((_, file)), None) => {
                        engine_sql::parquet_user_schema::reinterpretations(file, schema)
                    }
                    _ => Vec::new(),
                };
                let read_schema = schema.as_ref().map(|schema| {
                    let mut fields = schema.fields().to_vec();
                    for (index, file_type, _) in &reinterpret {
                        fields[*index] = Arc::new(fields[*index].as_ref().clone().with_data_type(file_type.clone()));
                    }
                    Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone()))
                });
                let mut query = match file_selection::select_files(path, &lowered)
                    .map_err(ConnectError::UnsupportedPlan)?
                {
                    None => self.sql.read_parquet_with_schema(path, read_schema).await?,
                    Some(files) => self.read_selected_files("Parquet", files, read_schema).await?,
                };
                if let (Some(schema), false) = (&schema, reinterpret.is_empty()) {
                    let columns = reinterpret
                        .iter()
                        .map(|(index, _, bytes)| {
                            let field = schema.field(*index);
                            let udf = engine_sql::parquet_user_schema::reinterpret_udf(field.data_type().clone(), *bytes);
                            (field.name().clone(), udf.call(vec![datafusion::prelude::ident(field.name())]))
                        })
                        .collect();
                    query = query.with_columns(columns)?;
                }
                match mismatch {
                    Some(message) => self
                        .sql
                        .read_table_provider(Arc::new(engine_sql::parquet_user_schema::FailingScan {
                            schema: query.arrow_schema(),
                            message,
                        }))
                        .map_err(ConnectError::Sql),
                    None => Ok(query),
                }
            }
            "avro" => {
                if !options.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "native Avro reader options are not implemented yet".into(),
                    ));
                }
                let schema = schema.map(parse_spark_schema).transpose()?;
                match file_selection::sink_files(path).map_err(ConnectError::UnsupportedPlan)? {
                    Some(files) => self.read_selected_files("Avro", files, schema).await,
                    None => Ok(self.sql.read_avro_with_schema(path, schema).await?),
                }
            }
            "delta" => {
                if !options.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "native Delta reader options are not implemented yet".into(),
                    ));
                }
                let query = self.sql.read_delta(path).await?;
                match schema {
                    Some(schema) => {
                        let schema = parse_spark_schema(schema)?;
                        apply_data_source_schema(&self.sql, query, schema)
                    }
                    None => Ok(query),
                }
            }
            "ailake" => {
                if !options.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "native AiLake reader options are not implemented yet".into(),
                    ));
                }
                let query = self.sql.read_ailake(path).await?;
                match schema {
                    Some(schema) => {
                        let schema = parse_spark_schema(schema)?;
                        apply_data_source_schema(&self.sql, query, schema)
                    }
                    None => Ok(query),
                }
            }
            "iceberg" => {
                if !options.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "native Iceberg reader options are not implemented yet".into(),
                    ));
                }
                let query = self.sql.read_iceberg(path).await?;
                match schema {
                    Some(schema) => {
                        let schema = parse_spark_schema(schema)?;
                        apply_data_source_schema(&self.sql, query, schema)
                    }
                    None => Ok(query),
                }
            }
            "orc" => {
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let merge_schema = option_bool(&options, "mergeschema")?.unwrap_or(false);
                if merge_schema {
                    return Err(ConnectError::UnsupportedPlan(
                        "native ORC reader does not yet merge schemas across files; set mergeSchema=false or provide a schema".into(),
                    ));
                }
                let unsupported = options
                    .keys()
                    .filter(|key| {
                        !matches!(key.as_str(), "mergeschema" | "compression" | "codec")
                            && !file_selection::FILE_SELECTION_OPTIONS.contains(&key.as_str())
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if !unsupported.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "native ORC reader does not yet support options: {}",
                        unsupported.join(", ")
                    )));
                }
                let local_dir = !engine_sql::is_object_store_path(path)
                    && std::path::Path::new(path.strip_prefix("file://").unwrap_or(path)).is_dir();
                // Partitioned directories and file selection read file by file.
                let files = if local_dir {
                    let files = file_selection::list_files(path, &options)
                        .map_err(ConnectError::UnsupportedPlan)?;
                    let selecting = file_selection::FILE_SELECTION_OPTIONS
                        .iter()
                        .any(|key| options.contains_key(*key));
                    let sink = std::path::Path::new(path.strip_prefix("file://").unwrap_or(path))
                        .join("_spark_metadata")
                        .is_dir();
                    (selecting
                        || sink
                        || files.is_empty()
                        || files.iter().any(|file| !file.partitions.is_empty()))
                    .then_some(files)
                } else {
                    None
                };
                let query = if let Some(files) = files {
                    let schema = schema.map(parse_spark_schema).transpose()?;
                    let query = self.read_selected_files("ORC", files, schema.clone()).await?;
                    return match schema {
                        Some(schema) => apply_data_source_schema(&self.sql, query, schema),
                        None => Ok(query),
                    };
                } else if engine_sql::is_object_store_path(path) {
                    self.sql.read_orc_remote(path, None).await?
                } else {
                    self.sql.read_orc(path)?
                };
                match schema {
                    Some(schema) => {
                        let schema = parse_spark_schema(schema)?;
                        apply_data_source_schema(&self.sql, query, schema)
                    }
                    None => Ok(query),
                }
            }
            "arrow" | "arrow_ipc" => {
                if schema.is_some() || !options.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "native Arrow reader does not accept Spark data source options".into(),
                    ));
                }
                Ok(self.sql.read_arrow(path).await?)
            }
            "text" => {
                // An explicit schema renames the single string column.
                let column = match schema.map(parse_spark_schema).transpose()? {
                    None => None,
                    Some(schema) => {
                        if schema.fields().len() != 1 {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "[TEXT_DATA_SOURCE_SUPPORTS_ONLY_A_SINGLE_COLUMN] Text data source supports only a single column, and you have {} columns. SQLSTATE: 42K0B",
                                schema.fields().len()
                            )));
                        }
                        let field = schema.field(0);
                        if !matches!(field.data_type(), ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View) {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Text datasource doesn't support the column `{}` of the type \"{}\". SQLSTATE: 0A000",
                                field.name(),
                                spark_simple_string(field.data_type()).unwrap_or_default().to_ascii_uppercase()
                            )));
                        }
                        Some(field.name().clone())
                    }
                };
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let wholetext = option_bool(&options, "wholetext")?.unwrap_or(false);
                let line_sep = options.get("linesep").copied().filter(|_| !wholetext);
                let unsupported = options
                    .keys()
                    .filter(|key| !matches!(key.as_str(), "wholetext" | "linesep" | "compression" | "codec"))
                    .cloned()
                    .collect::<Vec<_>>();
                if !unsupported.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "native text reader does not yet support options: {}",
                        unsupported.join(", ")
                    )));
                }
                let whole = wholetext || line_sep.is_some();
                let sink = if engine_sql::is_object_store_path(path) {
                    None
                } else if has_visible_subdirectory(path) {
                    // Spark reads the top-level files and `k=v` directories,
                    // not other subdirectories.
                    Some(file_selection::list_files(path, &HashMap::new()).map_err(ConnectError::UnsupportedPlan)?)
                } else {
                    file_selection::sink_files(path).map_err(ConnectError::UnsupportedPlan)?
                };
                let mut query = if let Some(files) = sink {
                    let format = if whole { "TextWhole" } else { "Text" };
                    let schema = Arc::new(Schema::new(vec![Field::new("value", ArrowDataType::Utf8, true)]));
                    self.read_selected_files(format, files, Some(schema)).await?
                } else if engine_sql::is_object_store_path(path) {
                    self.sql.read_text_remote(path, whole).await?
                } else {
                    self.sql
                        .read_text_with_wholetext(path, whole)
                        .map_err(ConnectError::Sql)?
                };
                if let Some(separator) = line_sep {
                    // Each file split on the separator; a trailing one ends
                    // the last line instead of starting an empty one.
                    use std::sync::atomic::{AtomicUsize, Ordering};
                    static TEXT_VIEW: AtomicUsize = AtomicUsize::new(0);
                    let view = format!(
                        "__spark_text_linesep_{}",
                        TEXT_VIEW.fetch_add(1, Ordering::Relaxed)
                    );
                    self.sql.register_view(&view, &query, true)?;
                    let sep = format!("'{}'", separator.replace('\'', "''"));
                    query = self
                        .sql
                        .sql(&format!(
                            "SELECT CAST(unnest(string_to_array(CASE WHEN ends_with(value, {sep}) THEN substr(value, 1, length(value) - length({sep})) ELSE value END, {sep})) AS STRING) AS value FROM {view} WHERE value <> ''"
                        ))
                        .await?;
                }
                match column {
                    Some(name) if name != "value" => {
                        Ok(query.with_column_renamed("value", &name)?)
                    }
                    _ => Ok(query),
                }
            }
            "xml" => {
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let xml_options = xml_source::XmlOptions::parse(&options, false)
                    .map_err(ConnectError::UnsupportedPlan)?;
                let schema = schema.map(parse_spark_schema).transpose()?;
                let mut selection = options.clone();
                selection.insert("recursivefilelookup".into(), "true");
                let files = file_selection::select_files(path, &selection)
                    .map_err(ConnectError::UnsupportedPlan)?
                    .unwrap_or_default()
                    .into_iter()
                    .map(|file| file.path)
                    .collect::<Vec<_>>();
                let time_zone = self
                    .sql
                    .get_spark_config("spark.sql.session.timeZone")
                    .unwrap_or_else(|| "UTC".into());
                let (schema, batch) = xml_source::read_xml(&files, &xml_options, schema, &time_zone)
                    .map_err(ConnectError::UnsupportedPlan)?;
                Ok(self.sql.read_batches(schema, vec![vec![batch]])?)
            }
            "binaryfile" => {
                if let Some(schema) = schema {
                    binary_file::check_user_schema(parse_spark_schema(schema)?.as_ref())?;
                }
                let options = options
                    .iter()
                    .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                    .collect::<HashMap<_, _>>();
                let (schema, partitions) = binary_file::read(path, &options)?;
                Ok(self.sql.read_batches(schema, partitions)?)
            }
            _ => Err(ConnectError::UnsupportedPlan(format!(
                "native data source format {format} is not supported"
            ))),
        }
    }

    async fn plan_nearest_by_join(
        &self,
        nearest: &proto::NearestByJoin,
    ) -> Result<NativeQuery, ConnectError> {
        const MAX_PAIRS: u64 = 5_000_000;
        const LEFT_ROW_ID: &str = "__spark_nearest_left_row_id";
        const RANKING_VALUE: &str = "__spark_nearest_ranking_value";

        let left_relation = nearest.left.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("NearestByJoin has no left input".into())
        })?;
        let right_relation = nearest.right.as_ref().ok_or_else(|| {
            ConnectError::UnsupportedPlan("NearestByJoin has no right input".into())
        })?;
        if !(1..=100_000).contains(&nearest.num_results) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NearestByJoin num_results must be between 1 and 100000, received {}",
                nearest.num_results
            )));
        }
        let join_type = match nearest.join_type.to_ascii_lowercase().as_str() {
            "inner" => JoinType::Inner,
            "leftouter" => JoinType::Left,
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "NearestByJoin join_type must be inner or leftouter, received {other}"
                )));
            }
        };
        let mode = nearest.mode.to_ascii_lowercase();
        if mode != "exact" && mode != "approx" {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NearestByJoin mode must be exact or approx, received {}",
                nearest.mode
            )));
        }
        let descending = match nearest.direction.to_ascii_lowercase().as_str() {
            "distance" => false,
            "similarity" => true,
            other => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "NearestByJoin direction must be distance or similarity, received {other}"
                )));
            }
        };

        let left = self.plan_relation(left_relation).await?;
        let right = self.plan_relation(right_relation).await?;
        let left_schema = left.arrow_schema();
        let right_schema = right.arrow_schema();
        let left_names = left.column_names();
        let right_names = right.column_names();
        let ambiguous = left_names
            .iter()
            .filter(|name| right_names.contains(*name))
            .cloned()
            .collect::<Vec<_>>();
        if !ambiguous.is_empty() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NearestByJoin currently requires distinct left/right column names; ambiguous names: {}",
                ambiguous.join(", ")
            )));
        }

        let left_internal_names = left_names
            .iter()
            .enumerate()
            .map(|(index, _)| format!("__spark_nearest_left_{index}"))
            .collect::<Vec<_>>();
        let right_internal_names = right_names
            .iter()
            .enumerate()
            .map(|(index, _)| format!("__spark_nearest_right_{index}"))
            .collect::<Vec<_>>();
        let left_renamed = left.rename_columns(&left_internal_names)?;
        let right_renamed = right.rename_columns(&right_internal_names)?;
        let left_batches = left_renamed.collect().await?;
        let right_batches = right_renamed.collect().await?;
        let left_rows = left_batches
            .iter()
            .map(|batch| batch.num_rows() as u64)
            .sum::<u64>();
        let right_rows = right_batches
            .iter()
            .map(|batch| batch.num_rows() as u64)
            .sum::<u64>();
        if left_rows.saturating_mul(right_rows) > MAX_PAIRS {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NearestByJoin local execution is capped at {MAX_PAIRS} candidate pairs, requested {} x {}",
                left_rows, right_rows
            )));
        }

        // A per-query row id keeps duplicate left rows independent, including
        // rows whose values are identical. This is local and eager because the
        // Connect planner currently has no distributed row-id operator.
        let mut left_fields = left_renamed
            .arrow_schema()
            .fields()
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        left_fields.push(Arc::new(Field::new(
            LEFT_ROW_ID,
            ArrowDataType::UInt64,
            false,
        )));
        let left_with_id_schema = Arc::new(Schema::new(left_fields));
        let mut next_id = 0u64;
        let mut left_with_id_batches = Vec::with_capacity(left_batches.len());
        for batch in left_batches {
            let count = batch.num_rows();
            let ids = (0..count)
                .map(|_| {
                    let value = next_id;
                    next_id = next_id.wrapping_add(1);
                    value
                })
                .collect::<Vec<_>>();
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from(ids)));
            left_with_id_batches.push(RecordBatch::try_new(
                Arc::clone(&left_with_id_schema),
                columns,
            )?);
        }
        let left = self
            .sql
            .read_batches(left_with_id_schema, vec![left_with_id_batches])?;
        let right = self
            .sql
            .read_batches(right_renamed.arrow_schema(), vec![right_batches])?;

        let mut ranking_expression = nearest
            .ranking_expression
            .as_ref()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan("NearestByJoin has no ranking_expression".into())
            })
            .and_then(|expression| connect_expression(expression, &self.sql))?;
        if mode == "exact" && ranking_expression.is_volatile() {
            return Err(ConnectError::UnsupportedPlan(
                "NearestByJoin exact mode requires a deterministic ranking expression".into(),
            ));
        }
        let mut column_mapping = HashMap::with_capacity(left_names.len() + right_names.len());
        for (name, internal) in left_names.iter().zip(&left_internal_names) {
            column_mapping.insert(name.clone(), internal.clone());
        }
        for (name, internal) in right_names.iter().zip(&right_internal_names) {
            column_mapping.insert(name.clone(), internal.clone());
        }
        ranking_expression = ranking_expression
            .transform_down(|expression| match &expression {
                Expr::Column(column) if column.relation.is_none() => {
                    let identifier = column.name.trim_matches('`');
                    let identifier = identifier.rsplit('.').next().unwrap_or(identifier);
                    match column_mapping.get(identifier) {
                        Some(internal) => Ok(Transformed::yes(col(internal))),
                        None => Err(datafusion::common::DataFusionError::Plan(format!(
                            "NearestByJoin ranking expression references unknown column {}",
                            column.name
                        ))),
                    }
                }
                _ => Ok(Transformed::no(expression)),
            })?
            .data;

        let joined = left.join_using(&right, join_type, &[], &[], Some(lit(true)))?;
        let scored = joined.with_column(RANKING_VALUE, ranking_expression)?;
        let ranking_type = scored
            .arrow_schema()
            .field_with_name(RANKING_VALUE)?
            .data_type()
            .clone();
        let orderable = ranking_type.is_numeric()
            || matches!(
                ranking_type,
                ArrowDataType::Boolean
                    | ArrowDataType::Utf8
                    | ArrowDataType::LargeUtf8
                    | ArrowDataType::Utf8View
                    | ArrowDataType::Date32
                    | ArrowDataType::Date64
                    | ArrowDataType::Time32(_)
                    | ArrowDataType::Time64(_)
                    | ArrowDataType::Timestamp(_, _)
                    | ArrowDataType::Decimal128(_, _)
                    | ArrowDataType::Decimal256(_, _)
            );
        if !orderable {
            return Err(ConnectError::UnsupportedPlan(format!(
                "NearestByJoin ranking expression has non-orderable type {ranking_type}"
            )));
        }
        let ordered = scored.sort(vec![
            datafusion::logical_expr::SortExpr::new(col(LEFT_ROW_ID), true, false),
            datafusion::logical_expr::SortExpr::new(col(RANKING_VALUE), !descending, false),
        ])?;
        let ordered_batches = ordered.collect().await?;
        let ordered_schema = ordered.arrow_schema();
        let joined_batch = if ordered_batches.is_empty() {
            let arrays = ordered_schema
                .fields()
                .iter()
                .map(|field| new_empty_array(field.data_type()))
                .collect::<Vec<_>>();
            RecordBatch::try_new(ordered_schema.clone(), arrays)?
        } else {
            datafusion::arrow::compute::concat_batches(&ordered_schema, &ordered_batches)?
        };
        let row_id_index = left_internal_names.len();
        let row_ids = joined_batch
            .column(row_id_index)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(
                    "NearestByJoin internal left row id has invalid type".into(),
                )
            })?;
        let mut retained_per_left = HashMap::<u64, i32>::new();
        let mut selected = Vec::<u32>::new();
        for row in 0..joined_batch.num_rows() {
            let row_id = row_ids.value(row);
            let retained = retained_per_left.entry(row_id).or_default();
            if *retained < nearest.num_results {
                selected.push(u32::try_from(row).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "NearestByJoin local result exceeds Arrow row index capacity".into(),
                    )
                })?);
                *retained += 1;
            }
        }
        let take_indices = UInt32Array::from(selected);
        let mut output_fields = left_schema.fields().iter().cloned().collect::<Vec<_>>();
        output_fields.extend(right_schema.fields().iter().cloned());
        let output_schema = Arc::new(Schema::new(output_fields));
        let output_column_indices = (0..left_internal_names.len()).chain(
            (left_internal_names.len() + 1)
                ..(left_internal_names.len() + 1 + right_internal_names.len()),
        );
        let output_columns = output_column_indices
            .map(|joined_column| {
                datafusion::arrow::compute::take(
                    joined_batch.column(joined_column),
                    &take_indices,
                    None,
                )
                .map_err(ConnectError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let output_batch = RecordBatch::try_new(output_schema.clone(), output_columns)?;
        self.sql
            .read_batches(output_schema, vec![vec![output_batch]])
            .map_err(ConnectError::Sql)
    }

    async fn repartition_by_hash(
        &self,
        query: NativeQuery,
        partition_exprs: &[proto::Expression],
        partition_count: usize,
    ) -> Result<NativeQuery, ConnectError> {
        const MAX_LOCAL_REPARTITION_PARTITIONS: usize = 4_096;
        const MAX_LOCAL_REPARTITION_ROWS: usize = 5_000_000;
        const MAX_LOCAL_REPARTITION_BYTES: usize = 128 * 1024 * 1024;
        const MAX_LOCAL_REPARTITION_BATCHES: usize = 1_000_000;

        if partition_count == 0 || partition_count > MAX_LOCAL_REPARTITION_PARTITIONS {
            return Err(ConnectError::UnsupportedPlan(format!(
                "local hash repartition supports 1..={MAX_LOCAL_REPARTITION_PARTITIONS} partitions"
            )));
        }
        if partition_exprs.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "hash repartition requires at least one partition expression".into(),
            ));
        }

        let schema = query.arrow_schema();
        let mut projection = schema
            .fields()
            .iter()
            .map(|field| col(field.name()).alias(field.name()))
            .collect::<Vec<_>>();
        let mut hidden_names = Vec::with_capacity(partition_exprs.len());
        let mut used_names = schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<std::collections::HashSet<_>>();
        for (index, expression) in partition_exprs.iter().enumerate() {
            let mut name = format!("__spark_repartition_key_{index}");
            while used_names.contains(&name) {
                name.push('_');
            }
            used_names.insert(name.clone());
            projection.push(connect_expression(expression, &self.sql)?.alias(&name));
            hidden_names.push(name);
        }

        let projected = query
            .select(projection)
            .map_err(ConnectError::Sql)?
            .limit(0, Some(MAX_LOCAL_REPARTITION_ROWS + 1))
            .map_err(ConnectError::Sql)?;
        let mut output_partitions = vec![Vec::<RecordBatch>::new(); partition_count];
        let mut total_rows = 0_usize;
        let mut total_bytes = 0_usize;
        let mut total_batches = 0_usize;
        for batch in projected.collect_partitioned().await?.into_iter().flatten() {
            total_rows = total_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("local hash repartition row count overflow".into())
            })?;
            if total_rows > MAX_LOCAL_REPARTITION_ROWS {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "local hash repartition supports at most {MAX_LOCAL_REPARTITION_ROWS} rows"
                )));
            }
            total_bytes = total_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "local hash repartition byte count overflow".into(),
                    )
                })?;
            if total_bytes > MAX_LOCAL_REPARTITION_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "local hash repartition supports at most {MAX_LOCAL_REPARTITION_BYTES} bytes of Arrow arrays"
                )));
            }
            let mut selected_rows = HashMap::<usize, Vec<u32>>::new();
            selected_rows
                .try_reserve(batch.num_rows().min(partition_count))
                .map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot allocate local hash repartition groups: {error}"
                    ))
                })?;
            for row in 0..batch.num_rows() {
                let mut hash = 42_i32;
                for (index, _) in hidden_names.iter().enumerate() {
                    let value = ScalarValue::try_from_array(
                        batch.column(schema.fields().len() + index),
                        row,
                    )
                    .map_err(ConnectError::Sql)?;
                    hash = spark_murmur3_hash(&value, hash)?;
                }
                let partition = (hash as i64).rem_euclid(partition_count as i64) as usize;
                let indices = selected_rows.entry(partition).or_default();
                indices.try_reserve(1).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot allocate local hash repartition indices: {error}"
                    ))
                })?;
                indices.push(u32::try_from(row).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "hash repartition input batch exceeds Arrow index range".into(),
                    )
                })?);
            }

            for (partition, selected) in selected_rows {
                total_batches = total_batches.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "local hash repartition batch count overflow".into(),
                    )
                })?;
                if total_batches > MAX_LOCAL_REPARTITION_BATCHES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local hash repartition supports at most {MAX_LOCAL_REPARTITION_BATCHES} output batches"
                    )));
                }
                let indices = UInt32Array::from(selected);
                let columns = batch
                    .columns()
                    .iter()
                    .take(schema.fields().len())
                    .map(|column| datafusion::arrow::compute::take(column.as_ref(), &indices, None))
                    .collect::<Result<Vec<_>, _>>()?;
                output_partitions[partition]
                    .push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
            }
        }

        self.sql
            .read_batches(schema, output_partitions)
            .map_err(ConnectError::Sql)
    }

    async fn repartition_by_id(
        &self,
        query: NativeQuery,
        partition_id: &proto::Expression,
        partition_count: usize,
    ) -> Result<NativeQuery, ConnectError> {
        const MAX_LOCAL_REPARTITION_PARTITIONS: usize = 4_096;
        const MAX_LOCAL_REPARTITION_ROWS: usize = 5_000_000;
        const MAX_LOCAL_REPARTITION_BYTES: usize = 128 * 1024 * 1024;
        const MAX_LOCAL_REPARTITION_BATCHES: usize = 1_000_000;

        if partition_count == 0 || partition_count > MAX_LOCAL_REPARTITION_PARTITIONS {
            return Err(ConnectError::UnsupportedPlan(format!(
                "local ID repartition supports 1..={MAX_LOCAL_REPARTITION_PARTITIONS} partitions"
            )));
        }

        let schema = query.arrow_schema();
        let mut projection = schema
            .fields()
            .iter()
            .map(|field| col(field.name()).alias(field.name()))
            .collect::<Vec<_>>();
        let mut hidden_name = "__spark_repartition_id".to_owned();
        while schema
            .fields()
            .iter()
            .any(|field| field.name() == &hidden_name)
        {
            hidden_name.push('_');
        }
        projection.push(connect_expression(partition_id, &self.sql)?.alias(&hidden_name));
        let projected = query
            .select(projection)
            .map_err(ConnectError::Sql)?
            .limit(0, Some(MAX_LOCAL_REPARTITION_ROWS + 1))
            .map_err(ConnectError::Sql)?;
        let projected_schema = projected.arrow_schema();
        let id_type = projected_schema.field(schema.fields().len()).data_type();
        if !matches!(
            id_type,
            ArrowDataType::Int8
                | ArrowDataType::Int16
                | ArrowDataType::Int32
                | ArrowDataType::Int64
        ) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "repartitionById requires an integral partition ID, got {id_type}"
            )));
        }

        let mut output_partitions = vec![Vec::<RecordBatch>::new(); partition_count];
        let mut total_rows = 0_usize;
        let mut total_bytes = 0_usize;
        let mut total_batches = 0_usize;
        for batch in projected.collect_partitioned().await?.into_iter().flatten() {
            total_rows = total_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("local ID repartition row count overflow".into())
            })?;
            if total_rows > MAX_LOCAL_REPARTITION_ROWS {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "local ID repartition supports at most {MAX_LOCAL_REPARTITION_ROWS} rows"
                )));
            }
            total_bytes = total_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("local ID repartition byte count overflow".into())
                })?;
            if total_bytes > MAX_LOCAL_REPARTITION_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "local ID repartition supports at most {MAX_LOCAL_REPARTITION_BYTES} bytes of Arrow arrays"
                )));
            }
            let mut selected_rows = HashMap::<usize, Vec<u32>>::new();
            selected_rows
                .try_reserve(batch.num_rows().min(partition_count))
                .map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot allocate local ID repartition groups: {error}"
                    ))
                })?;
            let id_column = batch.column(schema.fields().len());
            for row in 0..batch.num_rows() {
                let value =
                    ScalarValue::try_from_array(id_column, row).map_err(ConnectError::Sql)?;
                let partition_id = match value {
                    ScalarValue::Int8(None)
                    | ScalarValue::Int16(None)
                    | ScalarValue::Int32(None)
                    | ScalarValue::Int64(None) => 0,
                    ScalarValue::Int8(Some(value)) => i64::from(value),
                    ScalarValue::Int16(Some(value)) => i64::from(value),
                    ScalarValue::Int32(Some(value)) => i64::from(value),
                    ScalarValue::Int64(Some(value)) => value,
                    _ => {
                        return Err(ConnectError::UnsupportedPlan(
                            "repartitionById requires a signed integral partition ID".into(),
                        ));
                    }
                };
                let partition = partition_id.rem_euclid(partition_count as i64) as usize;
                let indices = selected_rows.entry(partition).or_default();
                indices.try_reserve(1).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot allocate local ID repartition indices: {error}"
                    ))
                })?;
                indices.push(u32::try_from(row).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "ID repartition input batch exceeds Arrow index range".into(),
                    )
                })?);
            }

            for (partition, selected) in selected_rows {
                total_batches = total_batches.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "local ID repartition batch count overflow".into(),
                    )
                })?;
                if total_batches > MAX_LOCAL_REPARTITION_BATCHES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local ID repartition supports at most {MAX_LOCAL_REPARTITION_BATCHES} output batches"
                    )));
                }
                let indices = UInt32Array::from(selected);
                let columns = batch
                    .columns()
                    .iter()
                    .take(schema.fields().len())
                    .map(|column| datafusion::arrow::compute::take(column.as_ref(), &indices, None))
                    .collect::<Result<Vec<_>, _>>()?;
                output_partitions[partition]
                    .push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
            }
        }

        self.sql
            .read_batches(schema, output_partitions)
            .map_err(ConnectError::Sql)
    }

    async fn repartition_by_range(
        &self,
        query: NativeQuery,
        partition_exprs: &[proto::Expression],
        output_count: usize,
    ) -> Result<NativeQuery, ConnectError> {
        const MAX_RANGE_PARTITIONS: usize = 4_096;
        const MAX_RANGE_ROWS: usize = 1_000_000;
        const MAX_RANGE_ARROW_BYTES: usize = 128 * 1024 * 1024;
        const MAX_RANGE_OUTPUT_BATCHES: usize = 1_000_000;

        if output_count == 0 || output_count > MAX_RANGE_PARTITIONS {
            return Err(ConnectError::UnsupportedPlan(format!(
                "local repartitionByRange supports 1..={MAX_RANGE_PARTITIONS} partitions"
            )));
        }
        if partition_exprs.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "repartitionByRange requires at least one sort expression".into(),
            ));
        }
        let output_schema = query.arrow_schema();
        if output_schema.fields().is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "local repartitionByRange does not support zero-column input".into(),
            ));
        }

        let mut keyed_query = query.clone();
        let mut sort_exprs = Vec::with_capacity(partition_exprs.len());
        let mut key_columns = Vec::with_capacity(partition_exprs.len());
        let mut used_names = output_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<std::collections::HashSet<_>>();
        for (index, expression) in partition_exprs.iter().enumerate() {
            let Some(proto::expression::ExprType::SortOrder(order)) = expression.expr_type.as_ref()
            else {
                return Err(ConnectError::UnsupportedPlan(
                    "repartitionByRange requires SortOrder expressions".into(),
                ));
            };
            if !matches!(order.direction, 1 | 2) || !matches!(order.null_ordering, 0 | 1 | 2) {
                return Err(ConnectError::UnsupportedPlan(
                    "repartitionByRange has an invalid sort direction or null ordering".into(),
                ));
            }
            let sort_order = connect_sort_order(order, &self.sql)?;
            let mut key_name = format!("__spark_range_key_{index}");
            while !used_names.insert(key_name.clone()) {
                key_name.push('_');
            }
            keyed_query = keyed_query.with_column(&key_name, sort_order.expr.clone())?;
            sort_exprs.push(datafusion::logical_expr::SortExpr::new(
                col(&key_name),
                sort_order.asc,
                sort_order.nulls_first,
            ));
            key_columns.push(output_schema.fields().len() + index);
        }

        // Bound the input before the local sort so a large source cannot be
        // fully collected just to calculate range boundaries.
        let bounded_query = keyed_query
            .limit(0, Some(MAX_RANGE_ROWS + 1))
            .map_err(ConnectError::Sql)?;
        let input_partitions = bounded_query.collect_partitioned().await?;
        let mut input_batches = Vec::new();
        let mut input_rows = 0_usize;
        let mut input_bytes = 0_usize;
        for batch in input_partitions.into_iter().flatten() {
            input_rows = input_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("range partition row count overflow".into())
            })?;
            input_bytes = input_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("range partition byte count overflow".into())
                })?;
            if input_rows > MAX_RANGE_ROWS || input_bytes > MAX_RANGE_ARROW_BYTES {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "local repartitionByRange supports at most {MAX_RANGE_ROWS} rows or {MAX_RANGE_ARROW_BYTES} Arrow bytes"
                )));
            }
            input_batches.push(batch);
        }

        let keyed_schema = keyed_query.arrow_schema();
        let local_input = self
            .sql
            .read_batches(keyed_schema, vec![input_batches])
            .map_err(ConnectError::Sql)?;
        let sorted = local_input.sort(sort_exprs).map_err(ConnectError::Sql)?;
        let sorted_batches = sorted.collect().await?;
        let mut batch_starts = Vec::with_capacity(sorted_batches.len() + 1);
        let mut total_rows = 0_usize;
        let mut total_bytes = 0_usize;
        for batch in &sorted_batches {
            batch_starts.push(total_rows);
            total_rows = total_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("sorted range row count overflow".into())
            })?;
            total_bytes = total_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("sorted range byte count overflow".into())
                })?;
        }
        batch_starts.push(total_rows);
        if total_rows != input_rows || total_bytes > MAX_RANGE_ARROW_BYTES {
            return Err(ConnectError::UnsupportedPlan(format!(
                "local repartitionByRange sorted output exceeds the row or {MAX_RANGE_ARROW_BYTES}-byte limit"
            )));
        }

        let mut boundaries = Vec::with_capacity(output_count + 1);
        boundaries.push(0_usize);
        let mut has_trailing_tie_boundary = false;
        for partition in 1..output_count {
            let numerator = total_rows.saturating_mul(partition);
            let target = numerator.saturating_add(output_count - 1) / output_count;
            let mut boundary = target.max(*boundaries.last().unwrap_or(&0));
            while boundary > 0
                && boundary < total_rows
                && range_keys_equal_at(
                    &sorted_batches,
                    &batch_starts,
                    &key_columns,
                    boundary - 1,
                    boundary,
                )?
            {
                boundary += 1;
            }
            if boundary == total_rows && boundary > target {
                has_trailing_tie_boundary = true;
            }
            boundaries.push(boundary);
        }
        boundaries.push(total_rows);
        boundaries.dedup();
        if has_trailing_tie_boundary {
            // RangePartitioner retains one upper partition when a selected
            // bound is the maximum key; equal maximum keys route below it.
            boundaries.push(total_rows);
        }
        if boundaries.len() == 1 {
            // Spark's RangePartitioner still exposes one partition for an empty
            // input, even though it has no range bounds.
            boundaries.push(total_rows);
        }
        let effective_partition_count = boundaries.len() - 1;

        let mut output_partitions = vec![Vec::<RecordBatch>::new(); effective_partition_count];
        let mut output_batches = 0_usize;
        for (batch_index, batch) in sorted_batches.iter().enumerate() {
            let batch_start = batch_starts[batch_index];
            let batch_end = batch_starts[batch_index + 1];
            for partition in 0..effective_partition_count {
                let start = batch_start.max(boundaries[partition]);
                let end = batch_end.min(boundaries[partition + 1]);
                if start >= end {
                    continue;
                }
                output_batches = output_batches.checked_add(1).ok_or_else(|| {
                    ConnectError::UnsupportedPlan("range output batch count overflow".into())
                })?;
                if output_batches > MAX_RANGE_OUTPUT_BATCHES {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "local repartitionByRange supports at most {MAX_RANGE_OUTPUT_BATCHES} output batches"
                    )));
                }
                let offset = start - batch_start;
                let length = end - start;
                let columns = (0..output_schema.fields().len())
                    .map(|column| batch.column(column).slice(offset, length))
                    .collect::<Vec<_>>();
                output_partitions[partition]
                    .push(RecordBatch::try_new(Arc::clone(&output_schema), columns)?);
            }
        }
        self.sql
            .read_batches(output_schema, output_partitions)
            .map_err(ConnectError::Sql)
    }

    fn plan_relation<'a>(
        &'a self,
        relation: &'a proto::Relation,
    ) -> Pin<Box<dyn Future<Output = Result<NativeQuery, ConnectError>> + Send + 'a>> {
        self.plan_relation_with_cache(relation, true)
    }

    fn plan_relation_with_cache<'a>(
        &'a self,
        relation: &'a proto::Relation,
        use_cache: bool,
    ) -> Pin<Box<dyn Future<Output = Result<NativeQuery, ConnectError>> + Send + 'a>> {
        Box::pin(async move {
            let query = self
                .plan_relation_with_cache_inner(relation, use_cache)
                .await?;
            rdd_accumulator_updates::bind(query)
        })
    }

    fn plan_relation_with_cache_inner<'a>(
        &'a self,
        relation: &'a proto::Relation,
        use_cache: bool,
    ) -> Pin<Box<dyn Future<Output = Result<NativeQuery, ConnectError>> + Send + 'a>> {
        Box::pin(async move {
            if self.restricted {
                restricted_relation_ok(relation)?;
            }
            check_dataframe_columns(relation)?;
            let cached = self
                .cached_relations
                .read()
                .map_err(|_| ConnectError::UnsupportedPlan("cache lock is poisoned".into()))?
                .iter()
                .find(|(cached_relation, _)| use_cache && cached_relation == relation)
                .map(|(_, cached)| cached.clone());
            if let Some(cached) = cached {
                return self.query_from_cache(cached).await;
            }
            if let Some(rewritten) = input_file::rewrite(self, relation).await? {
                return self.plan_relation(&rewritten).await;
            }
            match relation.rel_type.as_ref() {
                Some(proto::relation::RelType::Sql(sql)) => {
                    self.run_sql(&sql_params::bind_sql_parameters(sql)?).await
                }
                Some(proto::relation::RelType::Catalog(request)) => {
                    self.sync_catalog_tables().await?;
                    self.plan_catalog(request).await
                }
                Some(proto::relation::RelType::MapPartitions(map_partitions)) => {
                    python_map_partitions::execute(self, map_partitions).await
                }
                Some(proto::relation::RelType::GroupMap(group_map)) => {
                    python_group_map::execute(self, group_map).await
                }
                Some(proto::relation::RelType::ApplyInPandasWithState(state)) => {
                    python_group_map::execute_with_state(self, state).await
                }
                Some(proto::relation::RelType::CoGroupMap(co_group_map)) => {
                    python_cogroup_map::execute(self, co_group_map).await
                }
                Some(proto::relation::RelType::CollectMetrics(metrics)) => {
                    let input = metrics.input.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("CollectMetrics has no input relation".into())
                    })?;
                    self.plan_relation(input).await
                }
                Some(proto::relation::RelType::CachedLocalRelation(cached)) => {
                    self.plan_cached_local_relation(cached).await
                }
                Some(proto::relation::RelType::ChunkedCachedLocalRelation(cached)) => {
                    self.plan_chunked_local_relation(cached)
                }
                Some(proto::relation::RelType::LocalRelation(local)) => {
                    let Some(data) = local.data.as_ref() else {
                        // `createDataFrame([], schema)` / `emptyDataFrame`: schema only.
                        let schema = match local.schema.as_deref() {
                            Some(text) if !text.trim().is_empty() => parse_spark_schema(text)
                                .or_else(|_| {
                                    // `emptyDataFrame` sends an empty struct.
                                    if text.contains("\"fields\":[]") || text.trim() == "struct<>" {
                                        Ok(Arc::new(Schema::empty()))
                                    } else {
                                        Err(ConnectError::UnsupportedPlan(format!(
                                            "LocalRelation schema {text:?} could not be parsed"
                                        )))
                                    }
                                })?,
                            _ => Arc::new(Schema::empty()),
                        };
                        return self
                            .sql
                            .read_batches(unique_schema_names(schema), vec![Vec::new()])
                            .map_err(ConnectError::Sql);
                    };
                    let reader = StreamReader::try_new(std::io::Cursor::new(data), None)?;
                    let physical_schema = reader.schema();
                    let schema = unique_schema_names(local_relation_metadata_schema(
                        physical_schema,
                        local.schema.as_deref(),
                    )?);
                    let batches = reader.map(|batch| {
                        let batch = batch?;
                        // Zero-column batches (command results) carry only a row count.
                        RecordBatch::try_new_with_options(
                            schema.clone(),
                            batch.columns().to_vec(),
                            &datafusion::arrow::array::RecordBatchOptions::new()
                                .with_row_count(Some(batch.num_rows())),
                        )
                    }).collect::<Result<Vec<_>, _>>()?;
                    if schema.fields().is_empty() {
                        return self.sql.read_batches(schema, vec![batches]).map_err(ConnectError::Sql);
                    }
                    self.sql
                        .read_local_relation(schema, batches)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::CachedRemoteRelation(remote)) => {
                    let cached = self
                        .cached_remote_relations
                        .read()
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan(
                                "checkpoint relation lock is poisoned".into(),
                            )
                        })?
                        .get(&remote.relation_id)
                        .cloned()
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan(format!(
                                "cached remote relation {:?} was not found in this session",
                                remote.relation_id
                            ))
                        })?;
                    self.query_from_cache(cached).await
                }
                Some(proto::relation::RelType::Read(read)) => match read.read_type.as_ref() {
                    Some(proto::read::ReadType::NamedTable(table)) => {
                        // `spark.read.table`: view temporária, `db.t` ou `spark_catalog.db.t`.
                        let name = &table.unparsed_identifier;
                        let parts = parse_name_parts(name)?;
                        let candidate = match parts.as_slice() {
                            [catalog, database, table] if catalog == "spark_catalog" => {
                                format!("{database}.{table}")
                            }
                            _ => name.clone(),
                        };
                        match self.sql.table(&candidate).await {
                            Ok(query) => Ok(query),
                            Err(_) => Err(Self::catalog_object_not_found(name, None)),
                        }
                    }
                    Some(proto::read::ReadType::DataSource(source)) => {
                        let format = source
                            .format
                            .as_deref()
                            .unwrap_or("parquet")
                            .to_ascii_lowercase();
                        if format == "jdbc" {
                            return self.read_jdbc(source).await;
                        }
                        if format == "ducklake" || format == "duckdb" {
                            let batches = duckdb_plugin::read(
                                &format,
                                source.paths.first().map(String::as_str),
                                &source.options,
                            )
                            .await
                            .map_err(ConnectError::UnsupportedPlan)?;
                            let schema = match batches.first() {
                                Some(batch) => batch.schema(),
                                None => Arc::new(datafusion::arrow::datatypes::Schema::empty()),
                            };
                            return self
                                .sql
                                .read_batches(schema, vec![batches])
                                .map_err(ConnectError::Sql);
                        }
                        let schema = source
                            .schema
                            .as_deref()
                            .filter(|schema| !schema.trim().is_empty());
                        if read.is_streaming && (format == "rate" || format == "rate-micro-batch") {
                            let schema = streaming::rate_schema();
                            return self
                                .sql
                                .read_batches(schema, vec![Vec::new()])
                                .map_err(ConnectError::Sql);
                        }
                        let mut paths = source.paths.iter();
                        let first = paths.next().ok_or_else(|| {
                            ConnectError::UnsupportedPlan("file data source has no path".into())
                        })?;
                        let mut query = self
                            .read_data_source(&format, first, &source.options, schema)
                            .await?;
                        for path in paths {
                            let next = self
                                .read_data_source(&format, path, &source.options, schema)
                                .await?;
                            query = query.union(&next).map_err(ConnectError::Sql)?;
                        }
                        Ok(query)
                    }
                    None => Err(ConnectError::UnsupportedPlan(
                        "Read relation has no source".into(),
                    )),
                },
                Some(proto::relation::RelType::RelationChanges(changes)) => {
                    self.plan_relation_changes(changes).await
                }
                Some(proto::relation::RelType::MlRelation(ml)) => match ml.ml_type.as_ref() {
                    Some(proto::ml_relation::MlType::Transform(transform)) => {
                        self.ml_transform_query(transform).await
                    }
                    _ => Err(ConnectError::UnsupportedPlan(
                        "ML relation Fetch is not supported by the native engine yet".into(),
                    )),
                },
                Some(proto::relation::RelType::ShowString(show)) => {
                    if show.num_rows < 0 {
                        return Err(ConnectError::UnsupportedPlan(
                            "ShowString row count cannot be negative".into(),
                        ));
                    }
                    let input = show.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("ShowString has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let schema = query.arrow_schema();
                    let fetch = usize::try_from(show.num_rows)
                        .unwrap_or(0)
                        .saturating_add(1);
                    let batches = query.limit(0, Some(fetch))?.collect().await?;
                    // Spark renders zoned timestamps in the session time zone.
                    let batches = match self.sql.get_spark_config("spark.sql.session.timeZone") {
                        Some(zone) => batches
                            .iter()
                            .map(|batch| with_display_zone(batch, &zone))
                            .collect::<Result<Vec<_>, _>>()?,
                        None => batches,
                    };
                    let output = format_show_string(
                        schema.as_ref(),
                        &batches,
                        show.num_rows as usize,
                        show.truncate,
                        show.vertical,
                    )?;
                    let schema = Arc::new(Schema::new(vec![Field::new(
                        "show_string",
                        ArrowDataType::Utf8,
                        false,
                    )]));
                    let batch = RecordBatch::try_new(
                        Arc::clone(&schema),
                        vec![Arc::new(StringArray::from(vec![output]))],
                    )?;
                    self.sql.read_batch(batch).map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Describe(describe)) => {
                    let input = describe.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatDescribe has no input".into())
                    })?;
                    // `Dataset.describe`: select(cols).summary(count, mean, stddev, min, max).
                    let mut query = self.plan_relation(input).await?;
                    if !describe.cols.is_empty() {
                        query = query.select(
                            describe
                                .cols
                                .iter()
                                .map(|column| datafusion::prelude::ident(column))
                                .collect::<Vec<_>>(),
                        )?;
                    }
                    let statistics = ["count", "mean", "stddev", "min", "max"].map(str::to_owned);
                    self.spark_summary(query, &statistics).await
                }
                Some(proto::relation::RelType::Summary(summary)) => {
                    let input = summary.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatSummary has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    self.spark_summary(query, &summary.statistics).await
                }
                Some(proto::relation::RelType::Crosstab(crosstab)) => {
                    let input = crosstab.input.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatCrosstab has no input".into())
                    })?;
                    self.stat_crosstab(input, &crosstab.col1, &crosstab.col2)
                        .await
                }
                Some(proto::relation::RelType::FreqItems(freq_items)) => {
                    let input = freq_items.input.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatFreqItems has no input".into())
                    })?;
                    self.stat_freq_items(input, &freq_items.cols, freq_items.support)
                        .await
                }
                Some(proto::relation::RelType::SampleBy(sample_by)) => {
                    let input = sample_by.input.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatSampleBy has no input".into())
                    })?;
                    let column = sample_by.col.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatSampleBy has no column".into())
                    })?;
                    self.stat_sample_by(input, column, &sample_by.fractions, sample_by.seed)
                        .await
                }
                Some(proto::relation::RelType::Cov(covariance)) => {
                    let input = covariance.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatCov has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let input_schema = query.arrow_schema();
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let requested = [covariance.col1.clone(), covariance.col2.clone()];
                    let resolved =
                        resolve_connect_columns(&input_schema, &requested, case_sensitive, "cov")?;
                    for (name, resolved_name) in requested.iter().zip(&resolved) {
                        let field = input_schema
                            .field_with_name(resolved_name)
                            .map_err(ConnectError::Arrow)?;
                        if !field.data_type().is_numeric() {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "cov column {name:?} must be numeric, received {:?}",
                                field.data_type()
                            )));
                        }
                    }
                    query
                        .stat_cov(&resolved[0], &resolved[1])
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Corr(correlation)) => {
                    let method = correlation.method.as_deref().unwrap_or("pearson");
                    // Spark 4.3's StatFunctions validates `method == "pearson"`
                    // exactly; accepting casing variants silently diverges.
                    if method != "pearson" {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "native StatCorr supports Pearson only, received {method}"
                        )));
                    }
                    let input = correlation.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatCorr has no input".into())
                    })?;
                    self.plan_relation(input)
                        .await?
                        .stat_corr(&correlation.col1, &correlation.col2)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::ApproxQuantile(quantile)) => {
                    let input = quantile.input.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("StatApproxQuantile has no input".into())
                    })?;
                    self.stat_approx_quantile(
                        input,
                        &quantile.cols,
                        &quantile.probabilities,
                        quantile.relative_error,
                    )
                    .await
                }
                Some(proto::relation::RelType::Range(range)) => {
                    let partitions =
                        range
                            .num_partitions
                            .unwrap_or(engine_sql::spark_range::default_parallelism() as i32)
                            .try_into()
                            .map_err(|_| {
                            ConnectError::UnsupportedPlan(
                                "Range partition count must be positive".into(),
                            )
                        })?;
                    self.sql
                        .range(range.start.unwrap_or(0), range.end, range.step, partitions)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Sample(sample)) => {
                    let input = sample.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Sample has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let query = if sample.deterministic_order {
                        let order = query
                            .column_names()
                            .into_iter()
                            .map(|name| {
                                Expr::Column(datafusion::common::Column::new_unqualified(name))
                                    .sort(true, true)
                            })
                            .collect::<Vec<_>>();
                        if order.is_empty() {
                            return Err(ConnectError::UnsupportedPlan(
                                "deterministic Sample requires at least one sortable column".into(),
                            ));
                        }
                        // Spark's randomSplit sorts each partition (a local sort).
                        query.sort_within_partitions(order).map_err(ConnectError::Sql)?
                    } else {
                        query
                    };
                    let schema = query.arrow_schema();
                    let batches = query.collect_partitioned().await?;
                    let sampled = sample_arrow_batches(&schema, batches, sample)?;
                    self.sql
                        .read_batches(schema, sampled)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Repartition(repartition)) => {
                    if repartition.num_partitions <= 0 {
                        return Err(ConnectError::UnsupportedPlan(
                            "Repartition partition count must be positive".into(),
                        ));
                    }
                    let input = repartition.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Repartition has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    if repartition.shuffle.unwrap_or(false) {
                        const MAX_LOCAL_REPARTITION_PARTITIONS: usize = 4_096;
                        const MAX_LOCAL_REPARTITION_ROWS: usize = 5_000_000;
                        const MAX_LOCAL_REPARTITION_BYTES: usize = 128 * 1024 * 1024;
                        const MAX_LOCAL_REPARTITION_BATCHES: usize = 1_000_000;

                        let output_count = repartition.num_partitions as usize;
                        if output_count > MAX_LOCAL_REPARTITION_PARTITIONS {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "local repartition supports at most {MAX_LOCAL_REPARTITION_PARTITIONS} partitions"
                            )));
                        }
                        let schema = query.arrow_schema();
                        // Spark's round-robin exchange: each input partition is
                        // sorted by its rows' UnsafeRow hash
                        // (spark.sql.execution.sortBeforeRepartition), then deals
                        // rows from XORShiftRandom(partitionId).nextInt(n) + 1.
                        let mut output_partitions = vec![Vec::<RecordBatch>::new(); output_count];
                        let mut total_rows = 0_usize;
                        let mut total_bytes = 0_usize;
                        let mut output_batch_count = 0_usize;
                        let streams = query.execute_stream_partitioned().await?;
                        for (input_index, mut stream) in streams.into_iter().enumerate() {
                            let mut batches = Vec::new();
                            while let Some(batch) = stream.next().await {
                                let batch = batch?;
                                total_rows += batch.num_rows();
                                total_bytes += batch.get_array_memory_size();
                                if total_rows > MAX_LOCAL_REPARTITION_ROWS {
                                    return Err(ConnectError::UnsupportedPlan(format!(
                                        "local repartition supports at most {MAX_LOCAL_REPARTITION_ROWS} rows"
                                    )));
                                }
                                if total_bytes > MAX_LOCAL_REPARTITION_BYTES {
                                    return Err(ConnectError::UnsupportedPlan(format!(
                                        "local repartition supports at most {MAX_LOCAL_REPARTITION_BYTES} bytes of Arrow arrays"
                                    )));
                                }
                                batches.push(batch);
                            }
                            let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)?;
                            if batch.num_rows() == 0 {
                                continue;
                            }
                            let mut order = (0..batch.num_rows() as u32).collect::<Vec<_>>();
                            if let Some(hashes) = spark_unsafe_row_hashes(&batch) {
                                order.sort_by_key(|&row| hashes[row as usize]);
                            }
                            let mut position = i64::from(
                                SparkXorShiftRandom::new(input_index as i64)
                                    .next_int(output_count as i32),
                            );
                            let mut selected = vec![Vec::<u32>::new(); output_count];
                            for row in order {
                                position += 1;
                                selected[(position % output_count as i64) as usize].push(row);
                            }
                            for (partition, rows) in selected.into_iter().enumerate() {
                                if rows.is_empty() {
                                    continue;
                                }
                                output_batch_count += 1;
                                if output_batch_count > MAX_LOCAL_REPARTITION_BATCHES {
                                    return Err(ConnectError::UnsupportedPlan(format!(
                                        "local repartition supports at most {MAX_LOCAL_REPARTITION_BATCHES} output batches"
                                    )));
                                }
                                let indices = UInt32Array::from(rows);
                                let columns = batch
                                    .columns()
                                    .iter()
                                    .map(|column| {
                                        datafusion::arrow::compute::take(column.as_ref(), &indices, None)
                                    })
                                    .collect::<Result<Vec<_>, _>>()?;
                                output_partitions[partition]
                                    .push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
                            }
                        }
                        return self
                            .sql
                            .read_batches(schema, output_partitions)
                            .map_err(ConnectError::Sql);
                    }

                    // Coalesce is a narrow operation: preserve parent partition order and
                    // combine adjacent partitions. Spark cannot increase the number of
                    // partitions through this path.
                    let schema = query.arrow_schema();
                    let input_partitions = query.collect_partitioned().await?;
                    let input_count = input_partitions.len();
                    let output_count = (repartition.num_partitions as usize).min(input_count);
                    if output_count == input_count {
                        return Ok(query);
                    }
                    let mut output_partitions = vec![Vec::new(); output_count];
                    for (index, partition) in input_partitions.into_iter().enumerate() {
                        let output_index = index.saturating_mul(output_count) / input_count;
                        let output_index = output_index.min(output_count.saturating_sub(1));
                        output_partitions[output_index].extend(partition);
                    }
                    // One batch per partition: writers open a file per batch.
                    let output_partitions = output_partitions
                        .into_iter()
                        .map(|batches| {
                            datafusion::arrow::compute::concat_batches(&schema, &batches)
                                .map(|batch| vec![batch])
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    self.sql
                        .read_batches(schema, output_partitions)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::RepartitionByExpression(repartition)) => {
                    if repartition.num_partitions.is_some_and(|count| count <= 0) {
                        return Err(ConnectError::UnsupportedPlan(
                            "Repartition partition count must be positive".into(),
                        ));
                    }
                    let input = repartition.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("RepartitionByExpression has no input".into())
                    })?;
                    let has_range_order = repartition.partition_exprs.iter().any(|expression| {
                        matches!(
                            expression.expr_type.as_ref(),
                            Some(proto::expression::ExprType::SortOrder(_))
                        )
                    });
                    let direct_partition_id =
                        repartition
                            .partition_exprs
                            .first()
                            .and_then(|expression| match expression.expr_type.as_ref() {
                                Some(proto::expression::ExprType::DirectShufflePartitionId(
                                    marker,
                                )) => marker.child.as_deref(),
                                _ => None,
                            });
                    if let Some(partition_id) = direct_partition_id {
                        if repartition.partition_exprs.len() != 1 {
                            return Err(ConnectError::UnsupportedPlan(
                                "repartitionById requires exactly one partition ID expression"
                                    .into(),
                            ));
                        }
                        let partitions = repartition.num_partitions.unwrap_or(200) as usize;
                        let query = self.plan_relation(input).await?;
                        self.repartition_by_id(query, partition_id, partitions)
                            .await
                    } else if repartition.partition_exprs.iter().any(|expression| {
                        matches!(
                            expression.expr_type.as_ref(),
                            Some(proto::expression::ExprType::DirectShufflePartitionId(_))
                        )
                    }) {
                        Err(ConnectError::UnsupportedPlan(
                            "repartitionById requires exactly one partition ID expression".into(),
                        ))
                    } else if has_range_order {
                        if repartition.partition_exprs.iter().any(|expression| {
                            !matches!(
                                expression.expr_type.as_ref(),
                                Some(proto::expression::ExprType::SortOrder(_))
                            )
                        }) {
                            return Err(ConnectError::UnsupportedPlan(
                                "range repartition requires all partition expressions to be SortOrder"
                                    .into(),
                            ));
                        }
                        let partitions = repartition.num_partitions.unwrap_or(200) as usize;
                        let query = self.plan_relation(input).await?;
                        self.repartition_by_range(query, &repartition.partition_exprs, partitions)
                            .await
                    } else {
                        let partitions = repartition.num_partitions.unwrap_or(200) as usize;
                        let query = self.plan_relation(input).await?;
                        self.repartition_by_hash(query, &repartition.partition_exprs, partitions)
                            .await
                    }
                }
                Some(proto::relation::RelType::Hint(hint)) => {
                    let input = hint
                        .input
                        .as_ref()
                        .ok_or_else(|| ConnectError::UnsupportedPlan("Hint has no input".into()))?;
                    // Join and partitioning hints affect distributed physical planning, which
                    // is not part of the local executor yet; the relational result is unchanged.
                    self.plan_relation(input).await
                }
                Some(proto::relation::RelType::Unpivot(unpivot)) => {
                    let input = unpivot.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Unpivot has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let schema = query.arrow_schema();
                    let ids = unpivot
                        .ids
                        .iter()
                        .map(|expression| {
                            let name = connect_named_column(expression)?;
                            Ok((name, connect_expression(expression, &self.sql)?))
                        })
                        .collect::<Result<Vec<_>, ConnectError>>()?;
                    let values: Vec<String> = match unpivot.values.as_ref() {
                        Some(values) => values
                            .values
                            .iter()
                            .map(connect_named_column)
                            .collect::<Result<_, _>>()?,
                        None => {
                            let id_names = ids
                                .iter()
                                .map(|(name, _)| name.as_str())
                                .collect::<Vec<_>>();
                            schema
                                .fields()
                                .iter()
                                .map(|field| field.name().clone())
                                .filter(|name| !id_names.contains(&name.as_str()))
                                .collect()
                        }
                    };
                    if values.is_empty() {
                        return Err(ConnectError::UnsupportedPlan(
                            "Unpivot requires at least one value column".into(),
                        ));
                    }
                    unpivot_common_type(&schema, &values)?;
                    // O `Expand` do Spark emite, para cada linha, todas as colunas de
                    // valor em ordem: ordena a união por (linha de entrada, coluna).
                    const ROW: &str = "__spark_rust_unpivot_row";
                    const INDEX: &str = "__spark_rust_unpivot_index";
                    let numbered = query
                        .with_column(ROW, datafusion::functions_window::expr_fn::row_number())?;
                    let mut branches = values.into_iter().enumerate().map(|(index, name)| {
                        let mut projection = ids
                            .iter()
                            .map(|(_, expression)| expression.clone())
                            .collect::<Vec<_>>();
                        projection.push(lit(name.clone()).alias(&unpivot.variable_column_name));
                        projection.push(col(&name).alias(&unpivot.value_column_name));
                        projection.push(col(ROW));
                        projection.push(lit(index as i64).alias(INDEX));
                        numbered.select(projection).map_err(ConnectError::Sql)
                    });
                    let Some(result) = branches.next() else {
                        unreachable!("validated non-empty unpivot values")
                    };
                    let mut result_query = result?;
                    for branch in branches {
                        result_query = result_query.union(&branch?).map_err(ConnectError::Sql)?;
                    }
                    let output = result_query
                        .column_names()
                        .into_iter()
                        .filter(|name| name != ROW && name != INDEX)
                        .map(|name| datafusion::prelude::ident(name))
                        .collect::<Vec<_>>();
                    Ok(result_query
                        .sort(vec![col(ROW).sort(true, true), col(INDEX).sort(true, true)])?
                        .select(output)?)
                }
                Some(proto::relation::RelType::Transpose(transpose)) => {
                    let input = transpose.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Transpose has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    transpose_query(&self.sql, query, &transpose.index_columns).await
                }
                Some(proto::relation::RelType::ToSchema(to_schema)) => {
                    let input = to_schema.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("ToSchema has no input".into())
                    })?;
                    let desired = to_schema.schema.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("ToSchema has no schema".into())
                    })?;
                    let Some(proto::data_type::Kind::Struct(desired)) = desired.kind.as_ref()
                    else {
                        return Err(ConnectError::UnsupportedPlan(
                            "ToSchema requires a struct schema".into(),
                        ));
                    };
                    let query = self.plan_relation(input).await?;
                    let source_schema = query.arrow_schema();
                    let mut projection = Vec::with_capacity(desired.fields.len());
                    for field in &desired.fields {
                        let source = source_schema.field_with_name(&field.name).map_err(|_| {
                            ConnectError::UnsupportedPlan(format!(
                                "ToSchema field {} does not exist in the input",
                                field.name
                            ))
                        })?;
                        if source.is_nullable() && !field.nullable {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "ToSchema cannot make nullable field {} non-nullable",
                                field.name
                            )));
                        }
                        let target = field.data_type.as_ref().ok_or_else(|| {
                            ConnectError::UnsupportedPlan(format!(
                                "ToSchema field {} has no data type",
                                field.name
                            ))
                        })?;
                        let target = connect_data_type(target)?;
                        let expression = col(&field.name);
                        let expression = if source.data_type() == &target {
                            expression
                        } else {
                            // Nested STRUCT fields reconcile by name here.
                            engine_sql::spark_struct_cast::cast_by_name(
                                expression,
                                source.data_type(),
                                target.clone(),
                            )
                            .map_err(ConnectError::Sql)?
                        };
                        let expression = if field.nullable && !source.is_nullable() {
                            // The strict cast above handles conversion errors; this same-type
                            // try_cast only widens the declared output nullability.
                            datafusion::logical_expr::expr_fn::try_cast(expression, target)
                        } else {
                            expression
                        };
                        let metadata = connect_metadata_to_field(field.metadata.as_deref())?;
                        projection.push(expression.alias_with_metadata(&field.name, metadata));
                    }
                    query.select(projection).map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Tail(tail)) => {
                    if tail.limit < 0 {
                        return Err(ConnectError::UnsupportedPlan(
                            "Tail limit cannot be negative".into(),
                        ));
                    }
                    let input = tail
                        .input
                        .as_ref()
                        .ok_or_else(|| ConnectError::UnsupportedPlan("Tail has no input".into()))?;
                    let query = self.plan_relation(input).await?;
                    let schema = query.arrow_schema();
                    let batches = query.collect().await?;
                    let total_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                    let take_rows = (tail.limit as usize).min(total_rows);
                    let start = total_rows - take_rows;
                    let mut batch_offset = 0usize;
                    let mut tail_batches = Vec::new();
                    for batch in batches {
                        let batch_end = batch_offset + batch.num_rows();
                        let slice_start = start.max(batch_offset);
                        let slice_end = total_rows.min(batch_end);
                        if slice_start < slice_end {
                            tail_batches.push(
                                batch.slice(slice_start - batch_offset, slice_end - slice_start),
                            );
                        }
                        batch_offset = batch_end;
                    }
                    self.sql
                        .read_batches(schema, vec![tail_batches])
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Project(project)) => {
                    if let Some(rewritten) = generator_source_rewrite(project) {
                        return Box::pin(self.plan_relation(&rewritten)).await;
                    }
                    let input = project.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "Project without an input is not supported yet".into(),
                        )
                    })?;
                    let mut input = self.plan_relation(input).await?;
                    check_nondeterministic_aggregates(&project.expressions)?;
                    let input_field_names = input.column_names();
                    // `*`: each column with its qualifier (a join repeats names).
                    let input_columns = input.schema().columns();
                    // `struct('*')`, `array('*')`...: a star argument stands for
                    // every input column.
                    let expanded;
                    let project = if project
                        .expressions
                        .iter()
                        .any(has_star_argument)
                    {
                        let mut copy = project.as_ref().clone();
                        for expression in &mut copy.expressions {
                            expand_star_arguments(expression, &input_field_names);
                        }
                        expanded = copy;
                        &expanded
                    } else {
                        project.as_ref()
                    };
                    let input_schema = input.arrow_schema();
                    if let Some(generated) =
                        plan_struct_generator(&input, project, &self.sql, &input_schema)?
                    {
                        return Ok(generated);
                    }
                    let mut explode_generator = None;
                    for (index, expression) in project.expressions.iter().enumerate() {
                        if let Some(generator) = project_explode_generator(expression)? {
                            if explode_generator.is_some() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "a native Project can contain only one explode generator"
                                        .into(),
                                ));
                            }
                            explode_generator = Some((index, generator));
                        }
                    }
                    let explode_temp_column = if let Some((_, generator)) = &explode_generator {
                        let field = input_schema
                            .field_with_name(&generator.source_column)
                            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
                        let is_map = matches!(field.data_type(), ArrowDataType::Map(_, _));
                        let is_array = matches!(
                            field.data_type(),
                            ArrowDataType::List(_)
                                | ArrowDataType::LargeList(_)
                                | ArrowDataType::FixedSizeList(_, _)
                        );
                        if !is_array && !is_map {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "native {} requires an ARRAY or MAP column, got {}",
                                if generator.outer {
                                    "explode_outer"
                                } else {
                                    "explode"
                                },
                                field.data_type()
                            )));
                        }
                        let mut temporary = "__spark_rust_explode_value".to_string();
                        let input_names = input.column_names();
                        while input_names.iter().any(|name| name == &temporary) {
                            temporary.push('_');
                        }
                        let mut unnest_columns = Vec::new();
                        let key_column = if is_map {
                            let mut key_column = "__spark_rust_explode_key".to_string();
                            while input_names.iter().any(|name| name == &key_column)
                                || key_column == temporary
                            {
                                key_column.push('_');
                            }
                            let keys = self
                                .sql
                                .call_native_function(
                                    "map_keys",
                                    vec![col(&generator.source_column)],
                                )
                                .map_err(ConnectError::Sql)?;
                            input = input
                                .with_column(&key_column, keys)
                                .map_err(ConnectError::Sql)?;
                            unnest_columns.push(key_column.clone());
                            Some(key_column)
                        } else {
                            input = input
                                .with_column(&temporary, col(&generator.source_column))
                                .map_err(ConnectError::Sql)?;
                            unnest_columns.push(temporary.clone());
                            None
                        };
                        if is_map {
                            let mut value_column = temporary.clone();
                            while input_names.iter().any(|name| name == &value_column)
                                || key_column.as_ref() == Some(&value_column)
                            {
                                value_column.push('_');
                            }
                            let values = self
                                .sql
                                .call_native_function(
                                    "map_values",
                                    vec![col(&generator.source_column)],
                                )
                                .map_err(ConnectError::Sql)?;
                            input = input
                                .with_column(&value_column, values)
                                .map_err(ConnectError::Sql)?;
                            unnest_columns.push(value_column.clone());
                        }
                        let position_column = if generator.with_position {
                            let mut position_column = "__spark_rust_explode_pos".to_string();
                            while input_names.iter().any(|name| name == &position_column)
                                || position_column == temporary
                            {
                                position_column.push('_');
                            }
                            let index_source =
                                key_column.as_deref().unwrap_or(&generator.source_column);
                            let indices = self
                                .sql
                                .call_native_function(
                                    "__spark_rust_array_indices",
                                    vec![col(index_source)],
                                )
                                .map_err(ConnectError::Sql)?;
                            input = input
                                .with_column(&position_column, indices)
                                .map_err(ConnectError::Sql)?;
                            unnest_columns.push(position_column.clone());
                            Some(position_column)
                        } else {
                            None
                        };
                        let unnest_columns = unnest_columns
                            .iter()
                            .map(String::as_str)
                            .collect::<Vec<_>>();
                        input = input
                            .unnest_columns_with_options(
                                &unnest_columns,
                                datafusion::common::UnnestOptions::new().with_null_handling(
                                    if generator.outer {
                                        datafusion::common::NullHandling::PreserveAndExpandEmpty
                                    } else {
                                        datafusion::common::NullHandling::Drop
                                    },
                                ),
                            )
                            .map_err(ConnectError::Sql)?;
                        Some((temporary, key_column, position_column, is_map))
                    } else {
                        None
                    };
                    let mut expressions = Vec::new();
                    for (index, expression) in project.expressions.iter().enumerate() {
                        if let (
                            Some((generator_index, generator)),
                            Some((temp_column, key_column, pos_column, is_map)),
                        ) = (&explode_generator, &explode_temp_column)
                        {
                            if index == *generator_index {
                                let value_output_index = if generator.with_position {
                                    if *is_map { 2 } else { 1 }
                                } else if *is_map {
                                    1
                                } else {
                                    0
                                };
                                if generator.with_position {
                                    let pos_column = pos_column.as_ref().ok_or_else(|| {
                                        ConnectError::UnsupportedPlan(
                                            "posexplode position column was not planned".into(),
                                        )
                                    })?;
                                    expressions.push(
                                        col(pos_column).alias(
                                            generator
                                                .aliases
                                                .first()
                                                .map(String::as_str)
                                                .unwrap_or("pos"),
                                        ),
                                    );
                                }
                                if *is_map {
                                    let key_column = key_column.as_ref().ok_or_else(|| {
                                        ConnectError::UnsupportedPlan(
                                            "MAP generator key column was not planned".into(),
                                        )
                                    })?;
                                    expressions.push(
                                        col(key_column).alias(
                                            generator
                                                .aliases
                                                .get(if generator.with_position { 1 } else { 0 })
                                                .map(String::as_str)
                                                .unwrap_or("key"),
                                        ),
                                    );
                                }
                                expressions.push(
                                    col(temp_column).alias(
                                        generator
                                            .aliases
                                            .get(value_output_index)
                                            .map(String::as_str)
                                            .unwrap_or(if *is_map { "value" } else { "col" }),
                                    ),
                                );
                                continue;
                            }
                        }
                        if let Some(proto::expression::ExprType::Alias(alias)) =
                            expression.expr_type.as_ref()
                        {
                            if let Some(child) = alias.expr.as_deref() {
                                if let Some(proto::expression::ExprType::ExpressionString(es)) =
                                    child.expr_type.as_ref()
                                {
                                    let alias_name = alias.name.last().ok_or_else(|| {
                                        ConnectError::UnsupportedPlan(
                                            "Alias has no output name".into(),
                                        )
                                    })?;
                                    expressions.push(
                                        input
                                            .parse_sql_expr(&es.expression)
                                            .map_err(ConnectError::Sql)?
                                            .alias(alias_name),
                                    );
                                    continue;
                                }
                            }
                        }
                        match expression.expr_type.as_ref() {
                            Some(proto::expression::ExprType::UnresolvedStar(star))
                                if star.unparsed_target.is_some() =>
                            {
                                let target = star.unparsed_target.as_deref().unwrap_or_default();
                                let expanded = input.expand_star(target).map_err(ConnectError::Sql)?;
                                // `y.*` of an inner USING join keeps y's key,
                                // which reads the output key.
                                let side = target.strip_suffix(".*").unwrap_or(target).replace('`', "");
                                for (key, redirect) in self.sql.join_key_redirects_of(&side) {
                                    let Some(alias) = redirect else { continue };
                                    if alias.starts_with("__spark_connect_join_key_") {
                                        if let Some((with_key, column)) =
                                            self.with_hidden_join_key(&input, &side, &alias, &key)?
                                        {
                                            input = with_key;
                                            expressions.push(column);
                                        }
                                        continue;
                                    }
                                    let found = input.schema().iter().find(|(qualifier, field)| {
                                        qualifier.is_some_and(|q| q.table() == alias)
                                            && field.name().eq_ignore_ascii_case(&key)
                                    });
                                    if let Some((qualifier, field)) = found {
                                        if !expanded.iter().any(|e| e.schema_name().to_string().eq_ignore_ascii_case(field.name())) {
                                            expressions.push(
                                                Expr::Column(datafusion::common::Column::from((qualifier, field)))
                                                    .alias(field.name()),
                                            );
                                        }
                                    }
                                }
                                expressions.extend(expanded);
                            }
                            Some(proto::expression::ExprType::UnresolvedStar(_)) => {
                                expressions.extend(input_columns.iter().cloned().map(Expr::Column));
                            }
                            Some(proto::expression::ExprType::UnresolvedRegex(regex)) => {
                                let raw_pattern = regex
                                    .col_name
                                    .strip_prefix('`')
                                    .and_then(|pattern| pattern.strip_suffix('`'))
                                    .unwrap_or(&regex.col_name);
                                let case_sensitive = self
                                    .sql
                                    .get_spark_config("spark.sql.caseSensitive")
                                    .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                                let pattern_text = if case_sensitive {
                                    format!("^(?:{raw_pattern})$")
                                } else {
                                    format!("(?i)^(?:{raw_pattern})$")
                                };
                                let pattern =
                                    fancy_regex::Regex::new(&pattern_text).map_err(|error| {
                                        ConnectError::UnsupportedPlan(format!(
                                            "invalid column regex {:?}: {error}",
                                            regex.col_name
                                        ))
                                    })?;
                                for field_name in &input_field_names {
                                    let Ok(field) = input_schema.field_with_name(field_name) else {
                                        continue;
                                    };
                                    if pattern.is_match(field.name()).map_err(|error| {
                                        ConnectError::UnsupportedPlan(format!(
                                            "could not match column regex {:?}: {error}",
                                            regex.col_name
                                        ))
                                    })? {
                                        expressions.push(col(field.name()));
                                    }
                                }
                            }
                            Some(proto::expression::ExprType::ExpressionString(text)) => {
                                expressions.push(spark_named(
                                    input.parse_sql_expr(&text.expression).map_err(|e| {
                                        ConnectError::Sql(datafusion::error::DataFusionError::from(
                                            e,
                                        ))
                                    })?,
                                    expression,
                                ));
                            }
                            _ => expressions.push(spark_named(
                                connect_project_expression(
                                    expression,
                                    &self.sql,
                                    &input_field_names,
                                    &input_schema,
                                )?,
                                expression,
                            )),
                        }
                    }
                    input
                        .select(unique_output_names(expressions, input.schema()))
                        .map_err(|error| spark_ambiguous_reference(error, input.schema()))
                }
                Some(proto::relation::RelType::WithColumns(with_columns)) => {
                    // A generator adds rows: plan it as `select('*', gen)`.
                    let generator = with_columns.aliases.iter().any(|alias| {
                        matches!(
                            alias.expr.as_deref().and_then(|e| e.expr_type.as_ref()),
                            Some(proto::expression::ExprType::UnresolvedFunction(f))
                                if matches!(
                                    f.function_name.to_ascii_lowercase().as_str(),
                                    "explode" | "explode_outer" | "posexplode" | "posexplode_outer"
                                )
                        )
                    });
                    if generator && with_columns.aliases.len() == 1 {
                        let mut expressions = vec![proto::Expression {
                            common: None,
                            expr_type: Some(proto::expression::ExprType::UnresolvedStar(
                                proto::expression::UnresolvedStar::default(),
                            )),
                        }];
                        expressions.extend(with_columns.aliases.iter().map(|alias| {
                            proto::Expression {
                                common: None,
                                expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                                    alias.clone(),
                                ))),
                            }
                        }));
                        let project = proto::Relation {
                            common: None,
                            rel_type: Some(proto::relation::RelType::Project(Box::new(
                                proto::Project {
                                    input: with_columns.input.clone(),
                                    expressions,
                                },
                            ))),
                        };
                        return Box::pin(self.plan_relation(&project)).await;
                    }
                    let input = with_columns.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("WithColumns has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let mut columns = Vec::with_capacity(with_columns.aliases.len());
                    for alias in &with_columns.aliases {
                        let name = alias.name.last().ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "WithColumns alias has no output name".into(),
                            )
                        })?;
                        let expression = alias.expr.as_deref().ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "WithColumns alias has no expression".into(),
                            )
                        })?;
                        columns.push((
                            name.clone(),
                            connect_expression(expression, &self.sql)?,
                            connect_metadata_to_field(alias.metadata.as_deref())?,
                        ));
                    }
                    query
                        .with_columns_with_metadata(columns)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::WithColumnsRenamed(renamed)) => {
                    let input = renamed.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("WithColumnsRenamed has no input".into())
                    })?;
                    let mut query = self.plan_relation(input).await?;
                    for (old_name, new_name) in &renamed.rename_columns_map {
                        query = query
                            .with_column_renamed(old_name, new_name)
                            .map_err(ConnectError::Sql)?;
                    }
                    for rename in &renamed.renames {
                        query = query
                            .with_column_renamed(&rename.col_name, &rename.new_col_name)
                            .map_err(ConnectError::Sql)?;
                    }
                    Ok(query)
                }
                Some(proto::relation::RelType::ToDf(rename)) => {
                    let input = rename
                        .input
                        .as_ref()
                        .ok_or_else(|| ConnectError::UnsupportedPlan("ToDF has no input".into()))?;
                    self.plan_relation(input)
                        .await?
                        .rename_columns(&unique_names(&rename.column_names))
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::SubqueryAlias(alias)) => {
                    let input = alias.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("SubqueryAlias has no input".into())
                    })?;
                    self.plan_relation(input)
                        .await?
                        .alias(&alias.alias)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Drop(drop)) => {
                    let input = drop
                        .input
                        .as_ref()
                        .ok_or_else(|| ConnectError::UnsupportedPlan("Drop has no input".into()))?;
                    // Planning the input registers the join side names
                    // `drop(df.col)` resolves to.
                    let query = self.plan_relation(input).await?;
                    let mut expression_columns = Vec::with_capacity(drop.columns.len());
                    for expression in &drop.columns {
                        match expression.expr_type.as_ref() {
                            Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
                                expression_columns.push((
                                    attribute.unparsed_identifier.clone(),
                                    attribute
                                        .plan_id
                                        .and_then(|plan_id| self.sql.join_side_alias(plan_id)),
                                ));
                            }
                            _ => {
                                return Err(ConnectError::UnsupportedPlan(
                                    "Drop only supports named columns".into(),
                                ));
                            }
                        }
                    }
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let schema = query.arrow_schema();
                    let mut columns = drop
                        .column_names
                        .iter()
                        .flat_map(|name| {
                            schema
                                .fields()
                                .iter()
                                .filter(|field| {
                                    spark_identifier_matches(field.name(), name, case_sensitive)
                                })
                                .map(|field| field.name().clone())
                        })
                        .collect::<std::collections::HashSet<_>>();
                    let mut qualified_drops = Vec::new();
                    for (name, side) in expression_columns {
                        // `drop(df1.x)` after a join: only that side's `x`.
                        if let Some(side) = side {
                            let column =
                                datafusion::common::Column::new(Some(side.clone()), name.clone());
                            if query.schema().has_column(&column) {
                                qualified_drops.push(column);
                                continue;
                            }
                            // That side's column is not in the output (a
                            // USING key from the other side): Spark ignores it.
                            let side_in_output = query
                                .schema()
                                .iter()
                                .any(|(qualifier, _)| qualifier.is_some_and(|q| q.table() == side));
                            if side_in_output {
                                continue;
                            }
                        }
                        let matches = schema
                            .fields()
                            .iter()
                            .filter(|field| {
                                spark_identifier_matches(field.name(), &name, case_sensitive)
                            })
                            .collect::<Vec<_>>();
                        match matches.as_slice() {
                            [field] => {
                                columns.insert(field.name().clone());
                            }
                            [] => {}
                            _ => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "Drop column expression {name:?} is ambiguous under spark.sql.caseSensitive={case_sensitive}"
                                )));
                            }
                        }
                    }
                    let query = if qualified_drops.is_empty() {
                        query
                    } else {
                        let kept = query
                            .schema()
                            .columns()
                            .into_iter()
                            .filter(|column| !qualified_drops.contains(column))
                            .map(Expr::Column)
                            .collect::<Vec<_>>();
                        query.select(kept).map_err(ConnectError::Sql)?
                    };
                    if columns.is_empty() {
                        Ok(query)
                    } else {
                        query
                            .drop_columns(&columns.into_iter().collect::<Vec<_>>())
                            .map_err(ConnectError::Sql)
                    }
                }
                Some(proto::relation::RelType::FillNa(fill)) => {
                    let input = fill.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("NAFill has no input".into())
                    })?;
                    let mut query = self.plan_relation(input).await?;
                    if fill.values.is_empty() {
                        return Err(ConnectError::UnsupportedPlan(
                            "NAFill requires at least one replacement value".into(),
                        ));
                    }
                    if fill.values.len() != 1 && fill.values.len() != fill.cols.len() {
                        return Err(ConnectError::UnsupportedPlan(
                            "NAFill replacement count must be one or match the column count".into(),
                        ));
                    }
                    let schema = query.arrow_schema();
                    let requested_columns = if fill.cols.is_empty() {
                        query.column_names()
                    } else {
                        fill.cols.clone()
                    };
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let columns = requested_columns
                        .iter()
                        .map(|name| {
                            let matches = schema
                                .fields()
                                .iter()
                                .filter(|field| {
                                    if case_sensitive {
                                        field.name() == name
                                    } else {
                                        field.name().eq_ignore_ascii_case(name)
                                    }
                                })
                                .collect::<Vec<_>>();
                            match matches.as_slice() {
                                [field] => Ok(field.name().clone()),
                                [] => Err(ConnectError::UnsupportedPlan(format!(
                                    "NAFill cannot resolve column {name:?}"
                                ))),
                                _ => Err(ConnectError::UnsupportedPlan(format!(
                                    "NAFill column {name:?} is ambiguous"
                                ))),
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    for (index, name) in columns.iter().enumerate() {
                        let field = schema.field_with_name(name).map_err(|_| {
                            ConnectError::UnsupportedPlan(format!(
                                "NAFill cannot resolve column {name:?}"
                            ))
                        })?;
                        let literal = &fill.values[if fill.values.len() == 1 { 0 } else { index }];
                        let value = connect_literal_scalar(literal)?;
                        if !na_fill_compatible(&value, field.data_type()) {
                            continue;
                        }
                        let cast_value = datafusion::logical_expr::expr_fn::cast(
                            lit(value),
                            field.data_type().clone(),
                        );
                        let input_column = col(name);
                        // NOTE: nanvl(col, NULL) is simplified away by
                        // DataFusion (nanvl(x, NULL) -> x), so express
                        // "NaN counts as missing" with an explicit CASE.
                        let expression = match field.data_type() {
                            // isnan is safe for every numeric type (false
                            // for ints/decimals); plan-time types can lag
                            // runtime coercion, so don't restrict to floats.
                            ArrowDataType::Int8
                            | ArrowDataType::Int16
                            | ArrowDataType::Int32
                            | ArrowDataType::Int64
                            | ArrowDataType::UInt8
                            | ArrowDataType::UInt16
                            | ArrowDataType::UInt32
                            | ArrowDataType::UInt64
                            | ArrowDataType::Float16
                            | ArrowDataType::Float32
                            | ArrowDataType::Float64
                            | ArrowDataType::Decimal32(_, _)
                            | ArrowDataType::Decimal64(_, _)
                            | ArrowDataType::Decimal128(_, _)
                            | ArrowDataType::Decimal256(_, _) => {
                                let is_nan = datafusion::functions::math::isnan()
                                    .call(vec![input_column.clone()]);
                                Expr::Case(datafusion::logical_expr::Case::new(
                                    None,
                                    vec![(
                                        Box::new(input_column.clone().is_null().or(is_nan)),
                                        Box::new(cast_value.clone()),
                                    )],
                                    Some(Box::new(input_column)),
                                ))
                            }
                            _ => scalar_functions::coalesce(vec![input_column, cast_value]),
                        };
                        query = query
                            .with_column(name, expression)
                            .map_err(ConnectError::Sql)?;
                    }
                    Ok(query)
                }
                Some(proto::relation::RelType::DropNa(drop_na)) => {
                    let input = drop_na.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("NADrop has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    let columns = if drop_na.cols.is_empty() {
                        query.column_names()
                    } else {
                        drop_na.cols.clone()
                    };
                    if columns.is_empty() {
                        return Ok(query);
                    }
                    let schema = query.arrow_schema();
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let columns = columns
                        .iter()
                        .map(|name| {
                            let matches = schema
                                .fields()
                                .iter()
                                .filter(|field| {
                                    spark_identifier_matches(field.name(), name, case_sensitive)
                                })
                                .collect::<Vec<_>>();
                            match matches.as_slice() {
                                [field] => Ok(field.name().clone()),
                                [] => Err(ConnectError::UnsupportedPlan(format!(
                                    "NADrop cannot resolve column {name:?}"
                                ))),
                                _ => Err(ConnectError::UnsupportedPlan(format!(
                                    "NADrop column {name:?} is ambiguous"
                                ))),
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let threshold = drop_na.min_non_nulls.unwrap_or(columns.len() as i32);
                    if threshold <= 0 {
                        return Ok(query);
                    }
                    if threshold as usize > columns.len() {
                        return query.filter(lit(false)).map_err(ConnectError::Sql);
                    }
                    let non_null_count = columns.iter().fold(lit(0_i64), |count, name| {
                        let field = schema
                            .field_with_name(name)
                            .expect("resolved NADrop field must exist");
                        let column =
                            Expr::Column(datafusion::common::Column::new_unqualified(name));
                        // NOTE: nanvl(col, NULL) is simplified away by
                        // DataFusion, so spell out "not null and not NaN".
                        let non_null = match field.data_type() {
                            // isnan is safe for every numeric type (false
                            // for ints/decimals); plan-time types can lag
                            // runtime coercion (e.g. Decimal128 -> Float64
                            // in UNIONs), so don't restrict to floats.
                            ArrowDataType::Int8
                            | ArrowDataType::Int16
                            | ArrowDataType::Int32
                            | ArrowDataType::Int64
                            | ArrowDataType::UInt8
                            | ArrowDataType::UInt16
                            | ArrowDataType::UInt32
                            | ArrowDataType::UInt64
                            | ArrowDataType::Float16
                            | ArrowDataType::Float32
                            | ArrowDataType::Float64
                            | ArrowDataType::Decimal32(_, _)
                            | ArrowDataType::Decimal64(_, _)
                            | ArrowDataType::Decimal128(_, _)
                            | ArrowDataType::Decimal256(_, _) => {
                                datafusion::logical_expr::binary_expr(
                                    column.clone().is_not_null(),
                                    datafusion::logical_expr::Operator::And,
                                    Expr::Not(Box::new(
                                        datafusion::functions::math::isnan().call(vec![column]),
                                    )),
                                )
                            }
                            _ => column.is_not_null(),
                        };
                        count
                            + datafusion::logical_expr::expr_fn::cast(
                                non_null,
                                ArrowDataType::Int64,
                            )
                    });
                    let condition = non_null_count.gt_eq(lit(i64::from(threshold)));
                    let filtered = query.filter(condition).map_err(ConnectError::Sql)?;
                    Ok(filtered)
                }
                Some(proto::relation::RelType::Replace(replace)) => {
                    let input = replace.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("NAReplace has no input".into())
                    })?;
                    let mut query = self.plan_relation(input).await?;
                    let schema = query.arrow_schema();
                    let requested: Vec<String> = if replace.cols.is_empty() {
                        schema
                            .fields()
                            .iter()
                            .map(|field| field.name().clone())
                            .collect::<Vec<_>>()
                    } else {
                        replace.cols.clone()
                    };
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let mut selected = Vec::with_capacity(requested.len());
                    for requested_name in requested {
                        let matches = schema
                            .fields()
                            .iter()
                            .filter(|field| {
                                if case_sensitive {
                                    field.name() == &requested_name
                                } else {
                                    field.name().eq_ignore_ascii_case(&requested_name)
                                }
                            })
                            .collect::<Vec<_>>();
                        let field = match matches.as_slice() {
                            [field] => *field,
                            [] => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "NAReplace cannot resolve column {requested_name:?}"
                                )));
                            }
                            _ => {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "NAReplace column {requested_name:?} is ambiguous"
                                )));
                            }
                        };
                        if !selected.iter().any(|name| name == field.name()) {
                            selected.push(field.name().clone());
                        }
                    }
                    // Materialize first when a numeric key is present: the
                    // pre-analysis schema of a DECIMAL/DOUBLE union reports
                    // DECIMAL, while execution widens it to DOUBLE.
                    let has_numeric_key = replace.replacements.iter().any(|replacement| {
                        replacement
                            .old_value
                            .as_ref()
                            .and_then(|old| connect_literal_scalar(old).ok())
                            .is_some_and(|value| {
                                matches!(
                                    value,
                                    ScalarValue::Int8(_)
                                        | ScalarValue::Int16(_)
                                        | ScalarValue::Int32(_)
                                        | ScalarValue::Int64(_)
                                        | ScalarValue::UInt8(_)
                                        | ScalarValue::UInt16(_)
                                        | ScalarValue::UInt32(_)
                                        | ScalarValue::UInt64(_)
                                        | ScalarValue::Float16(_)
                                        | ScalarValue::Float32(_)
                                        | ScalarValue::Float64(_)
                                )
                            })
                    });
                    if has_numeric_key {
                        let batches = query.collect().await.map_err(ConnectError::Sql)?;
                        if !batches.is_empty() {
                            let materialized_schema = batches[0].schema();
                            query = self
                                .sql
                                .read_batches(materialized_schema, vec![batches])
                                .map_err(ConnectError::Sql)?;
                        }
                    }
                    let schema = query.arrow_schema();
                    for name in selected {
                        let field = schema
                            .field_with_name(&name)
                            .expect("resolved NAReplace field must exist");
                        let column = || {
                            Expr::Column(datafusion::common::Column::new_unqualified(name.clone()))
                        };
                        let mut builder: Option<
                            datafusion::logical_expr::conditional_expressions::CaseBuilder,
                        > = None;
                        for replacement in &replace.replacements {
                            let (Some(old), Some(new)) = (
                                replacement.old_value.as_ref(),
                                replacement.new_value.as_ref(),
                            ) else {
                                return Err(ConnectError::UnsupportedPlan(
                                    "NAReplace mapping requires old and new values".into(),
                                ));
                            };
                            let old_value = connect_literal_scalar(old)?;
                            let new_value = connect_literal_scalar(new)?;
                            if !na_fill_compatible(&old_value, field.data_type())
                                || !na_fill_compatible(&new_value, field.data_type())
                            {
                                continue;
                            }
                            let (condition, new_value) = if old_value.is_null() {
                                (
                                    column().is_null(),
                                    new_value.cast_to(field.data_type()).map_err(|e| {
                                        ConnectError::Sql(datafusion::error::DataFusionError::from(
                                            e,
                                        ))
                                    })?,
                                )
                            } else if matches!(
                                &old_value,
                                ScalarValue::Int8(_)
                                    | ScalarValue::Int16(_)
                                    | ScalarValue::Int32(_)
                                    | ScalarValue::Int64(_)
                                    | ScalarValue::UInt8(_)
                                    | ScalarValue::UInt16(_)
                                    | ScalarValue::UInt32(_)
                                    | ScalarValue::UInt64(_)
                                    | ScalarValue::Float16(_)
                                    | ScalarValue::Float32(_)
                                    | ScalarValue::Float64(_)
                            ) {
                                // Spark normalizes numeric replacement keys to DOUBLE before
                                // comparing, so values beyond f64's exact integer range can
                                // intentionally collide with adjacent integer values.
                                let branch_new_value = new_value
                                    .cast_to(field.data_type())
                                    .map_err(ConnectError::Sql)?;
                                let old_value = old_value
                                    .cast_to(&ArrowDataType::Float64)
                                    .map_err(ConnectError::Sql)?;
                                let input_value = datafusion::logical_expr::expr_fn::cast(
                                    column(),
                                    ArrowDataType::Float64,
                                );
                                let condition = match old_value {
                                    // Spark replace matches NaN keys to NaN
                                    // values. Avoid a NaN literal in the plan:
                                    // the optimizer would push a cast onto it
                                    // and fail for DECIMAL-typed fields.
                                    ScalarValue::Float64(Some(value)) if value.is_nan() => {
                                        datafusion::functions::math::isnan().call(vec![input_value])
                                    }
                                    ScalarValue::Float64(Some(value))
                                        if value.is_infinite()
                                            && matches!(
                                                field.data_type(),
                                                ArrowDataType::Decimal128(_, _)
                                                    | ArrowDataType::Decimal256(_, _)
                                            ) =>
                                    {
                                        lit(false)
                                    }
                                    _ => input_value.eq(lit(old_value)),
                                };
                                (condition, branch_new_value)
                            } else {
                                (
                                    column().eq(lit(old_value)),
                                    new_value.cast_to(field.data_type()).map_err(|e| {
                                        ConnectError::Sql(datafusion::error::DataFusionError::from(
                                            e,
                                        ))
                                    })?,
                                )
                            };
                            builder = Some(match builder.take() {
                                Some(mut current) => current.when(condition, lit(new_value)),
                                None => datafusion::logical_expr::expr_fn::when(
                                    condition,
                                    lit(new_value),
                                ),
                            });
                        }
                        if let Some(mut builder) = builder {
                            let otherwise = column();
                            let expression =
                                builder.otherwise(otherwise).map_err(ConnectError::Sql)?;
                            query = query
                                .with_column(&name, expression)
                                .map_err(ConnectError::Sql)?;
                        }
                    }
                    Ok(query)
                }
                Some(proto::relation::RelType::Filter(filter)) => {
                    let input = filter.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Filter has no input".into())
                    })?;
                    let condition = filter.condition.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Filter has no condition".into())
                    })?;
                    let input = self.plan_relation(input).await?;
                    // where("a = 2") arrives as SQL text.
                    let text = match condition.expr_type.as_ref() {
                        Some(proto::expression::ExprType::ExpressionString(text)) => {
                            Some(text.expression.as_str())
                        }
                        _ => None,
                    };
                    let condition = match text {
                        Some(text) => input.parse_sql_expr(text).map_err(|e| {
                            ConnectError::Sql(datafusion::error::DataFusionError::from(e))
                        })?,
                        None => connect_expression(condition, &self.sql)?,
                    };
                    let schema = input.schema().clone();
                    input.filter(condition).map_err(|error| {
                        match (spark_ambiguous_reference(error, &schema), text) {
                            // Spark places a SQL text error in that text.
                            (ConnectError::UnsupportedPlan(message), Some(text))
                                if message.starts_with("[AMBIGUOUS_REFERENCE]") =>
                            {
                                let name = message
                                    .split('`')
                                    .nth(1)
                                    .unwrap_or_default()
                                    .to_ascii_lowercase();
                                let pos = text.to_ascii_lowercase().find(&name).unwrap_or(0);
                                ConnectError::UnsupportedPlan(format!(
                                    "{message}; line 1 pos {}",
                                    text[..pos].chars().count()
                                ))
                            }
                            (error, _) => error,
                        }
                    })
                }
                Some(proto::relation::RelType::AsOfJoin(join)) => {
                    let candidates = as_of_join_candidates(join)?;
                    let joined = Box::pin(self.plan_relation(&candidates)).await?;
                    let schema = joined.arrow_schema();
                    let temporal = |name: &str| {
                        schema.field_with_name(name).is_ok_and(|field| {
                            matches!(
                                field.data_type(),
                                datafusion::arrow::datatypes::DataType::Timestamp(..)
                                    | datafusion::arrow::datatypes::DataType::Date32
                                    | datafusion::arrow::datatypes::DataType::Date64
                            )
                        })
                    };
                    let numeric = |name: &str| {
                        let target = if temporal(name) {
                            datafusion::arrow::datatypes::DataType::Int64
                        } else {
                            datafusion::arrow::datatypes::DataType::Float64
                        };
                        Ok::<_, datafusion::error::DataFusionError>(Expr::Cast(datafusion::logical_expr::Cast::new(
                            Box::new(col(name)),
                            target,
                        )))
                    };
                    let order = match join.direction.to_ascii_lowercase().as_str() {
                        "forward" => vec![col("__asof_rv").sort(true, false)],
                        // Equal distances: Spark keeps the later value.
                        "nearest" => vec![
                            datafusion::functions::math::expr_fn::abs(
                                numeric("__asof_lv").map_err(ConnectError::Sql)?
                                    - numeric("__asof_rv").map_err(ConnectError::Sql)?,
                            )
                            .sort(true, false),
                            col("__asof_rv").sort(false, false),
                        ],
                        _ => vec![col("__asof_rv").sort(false, false)],
                    };
                    let rank = datafusion::functions_window::expr_fn::row_number()
                        .partition_by(vec![col("__asof_lid")])
                        .order_by(order)
                        .build()
                        .map_err(ConnectError::Sql)?;
                    let mut ranked = joined
                        .with_window_columns(vec![rank.alias("__asof_rank")])
                        .map_err(ConnectError::Sql)?
                        .filter(
                            Expr::Cast(datafusion::logical_expr::Cast::new(
                                Box::new(col("__asof_rank")),
                                datafusion::arrow::datatypes::DataType::Int64,
                            ))
                            .eq(lit(1i64)),
                        )
                        .map_err(ConnectError::Sql)?;
                    if !join.join_type.eq_ignore_ascii_case("left")
                        && !join.join_type.eq_ignore_ascii_case("leftouter")
                        && !join.join_type.eq_ignore_ascii_case("left_outer")
                    {
                        ranked = ranked
                            .filter(col("__asof_rm").is_not_null())
                            .map_err(ConnectError::Sql)?;
                    }
                    let keep = ranked
                        .logical_plan()
                        .schema()
                        .columns()
                        .into_iter()
                        .filter(|column| !column.name.starts_with("__asof_"))
                        .map(Expr::Column)
                        .collect::<Vec<_>>();
                    ranked.select(keep).map_err(ConnectError::Sql)
                }
                // `spark.tvf.<generator>(...)`: the generator selected
                // from a one-row relation, as Spark resolves it.
                // `MyUdtf(lit(3))` on a DataFrame: the same worker path as
                // SQL, through a registration that lives for this call.
                Some(proto::relation::RelType::CommonInlineUserDefinedTableFunction(
                    function,
                )) => {
                    use std::sync::atomic::{AtomicUsize, Ordering};
                    static INLINE_UDTF: AtomicUsize = AtomicUsize::new(0);
                    let Some(
                        proto::common_inline_user_defined_table_function::Function::PythonUdtf(
                            python,
                        ),
                    ) = function.function.as_ref()
                    else {
                        return Err(ConnectError::UnsupportedPlan(
                            "only Python UDTFs are supported by the native Connect engine".into(),
                        ));
                    };
                    let return_type = python
                        .return_type
                        .as_ref()
                        .ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "Python UDTF has no return type (analyze() is not supported)"
                                    .into(),
                            )
                        })
                        .and_then(connect_data_type)?;
                    let name = format!(
                        "__spark_inline_udtf_{}",
                        INLINE_UDTF.fetch_add(1, Ordering::Relaxed)
                    );
                    let mut arguments = Vec::with_capacity(function.arguments.len());
                    for (index, argument) in function.arguments.iter().enumerate() {
                        // df.asTable(): the relation was registered by plan id
                        // (WithRelations); expose it as a view for TABLE(...).
                        if let Some(proto::expression::ExprType::SubqueryExpression(subquery)) =
                            argument.expr_type.as_ref()
                        {
                            let plan = self.sql.subquery_plan(subquery.plan_id).ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "Python UDTF TABLE argument has no registered relation".into(),
                                )
                            })?;
                            let view = format!("{name}_arg{index}");
                            self.sql
                                .register_plan_view(&view, plan.as_ref().clone())
                                .map_err(ConnectError::Sql)?;
                            let mut text = format!("TABLE({view})");
                            if let Some(options) = &subquery.table_arg_options {
                                let keys = |items: Vec<Option<String>>| {
                                    items.into_iter().collect::<Option<Vec<_>>>().ok_or_else(|| {
                                        ConnectError::UnsupportedPlan(
                                            "Python UDTF TABLE argument partition/order needs SQL expressions"
                                                .into(),
                                        )
                                    })
                                };
                                if options.with_single_partition == Some(true) {
                                    text.push_str(" WITH SINGLE PARTITION");
                                } else if !options.partition_spec.is_empty() {
                                    let cols = keys(
                                        options.partition_spec.iter().map(spark_sql_text).collect(),
                                    )?;
                                    text.push_str(&format!(" PARTITION BY ({})", cols.join(", ")));
                                }
                                if !options.order_spec.is_empty() {
                                    let order = keys(
                                        options
                                            .order_spec
                                            .iter()
                                            .map(|order| {
                                                order.child.as_deref().and_then(spark_sql_text).map(
                                                    |child| {
                                                        // SortDirection 2 = DESCENDING
                                                        if order.direction == 2 {
                                                            format!("{child} DESC")
                                                        } else {
                                                            child
                                                        }
                                                    },
                                                )
                                            })
                                            .collect(),
                                    )?;
                                    text.push_str(&format!(" ORDER BY ({})", order.join(", ")));
                                }
                            }
                            arguments.push(text);
                            continue;
                        }
                        arguments.push(spark_sql_text(argument).ok_or_else(|| {
                            ConnectError::UnsupportedPlan(
                                "Python UDTF arguments must be literals or SQL expressions".into(),
                            )
                        })?);
                    }
                    let registry_error = || {
                        ConnectError::UnsupportedPlan("UDTF registry lock is poisoned".into())
                    };
                    self.registered_udtf.write().map_err(|_| registry_error())?.insert(
                        name.clone(),
                        python_udf::RegisteredUdtf {
                            command: python.command.clone(),
                            python_ver: python.python_ver.clone(),
                            eval_type: python.eval_type,
                            return_type,
                        },
                    );
                    let result = Box::pin(
                        self.run_sql(&format!("SELECT * FROM {name}({})", arguments.join(", "))),
                    )
                    .await;
                    self.registered_udtf.write().map_err(|_| registry_error())?.remove(&name);
                    result
                }
                Some(proto::relation::RelType::UnresolvedTableValuedFunction(function)) => {
                    let name = function.function_name.to_ascii_lowercase();
                    if !matches!(
                        name.as_str(),
                        "explode"
                            | "explode_outer"
                            | "posexplode"
                            | "posexplode_outer"
                            | "inline"
                            | "inline_outer"
                            | "json_tuple"
                            | "stack"
                    ) {
                        // Other table functions through SQL, when every
                        // argument has a SQL form.
                        let arguments = function
                            .arguments
                            .iter()
                            .map(spark_sql_text)
                            .collect::<Option<Vec<_>>>();
                        if let Some(arguments) = arguments.filter(|_| {
                            name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                        }) {
                            return self
                                .sql
                                .sql(&format!("SELECT * FROM {name}({})", arguments.join(", ")))
                                .await
                                .map_err(ConnectError::Sql);
                        }
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[UNRESOLVED_ROUTINE] Cannot resolve routine `{}` on search path [`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]. SQLSTATE: 42883",
                            function.function_name
                        )));
                    }
                    let one_row = proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Range(proto::Range {
                            start: Some(0),
                            end: 1,
                            step: 1,
                            num_partitions: None,
                        })),
                    };
                    let call = proto::Expression {
                        common: None,
                        expr_type: Some(proto::expression::ExprType::UnresolvedFunction(
                            proto::expression::UnresolvedFunction {
                                function_name: name,
                                arguments: function.arguments.clone(),
                                ..Default::default()
                            },
                        )),
                    };
                    let project = proto::Relation {
                        common: None,
                        rel_type: Some(proto::relation::RelType::Project(Box::new(
                            proto::Project {
                                input: Some(Box::new(one_row)),
                                expressions: vec![call],
                            },
                        ))),
                    };
                    Box::pin(self.plan_relation(&project)).await
                }
                // On a batch DataFrame the watermark changes nothing (Spark
                // still checks the event-time column exists).
                Some(proto::relation::RelType::WithWatermark(watermark)) => {
                    let input = watermark.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("WithWatermark has no input".into())
                    })?;
                    let input = self.plan_relation(input).await?;
                    input
                        .clone()
                        .select(vec![Expr::Column(
                            datafusion::common::Column::from_qualified_name_ignore_case(
                                &watermark.event_time,
                            ),
                        )])
                        .map_err(ConnectError::Sql)?;
                    Ok(input)
                }
                Some(proto::relation::RelType::Limit(limit)) => {
                    // PySpark Connect 4.3 implements DataFrame.isEmpty as
                    // select().take(1), so this standard relation carries the
                    // one-row bound; ExecutePlan responds with ArrowBatch and
                    // the Python client turns its row count into the boolean.
                    if limit.limit < 0 {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "negative limit {}",
                            limit.limit
                        )));
                    }
                    let input = limit.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Limit has no input".into())
                    })?;
                    self.plan_relation(input)
                        .await?
                        .limit(0, Some(limit.limit as usize))
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Deduplicate(deduplicate)) => {
                    if deduplicate.within_watermark.unwrap_or(false) {
                        return Err(ConnectError::UnsupportedPlan(
                            "dropDuplicatesWithinWatermark is not supported with batch DataFrames/DataSets;"
                                .into(),
                        ));
                    }
                    if deduplicate.all_columns_as_keys == Some(true)
                        && !deduplicate.column_names.is_empty()
                    {
                        return Err(ConnectError::UnsupportedPlan(
                            "Deduplicate cannot specify both all columns and a subset".into(),
                        ));
                    }
                    let input = deduplicate.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Deduplicate has no input".into())
                    })?;
                    let query = self.plan_relation(input).await?;
                    // Connect distinguishes dropDuplicates() (all columns) from
                    // dropDuplicates([]) (an explicit, empty key set). An empty
                    // key set is a global aggregate of First(value) expressions,
                    // which yields one row even for an empty input.
                    if deduplicate.column_names.is_empty()
                        && deduplicate.all_columns_as_keys != Some(true)
                    {
                        let fields = query.arrow_schema();
                        let aggregates = fields
                            .fields()
                            .iter()
                            .map(|field| {
                                aggregate_functions::first_value(
                                    Expr::Column(datafusion::common::Column::new_unqualified(
                                        field.name().clone(),
                                    )),
                                    vec![],
                                )
                                .alias(field.name())
                            })
                            .collect();
                        return query
                            .aggregate(vec![], aggregates)
                            .map_err(ConnectError::Sql);
                    }
                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let columns = resolve_connect_columns(
                        &query.arrow_schema(),
                        &deduplicate.column_names,
                        case_sensitive,
                        "dropDuplicates",
                    )?;
                    query.drop_duplicates(&columns).map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Sort(sort)) => {
                    let input = sort
                        .input
                        .as_ref()
                        .ok_or_else(|| ConnectError::UnsupportedPlan("Sort has no input".into()))?;
                    let expressions = sort
                        .order
                        .iter()
                        .map(|order| connect_sort_order(order, &self.sql))
                        .collect::<Result<Vec<_>, _>>()?;
                    let query = self.plan_relation(input).await?;
                    if sort.is_global.unwrap_or(true) {
                        query.sort(expressions).map_err(ConnectError::Sql)
                    } else {
                        query
                            .sort_within_partitions(expressions)
                            .map_err(ConnectError::Sql)
                    }
                }
                Some(proto::relation::RelType::Offset(offset)) => {
                    if offset.offset < 0 {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "negative offset {}",
                            offset.offset
                        )));
                    }
                    let input = offset.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Offset has no input".into())
                    })?;
                    self.plan_relation(input)
                        .await?
                        .limit(offset.offset as usize, None)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::SetOp(set_op)) => {
                    let left = set_op.left_input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("SetOperation has no left input".into())
                    })?;
                    let right = set_op.right_input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("SetOperation has no right input".into())
                    })?;
                    let left = self.plan_relation(left).await?;
                    let right = self.plan_relation(right).await?;
                    let all = set_op.is_all.unwrap_or(false);
                    let by_name = set_op.by_name.unwrap_or(false);
                    let allow_missing = set_op.allow_missing_columns.unwrap_or(false);
                    if set_op.set_op_type != 2 && (by_name || allow_missing) {
                        return Err(ConnectError::UnsupportedPlan(
                            "by_name and allow_missing_columns are only valid for UNION".into(),
                        ));
                    }
                    if allow_missing && !by_name {
                        return Err(ConnectError::UnsupportedPlan(
                            "allow_missing_columns requires UNION BY NAME".into(),
                        ));
                    }
                    if set_op.set_op_type == 2 && by_name {
                        let case_sensitive = self
                            .sql
                            .get_spark_config("spark.sql.caseSensitive")
                            .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                        let (left, right) = align_union_by_name(
                            &self.sql,
                            &left,
                            &right,
                            case_sensitive,
                            allow_missing,
                        )?;
                        let (left, right) = coerce_set_operation_common_types(left, right)?;
                        return if all {
                            left.union(&right).map_err(ConnectError::Sql)
                        } else {
                            left.union_distinct(&right).map_err(ConnectError::Sql)
                        };
                    }
                    let (left, right) = coerce_set_operation_common_types(left, right)?;
                    match set_op.set_op_type {
                        1 if all => {
                            set_operation_all(&self.sql, left, right, SetOperationAll::Intersect)
                                .await
                        }
                        1 => left.intersect_distinct(&right).map_err(ConnectError::Sql),
                        2 if by_name && all => {
                            left.union_by_name(&right).map_err(ConnectError::Sql)
                        }
                        2 if by_name => left
                            .union_by_name_distinct(&right)
                            .map_err(ConnectError::Sql),
                        2 if all => left.union(&right).map_err(ConnectError::Sql),
                        2 => left.union_distinct(&right).map_err(ConnectError::Sql),
                        3 if all => {
                            set_operation_all(&self.sql, left, right, SetOperationAll::Except).await
                        }
                        3 => left.except_distinct(&right).map_err(ConnectError::Sql),
                        kind => Err(ConnectError::UnsupportedPlan(format!(
                            "set operation type {kind} is not supported"
                        ))),
                    }
                }
                Some(proto::relation::RelType::Aggregate(aggregate)) => {
                    let input = aggregate.input.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Aggregate has no input".into())
                    })?;
                    let mut query = self.plan_relation(input).await?;
                    check_nondeterministic_aggregates(&aggregate.aggregate_expressions)?;
                    // Spark drops rows whose time window is NULL (NULL timestamp).
                    for expression in &aggregate.grouping_expressions {
                        if let Some(proto::expression::ExprType::UnresolvedFunction(function)) =
                            &expression.expr_type
                        {
                            if function.function_name.eq_ignore_ascii_case("window") {
                                if let Some(time) = function.arguments.first() {
                                    let time = connect_expression(time, &self.sql)?;
                                    query = query.filter(time.is_not_null())?;
                                }
                            }
                        }
                    }
                    let groups = aggregate
                        .grouping_expressions
                        .iter()
                        .map(|expression| {
                            connect_expression(expression, &self.sql)
                                .map(|value| spark_named(value, expression))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let aggregates = aggregate
                        .aggregate_expressions
                        .iter()
                        .map(|expression| {
                            connect_expression(expression, &self.sql)
                                .map(|value| spark_named(value, expression))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let named = unique_output_names(groups.into_iter().chain(aggregates).collect(), query.schema());
                    let aggregates = named[aggregate.grouping_expressions.len()..].to_vec();
                    let mut groups = named;
                    groups.truncate(aggregate.grouping_expressions.len());
                    let group_type = proto::aggregate::GroupType::try_from(aggregate.group_type)
                        .map_err(|_| {
                            ConnectError::UnsupportedPlan(format!(
                                "Aggregate has unknown group type {}",
                                aggregate.group_type
                            ))
                        })?;
                    let groups = match group_type {
                        proto::aggregate::GroupType::Groupby => {
                            if !aggregate.grouping_sets.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "GROUPBY aggregate cannot include grouping_sets".into(),
                                ));
                            }
                            groups
                        }
                        proto::aggregate::GroupType::Rollup => {
                            if !aggregate.grouping_sets.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "ROLLUP aggregate cannot include explicit grouping_sets".into(),
                                ));
                            }
                            vec![datafusion::logical_expr::Expr::GroupingSet(
                                datafusion::logical_expr::expr::GroupingSet::Rollup(groups),
                            )]
                        }
                        proto::aggregate::GroupType::Cube => {
                            if !aggregate.grouping_sets.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "CUBE aggregate cannot include explicit grouping_sets".into(),
                                ));
                            }
                            vec![datafusion::logical_expr::Expr::GroupingSet(
                                datafusion::logical_expr::expr::GroupingSet::Cube(groups),
                            )]
                        }
                        proto::aggregate::GroupType::GroupingSets => {
                            let sets = aggregate
                                .grouping_sets
                                .iter()
                                .map(|set| {
                                    set.grouping_set
                                        .iter()
                                        .map(|expression| connect_expression(expression, &self.sql))
                                        .collect::<Result<Vec<_>, _>>()
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            if sets.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "GROUPING_SETS aggregate requires at least one set".into(),
                                ));
                            }
                            vec![datafusion::logical_expr::Expr::GroupingSet(
                                datafusion::logical_expr::expr::GroupingSet::GroupingSets(sets),
                            )]
                        }
                        proto::aggregate::GroupType::Unspecified => {
                            return Err(ConnectError::UnsupportedPlan(
                                "Aggregate group type is unspecified".into(),
                            ));
                        }
                        proto::aggregate::GroupType::Pivot => {
                            let pivot = aggregate.pivot.as_ref().ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "PIVOT aggregate has no pivot specification".into(),
                                )
                            })?;
                            if !aggregate.grouping_sets.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "PIVOT aggregate cannot include explicit grouping_sets".into(),
                                ));
                            }
                            let pivot_expression = pivot.col.as_ref().ok_or_else(|| {
                                ConnectError::UnsupportedPlan(
                                    "PIVOT aggregate has no pivot column".into(),
                                )
                            })?;
                            let pivot_expression = connect_expression(pivot_expression, &self.sql)?;
                            let implicit_pivot_values = pivot.values.is_empty();
                            let pivot_max_values = if implicit_pivot_values {
                                self.sql
                                    .get_spark_config("spark.sql.pivotMaxValues")
                                    .map(|value| {
                                        value.parse::<i32>().map_err(|_| {
                                            ConnectError::UnsupportedPlan(format!(
                                                "spark.sql.pivotMaxValues must be an integer, got {value:?}"
                                            ))
                                        })
                                    })
                                    .transpose()?
                                    .unwrap_or(10_000)
                            } else {
                                10_000
                            };
                            let pivot_values = if implicit_pivot_values {
                                let batches = query
                                    .select([pivot_expression.clone()])
                                    .and_then(|query| query.distinct())
                                    .and_then(|query| {
                                        query.sort(vec![pivot_expression.clone().sort(true, true)])
                                    })
                                    .map_err(ConnectError::Sql)?
                                    .collect()
                                    .await
                                    .map_err(ConnectError::Sql)?;
                                let mut values = Vec::new();
                                for batch in batches {
                                    for row in 0..batch.num_rows() {
                                        values.push(ScalarValue::try_from_array(
                                            batch.column(0),
                                            row,
                                        )?);
                                        if i64::try_from(values.len()).unwrap_or(i64::MAX)
                                            > i64::from(pivot_max_values)
                                        {
                                            return Err(ConnectError::UnsupportedPlan(format!(
                                                "PIVOT has more than the spark.sql.pivotMaxValues limit of {pivot_max_values} distinct values"
                                            )));
                                        }
                                    }
                                }
                                values
                            } else {
                                pivot
                                    .values
                                    .iter()
                                    .map(connect_literal_scalar)
                                    .collect::<Result<Vec<_>, _>>()?
                            };
                            if implicit_pivot_values
                                && i64::try_from(pivot_values.len()).unwrap_or(i64::MAX)
                                    > i64::from(pivot_max_values)
                            {
                                return Err(ConnectError::UnsupportedPlan(format!(
                                    "PIVOT has {} values; spark.sql.pivotMaxValues is {pivot_max_values}",
                                    pivot_values.len(),
                                )));
                            }
                            if aggregates.is_empty() {
                                return Err(ConnectError::UnsupportedPlan(
                                    "PIVOT requires at least one aggregate expression".into(),
                                ));
                            }
                            let multiple_aggregates = aggregates.len() > 1;
                            let mut pivot_aggregates = Vec::with_capacity(
                                pivot_values.len().saturating_mul(aggregates.len()),
                            );
                            // Spark's PivotFirst (atomic results): a cell with no
                            // input rows is NULL, even for count.
                            let mut cells: Vec<(String, Option<String>)> = Vec::new();
                            for value in pivot_values {
                                let predicate = if value.is_null() {
                                    pivot_expression.clone().is_null()
                                } else {
                                    pivot_expression.clone().eq(lit(value.clone()))
                                };
                                let value_name = pivot_value_column_name(&value)?;
                                for aggregate_expression in &aggregates {
                                    let aggregate_name = aggregate_expression
                                        .name_for_alias()
                                        .map_err(ConnectError::Sql)?;
                                    let name = if multiple_aggregates {
                                        format!("{value_name}_{aggregate_name}")
                                    } else {
                                        value_name.clone()
                                    };
                                    let atomic = datafusion::logical_expr::ExprSchemable::get_type(aggregate_expression, query.schema())
                                        .is_ok_and(|data_type| !data_type.is_nested());
                                    let index = cells.len();
                                    let hidden = format!("__spark_pivot_cell_{index}");
                                    pivot_aggregates.push(
                                        add_pivot_filter(
                                            aggregate_expression.clone(),
                                            predicate.clone(),
                                        )?
                                        .alias(&hidden),
                                    );
                                    let rows = atomic.then(|| format!("__spark_pivot_rows_{index}"));
                                    if let Some(rows) = &rows {
                                        pivot_aggregates.push(
                                            add_pivot_filter(
                                                datafusion::functions_aggregate::count::count(lit(1)),
                                                predicate.clone(),
                                            )?
                                            .alias(rows),
                                        );
                                    }
                                    cells.push((name, rows));
                                }
                            }
                            let group_count = groups.len();
                            let aggregated = query
                                .aggregate(groups, pivot_aggregates)
                                .map_err(ConnectError::Sql)?;
                            let schema = aggregated.schema().clone();
                            let mut projection = (0..group_count)
                                .map(|index| Expr::Column(datafusion::common::Column::from(schema.qualified_field(index))))
                                .collect::<Vec<_>>();
                            for (index, (name, rows)) in cells.into_iter().enumerate() {
                                let cell = col(format!("__spark_pivot_cell_{index}"));
                                projection.push(
                                    match rows {
                                        Some(rows) => datafusion::logical_expr::when(col(rows).gt(lit(0_i64)), cell)
                                            .end()
                                            .map_err(ConnectError::Sql)?,
                                        None => cell,
                                    }
                                    .alias(name),
                                );
                            }
                            return aggregated.select(projection).map_err(ConnectError::Sql);
                        }
                    };
                    // O DataFusion qualifica as colunas antes de nomear (`count(t.age)`);
                    // o Spark usa o nome da expressão como escrita (`count(age)`).
                    let aggregates = aggregates
                        .into_iter()
                        .map(|expression| match expression {
                            Expr::Alias(_) => Ok(expression),
                            expression => {
                                let name =
                                    spark_literal_names(expression.clone())?.name_for_alias()?;
                                Ok(expression.alias(name))
                            }
                        })
                        .collect::<Result<Vec<_>, datafusion::error::DataFusionError>>()?;
                    query
                        .aggregate(groups, aggregates)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Join(join)) => {
                    let left_relation = join.left.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Join has no left input".into())
                    })?;
                    let right_relation = join.right.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Join has no right input".into())
                    })?;
                    let mut left = self.plan_relation(left_relation).await?;
                    let mut right = self.plan_relation(right_relation).await?;
                    let join_type = connect_join_type(join.join_type)?;
                    if join.using_columns.is_empty() {
                        // Shared names: alias each side so `df1.x == df2.x`
                        // and later `df1.x` resolve to one side.
                        let right_names = right.column_names();
                        let shared = left
                            .column_names()
                            .iter()
                            .any(|name| right_names.iter().any(|other| other.eq_ignore_ascii_case(name)));
                        if shared {
                            let sides = [
                                (&mut left, left_relation, "l"),
                                (&mut right, right_relation, "r"),
                            ];
                            for (query, relation, side) in sides {
                                // `df.alias("a")` already names its side.
                                if matches!(
                                    relation.rel_type,
                                    Some(proto::relation::RelType::SubqueryAlias(_))
                                ) {
                                    continue;
                                }
                                let plan_id = relation.common.as_ref().and_then(|c| c.plan_id);
                                let alias = format!(
                                    "__spark_join_{side}{}",
                                    plan_id.map_or_else(|| "x".to_owned(), |id| id.to_string())
                                );
                                *query = query.alias(&alias)?;
                                if let Some(plan_id) = plan_id {
                                    self.sql.register_join_side_alias(plan_id, alias);
                                }
                            }
                        }
                    }
                    let mut condition = join
                        .join_condition
                        .as_ref()
                        .map(|expression| connect_expression(expression, &self.sql))
                        .transpose()?;
                    if join.join_type == 7 && condition.is_none() {
                        condition = Some(lit(true));
                    }
                    let columns: Vec<&str> =
                        join.using_columns.iter().map(String::as_str).collect();
                    if columns.is_empty() {
                        return left
                            .join_using(&right, join_type, &columns, &columns, condition)
                            .map_err(ConnectError::Sql);
                    }

                    let case_sensitive = self
                        .sql
                        .get_spark_config("spark.sql.caseSensitive")
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
                    let left_schema = left.arrow_schema();
                    let right_schema = right.arrow_schema();
                    let left_keys = resolve_connect_columns(
                        &left_schema,
                        &join.using_columns,
                        case_sensitive,
                        "join",
                    )?;
                    let right_keys = resolve_connect_columns(
                        &right_schema,
                        &join.using_columns,
                        case_sensitive,
                        "join",
                    )?;

                    // DataFusion's DataFrame::join retains both key columns for
                    // its key-list API. Spark Connect `using_columns` exposes a
                    // single key, followed by the left and right non-key columns.
                    let left_names = left.column_names();
                    let right_names = right.column_names();
                    let key_common_types = left_keys
                        .iter()
                        .zip(&right_keys)
                        .map(|(left_key, right_key)| {
                            let left_type = left_schema
                                .field_with_name(left_key)
                                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?
                                .data_type();
                            let right_type = right_schema
                                .field_with_name(right_key)
                                .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?
                                .data_type();
                            Ok(if left_type == right_type {
                                Some(left_type.clone())
                            } else if is_spark_numeric_setop_type(left_type)
                                && is_spark_numeric_setop_type(right_type)
                            {
                                datafusion::logical_expr::binary::type_union_coercion(
                                    left_type, right_type,
                                )
                            } else {
                                None
                            })
                        })
                        .collect::<Result<Vec<_>, ConnectError>>()?;
                    let mut occupied_names = left_names
                        .iter()
                        .chain(&right_names)
                        .cloned()
                        .collect::<std::collections::HashSet<_>>();
                    let join_key_names = (0..left_keys.len())
                        .map(|index| {
                            let base = format!("__spark_connect_join_key_{index}");
                            let mut candidate = base.clone();
                            let mut suffix = 0usize;
                            while !occupied_names.insert(candidate.clone()) {
                                suffix += 1;
                                candidate = format!("{base}_{suffix}");
                            }
                            candidate
                        })
                        .collect::<Vec<_>>();
                    // A side that is itself a join can repeat a name (`v` of
                    // both its inputs): those columns travel under unique
                    // names and come back with their own qualifiers.
                    let side_columns = |query: &NativeQuery, keys: &[String], side: &str| {
                        let fields: Vec<_> = query
                            .schema()
                            .iter()
                            .map(|(qualifier, field)| (qualifier.cloned(), field.name().clone()))
                            .collect();
                        fields
                            .iter()
                            .enumerate()
                            .map(|(index, (qualifier, name))| {
                                let repeated = !keys.contains(name)
                                    && fields.iter().filter(|(_, other)| other == name).count() > 1;
                                if repeated {
                                    (
                                        Expr::Column(datafusion::common::Column::new(
                                            qualifier.clone(),
                                            name.clone(),
                                        )),
                                        format!("__spark_using_{side}_{index}"),
                                        name.clone(),
                                        qualifier.clone(),
                                    )
                                } else {
                                    (
                                        Expr::Column(datafusion::common::Column::new_unqualified(
                                            name.clone(),
                                        )),
                                        name.clone(),
                                        name.clone(),
                                        None,
                                    )
                                }
                            })
                            .collect::<Vec<_>>()
                    };
                    let left_columns = side_columns(&left, &left_keys, "l");
                    let right_columns = side_columns(&right, &right_keys, "r");
                    let left_join_projection = left_columns
                        .iter()
                        .map(|(source, inner, name, _)| {
                            let key_index = left_keys.iter().position(|key| key == name);
                            let mut expression = source.clone();
                            if let Some(index) = key_index {
                                if let Some(data_type) = &key_common_types[index] {
                                    expression = datafusion::logical_expr::expr_fn::cast(
                                        expression,
                                        data_type.clone(),
                                    );
                                }
                                expression.alias(join_key_names[index].clone())
                            } else {
                                expression.alias(inner.clone())
                            }
                        })
                        .collect::<Vec<_>>();
                    let right_join_projection = right_columns
                        .iter()
                        .map(|(source, inner, name, _)| {
                            let key_index = right_keys.iter().position(|key| key == name);
                            let mut expression = source.clone();
                            if let Some(index) = key_index {
                                if let Some(data_type) = &key_common_types[index] {
                                    expression = datafusion::logical_expr::expr_fn::cast(
                                        expression,
                                        data_type.clone(),
                                    );
                                }
                                expression.alias(join_key_names[index].clone())
                            } else {
                                expression.alias(inner.clone())
                            }
                        })
                        .collect::<Vec<_>>();
                    // Each side keeps a name `df.col` resolves to: the
                    // user's `alias()`, else one derived from its plan id.
                    let side_alias = |relation: &proto::Relation, side: &str| {
                        if let Some(proto::relation::RelType::SubqueryAlias(alias)) =
                            &relation.rel_type
                        {
                            return alias.alias.clone();
                        }
                        let plan_id = relation.common.as_ref().and_then(|c| c.plan_id);
                        format!(
                            "__spark_connect_join_{side}{}",
                            plan_id.map_or_else(|| "x".to_owned(), |id| id.to_string())
                        )
                    };
                    let left_alias = side_alias(left_relation, "left");
                    let mut right_alias = side_alias(right_relation, "right");
                    if right_alias == left_alias {
                        right_alias = format!("__spark_connect_join_right_{right_alias}");
                    }
                    for (relation, alias) in
                        [(left_relation, &left_alias), (right_relation, &right_alias)]
                    {
                        if let Some(plan_id) = relation.common.as_ref().and_then(|c| c.plan_id) {
                            self.sql.register_join_side_alias(plan_id, alias.clone());
                        }
                        self.sql.clear_join_key_redirects(alias);
                    }
                    let (left_join_alias, right_join_alias) =
                        (left_alias.as_str(), right_alias.as_str());
                    let left_for_join = left
                        .select(left_join_projection)
                        .map_err(ConnectError::Sql)?
                        .alias(left_join_alias)?;
                    let right_for_join = right
                        .select(right_join_projection)
                        .map_err(ConnectError::Sql)?
                        .alias(right_join_alias)?;
                    let left_key_refs = join_key_names
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>();
                    let right_key_refs = join_key_names
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>();
                    let joined = left_for_join.join_using(
                        &right_for_join,
                        join_type,
                        &left_key_refs,
                        &right_key_refs,
                        condition,
                    )?;
                    let qualified_column = |relation: &str, name: &str| {
                        Expr::Column(datafusion::common::Column::new(
                            Some(relation),
                            name.to_owned(),
                        ))
                    };
                    let left_using_names = left_keys
                        .iter()
                        .map(String::as_str)
                        .collect::<std::collections::HashSet<_>>();
                    let right_using_names = right_keys
                        .iter()
                        .map(String::as_str)
                        .collect::<std::collections::HashSet<_>>();
                    let left_only_join = matches!(join.join_type, 5 | 6);
                    let mut projection =
                        Vec::with_capacity(left_keys.len() + left_names.len() + right_names.len());
                    for (index, (left_name, _right_name)) in
                        left_keys.iter().zip(&right_keys).enumerate()
                    {
                        let join_key_name = &join_key_names[index];
                        let left_key = qualified_column(left_join_alias, join_key_name);
                        let right_key = qualified_column(right_join_alias, join_key_name);
                        // Spark's key is the left side's attribute (the
                        // right's for a right join, a new one for a full
                        // join): `df.k` of that side resolves to it.
                        let (output_key, key_side) = match join.join_type {
                            2 => (scalar_functions::coalesce(vec![left_key, right_key]), None),
                            4 => (right_key, Some(right_join_alias)),
                            _ => (left_key, Some(left_join_alias)),
                        };
                        let output_name = left_schema
                            .field_with_name(left_name)
                            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?
                            .name()
                            .clone();
                        // In an inner join both keys hold the same values,
                        // so the other side's key reads the output key.
                        if join.join_type == 1 {
                            let hidden_name = &right_keys[index];
                            self.sql.register_join_key_redirect(
                                right_join_alias,
                                hidden_name,
                                Some(left_join_alias.to_owned()),
                            );
                        }
                        // An outer join hides a side's own key (`y.*` of
                        // a full join reads y's key, null when unmatched):
                        // the redirect names that key inside the join.
                        let hidden_sides: &[(&str, &String)] = match join.join_type {
                            2 => &[(left_join_alias, left_name), (right_join_alias, &right_keys[index])],
                            3 => &[(right_join_alias, &right_keys[index])],
                            4 => &[(left_join_alias, left_name)],
                            _ => &[],
                        };
                        for (side, name) in hidden_sides {
                            self.sql.register_join_key_redirect(side, name, Some(join_key_name.clone()));
                        }
                        projection.push(match key_side {
                            Some(side) => output_key.alias_qualified(Some(side), output_name),
                            None => output_key.alias(output_name),
                        });
                    }
                    let side_output = |columns: &[(Expr, String, String, Option<datafusion::common::TableReference>)],
                                       using: &std::collections::HashSet<&str>,
                                       alias: &str| {
                        columns
                            .iter()
                            .filter(|(_, _, name, _)| !using.contains(name.as_str()))
                            .map(|(_, inner, name, qualifier)| match qualifier {
                                Some(qualifier) => qualified_column(alias, inner)
                                    .alias_qualified(Some(qualifier.clone()), name.clone()),
                                None => qualified_column(alias, name),
                            })
                            .collect::<Vec<_>>()
                    };
                    projection.extend(side_output(&left_columns, &left_using_names, left_join_alias));
                    if !left_only_join {
                        projection.extend(side_output(
                            &right_columns,
                            &right_using_names,
                            right_join_alias,
                        ));
                    }
                    joined.select(projection).map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::NearestByJoin(nearest)) => {
                    self.plan_nearest_by_join(nearest).await
                }
                Some(proto::relation::RelType::LateralJoin(join)) => {
                    let left_relation = join.left.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("LateralJoin has no left input".into())
                    })?;
                    let right_relation = join.right.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("LateralJoin has no right input".into())
                    })?;
                    if !matches!(join.join_type, 1 | 3 | 7) {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "LateralJoin supports inner, left, and cross join types; got {}",
                            join.join_type
                        )));
                    }
                    let left_plan_id = left_relation
                        .common
                        .as_ref()
                        .and_then(|common| common.plan_id);
                    let condition_is_correlated =
                        join.join_condition.as_ref().zip(left_plan_id).is_some_and(
                            |(condition, plan_id)| {
                                expression_references_plan_id(condition, plan_id)
                            },
                        );
                    if !lateral_right_is_independent_leaf(right_relation) || condition_is_correlated
                    {
                        return execute_correlated_lateral_join(self, join).await;
                    }
                    let left = self.plan_relation(left_relation).await?;
                    let right = self.plan_relation(right_relation).await?;
                    let join_type = connect_join_type(join.join_type)?;
                    let condition = join
                        .join_condition
                        .as_ref()
                        .map(|expression| connect_expression(expression, &self.sql))
                        .transpose()?
                        .or_else(|| Some(lit(true)));
                    let left_names = left.column_names();
                    let right_names = right.column_names();
                    if condition.as_ref().is_some_and(|condition| {
                        condition.column_refs().iter().any(|column| {
                            column.relation.is_none()
                                && left_names.iter().any(|name| name == &column.name)
                                && right_names.iter().any(|name| name == &column.name)
                        })
                    }) {
                        return Err(ConnectError::UnsupportedPlan(
                            "LateralJoin conditions with ambiguous unqualified column names require Connect plan-id resolution"
                                .into(),
                        ));
                    }
                    left.join_using(&right, join_type, &[], &[], condition)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::Zip(zip)) => {
                    let left_relation = zip.left.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Zip has no left input".into())
                    })?;
                    let right_relation = zip.right.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Zip has no right input".into())
                    })?;
                    if relation_without_outer_projects(left_relation)
                        != relation_without_outer_projects(right_relation)
                    {
                        return Err(ConnectError::UnsupportedPlan(
                            "Zip inputs must share the same plan after removing outer projects"
                                .into(),
                        ));
                    }

                    let left = self.plan_relation(left_relation).await?;
                    let right = self.plan_relation(right_relation).await?;
                    let left_schema = left.arrow_schema();
                    let right_schema = right.arrow_schema();
                    let left_partitions = left.collect_partitioned().await?;
                    let right_partitions = right.collect_partitioned().await?;
                    if left_partitions.len() != right_partitions.len() {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "Zip inputs have different partition counts: {} and {}",
                            left_partitions.len(),
                            right_partitions.len()
                        )));
                    }

                    let mut fields = left_schema.fields().iter().cloned().collect::<Vec<_>>();
                    fields.extend(right_schema.fields().iter().cloned());
                    let output_schema = Arc::new(Schema::new(fields));
                    let mut output_partitions = Vec::with_capacity(left_partitions.len());
                    for (partition_index, (left_batches, right_batches)) in left_partitions
                        .into_iter()
                        .zip(right_partitions)
                        .enumerate()
                    {
                        let left_batch = datafusion::arrow::compute::concat_batches(
                            &left_schema,
                            &left_batches,
                        )?;
                        let right_batch = datafusion::arrow::compute::concat_batches(
                            &right_schema,
                            &right_batches,
                        )?;
                        if left_batch.num_rows() != right_batch.num_rows() {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "Zip partition {partition_index} has {} left rows and {} right rows",
                                left_batch.num_rows(),
                                right_batch.num_rows()
                            )));
                        }
                        let columns = left_batch
                            .columns()
                            .iter()
                            .chain(right_batch.columns())
                            .cloned()
                            .collect::<Vec<_>>();
                        let mut options =
                            datafusion::arrow::record_batch::RecordBatchOptions::default();
                        options.row_count = Some(left_batch.num_rows());
                        output_partitions.push(vec![RecordBatch::try_new_with_options(
                            Arc::clone(&output_schema),
                            columns,
                            &options,
                        )?]);
                    }
                    self.sql
                        .read_batches(output_schema, output_partitions)
                        .map_err(ConnectError::Sql)
                }
                Some(proto::relation::RelType::WithRelations(with)) => {
                    let root = with.root.as_deref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("WithRelations has no root".into())
                    })?;
                    // The outer query's columns, visible to correlated subqueries.
                    use proto::relation::RelType as R;
                    let outer_input = match &root.rel_type {
                        Some(R::Filter(x)) => x.input.as_deref(),
                        Some(R::Project(x)) => x.input.as_deref(),
                        Some(R::Aggregate(x)) => x.input.as_deref(),
                        Some(R::WithColumns(x)) => x.input.as_deref(),
                        Some(R::Sort(x)) => x.input.as_deref(),
                        _ => None,
                    };
                    let outer = match outer_input {
                        Some(input) => Arc::new(self.plan_relation(input).await?.schema().clone()),
                        None => Arc::new(datafusion::common::DFSchema::empty()),
                    };
                    for reference in &with.references {
                        let Some(plan_id) = reference.common.as_ref().and_then(|c| c.plan_id)
                        else {
                            continue;
                        };
                        let planned = engine_sql::with_outer_schema(
                            Arc::clone(&outer),
                            self.plan_relation(reference),
                        )
                        .await?;
                        self.sql
                            .register_subquery_plan(plan_id, planned.logical_plan().clone());
                    }
                    self.plan_relation(root).await
                }
                Some(_) => Err(ConnectError::UnsupportedPlan(
                    "this relation has not been translated to a native Rust plan yet".into(),
                )),
                None => Err(ConnectError::UnsupportedPlan(
                    "relation type is unset".into(),
                )),
            }
        })
    }

    async fn encode_query(&self, query: NativeQuery) -> Result<Vec<u8>, ConnectError> {
        let schema = query.arrow_schema();
        let batches = query.collect().await?;
        encode_batches(schema.as_ref(), &batches)
    }

    /// Executa uma consulta SQL no motor Rust e entrega um stream Arrow IPC.
    /// A execução permanece lazy até a chamada aqui, assim como uma ação Spark.
    pub async fn execute_sql_arrow_stream(&self, statement: &str) -> Result<Vec<u8>, ConnectError> {
        self.sync_catalog_tables().await?;
        self.encode_query(self.run_sql(statement).await?).await
    }

    pub async fn execute_sql(
        &self,
        statement: &str,
    ) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>, ConnectError> {
        self.sync_catalog_tables().await?;
        Ok(self.run_sql(statement).await?.collect().await?)
    }
}

fn resolve_approx_quantile_columns(
    schema: &Schema,
    columns: &[String],
    case_sensitive: bool,
) -> Result<Vec<String>, ConnectError> {
    let mut resolved = Vec::with_capacity(columns.len());
    for name in columns {
        let matches = schema
            .fields()
            .iter()
            .filter(|field| spark_identifier_matches(field.name(), name, case_sensitive))
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [field] => resolved.push(field.name().clone()),
            [] => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "approxQuantile column {name} does not exist"
                )));
            }
            _ => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "approxQuantile column {name} is ambiguous under spark.sql.caseSensitive={case_sensitive}"
                )));
            }
        }
    }
    Ok(resolved)
}

fn resolve_connect_columns(
    schema: &Schema,
    columns: &[String],
    case_sensitive: bool,
    operation: &str,
) -> Result<Vec<String>, ConnectError> {
    let mut resolved = Vec::with_capacity(columns.len());
    for name in columns {
        let matches = schema
            .fields()
            .iter()
            .filter(|field| spark_identifier_matches(field.name(), name, case_sensitive))
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [field] => resolved.push(field.name().clone()),
            [] => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{operation} column {name:?} does not exist"
                )));
            }
            _ => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{operation} column {name:?} is ambiguous under spark.sql.caseSensitive={case_sensitive}"
                )));
            }
        }
    }
    Ok(resolved)
}

fn align_union_by_name(
    session: &NativeSession,
    left: &NativeQuery,
    right: &NativeQuery,
    case_sensitive: bool,
    allow_missing: bool,
) -> Result<(NativeQuery, NativeQuery), ConnectError> {
    let left_schema = left.arrow_schema();
    let right_schema = right.arrow_schema();
    let left_names = left.column_names();
    let right_names = right.column_names();

    for (index, name) in left_names.iter().enumerate() {
        if left_names[index + 1..]
            .iter()
            .any(|other| spark_identifier_matches(name, other, case_sensitive))
        {
            return Err(ConnectError::UnsupportedPlan(format!(
                "UNION BY NAME cannot resolve ambiguous left column {name:?}"
            )));
        }
    }

    let mut output_columns = left_schema
        .fields()
        .iter()
        .zip(&left_names)
        .map(|(field, name)| {
            (
                name.clone(),
                Some(name.clone()),
                None,
                field.data_type().clone(),
            )
        })
        .collect::<Vec<_>>();

    for (right_field, right_name) in right_schema.fields().iter().zip(&right_names) {
        let matches = output_columns
            .iter()
            .enumerate()
            .filter(|(_, (output_name, _, _, _))| {
                spark_identifier_matches(output_name, right_name, case_sensitive)
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [index] => {
                let column = &mut output_columns[*index];
                if column.2.replace(right_name.clone()).is_some() {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "UNION BY NAME cannot resolve ambiguous right column {right_name:?}"
                    )));
                }
            }
            [] if allow_missing => output_columns.push((
                right_name.clone(),
                None,
                Some(right_name.clone()),
                right_field.data_type().clone(),
            )),
            [] => {
                return Err(ConnectError::UnsupportedPlan(
                    "UNION BY NAME requires matching column names unless allow_missing_columns is enabled"
                        .into(),
                ));
            }
            _ => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "UNION BY NAME cannot resolve ambiguous right column {right_name:?}"
                )));
            }
        }
    }

    if !allow_missing && output_columns.iter().any(|column| column.2.is_none()) {
        return Err(ConnectError::UnsupportedPlan(
            "UNION BY NAME requires matching column names unless allow_missing_columns is enabled"
                .into(),
        ));
    }

    let mut left_projection = Vec::with_capacity(output_columns.len());
    let mut right_projection = Vec::with_capacity(output_columns.len());
    for (output_name, left_name, right_name, data_type) in output_columns {
        let (left_expression, right_expression) = match (left_name, right_name) {
            (Some(left_name), Some(right_name)) => {
                let left_field = left_schema.field_with_name(&left_name)?;
                let right_field = right_schema.field_with_name(&right_name)?;
                let left_expression =
                    Expr::Column(datafusion::common::Column::new_unqualified(left_name));
                let right_expression =
                    Expr::Column(datafusion::common::Column::new_unqualified(right_name));
                let (left_expression, right_expression, _) = align_union_by_name_values(
                    session,
                    left_expression,
                    right_expression,
                    left_field.data_type(),
                    right_field.data_type(),
                    case_sensitive,
                    allow_missing,
                )?;
                (left_expression, right_expression)
            }
            (Some(left_name), None) => (
                Expr::Column(datafusion::common::Column::new_unqualified(left_name)),
                datafusion::logical_expr::expr_fn::cast(lit(ScalarValue::Null), data_type.clone()),
            ),
            (None, Some(right_name)) => (
                datafusion::logical_expr::expr_fn::cast(lit(ScalarValue::Null), data_type),
                Expr::Column(datafusion::common::Column::new_unqualified(right_name)),
            ),
            (None, None) => unreachable!("union output field must have a source"),
        };
        left_projection.push(left_expression.alias(output_name.clone()));
        right_projection.push(right_expression.alias(output_name));
    }

    Ok((
        left.select(left_projection)?,
        right.select(right_projection)?,
    ))
}

fn align_union_by_name_values(
    session: &NativeSession,
    left_expression: Expr,
    right_expression: Expr,
    left_type: &ArrowDataType,
    right_type: &ArrowDataType,
    case_sensitive: bool,
    allow_missing: bool,
) -> Result<(Expr, Expr, ArrowDataType), ConnectError> {
    let (ArrowDataType::Struct(left_fields), ArrowDataType::Struct(right_fields)) =
        (left_type, right_type)
    else {
        let common_type = spark_set_operation_common_type(left_type, right_type)
            .or_else(|| {
                datafusion::logical_expr::binary::type_union_coercion(left_type, right_type)
            })
            .ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "UNION BY NAME cannot coerce nested field types {left_type} and {right_type}"
                ))
            })?;
        let left_expression = if left_type == &common_type {
            left_expression
        } else {
            datafusion::logical_expr::expr_fn::cast(left_expression, common_type.clone())
        };
        let right_expression = if right_type == &common_type {
            right_expression
        } else {
            datafusion::logical_expr::expr_fn::cast(right_expression, common_type.clone())
        };
        return Ok((left_expression, right_expression, common_type));
    };

    let left_fields = left_fields.iter().collect::<Vec<_>>();
    let right_fields = right_fields.iter().collect::<Vec<_>>();
    let mut aligned_fields = Vec::<(String, Option<usize>, Option<usize>)>::new();
    let mut right_used = std::collections::HashSet::new();

    for (left_index, left_field) in left_fields.iter().enumerate() {
        let matches = right_fields
            .iter()
            .enumerate()
            .filter(|(_, right_field)| {
                spark_identifier_matches(left_field.name(), right_field.name(), case_sensitive)
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [right_index] => {
                if !right_used.insert(*right_index) {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "UNION BY NAME cannot resolve ambiguous nested field {:?}",
                        left_field.name()
                    )));
                }
                aligned_fields.push((
                    left_field.name().clone(),
                    Some(left_index),
                    Some(*right_index),
                ));
            }
            [] if allow_missing => {
                aligned_fields.push((left_field.name().clone(), Some(left_index), None))
            }
            [] => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "UNION BY NAME requires matching nested struct fields; missing {:?}",
                    left_field.name()
                )));
            }
            _ => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "UNION BY NAME cannot resolve ambiguous nested field {:?}",
                    left_field.name()
                )));
            }
        }
    }

    for (right_index, right_field) in right_fields.iter().enumerate() {
        if right_used.contains(&right_index) {
            continue;
        }
        if !allow_missing {
            return Err(ConnectError::UnsupportedPlan(format!(
                "UNION BY NAME requires matching nested struct fields; extra {:?}",
                right_field.name()
            )));
        }
        aligned_fields.push((right_field.name().clone(), None, Some(right_index)));
    }

    let mut output_fields = Vec::with_capacity(aligned_fields.len());
    let mut left_named_args = Vec::with_capacity(aligned_fields.len() * 2);
    let mut right_named_args = Vec::with_capacity(aligned_fields.len() * 2);
    for (name, left_index, right_index) in aligned_fields {
        let left_field = left_index.map(|index| left_fields[index]);
        let right_field = right_index.map(|index| right_fields[index]);
        let (left_value, right_value, common_type, nullable) = match (left_field, right_field) {
            (Some(left_field), Some(right_field)) => {
                let left_value = session
                    .call_native_function(
                        "get_field",
                        vec![left_expression.clone(), lit(left_field.name().clone())],
                    )
                    .map_err(ConnectError::Sql)?;
                let right_value = session
                    .call_native_function(
                        "get_field",
                        vec![right_expression.clone(), lit(right_field.name().clone())],
                    )
                    .map_err(ConnectError::Sql)?;
                let (left_value, right_value, common_type) = align_union_by_name_values(
                    session,
                    left_value,
                    right_value,
                    left_field.data_type(),
                    right_field.data_type(),
                    case_sensitive,
                    allow_missing,
                )?;
                (
                    left_value,
                    right_value,
                    common_type,
                    left_field.is_nullable() || right_field.is_nullable(),
                )
            }
            (Some(left_field), None) => {
                let left_value = session
                    .call_native_function(
                        "get_field",
                        vec![left_expression.clone(), lit(left_field.name().clone())],
                    )
                    .map_err(ConnectError::Sql)?;
                let right_value = datafusion::logical_expr::expr_fn::cast(
                    lit(ScalarValue::Null),
                    left_field.data_type().clone(),
                );
                (
                    left_value,
                    right_value,
                    left_field.data_type().clone(),
                    true,
                )
            }
            (None, Some(right_field)) => {
                let left_value = datafusion::logical_expr::expr_fn::cast(
                    lit(ScalarValue::Null),
                    right_field.data_type().clone(),
                );
                let right_value = session
                    .call_native_function(
                        "get_field",
                        vec![right_expression.clone(), lit(right_field.name().clone())],
                    )
                    .map_err(ConnectError::Sql)?;
                (
                    left_value,
                    right_value,
                    right_field.data_type().clone(),
                    true,
                )
            }
            (None, None) => unreachable!("aligned nested field must have a source"),
        };
        output_fields.push(Field::new(name.clone(), common_type.clone(), nullable));
        left_named_args.push(lit(name.clone()));
        left_named_args.push(left_value);
        right_named_args.push(lit(name));
        right_named_args.push(right_value);
    }

    let output_type = ArrowDataType::Struct(output_fields.into());
    let left_struct = session
        .call_native_function("named_struct", left_named_args)
        .map_err(ConnectError::Sql)?;
    let right_struct = session
        .call_native_function("named_struct", right_named_args)
        .map_err(ConnectError::Sql)?;
    let typed_null =
        || datafusion::logical_expr::expr_fn::cast(lit(ScalarValue::Null), output_type.clone());
    let left_struct =
        datafusion::logical_expr::expr_fn::when(left_expression.clone().is_null(), typed_null())
            .otherwise(left_struct)
            .map_err(ConnectError::Sql)?;
    let right_struct =
        datafusion::logical_expr::expr_fn::when(right_expression.clone().is_null(), typed_null())
            .otherwise(right_struct)
            .map_err(ConnectError::Sql)?;
    let left_struct = datafusion::logical_expr::expr_fn::cast(left_struct, output_type.clone());
    let right_struct = datafusion::logical_expr::expr_fn::cast(right_struct, output_type.clone());
    Ok((left_struct, right_struct, output_type))
}

/// Spark widens set-operation columns to their common type before applying
/// UNION, INTERSECT, or EXCEPT. DataFusion's set-operation logical nodes can
/// infer loose output types, but INTERSECT/EXCEPT need normalized inputs too.
fn coerce_set_operation_common_types(
    left: NativeQuery,
    right: NativeQuery,
) -> Result<(NativeQuery, NativeQuery), ConnectError> {
    let left_schema = left.arrow_schema();
    let right_schema = right.arrow_schema();
    if left_schema.fields().len() != right_schema.fields().len() {
        return Ok((left, right));
    }

    let common_types = left_schema
        .fields()
        .iter()
        .zip(right_schema.fields())
        .map(|(left, right)| {
            let left_type = left.data_type();
            let right_type = right.data_type();
            spark_set_operation_common_type(left_type, right_type)
                .filter(|common_type| common_type != left_type || common_type != right_type)
        })
        .collect::<Vec<_>>();
    if !common_types.iter().any(Option::is_some) {
        return Ok((left, right));
    }

    let left_projection = left_schema
        .fields()
        .iter()
        .zip(&common_types)
        .map(|(field, common_type)| {
            let expression = Expr::Column(datafusion::common::Column::new_unqualified(
                field.name().clone(),
            ));
            let expression = common_type
                .as_ref()
                .map_or(expression.clone(), |data_type| {
                    datafusion::logical_expr::expr_fn::cast(expression, data_type.clone())
                });
            expression.alias(field.name())
        })
        .collect::<Vec<_>>();
    let right_projection = right_schema
        .fields()
        .iter()
        .zip(left_schema.fields())
        .zip(&common_types)
        .map(|((right_field, left_field), common_type)| {
            let expression = Expr::Column(datafusion::common::Column::new_unqualified(
                right_field.name().clone(),
            ));
            let expression = common_type
                .as_ref()
                .map_or(expression.clone(), |data_type| {
                    datafusion::logical_expr::expr_fn::cast(expression, data_type.clone())
                });
            expression.alias(left_field.name())
        })
        .collect::<Vec<_>>();

    Ok((
        left.select(left_projection)?,
        right.select(right_projection)?,
    ))
}

fn spark_set_operation_common_type(
    left_type: &ArrowDataType,
    right_type: &ArrowDataType,
) -> Option<ArrowDataType> {
    if left_type == right_type {
        Some(left_type.clone())
    } else if is_spark_numeric_setop_type(left_type) && is_spark_numeric_setop_type(right_type) {
        datafusion::logical_expr::binary::type_union_coercion(left_type, right_type)
    } else if matches!(left_type, ArrowDataType::Date32)
        && matches!(right_type, ArrowDataType::Timestamp(_, _))
    {
        Some(right_type.clone())
    } else if matches!(right_type, ArrowDataType::Date32)
        && matches!(left_type, ArrowDataType::Timestamp(_, _))
    {
        Some(left_type.clone())
    } else if matches!(left_type, ArrowDataType::Timestamp(_, _))
        && matches!(right_type, ArrowDataType::Timestamp(_, _))
    {
        datafusion::logical_expr::binary::type_union_coercion(left_type, right_type)
    } else if left_type == &ArrowDataType::Null {
        Some(right_type.clone())
    } else if right_type == &ArrowDataType::Null {
        Some(left_type.clone())
    } else {
        None
    }
}

fn is_spark_numeric_setop_type(data_type: &ArrowDataType) -> bool {
    matches!(
        data_type,
        ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::Float32
            | ArrowDataType::Float64
            | ArrowDataType::Decimal128(_, _)
    )
}

#[derive(Clone, Copy)]
enum SetOperationAll {
    Intersect,
    Except,
}

/// DataFusion's current ALL implementations do not match Spark's multiset
/// multiplicities for duplicate rows, including nullable keys. Materialize the two local
/// inputs, compute multiset counts with NULLs treated as equal, and emit the
/// appropriate number of original left-side rows.
async fn set_operation_all(
    session: &NativeSession,
    left: NativeQuery,
    right: NativeQuery,
    operation: SetOperationAll,
) -> Result<NativeQuery, ConnectError> {
    use datafusion::arrow::array::UInt32Array;
    use datafusion::arrow::compute::take;

    let schema = left.arrow_schema();
    let right_schema = right.arrow_schema();
    if schema.fields().len() != right_schema.fields().len() {
        return Err(ConnectError::UnsupportedPlan(
            "set operation inputs must have the same number of columns".into(),
        ));
    }
    for (left_field, right_field) in schema.fields().iter().zip(right_schema.fields()) {
        if left_field.data_type() != right_field.data_type() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "set operation common type coercion is unsupported for {} and {}",
                left_field.data_type(),
                right_field.data_type()
            )));
        }
    }
    let left_partitions = left.collect_partitioned().await?;
    let right_partitions = right.collect_partitioned().await?;
    let mut left_counts = HashMap::<Vec<ScalarValue>, usize>::new();
    let mut right_counts = HashMap::<Vec<ScalarValue>, usize>::new();

    for batch in left_partitions.iter().flatten() {
        for row in 0..batch.num_rows() {
            let key = set_operation_row_key(batch, row)?;
            let count = left_counts.entry(key).or_default();
            *count = count.checked_add(1).ok_or_else(|| {
                ConnectError::UnsupportedPlan("set-operation row count overflow".into())
            })?;
        }
    }
    for batch in right_partitions.iter().flatten() {
        for row in 0..batch.num_rows() {
            let key = set_operation_row_key(batch, row)?;
            let count = right_counts.entry(key).or_default();
            *count = count.checked_add(1).ok_or_else(|| {
                ConnectError::UnsupportedPlan("set-operation row count overflow".into())
            })?;
        }
    }

    let mut remaining = left_counts
        .into_iter()
        .filter_map(|(key, left_count)| {
            let right_count = right_counts.get(&key).copied().unwrap_or(0);
            let output_count = match operation {
                SetOperationAll::Intersect => left_count.min(right_count),
                SetOperationAll::Except => left_count.saturating_sub(right_count),
            };
            (output_count > 0).then_some((key, output_count))
        })
        .collect::<HashMap<_, _>>();

    let mut output_partitions = Vec::with_capacity(left_partitions.len());
    for partition in left_partitions {
        let mut output_batches = Vec::new();
        for batch in partition {
            let mut selected_rows = Vec::new();
            for row in 0..batch.num_rows() {
                let key = set_operation_row_key(&batch, row)?;
                if let Some(count) = remaining.get_mut(&key) {
                    if *count > 0 {
                        selected_rows.push(u32::try_from(row).map_err(|_| {
                            ConnectError::UnsupportedPlan(
                                "set-operation batch exceeds Arrow index range".into(),
                            )
                        })?);
                        *count -= 1;
                    }
                }
            }
            if selected_rows.is_empty() {
                continue;
            }
            let indices = UInt32Array::from(selected_rows);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column.as_ref(), &indices, None))
                .collect::<Result<Vec<_>, _>>()?;
            output_batches.push(RecordBatch::try_new(Arc::clone(&schema), columns)?);
        }
        output_partitions.push(output_batches);
    }

    session
        .read_batches(schema, output_partitions)
        .map_err(ConnectError::Sql)
}

fn set_operation_row_key(
    batch: &RecordBatch,
    row: usize,
) -> Result<Vec<ScalarValue>, ConnectError> {
    batch
        .columns()
        .iter()
        .map(|column| {
            let value = ScalarValue::try_from_array(column, row).map_err(ConnectError::from)?;
            Ok(canonicalize_set_operation_value(value))
        })
        .collect()
}

fn canonicalize_set_operation_value(value: ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Float32(Some(value)) if value.is_nan() => ScalarValue::Float32(Some(f32::NAN)),
        ScalarValue::Float32(Some(value)) if value == 0.0 => ScalarValue::Float32(Some(0.0)),
        ScalarValue::Float64(Some(value)) if value.is_nan() => ScalarValue::Float64(Some(f64::NAN)),
        ScalarValue::Float64(Some(value)) if value == 0.0 => ScalarValue::Float64(Some(0.0)),
        value => value,
    }
}

fn spark_identifier_matches(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        return left == right;
    }
    let mut left = left.chars();
    let mut right = right.chars();
    loop {
        match (left.next(), right.next()) {
            (Some(left), Some(right)) if spark_char_matches_ignore_case(left, right) => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn spark_char_matches_ignore_case(left: char, right: char) -> bool {
    if left == right {
        return true;
    }
    let upper_left = simple_uppercase(left);
    let upper_right = simple_uppercase(right);
    upper_left == upper_right || simple_lowercase(upper_left) == simple_lowercase(upper_right)
}

// Spark's default Catalyst resolver uses Java String.equalsIgnoreCase, which
// compares Unicode characters via simple case mappings rather than ASCII-only
// folding. Avoid full-case expansions such as ß -> SS when approximating that
// Java Character mapping; lowercase's multi-character mappings retain their
// first scalar, matching the simple mapping used by the JVM.
fn simple_uppercase(value: char) -> char {
    let mut mapped = value.to_uppercase();
    let first = mapped.next().unwrap_or(value);
    if mapped.next().is_none() {
        first
    } else {
        value
    }
}

fn simple_lowercase(value: char) -> char {
    value.to_lowercase().next().unwrap_or(value)
}

fn crosstab_string(value: &ScalarValue, remove_backticks: bool) -> Result<String, ConnectError> {
    if value.is_null() {
        return Ok("null".to_owned());
    }
    let value = match value.cast_to(&ArrowDataType::Utf8)? {
        ScalarValue::Utf8(Some(value)) => value,
        ScalarValue::LargeUtf8(Some(value)) => value,
        ScalarValue::Utf8View(Some(value)) => value,
        converted => Err(ConnectError::UnsupportedPlan(format!(
            "crosstab could not convert value {value:?} to STRING: {converted:?}"
        )))?,
    };
    Ok(if remove_backticks {
        value.replace('`', "")
    } else {
        value
    })
}

/// `batch` with every zoned timestamp (nested too) relabelled to `zone`,
/// so it displays as local time there.
fn with_display_zone(batch: &RecordBatch, zone: &str) -> Result<RecordBatch, ConnectError> {
    fn rezone(data_type: &ArrowDataType, zone: &Arc<str>) -> ArrowDataType {
        use ArrowDataType as T;
        match data_type {
            T::Timestamp(unit, Some(_)) => T::Timestamp(*unit, Some(Arc::clone(zone))),
            T::List(field) => T::List(Arc::new(
                field.as_ref().clone().with_data_type(rezone(field.data_type(), zone)),
            )),
            T::Struct(fields) => T::Struct(
                fields
                    .iter()
                    .map(|field| {
                        Arc::new(field.as_ref().clone().with_data_type(rezone(field.data_type(), zone)))
                    })
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    let zone: Arc<str> = Arc::from(zone);
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let target = rezone(field.data_type(), &zone);
        if &target == field.data_type() {
            fields.push(Arc::clone(field));
            columns.push(Arc::clone(column));
            continue;
        }
        let Ok(cast) = datafusion::arrow::compute::cast(column, &target) else {
            fields.push(Arc::clone(field));
            columns.push(Arc::clone(column));
            continue;
        };
        fields.push(Arc::new(field.as_ref().clone().with_data_type(target)));
        columns.push(cast);
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

fn format_show_string(
    schema: &Schema,
    batches: &[RecordBatch],
    max_rows: usize,
    truncate: i32,
    vertical: bool,
) -> Result<String, ConnectError> {
    // `Dataset.getRows`: nomes escapados, células via `ToPrettyString` e truncadas.
    let mut rows: Vec<Vec<String>> = vec![
        schema
            .fields()
            .iter()
            .map(|field| escape_meta_characters(field.name()))
            .collect(),
    ];
    'batches: for batch in batches {
        for row_index in 0..batch.num_rows() {
            if rows.len() > max_rows.saturating_add(1) {
                break 'batches;
            }
            let mut row = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                let text = escape_meta_characters(&spark_pretty_string(column, row_index)?);
                // ponytail: conta chars, não unidades UTF-16 como o Java (difere só fora do BMP).
                let length = text.chars().count();
                let text = if truncate > 0 && length > truncate as usize {
                    if truncate < 4 {
                        text.chars().take(truncate as usize).collect()
                    } else {
                        let mut prefix: String = text.chars().take(truncate as usize - 3).collect();
                        prefix.push_str("...");
                        prefix
                    }
                } else {
                    text
                };
                row.push(text);
            }
            rows.push(row);
        }
    }
    let has_more_data = rows.len() - 1 > max_rows;
    rows.truncate(max_rows + 1);

    // `Dataset.showString`.
    const MINIMUM_COLUMN_WIDTH: usize = 3;
    let pad = |cell: &str, width: usize, left: bool| {
        let spaces = " ".repeat(width.saturating_sub(string_half_width(cell)));
        if left {
            format!("{spaces}{cell}")
        } else {
            format!("{cell}{spaces}")
        }
    };
    let mut output = String::new();
    if !vertical {
        let mut widths = vec![MINIMUM_COLUMN_WIDTH; schema.fields().len()];
        for row in &rows {
            for (index, cell) in row.iter().enumerate() {
                widths[index] = widths[index].max(string_half_width(cell));
            }
        }
        let separator = format!(
            "+{}+\n",
            widths
                .iter()
                .map(|width| "-".repeat(*width))
                .collect::<Vec<_>>()
                .join("+")
        );
        let render = |row: &Vec<String>| {
            let cells = row
                .iter()
                .zip(&widths)
                .map(|(cell, width)| pad(cell, *width, truncate > 0))
                .collect::<Vec<_>>();
            format!("|{}|\n", cells.join("|"))
        };
        output.push_str(&separator);
        output.push_str(&render(&rows[0]));
        output.push_str(&separator);
        for row in &rows[1..] {
            output.push_str(&render(row));
        }
        output.push_str(&separator);
    } else {
        let names = &rows[0];
        let name_width = names.iter().fold(MINIMUM_COLUMN_WIDTH, |width, name| {
            width.max(string_half_width(name))
        });
        let data_width = rows[1..].iter().fold(MINIMUM_COLUMN_WIDTH, |width, row| {
            width.max(
                row.iter()
                    .map(|cell| string_half_width(cell))
                    .max()
                    .unwrap_or(0),
            )
        });
        for (index, row) in rows[1..].iter().enumerate() {
            let header = format!("-RECORD {index}");
            let fill = (name_width + data_width + 5).saturating_sub(header.chars().count());
            output.push_str(&header);
            output.push_str(&"-".repeat(fill));
            output.push('\n');
            for (name, cell) in names.iter().zip(row) {
                output.push_str(&format!(
                    " {} | {} \n",
                    pad(name, name_width, false),
                    pad(cell, data_width, false)
                ));
            }
        }
    }
    if vertical && rows.len() == 1 {
        output.push_str("(0 rows)");
    } else if has_more_data {
        let noun = if max_rows == 1 { "row" } else { "rows" };
        output.push_str(&format!("only showing top {max_rows} {noun}"));
    }
    Ok(output)
}

/// `SchemaUtils.escapeMetaCharacters`.
fn escape_meta_characters(text: &str) -> String {
    text.replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
        .replace('\u{000C}', "\\f")
        .replace('\u{0008}', "\\b")
        .replace('\u{000B}', "\\v")
        .replace('\u{0007}', "\\a")
}

/// `Utils.stringHalfWidth`: caracteres de largura total contam 2.
fn string_half_width(text: &str) -> usize {
    text.chars()
        .map(|character| {
            let code = character as u32;
            let full_width = matches!(
                code,
                0x1100..=0x115F
                    | 0x2E80..=0xA4CF
                    | 0xAC00..=0xD7A3
                    | 0xF900..=0xFAFF
                    | 0xFE10..=0xFE19
                    | 0xFE30..=0xFE6F
                    | 0xFF00..=0xFF60
                    | 0xFFE0..=0xFFE6
            );
            if full_width { 2 } else { 1 }
        })
        .sum()
}

/// `ToPrettyString` do Spark: `CAST(x AS STRING)` com `NULL`, binário em hex e
/// coleções no estilo `[1, 2]`, `{1, a}`, `{a -> 1}`.
fn spark_pretty_string(
    array: &datafusion::arrow::array::ArrayRef,
    row: usize,
) -> Result<String, ConnectError> {
    use ArrowDataType as DataType;
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{Float32Type, Float64Type};
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    if array.is_null(row) {
        return Ok("NULL".into());
    }
    let join = |values: &datafusion::arrow::array::ArrayRef| -> Result<String, ConnectError> {
        Ok((0..values.len())
            .map(|index| spark_pretty_string(values, index))
            .collect::<Result<Vec<_>, _>>()?
            .join(", "))
    };
    let trim_fraction = |text: String| -> String {
        match text.rsplit_once('.') {
            Some((whole, fraction)) if fraction.chars().all(|c| c.is_ascii_digit()) => {
                let fraction = fraction.trim_end_matches('0');
                if fraction.is_empty() {
                    whole.to_owned()
                } else {
                    format!("{whole}.{fraction}")
                }
            }
            _ => text,
        }
    };
    let options = FormatOptions::default()
        .with_null("NULL")
        .with_date_format(Some("%Y-%m-%d"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.9f"))
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.9f"))
        .with_time_format(Some("%H:%M:%S%.9f"));
    Ok(match array.data_type() {
        DataType::Float32 => {
            let value = array.as_primitive::<Float32Type>().value(row);
            java_floating_string(f64::from(value), &format!("{value:e}"))
        }
        DataType::Float64 => {
            let value = array.as_primitive::<Float64Type>().value(row);
            java_floating_string(value, &format!("{value:e}"))
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let bytes: &[u8] = match array.data_type() {
                DataType::Binary => array.as_binary::<i32>().value(row),
                DataType::LargeBinary => array.as_binary::<i64>().value(row),
                DataType::BinaryView => array.as_binary_view().value(row),
                _ => array.as_fixed_size_binary().value(row),
            };
            let hex = bytes
                .iter()
                .map(|byte| format!("{byte:02X}"))
                .collect::<Vec<_>>()
                .join(" ");
            format!("[{hex}]")
        }
        DataType::List(_) => format!("[{}]", join(&array.as_list::<i32>().value(row))?),
        DataType::LargeList(_) => format!("[{}]", join(&array.as_list::<i64>().value(row))?),
        DataType::FixedSizeList(_, _) => {
            format!("[{}]", join(&array.as_fixed_size_list().value(row))?)
        }
        DataType::Struct(_) => {
            let fields = array
                .as_struct()
                .columns()
                .iter()
                .map(|column| spark_pretty_string(column, row))
                .collect::<Result<Vec<_>, _>>()?;
            format!("{{{}}}", fields.join(", "))
        }
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let pairs = (0..entries.len())
                .map(|index| {
                    Ok(format!(
                        "{} -> {}",
                        spark_pretty_string(entries.column(0), index)?,
                        spark_pretty_string(entries.column(1), index)?
                    ))
                })
                .collect::<Result<Vec<_>, ConnectError>>()?;
            format!("{{{}}}", pairs.join(", "))
        }
        DataType::Timestamp(_, _) | DataType::Time32(_) | DataType::Time64(_) => trim_fraction(
            ArrayFormatter::try_new(array.as_ref(), &options)?
                .value(row)
                .to_string(),
        ),
        _ => ArrayFormatter::try_new(array.as_ref(), &options)?
            .value(row)
            .to_string(),
    })
}

/// `Double.toString`/`Float.toString` do Java a partir dos dígitos mínimos (`{:e}`).
fn java_floating_string(value: f64, scientific: &str) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0"
        } else {
            "0.0"
        }
        .into();
    }
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let negative = mantissa.starts_with('-');
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let sign = if negative { "-" } else { "" };
    let magnitude = value.abs();
    if (1e-3..1e7).contains(&magnitude) {
        let point = exponent + 1;
        let text = if point <= 0 {
            format!("0.{}{digits}", "0".repeat((-point) as usize))
        } else if point as usize >= digits.len() {
            format!("{digits}{}.0", "0".repeat(point as usize - digits.len()))
        } else {
            let (whole, fraction) = digits.split_at(point as usize);
            format!("{whole}.{fraction}")
        };
        format!("{sign}{text}")
    } else {
        let (first, rest) = digits.split_at(1);
        let rest = if rest.is_empty() { "0" } else { rest };
        format!("{sign}{first}.{rest}E{exponent}")
    }
}

fn na_fill_compatible(value: &ScalarValue, target: &ArrowDataType) -> bool {
    if value.is_null() {
        return true;
    }
    match value {
        ScalarValue::Boolean(_) => matches!(target, ArrowDataType::Boolean),
        ScalarValue::Utf8(_) | ScalarValue::LargeUtf8(_) => matches!(
            target,
            ArrowDataType::Utf8
                | ArrowDataType::LargeUtf8
                | ArrowDataType::Utf8View
                | ArrowDataType::Dictionary(_, _)
        ),
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::Int32(_)
        | ScalarValue::Int64(_)
        | ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_)
        | ScalarValue::Float16(_)
        | ScalarValue::Float32(_)
        | ScalarValue::Float64(_) => matches!(
            target,
            ArrowDataType::Int8
                | ArrowDataType::Int16
                | ArrowDataType::Int32
                | ArrowDataType::Int64
                | ArrowDataType::UInt8
                | ArrowDataType::UInt16
                | ArrowDataType::UInt32
                | ArrowDataType::UInt64
                | ArrowDataType::Float16
                | ArrowDataType::Float32
                | ArrowDataType::Float64
                | ArrowDataType::Decimal128(_, _)
                | ArrowDataType::Decimal256(_, _)
        ),
        _ => false,
    }
}

fn frequent_item_add(
    counters: &mut HashMap<ScalarValue, i64>,
    value: ScalarValue,
    increment: i64,
    capacity: usize,
) -> Result<(), ConnectError> {
    if let Some(count) = counters.get_mut(&value) {
        *count = count.checked_add(increment).ok_or_else(|| {
            ConnectError::UnsupportedPlan("freqItems counter exceeds BIGINT range".into())
        })?;
        return Ok(());
    }

    if counters.len() < capacity {
        counters.insert(value, increment);
        return Ok(());
    }

    let minimum = counters.values().copied().min().unwrap_or(0);
    let remaining = increment.checked_sub(minimum).ok_or_else(|| {
        ConnectError::UnsupportedPlan("freqItems counter exceeds BIGINT range".into())
    })?;
    if remaining >= 0 {
        counters.insert(value, increment);
        counters.retain(|_, count| *count > minimum);
        for count in counters.values_mut() {
            *count -= minimum;
        }
    } else {
        for count in counters.values_mut() {
            *count -= increment;
        }
    }
    Ok(())
}

fn relation_without_outer_projects(mut relation: &proto::Relation) -> &proto::Relation {
    loop {
        let Some(proto::relation::RelType::Project(project)) = relation.rel_type.as_ref() else {
            return relation;
        };
        let Some(input) = project.input.as_deref() else {
            return relation;
        };
        relation = input;
    }
}

/// Spark resolves a DataFrame column (`df.col`) through its plan id: one
/// that names no relation under the operator fails analysis.
fn check_dataframe_columns(relation: &proto::Relation) -> Result<(), ConnectError> {
    use proto::relation::RelType;
    let (input, expressions): (_, Vec<&proto::Expression>) = match relation.rel_type.as_ref() {
        Some(RelType::Project(node)) => (node.input.as_deref(), node.expressions.iter().collect()),
        Some(RelType::Filter(node)) => (node.input.as_deref(), node.condition.iter().collect()),
        Some(RelType::Sort(node)) => (
            node.input.as_deref(),
            node.order.iter().filter_map(|order| order.child.as_deref()).collect(),
        ),
        Some(RelType::Aggregate(node)) => (
            node.input.as_deref(),
            node.grouping_expressions.iter().chain(&node.aggregate_expressions).collect(),
        ),
        Some(RelType::WithColumns(node)) => (
            node.input.as_deref(),
            node.aliases.iter().filter_map(|alias| alias.expr.as_deref()).collect(),
        ),
        _ => return Ok(()),
    };
    let mut columns = Vec::new();
    for expression in expressions {
        dataframe_columns(expression, &mut columns);
    }
    if columns.is_empty() {
        return Ok(());
    }
    // `df.metadataColumn(name)`: file sources expose only `_metadata`.
    let bad_metadata = columns
        .iter()
        .find(|(_, name, metadata)| *metadata && !name.eq_ignore_ascii_case("_metadata"));
    let mut plan_ids = std::collections::HashSet::new();
    let unresolved = bad_metadata.or_else(|| {
        input
            .is_some_and(|input| relation_plan_ids(input, &mut plan_ids))
            .then(|| columns.iter().find(|(plan_id, ..)| !plan_ids.contains(plan_id)))
            .flatten()
    });
    match unresolved {
        Some((_, name, _)) => Err(ConnectError::UnsupportedPlan(format!(
            "[CANNOT_RESOLVE_DATAFRAME_COLUMN] Cannot resolve dataframe column \"{name}\". It's probably because of illegal references like `df1.select(df2.col(\"a\"))`. SQLSTATE: 42704"
        ))),
        None => Ok(()),
    }
}

/// Plan-id-carrying attributes, outside subqueries and `outer()` references
/// (those resolve against an enclosing plan).
fn dataframe_columns(expression: &proto::Expression, out: &mut Vec<(i64, String, bool)>) {
    use proto::expression::ExprType;
    let mut walk = |children: &mut dyn Iterator<Item = &proto::Expression>| {
        for child in children {
            dataframe_columns(child, out);
        }
    };
    match expression.expr_type.as_ref() {
        Some(ExprType::UnresolvedAttribute(attribute)) => {
            if let Some(plan_id) = attribute.plan_id {
                out.push((
                    plan_id,
                    attribute.unparsed_identifier.clone(),
                    attribute.is_metadata_column == Some(true),
                ));
            }
        }
        Some(ExprType::UnresolvedFunction(function)) => walk(&mut function.arguments.iter()),
        Some(ExprType::CallFunction(function)) => walk(&mut function.arguments.iter()),
        Some(ExprType::Alias(alias)) => walk(&mut alias.expr.as_deref().into_iter()),
        Some(ExprType::Cast(cast)) => walk(&mut cast.expr.as_deref().into_iter()),
        Some(ExprType::SortOrder(order)) => walk(&mut order.child.as_deref().into_iter()),
        Some(ExprType::UnresolvedExtractValue(extract)) => {
            walk(&mut [extract.child.as_deref(), extract.extraction.as_deref()].into_iter().flatten())
        }
        _ => {}
    }
}

/// Every plan id in a relation tree; false when it holds a relation kind
/// this walk does not know (the caller then skips the check).
fn relation_plan_ids(relation: &proto::Relation, out: &mut std::collections::HashSet<i64>) -> bool {
    use proto::relation::RelType;
    if let Some(plan_id) = relation.common.as_ref().and_then(|common| common.plan_id) {
        out.insert(plan_id);
    }
    let inputs: Vec<Option<&proto::Relation>> = match relation.rel_type.as_ref() {
        Some(RelType::Read(_) | RelType::Range(_) | RelType::LocalRelation(_)) => Vec::new(),
        Some(RelType::Project(node)) => vec![node.input.as_deref()],
        Some(RelType::Filter(node)) => vec![node.input.as_deref()],
        Some(RelType::Sort(node)) => vec![node.input.as_deref()],
        Some(RelType::Limit(node)) => vec![node.input.as_deref()],
        Some(RelType::Offset(node)) => vec![node.input.as_deref()],
        Some(RelType::Aggregate(node)) => vec![node.input.as_deref()],
        Some(RelType::Sample(node)) => vec![node.input.as_deref()],
        Some(RelType::Deduplicate(node)) => vec![node.input.as_deref()],
        Some(RelType::SubqueryAlias(node)) => vec![node.input.as_deref()],
        Some(RelType::Repartition(node)) => vec![node.input.as_deref()],
        Some(RelType::RepartitionByExpression(node)) => vec![node.input.as_deref()],
        Some(RelType::ToDf(node)) => vec![node.input.as_deref()],
        Some(RelType::WithColumnsRenamed(node)) => vec![node.input.as_deref()],
        Some(RelType::WithColumns(node)) => vec![node.input.as_deref()],
        Some(RelType::Drop(node)) => vec![node.input.as_deref()],
        Some(RelType::Tail(node)) => vec![node.input.as_deref()],
        Some(RelType::Hint(node)) => vec![node.input.as_deref()],
        Some(RelType::ToSchema(node)) => vec![node.input.as_deref()],
        Some(RelType::WithWatermark(node)) => vec![node.input.as_deref()],
        Some(RelType::Join(node)) => vec![node.left.as_deref(), node.right.as_deref()],
        Some(RelType::SetOp(node)) => vec![node.left_input.as_deref(), node.right_input.as_deref()],
        _ => return false,
    };
    inputs.into_iter().all(|input| input.is_some_and(|input| relation_plan_ids(input, out)))
}

fn expression_references_plan_id(expression: &proto::Expression, plan_id: i64) -> bool {
    use proto::expression::ExprType;
    match expression.expr_type.as_ref() {
        Some(ExprType::UnresolvedAttribute(attribute)) => attribute.plan_id == Some(plan_id),
        Some(ExprType::UnresolvedFunction(function)) => function
            .arguments
            .iter()
            .any(|argument| expression_references_plan_id(argument, plan_id)),
        Some(ExprType::Alias(alias)) => alias
            .expr
            .as_deref()
            .is_some_and(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::Cast(cast)) => cast
            .expr
            .as_deref()
            .is_some_and(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::SortOrder(order)) => order
            .child
            .as_deref()
            .is_some_and(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::CallFunction(function)) => function
            .arguments
            .iter()
            .any(|argument| expression_references_plan_id(argument, plan_id)),
        Some(ExprType::CommonInlineUserDefinedFunction(function)) => function
            .arguments
            .iter()
            .any(|argument| expression_references_plan_id(argument, plan_id)),
        Some(ExprType::UnresolvedExtractValue(extract)) => {
            [extract.child.as_deref(), extract.extraction.as_deref()]
                .into_iter()
                .flatten()
                .any(|expression| expression_references_plan_id(expression, plan_id))
        }
        Some(ExprType::UpdateFields(update)) => [
            update.struct_expression.as_deref(),
            update.value_expression.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::LambdaFunction(lambda)) => lambda
            .function
            .as_deref()
            .is_some_and(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::NamedArgumentExpression(argument)) => argument
            .value
            .as_deref()
            .is_some_and(|expression| expression_references_plan_id(expression, plan_id)),
        Some(ExprType::Window(window)) => {
            window
                .window_function
                .as_deref()
                .is_some_and(|expression| expression_references_plan_id(expression, plan_id))
                || window
                    .partition_spec
                    .iter()
                    .any(|expression| expression_references_plan_id(expression, plan_id))
                || window.order_spec.iter().any(|order| {
                    order.child.as_deref().is_some_and(|expression| {
                        expression_references_plan_id(expression, plan_id)
                    })
                })
        }
        _ => false,
    }
}

/// Restrict the currently supported lateral-join subset to a right input that
/// cannot carry references to the left plan. Correlated Connect plans require
/// plan-id and `WithRelations` resolution before building DataFusion's
/// `LateralSubquery` expression.
fn lateral_right_is_independent_leaf(relation: &proto::Relation) -> bool {
    match relation.rel_type.as_ref() {
        Some(proto::relation::RelType::Read(_))
        | Some(proto::relation::RelType::LocalRelation(_))
        | Some(proto::relation::RelType::CachedLocalRelation(_))
        | Some(proto::relation::RelType::Range(_)) => true,
        Some(proto::relation::RelType::ToDf(to_df)) => to_df
            .input
            .as_deref()
            .is_some_and(lateral_right_is_independent_leaf),
        Some(proto::relation::RelType::SubqueryAlias(alias)) => alias
            .input
            .as_deref()
            .is_some_and(lateral_right_is_independent_leaf),
        _ => false,
    }
}


/// Execute the bounded local fallback for Spark Connect LateralJoin plans
/// whose right side is correlated or is not an independent leaf.
///
/// Spark Connect carries an outer reference as an UnresolvedAttribute with
/// the plan_id of the left relation. The local executor binds those references
/// to each left row, plans the resulting right relation, then combines the
/// batches. Independent non-leaf right plans are also accepted, but replanned
/// for each left row. This fallback is intentionally capped because of that
/// per-row planning and execution cost.
async fn execute_correlated_lateral_join(
    session: &ConnectSession,
    join: &proto::LateralJoin,
) -> Result<NativeQuery, ConnectError> {
    // ponytail: one plan per distinct outer binding; decorrelating into a
    // join would lift these (env `SPARK_RUST_LATERAL_MAX_*` raises them).
    let max_bindings = engine_sql::spark_lateral_limit("BINDINGS", 10_000);
    // Left rows and output rows materialized by a correlated lateral join.
    let max_rows = engine_sql::spark_lateral_limit("ROWS", 10_000_000);
    let max_bytes = engine_sql::spark_lateral_limit("ARROW_BYTES", 256 * 1024 * 1024);
    let left_relation = join
        .left
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("LateralJoin has no left input".into()))?;
    let right_relation = join
        .right
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("LateralJoin has no right input".into()))?;
    let left_plan_id = left_relation
        .common
        .as_ref()
        .and_then(|common| common.plan_id)
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "correlated LateralJoin requires a plan_id on the left relation".into(),
            )
        })?;
    let left_query = session.plan_relation(left_relation).await?;
    let left_schema = left_query.arrow_schema();
    let mut right_names = std::collections::HashSet::new();
    lateral_right_names(session, right_relation, &mut right_names).await;
    let outer = LateralOuter {
        plan_id: left_plan_id,
        alias: match left_relation.rel_type.as_ref() {
            Some(proto::relation::RelType::SubqueryAlias(alias)) => Some(alias.alias.clone()),
            _ => None,
        },
        left_names: left_schema
            .fields()
            .iter()
            .map(|field| field.name().to_ascii_lowercase())
            .collect(),
        right_names,
    };
    let left_batches = left_query.collect().await.map_err(ConnectError::Sql)?;
    if left_batches.iter().map(RecordBatch::num_rows).sum::<usize>() > max_rows {
        return Err(ConnectError::UnsupportedPlan(format!(
            "correlated LateralJoin currently supports at most {max_rows} left rows"
        )));
    }
    let left_batch = if left_batches.is_empty() {
        RecordBatch::new_empty(Arc::clone(&left_schema))
    } else {
        datafusion::arrow::compute::concat_batches(&left_schema, &left_batches)
            .map_err(|error| ConnectError::Sql(datafusion::error::DataFusionError::from(error)))?
    };

    let mut base_right = right_relation.clone();
    if let Some(condition) = &join.join_condition {
        base_right = proto::Relation {
            common: None,
            rel_type: Some(proto::relation::RelType::Filter(Box::new(proto::Filter {
                input: Some(Box::new(base_right)),
                condition: Some(condition.clone()),
            }))),
        };
    }

    let mut right_schema: Option<Arc<Schema>> = None;
    let mut left_indices = Vec::<u32>::new();
    let mut right_rows = Vec::<RecordBatch>::new();
    let mut output_bytes = 0_usize;
    let is_left_join = join.join_type == 3;

    // Planning once against typed NULLs discovers the output schema when the
    // left side is empty, without inventing a result row.
    if left_batch.num_rows() == 0 {
        let null_columns = left_schema
            .fields()
            .iter()
            .map(|field| datafusion::arrow::array::new_null_array(field.data_type(), 1))
            .collect::<Vec<_>>();
        let null_left = RecordBatch::try_new(Arc::clone(&left_schema), null_columns)?;
        let mut right = base_right;
        bind_lateral_outer_references(&mut right, &outer, &null_left, 0)?;
        right_schema = Some(session.plan_relation(&right).await?.arrow_schema());
    } else {
        // Left rows with the same outer values bind the same right plan: run
        // each distinct binding once.
        let mut bound_results: HashMap<Vec<u8>, Vec<RecordBatch>> = HashMap::new();
        for left_row in 0..left_batch.num_rows() {
            let mut right = base_right.clone();
            bind_lateral_outer_references(&mut right, &outer, &left_batch, left_row)?;
            let binding = prost::Message::encode_to_vec(&right);
            let batches = match bound_results.get(&binding) {
                Some(batches) => batches.clone(),
                None => {
                    if bound_results.len() >= max_bindings {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "correlated LateralJoin currently supports at most {max_bindings} distinct outer values per query"
                        )));
                    }
                    let query = session.plan_relation(&right).await?;
                    let schema = query.arrow_schema();
                    if let Some(expected) = &right_schema {
                        if expected.as_ref() != schema.as_ref() {
                            return Err(ConnectError::UnsupportedPlan(
                                "correlated LateralJoin right-side schema changed between left rows".into(),
                            ));
                        }
                    } else {
                        right_schema = Some(Arc::clone(&schema));
                    }
                    let batches = query.collect().await.map_err(ConnectError::Sql)?;
                    bound_results.insert(binding, batches.clone());
                    batches
                }
            };
            let matched_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            let added_rows = matched_rows.max(usize::from(is_left_join));
            if left_indices.len().saturating_add(added_rows) > max_rows {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "correlated LateralJoin currently supports at most {max_rows} output rows"
                )));
            }
            output_bytes = output_bytes.saturating_add(added_rows * std::mem::size_of::<u32>());
            for batch in &batches {
                output_bytes = output_bytes
                    .checked_add(batch.get_array_memory_size())
                    .ok_or_else(|| {
                        ConnectError::UnsupportedPlan(
                            "correlated LateralJoin output byte count overflow".into(),
                        )
                    })?;
                if output_bytes > max_bytes {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "correlated LateralJoin output exceeds {max_bytes} Arrow bytes"
                    )));
                }
                if batch.num_rows() == 0 {
                    continue;
                }
                let index = u32::try_from(left_row).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "correlated LateralJoin left row index exceeds Arrow UInt32 range".into(),
                    )
                })?;
                left_indices.extend(std::iter::repeat_n(index, batch.num_rows()));
                right_rows.push(batch.clone());
            }
            if is_left_join && matched_rows == 0 {
                left_indices.push(u32::try_from(left_row).map_err(|_| {
                    ConnectError::UnsupportedPlan(
                        "correlated LateralJoin left row index exceeds Arrow UInt32 range".into(),
                    )
                })?);
                // A typed placeholder is replaced with a NULL row once the
                // right-side schema is known below.
                right_rows.push(RecordBatch::new_empty(Arc::new(Schema::empty())));
            }
        }
    }

    let mut right_schema = right_schema.ok_or_else(|| {
        ConnectError::UnsupportedPlan(
            "correlated LateralJoin could not resolve the right schema".into(),
        )
    })?;
    if is_left_join {
        let fields = right_schema
            .fields()
            .iter()
            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
            .collect::<Vec<_>>();
        right_schema = Arc::new(Schema::new_with_metadata(
            fields,
            right_schema.metadata().clone(),
        ));
        for row in &mut right_rows {
            if row.schema().fields().is_empty() {
                let null_columns = right_schema
                    .fields()
                    .iter()
                    .map(|field| datafusion::arrow::array::new_null_array(field.data_type(), 1))
                    .collect::<Vec<_>>();
                *row = RecordBatch::try_new(Arc::clone(&right_schema), null_columns)?;
            } else {
                *row = RecordBatch::try_new(Arc::clone(&right_schema), row.columns().to_vec())?;
            }
        }
    }
    let right_batch = if right_rows.is_empty() {
        RecordBatch::new_empty(Arc::clone(&right_schema))
    } else {
        datafusion::arrow::compute::concat_batches(&right_schema, &right_rows)
            .map_err(|error| ConnectError::Sql(datafusion::error::DataFusionError::from(error)))?
    };
    // Keep each side in a separate DataFrame so same-named output fields retain
    // distinct qualifiers. Feeding a concatenated Arrow schema to read_batches
    // loses those qualifiers and DataFusion rejects common outputs such as
    // `left.id, right.id` as duplicate unqualified fields.
    let mut row_id_name = "__spark_connect_lateral_row_id".to_owned();
    while left_schema
        .fields()
        .iter()
        .chain(right_schema.fields())
        .any(|field| field.name() == &row_id_name)
    {
        row_id_name.push('_');
    }

    let mut left_fields = left_schema.fields().iter().cloned().collect::<Vec<_>>();
    left_fields.push(Arc::new(Field::new(
        &row_id_name,
        ArrowDataType::UInt32,
        false,
    )));
    let mut left_columns = left_batch.columns().to_vec();
    left_columns.push(Arc::new(UInt32Array::from_iter_values(
        0..u32::try_from(left_batch.num_rows()).unwrap_or(u32::MAX),
    )));
    let left_schema_with_id = Arc::new(Schema::new_with_metadata(
        left_fields,
        left_schema.metadata().clone(),
    ));
    let left_batch_with_id = RecordBatch::try_new(Arc::clone(&left_schema_with_id), left_columns)?;
    let left = session
        .sql
        .read_batches(left_schema_with_id, vec![vec![left_batch_with_id]])
        .map_err(ConnectError::Sql)?
        .alias("__spark_connect_lateral_left")?;

    let mut right_fields = right_schema.fields().iter().cloned().collect::<Vec<_>>();
    right_fields.push(Arc::new(Field::new(
        &row_id_name,
        ArrowDataType::UInt32,
        false,
    )));
    let mut right_columns = right_batch.columns().to_vec();
    right_columns.push(Arc::new(UInt32Array::from(left_indices)));
    let right_schema_with_id = Arc::new(Schema::new_with_metadata(
        right_fields,
        right_schema.metadata().clone(),
    ));
    let right_batch_with_id =
        RecordBatch::try_new(Arc::clone(&right_schema_with_id), right_columns)?;
    let right = session
        .sql
        .read_batches(right_schema_with_id, vec![vec![right_batch_with_id]])
        .map_err(ConnectError::Sql)?
        .alias("__spark_connect_lateral_right")?;

    let joined = left
        .join_using(
            &right,
            JoinType::Inner,
            &[row_id_name.as_str()],
            &[row_id_name.as_str()],
            None,
        )
        .map_err(ConnectError::Sql)?;
    // Keep the qualifiers on projected columns. The generic drop_columns
    // helper resolves names without qualifiers, which is ambiguous when both
    // inputs expose the same name.
    let projection = joined
        .logical_plan()
        .schema()
        .iter()
        .filter(|(_, field)| field.name() != &row_id_name)
        .map(|(qualifier, field)| {
            Expr::Column(datafusion::common::Column::from((qualifier, field)))
        })
        .collect::<Vec<_>>();
    joined.select(projection).map_err(ConnectError::Sql)
}

/// How a LateralJoin's right side refers to the left row: by the left plan
/// id, by the left alias (`a.id`), or by a name only the left side has
/// (Spark Connect's `col.outer()` carries no marker).
struct LateralOuter {
    plan_id: i64,
    alias: Option<String>,
    left_names: std::collections::HashSet<String>,
    right_names: std::collections::HashSet<String>,
}

impl LateralOuter {
    fn local_name<'a>(&self, identifier: &'a str) -> &'a str {
        match (&self.alias, identifier.split_once('.')) {
            (Some(alias), Some((qualifier, rest)))
                if qualifier.trim_matches('`').eq_ignore_ascii_case(alias) =>
            {
                rest
            }
            _ => identifier,
        }
    }

    fn is_outer(&self, attribute: &proto::expression::UnresolvedAttribute) -> bool {
        if attribute.plan_id.is_some() {
            return false;
        }
        let identifier = &attribute.unparsed_identifier;
        let name = self.local_name(identifier);
        if name.len() != identifier.len() {
            return true;
        }
        let name = name.trim_matches('`').to_ascii_lowercase();
        self.left_names.contains(&name) && !self.right_names.contains(&name)
    }
}

/// Every column name the right side can see: its leaves' columns and the
/// names it assigns.
async fn lateral_right_names(
    session: &ConnectSession,
    relation: &proto::Relation,
    names: &mut std::collections::HashSet<String>,
) {
    use proto::relation::RelType;
    let mut aliases = |expressions: &[proto::Expression]| {
        for expression in expressions {
            if let Some(proto::expression::ExprType::Alias(alias)) = &expression.expr_type {
                names.extend(alias.name.iter().map(|n| n.to_ascii_lowercase()));
            }
        }
    };
    let input = match relation.rel_type.as_ref() {
        Some(RelType::Project(p)) => {
            aliases(&p.expressions);
            p.input.as_deref()
        }
        Some(RelType::Aggregate(a)) => {
            aliases(&a.aggregate_expressions);
            a.input.as_deref()
        }
        Some(RelType::Filter(f)) => f.input.as_deref(),
        Some(RelType::Sort(s)) => s.input.as_deref(),
        Some(RelType::Limit(l)) => l.input.as_deref(),
        Some(RelType::SubqueryAlias(a)) => a.input.as_deref(),
        Some(RelType::Hint(h)) => h.input.as_deref(),
        Some(RelType::ToDf(t)) => {
            names.extend(t.column_names.iter().map(|n| n.to_ascii_lowercase()));
            t.input.as_deref()
        }
        _ => {
            if let Ok(query) = Box::pin(session.plan_relation(relation)).await {
                names.extend(query.column_names().iter().map(|n| n.to_ascii_lowercase()));
            }
            None
        }
    };
    if let Some(input) = input {
        Box::pin(lateral_right_names(session, input, names)).await;
    }
}

fn bind_lateral_outer_references(
    relation: &mut proto::Relation,
    outer: &LateralOuter,
    left_batch: &RecordBatch,
    row: usize,
) -> Result<usize, ConnectError> {
    let mut replaced = 0;
    match &mut relation.rel_type {
        Some(proto::relation::RelType::Project(project)) => {
            if let Some(input) = &mut project.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
            for expression in &mut project.expressions {
                replaced += bind_lateral_outer_expression(expression, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::Filter(filter)) => {
            if let Some(input) = &mut filter.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
            if let Some(condition) = &mut filter.condition {
                replaced += bind_lateral_outer_expression(condition, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::Aggregate(aggregate)) => {
            if let Some(input) = &mut aggregate.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
            for expression in aggregate
                .grouping_expressions
                .iter_mut()
                .chain(aggregate.aggregate_expressions.iter_mut())
            {
                replaced += bind_lateral_outer_expression(expression, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::Sort(sort)) => {
            if let Some(input) = &mut sort.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
            for order in &mut sort.order {
                if let Some(expression) = &mut order.child {
                    replaced +=
                        bind_lateral_outer_expression(expression, outer, left_batch, row)?;
                }
            }
        }
        Some(proto::relation::RelType::Limit(limit)) => {
            if let Some(input) = &mut limit.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::SubqueryAlias(alias)) => {
            if let Some(input) = &mut alias.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::Hint(hint)) => {
            if let Some(input) = &mut hint.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::ToDf(to_df)) => {
            if let Some(input) = &mut to_df.input {
                replaced += bind_lateral_outer_references(input, outer, left_batch, row)?;
            }
        }
        Some(proto::relation::RelType::Read(_))
        | Some(proto::relation::RelType::Range(_))
        | Some(proto::relation::RelType::CachedLocalRelation(_))
        | Some(proto::relation::RelType::CachedRemoteRelation(_))
        | Some(proto::relation::RelType::LocalRelation(_)) => {}
        _ => {
            return Err(ConnectError::UnsupportedPlan(
                "correlated LateralJoin currently supports right-side filters, projections, aggregates, sorts, limits, aliases, hints, and local/read/range leaves"
                    .into(),
            ));
        }
    }
    Ok(replaced)
}

fn bind_lateral_outer_expression(
    expression: &mut proto::Expression,
    outer: &LateralOuter,
    left_batch: &RecordBatch,
    row: usize,
) -> Result<usize, ConnectError> {
    use proto::expression::ExprType;
    let Some(expr_type) = expression.expr_type.as_mut() else {
        return Err(ConnectError::UnsupportedPlan(
            "correlated LateralJoin contains an unset expression".into(),
        ));
    };
    let mut replaced = 0;
    match expr_type {
        ExprType::UnresolvedAttribute(attribute)
            if attribute.plan_id == Some(outer.plan_id) || outer.is_outer(attribute) =>
        {
            let identifier = outer.local_name(&attribute.unparsed_identifier);
            let name = identifier.trim_matches('`');
            if name.is_empty() || name.contains('.') {
                return Err(ConnectError::UnsupportedPlan(
                    "correlated LateralJoin currently supports top-level outer columns only".into(),
                ));
            }
            let index = left_batch
                .schema()
                .index_of(name)
                .or_else(|_| {
                    left_batch
                        .schema()
                        .fields()
                        .iter()
                        .position(|field| field.name().eq_ignore_ascii_case(name))
                        .ok_or_else(|| {
                            datafusion::arrow::error::ArrowError::SchemaError(format!(
                                "outer column {name:?} not found"
                            ))
                        })
                })
                .map_err(|error| {
                    ConnectError::UnsupportedPlan(format!(
                        "cannot resolve correlated outer attribute {name:?}: {error}"
                    ))
                })?;
            let value = ScalarValue::try_from_array(left_batch.column(index), row)?;
            *expr_type = ExprType::Literal(scalar_to_connect_literal(value)?);
            replaced = 1;
        }
        ExprType::UnresolvedFunction(function) => {
            for argument in &mut function.arguments {
                replaced += bind_lateral_outer_expression(argument, outer, left_batch, row)?;
            }
        }
        ExprType::Alias(alias) => {
            if let Some(child) = &mut alias.expr {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::Cast(cast) => {
            if let Some(child) = &mut cast.expr {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::SortOrder(order) => {
            if let Some(child) = &mut order.child {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::UnresolvedExtractValue(extract) => {
            if let Some(child) = &mut extract.child {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
            if let Some(child) = &mut extract.extraction {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::UpdateFields(update) => {
            if let Some(child) = &mut update.struct_expression {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
            if let Some(child) = &mut update.value_expression {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::LambdaFunction(lambda) => {
            if let Some(child) = &mut lambda.function {
                replaced += bind_lateral_outer_expression(child, outer, left_batch, row)?;
            }
        }
        ExprType::CommonInlineUserDefinedFunction(function) => {
            for argument in &mut function.arguments {
                replaced += bind_lateral_outer_expression(argument, outer, left_batch, row)?;
            }
        }
        ExprType::CallFunction(function) => {
            for argument in &mut function.arguments {
                replaced += bind_lateral_outer_expression(argument, outer, left_batch, row)?;
            }
        }
        ExprType::NamedArgumentExpression(argument) => {
            if let Some(value) = &mut argument.value {
                replaced += bind_lateral_outer_expression(value, outer, left_batch, row)?;
            }
        }
        ExprType::Window(window) => {
            if let Some(function) = &mut window.window_function {
                replaced += bind_lateral_outer_expression(function, outer, left_batch, row)?;
            }
            for expression in &mut window.partition_spec {
                replaced += bind_lateral_outer_expression(expression, outer, left_batch, row)?;
            }
            for order in &mut window.order_spec {
                if let Some(expression) = &mut order.child {
                    replaced +=
                        bind_lateral_outer_expression(expression, outer, left_batch, row)?;
                }
            }
        }
        ExprType::SubqueryExpression(_) => {
            return Err(ConnectError::UnsupportedPlan(
                "nested correlated subqueries inside LateralJoin are not supported yet".into(),
            ));
        }
        ExprType::UnresolvedStar(star) if star.plan_id == Some(outer.plan_id) => {
            return Err(ConnectError::UnsupportedPlan(
                "correlated LateralJoin does not support an outer star reference".into(),
            ));
        }
        ExprType::UnresolvedRegex(regex) if regex.plan_id == Some(outer.plan_id) => {
            return Err(ConnectError::UnsupportedPlan(
                "correlated LateralJoin does not support an outer regex reference".into(),
            ));
        }
        ExprType::MergeAction(_) | ExprType::TypedAggregateExpression(_) => {
            return Err(ConnectError::UnsupportedPlan(
                "correlated LateralJoin does not support this expression type".into(),
            ));
        }
        ExprType::UnresolvedAttribute(_)
        | ExprType::Literal(_)
        | ExprType::ExpressionString(_)
        | ExprType::UnresolvedStar(_)
        | ExprType::UnresolvedRegex(_)
        | ExprType::UnresolvedNamedLambdaVariable(_)
        | ExprType::DirectShufflePartitionId(_)
        | ExprType::Extension(_) => {}
    }
    Ok(replaced)
}

/// Applies one pivot-value predicate to every aggregate expression below an
/// expression tree. Spark implements a pivot as one filtered aggregate per
/// requested value, while DataFusion represents those filters directly on the
/// aggregate function.
fn add_pivot_filter(expression: Expr, predicate: Expr) -> Result<Expr, ConnectError> {
    let mut found_aggregate = false;
    let transformed = expression
        .transform_up(|expression| {
            let Expr::AggregateFunction(mut aggregate) = expression else {
                return Ok(Transformed::no(expression));
            };
            found_aggregate = true;
            aggregate.params.filter = Some(Box::new(match aggregate.params.filter {
                Some(filter) => datafusion::logical_expr::and(*filter, predicate.clone()),
                None => predicate.clone(),
            }));
            Ok(Transformed::yes(Expr::AggregateFunction(aggregate)))
        })?
        .data;
    if !found_aggregate {
        return Err(ConnectError::UnsupportedPlan(
            "PIVOT aggregate expressions must contain an aggregate function".into(),
        ));
    }
    Ok(transformed)
}

fn pivot_value_column_name(value: &ScalarValue) -> Result<String, ConnectError> {
    if value.is_null() {
        return Ok("null".into());
    }
    match value.cast_to(&ArrowDataType::Utf8)? {
        ScalarValue::Utf8(Some(value)) => Ok(value),
        other => Ok(other.to_string()),
    }
}

fn connect_literal_scalar(
    literal: &proto::expression::Literal,
) -> Result<ScalarValue, ConnectError> {
    match literal.literal_type.as_ref() {
        Some(proto::expression::literal::LiteralType::Boolean(value)) => {
            Ok(ScalarValue::Boolean(Some(*value)))
        }
        Some(proto::expression::literal::LiteralType::Byte(value)) => {
            Ok(ScalarValue::Int8(i8::try_from(*value).ok()))
        }
        Some(proto::expression::literal::LiteralType::Short(value)) => {
            Ok(ScalarValue::Int16(i16::try_from(*value).ok()))
        }
        Some(proto::expression::literal::LiteralType::Integer(value)) => {
            Ok(ScalarValue::Int32(Some(*value)))
        }
        Some(proto::expression::literal::LiteralType::Long(value)) => {
            Ok(ScalarValue::Int64(Some(*value)))
        }
        Some(proto::expression::literal::LiteralType::Float(value)) => {
            Ok(ScalarValue::Float32(Some(*value)))
        }
        Some(proto::expression::literal::LiteralType::Double(value)) => {
            Ok(ScalarValue::Float64(Some(*value)))
        }
        Some(proto::expression::literal::LiteralType::String(value)) => {
            Ok(ScalarValue::Utf8(Some(value.clone())))
        }
        Some(proto::expression::literal::LiteralType::Null(data_type)) => {
            let data_type = literal.data_type.as_ref().unwrap_or(data_type);
            ScalarValue::try_from(connect_data_type(data_type)?).map_err(ConnectError::Sql)
        }
        Some(proto::expression::literal::LiteralType::Binary(value)) => {
            Ok(ScalarValue::Binary(Some(value.clone())))
        }
        Some(proto::expression::literal::LiteralType::Decimal(decimal)) => {
            // Spark: precision/scale of the value, widened by the declared ones.
            let (unscaled, digits, scale) = parse_decimal_literal(&decimal.value)?;
            let declared = |value: Option<i32>| {
                value
                    .map(|value| {
                        u32::try_from(value).ok().filter(|value| *value <= 38).ok_or_else(|| {
                            ConnectError::UnsupportedPlan(format!(
                                "invalid decimal precision or scale {value}"
                            ))
                        })
                    })
                    .transpose()
            };
            let scale_wanted = declared(decimal.scale)?.map_or(scale, |d| scale.max(d));
            let unscaled = 10i128
                .checked_pow(scale_wanted - scale)
                .and_then(|factor| unscaled.checked_mul(factor))
                .ok_or_else(|| ConnectError::UnsupportedPlan("decimal literal overflow".into()))?;
            let digits = digits + (scale_wanted - scale);
            let precision = declared(decimal.precision)?
                .map_or(digits, |d| digits.max(d))
                .max(scale_wanted);
            if precision > 38 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision {precision} exceeds max precision 38. SQLSTATE: 22003"
                )));
            }
            Ok(ScalarValue::Decimal128(
                Some(unscaled),
                precision as u8,
                scale_wanted as i8,
            ))
        }
        Some(proto::expression::literal::LiteralType::Date(days)) => {
            Ok(ScalarValue::Date32(Some(*days)))
        }
        Some(proto::expression::literal::LiteralType::Timestamp(micros)) => Ok(
            ScalarValue::TimestampMicrosecond(Some(*micros), Some("UTC".into())),
        ),
        Some(proto::expression::literal::LiteralType::TimestampNtz(micros)) => {
            Ok(ScalarValue::TimestampMicrosecond(Some(*micros), None))
        }
        Some(proto::expression::literal::LiteralType::DayTimeInterval(micros)) => {
            Ok(ScalarValue::DurationMicrosecond(Some(*micros)))
        }
        Some(proto::expression::literal::LiteralType::YearMonthInterval(months)) => {
            Ok(ScalarValue::IntervalYearMonth(Some(*months)))
        }
        Some(proto::expression::literal::LiteralType::CalendarInterval(interval)) => {
            Ok(ScalarValue::IntervalMonthDayNano(Some(
                datafusion::arrow::datatypes::IntervalMonthDayNano::new(
                    interval.months,
                    interval.days,
                    interval.microseconds.saturating_mul(1000),
                ),
            )))
        }
        Some(proto::expression::literal::LiteralType::Array(array)) => {
            let element_type = match array.element_type.as_ref() {
                Some(data_type) => connect_data_type(data_type)?,
                None => array
                    .elements
                    .first()
                    .map(|first| connect_literal_scalar(first).map(|value| value.data_type()))
                    .transpose()?
                    .unwrap_or(ArrowDataType::Null),
            };
            let values = array
                .elements
                .iter()
                .map(|element| {
                    let value = connect_literal_scalar(element)?;
                    if value.data_type() == element_type {
                        Ok(value)
                    } else {
                        value.cast_to(&element_type).map_err(ConnectError::Sql)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                &values,
                &element_type,
            )))
        }
        Some(proto::expression::literal::LiteralType::Struct(value)) => {
            let names: Vec<String> = match value
                .struct_type
                .as_ref()
                .and_then(|data_type| data_type.kind.as_ref())
            {
                Some(proto::data_type::Kind::Struct(fields)) => fields
                    .fields
                    .iter()
                    .map(|field| field.name.clone())
                    .collect(),
                _ => (1..=value.elements.len())
                    .map(|i| format!("col{i}"))
                    .collect(),
            };
            let mut builder = datafusion::common::scalar::ScalarStructBuilder::new();
            for (name, element) in names.iter().zip(&value.elements) {
                let element = connect_literal_scalar(element)?;
                builder = builder.with_scalar(
                    datafusion::arrow::datatypes::Field::new(name, element.data_type(), true),
                    element,
                );
            }
            builder.build().map_err(ConnectError::Sql)
        }
        Some(proto::expression::literal::LiteralType::Time(_)) => {
            Err(ConnectError::UnsupportedPlan(
                "[UNSUPPORTED_TIME_TYPE] The data type TIME is not supported. SQLSTATE: 0A000"
                    .into(),
            ))
        }
        _ => Err(ConnectError::UnsupportedPlan(
            "this literal type is not supported yet".into(),
        )),
    }
}

/// `(unscaled, precision, scale)` of a decimal literal string such as
/// `-12.345` or `1E+3`; negative exponents widen the scale, positive ones
/// are folded into the digits (Spark does not keep negative scales).
pub(crate) fn parse_decimal_literal(text: &str) -> Result<(i128, u32, u32), ConnectError> {
    let invalid = || ConnectError::UnsupportedPlan(format!("invalid decimal literal {text}"));
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(at) => (
            &text[..at],
            text[at + 1..].parse::<i32>().map_err(|_| invalid())?,
        ),
        None => (text, 0),
    };
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, mantissa.strip_prefix('+').unwrap_or(mantissa)),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let too_large = || {
        ConnectError::UnsupportedPlan(format!(
            "[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision of {text} exceeds max precision 38. SQLSTATE: 22003"
        ))
    };
    let mut digits = format!("{whole}{fraction}");
    let mut scale = (fraction.len() as i64)
        .checked_sub(i64::from(exponent))
        .ok_or_else(too_large)?;
    // Bounded before padding, so a huge exponent cannot allocate.
    if scale > 38 || digits.trim_start_matches('0').len() as i64 - scale.min(0) > 38 {
        return Err(too_large());
    }
    if scale < 0 {
        digits.push_str(&"0".repeat((-scale) as usize));
        scale = 0;
    }
    let digits = digits.trim_start_matches('0');
    let unscaled: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse().map_err(|_| invalid())?
    };
    let precision = (digits.len() as u32).max(scale as u32).max(1);
    Ok((
        if negative { -unscaled } else { unscaled },
        precision,
        scale as u32,
    ))
}

fn observed_metric_name(
    expression: &proto::Expression,
    index: usize,
) -> Result<String, ConnectError> {
    match expression.expr_type.as_ref() {
        Some(proto::expression::ExprType::Alias(alias)) if alias.name.len() == 1 => {
            let name = alias.name[0].trim();
            if name.is_empty() {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "CollectMetrics expression {index} has an empty alias"
                )));
            }
            Ok(alias.name[0].clone())
        }
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "CollectMetrics expression {index} must have one scalar alias"
        ))),
    }
}

fn scalar_to_connect_literal(
    value: ScalarValue,
) -> Result<proto::expression::Literal, ConnectError> {
    use proto::expression::literal::LiteralType;

    let arrow_type = value.data_type();
    let data_type = crate::server::arrow_type_to_connect(&arrow_type);
    let literal_type = match value {
        ScalarValue::Null
        | ScalarValue::Boolean(None)
        | ScalarValue::Int8(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int64(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt64(None)
        | ScalarValue::Float16(None)
        | ScalarValue::Float32(None)
        | ScalarValue::Float64(None)
        | ScalarValue::Utf8(None)
        | ScalarValue::LargeUtf8(None)
        | ScalarValue::Utf8View(None)
        | ScalarValue::Decimal32(None, _, _)
        | ScalarValue::Decimal64(None, _, _)
        | ScalarValue::Decimal128(None, _, _) => LiteralType::Null(data_type.clone()),
        ScalarValue::Boolean(Some(value)) => LiteralType::Boolean(value),
        ScalarValue::Int8(Some(value)) => LiteralType::Byte(i32::from(value)),
        ScalarValue::Int16(Some(value)) => LiteralType::Short(i32::from(value)),
        ScalarValue::Int32(Some(value)) => LiteralType::Integer(value),
        ScalarValue::Int64(Some(value)) => LiteralType::Long(value),
        ScalarValue::UInt8(Some(value)) => LiteralType::Integer(i32::from(value)),
        ScalarValue::UInt16(Some(value)) => LiteralType::Integer(i32::from(value)),
        ScalarValue::UInt32(Some(value)) => LiteralType::Long(i64::from(value)),
        ScalarValue::UInt64(Some(value)) => {
            LiteralType::Long(i64::try_from(value).map_err(|_| {
                ConnectError::UnsupportedPlan("observed UInt64 metric exceeds i64".into())
            })?)
        }
        ScalarValue::Float16(Some(value)) => LiteralType::Float(f32::from(value)),
        ScalarValue::Float32(Some(value)) => LiteralType::Float(value),
        ScalarValue::Float64(Some(value)) => LiteralType::Double(value),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => LiteralType::String(value),
        ScalarValue::Decimal32(Some(value), precision, scale) => LiteralType::Decimal(
            observed_decimal_literal(i128::from(value), precision, scale),
        ),
        ScalarValue::Decimal64(Some(value), precision, scale) => LiteralType::Decimal(
            observed_decimal_literal(i128::from(value), precision, scale),
        ),
        ScalarValue::Decimal128(Some(value), precision, scale) => {
            LiteralType::Decimal(observed_decimal_literal(value, precision, scale))
        }
        other => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "CollectMetrics result type {:?} is not supported in observed metrics",
                other.data_type()
            )));
        }
    };
    let is_null = matches!(&literal_type, LiteralType::Null(_));
    Ok(proto::expression::Literal {
        data_type: is_null.then_some(data_type),
        literal_type: Some(literal_type),
    })
}

fn observed_decimal_literal(
    value: i128,
    precision: u8,
    scale: i8,
) -> proto::expression::literal::Decimal {
    let negative = value < 0;
    let mut digits = value.unsigned_abs().to_string();
    let value = if scale > 0 {
        let scale = scale as usize;
        if digits.len() <= scale {
            let zeros = "0".repeat(scale + 1 - digits.len());
            digits = format!("{zeros}{digits}");
        }
        let decimal_position = digits.len() - scale;
        digits.insert(decimal_position, '.');
        digits
    } else if scale < 0 {
        digits.push_str(&"0".repeat(scale.unsigned_abs() as usize));
        digits
    } else {
        digits
    };
    proto::expression::literal::Decimal {
        value: if negative { format!("-{value}") } else { value },
        precision: Some(i32::from(precision)),
        scale: Some(i32::from(scale)),
    }
}

async fn transpose_query(
    sql: &NativeSession,
    query: NativeQuery,
    index_columns: &[proto::Expression],
) -> Result<NativeQuery, ConnectError> {
    if index_columns.len() > 1 {
        return Err(ConnectError::UnsupportedPlan(
            "native Transpose supports one index column".into(),
        ));
    }

    let input_schema = query.arrow_schema();
    let default_index = input_schema
        .fields()
        .first()
        .ok_or_else(|| ConnectError::UnsupportedPlan("Transpose input has no columns".into()))?
        .name()
        .clone();
    let index_name = match index_columns.first() {
        Some(expression) => connect_named_column(expression)?,
        None => default_index,
    };
    let index_position = input_schema
        .fields()
        .iter()
        .position(|field| field.name() == &index_name)
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan(format!(
                "Transpose index column {index_name:?} does not exist"
            ))
        })?;
    let value_columns = input_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != index_position)
        .map(|(index, field)| (index, field.name().clone(), field.data_type().clone()))
        .collect::<Vec<_>>();

    let transpose_max_values = sql
        .get_spark_config("spark.sql.transposeMaxValues")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(500);

    // Spark's least common type of the value columns, folded left to right
    // without promoting to string.
    let mut value_type = ArrowDataType::Null;
    for (_, _, data_type) in &value_columns {
        let wider = match (&value_type, data_type) {
            (ArrowDataType::Null, next) => Some(next.clone()),
            (_, ArrowDataType::Null) => Some(value_type.clone()),
            (current, next) if current == next => Some(next.clone()),
            (current, next)
                if (current.is_numeric() && next.is_numeric())
                    || (matches!(current, ArrowDataType::Date32 | ArrowDataType::Timestamp(..))
                        && matches!(next, ArrowDataType::Date32 | ArrowDataType::Timestamp(..))) =>
            {
                datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[
                    current.clone(),
                    next.clone(),
                ])
            }
            _ => None,
        };
        value_type = match wider {
            Some(wider) => wider,
            None => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[TRANSPOSE_NO_LEAST_COMMON_TYPE] Transpose requires non-index columns to share a least common type, but \"{}\" and \"{}\" do not. SQLSTATE: 42K09",
                    spark_simple_string(&value_type)?.to_ascii_uppercase(),
                    spark_simple_string(data_type)?.to_ascii_uppercase()
                )));
            }
        };
    }

    // Every row with a non-null index becomes a column, ordered by the
    // index (stable: equal values keep input order).
    let input_batches = query.collect().await?;
    let mut rows: Vec<(ScalarValue, Vec<ScalarValue>)> = Vec::new();
    for batch in &input_batches {
        for row in 0..batch.num_rows() {
            let index_value = ScalarValue::try_from_array(batch.column(index_position), row)?;
            if index_value.is_null() {
                continue;
            }
            if rows.len() >= transpose_max_values {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "[TRANSPOSE_EXCEED_ROW_LIMIT] Number of rows exceeds the allowed limit of {transpose_max_values} for TRANSPOSE. If this was intended, set spark.sql.transposeMaxValues to at least the current row count. SQLSTATE: 54006"
                )));
            }
            let values = value_columns
                .iter()
                .map(|(source_position, _, _)| {
                    ScalarValue::try_from_array(batch.column(*source_position), row)?.cast_to(&value_type)
                })
                .collect::<Result<Vec<_>, _>>()?;
            rows.push((index_value, values));
        }
    }
    rows.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));

    let mut names = vec!["key".to_owned()];
    for (index_value, _) in &rows {
        names.push(match index_value.cast_to(&ArrowDataType::Utf8)? {
            ScalarValue::Utf8(Some(name))
            | ScalarValue::LargeUtf8(Some(name))
            | ScalarValue::Utf8View(Some(name)) => name,
            other => other.to_string(),
        });
    }
    // Repeated index values repeat column names, as in Spark.
    let fields = unique_names(&names)
        .into_iter()
        .enumerate()
        .map(|(position, name)| match position {
            0 => Field::new(name, ArrowDataType::Utf8, false),
            _ => Field::new(name, value_type.clone(), true),
        })
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let mut columns = vec![Arc::new(StringArray::from(
        value_columns
            .iter()
            .map(|(_, name, _)| name.clone())
            .collect::<Vec<_>>(),
    )) as datafusion::arrow::array::ArrayRef];
    for (_, values) in rows {
        columns.push(if values.is_empty() {
            datafusion::arrow::array::new_empty_array(&value_type)
        } else {
            ScalarValue::iter_to_array(values)?
        });
    }
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    sql.read_batch(batch).map_err(ConnectError::Sql)
}

/// Give an unaliased expression Spark's output name.
/// Spark's analysis error for an aggregate (outside a window) with a
/// non-deterministic input among DataFrame `expressions`.
fn check_nondeterministic_aggregates(expressions: &[proto::Expression]) -> Result<(), ConnectError> {
    use proto::expression::ExprType;
    fn nondeterministic(expression: &proto::Expression) -> bool {
        match expression.expr_type.as_ref() {
            Some(ExprType::UnresolvedFunction(function)) => {
                engine_sql::spark_is_nondeterministic_function(&function.function_name)
                    || function.arguments.iter().any(nondeterministic)
            }
            Some(ExprType::ExpressionString(text)) => {
                engine_sql::spark_expression_is_nondeterministic(&text.expression)
            }
            Some(ExprType::Alias(alias)) => alias.expr.as_deref().is_some_and(nondeterministic),
            Some(ExprType::Cast(cast)) => cast.expr.as_deref().is_some_and(nondeterministic),
            _ => false,
        }
    }
    fn find(expression: &proto::Expression) -> Result<(), ConnectError> {
        match expression.expr_type.as_ref() {
            Some(ExprType::ExpressionString(text)) => {
                engine_sql::spark_check_nondeterministic_expression(&text.expression)
                    .map_err(ConnectError::Sql)
            }
            Some(ExprType::UnresolvedFunction(function)) => {
                if engine_sql::spark_is_aggregate_function(&function.function_name) {
                    if let Some(argument) = function.arguments.iter().find(|argument| nondeterministic(argument)) {
                        // A SQL string argument carries its position.
                        let origin = match argument.expr_type.as_ref() {
                            Some(ExprType::ExpressionString(text)) => format!(
                                " line 1 pos {};",
                                text.expression.len() - text.expression.trim_start().len()
                            ),
                            _ => String::new(),
                        };
                        let name = spark_auto_name(expression)
                            .unwrap_or_else(|| function.function_name.clone());
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "[AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION] Non-deterministic expression \"{name}\" should not appear in the arguments of an aggregate function. SQLSTATE: 42845;{origin}"
                        )));
                    }
                }
                function.arguments.iter().try_for_each(find)
            }
            Some(ExprType::Alias(alias)) => alias.expr.as_deref().map_or(Ok(()), find),
            Some(ExprType::Cast(cast)) => cast.expr.as_deref().map_or(Ok(()), find),
            _ => Ok(()),
        }
    }
    expressions.iter().try_for_each(find)
}

fn spark_named(value: Expr, expression: &proto::Expression) -> Expr {
    // A SQL string without an `AS` of its own may come back aliased by
    // DataFusion (`count(*)`, window calls): Spark's name wins.
    if let (Expr::Alias(alias), Some(proto::expression::ExprType::ExpressionString(text))) =
        (&value, expression.expr_type.as_ref())
    {
        if let Some(name) = engine_sql::spark_expression_name(&text.expression) {
            return alias.expr.as_ref().clone().alias(name);
        }
    }
    if matches!(value, Expr::Alias(_) | Expr::Column(_)) {
        return value;
    }
    match spark_auto_name(expression) {
        Some(name) => value.alias(name),
        None => value,
    }
}

/// `names` with later duplicates suffixed as in [`unique_output_names`].
fn unique_names(names: &[String]) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    names
        .iter()
        .map(|name| {
            if seen.insert(name.clone()) {
                return name.clone();
            }
            let mut n = 2;
            loop {
                let alias = engine_sql::spark_duplicate_name(name, n);
                if seen.insert(alias.clone()) {
                    break alias;
                }
                n += 1;
            }
        })
        .collect()
}

/// `schema` with later duplicate field names suffixed.
fn unique_schema_names(schema: SchemaRef) -> SchemaRef {
    let names = schema.fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let unique = unique_names(&names);
    if unique == names {
        return schema;
    }
    let fields = schema
        .fields()
        .iter()
        .zip(unique)
        .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Spark allows duplicate output names, DataFusion does not: later
/// duplicates get an internal suffix that result encoding removes.
fn unique_output_names(expressions: Vec<Expr>, schema: &datafusion::common::DFSchema) -> Vec<Expr> {
    // Columns count as the qualified field they resolve to (`k` and `x.k`
    // are one column; `x.v` and `y.v` two); other expressions by name.
    let mut columns = std::collections::HashSet::new();
    let mut column_names = std::collections::HashSet::new();
    let mut names = std::collections::HashSet::new();
    expressions
        .into_iter()
        .map(|expression| {
            let name = match &expression {
                Expr::Column(column) => {
                    let qualifier = column.relation.clone().or_else(|| {
                        schema
                            .qualified_field_with_unqualified_name(&column.name)
                            .ok()
                            .and_then(|(qualifier, _)| qualifier.cloned())
                    });
                    let key = (qualifier, column.name.clone());
                    if columns.insert(key) && !names.contains(&column.name) {
                        column_names.insert(column.name.clone());
                        return expression;
                    }
                    column.name.clone()
                }
                other => {
                    let name = other.schema_name().to_string();
                    if !names.contains(&name) && !column_names.contains(&name) {
                        names.insert(name);
                        return expression;
                    }
                    name
                }
            };
            let mut n = 2;
            let alias = loop {
                let alias = engine_sql::spark_duplicate_name(&name, n);
                if !column_names.contains(&alias) && names.insert(alias.clone()) {
                    break alias;
                }
                n += 1;
            };
            let inner = match expression {
                Expr::Alias(alias) => *alias.expr,
                other => other,
            };
            inner.alias(alias)
        })
        .collect()
}

/// Spark's output name for an unaliased DataFrame expression (`(id > 3)`,
/// `upper(a)`, `count(1)`, ...): the expression as Spark SQL text, named by
/// the same `toPrettySQL` rules as SQL SELECT items.
/// Whether a function call below `expression` takes a bare `*` argument.
fn has_star_argument(expression: &proto::Expression) -> bool {
    use proto::expression::ExprType;
    match expression.expr_type.as_ref() {
        Some(ExprType::UnresolvedFunction(function)) => function.arguments.iter().any(|arg| {
            matches!(&arg.expr_type, Some(ExprType::UnresolvedStar(star)) if star.unparsed_target.is_none())
                || has_star_argument(arg)
        }),
        Some(ExprType::Alias(alias)) => alias.expr.as_deref().is_some_and(has_star_argument),
        _ => false,
    }
}

/// Replaces bare `*` function arguments with the input columns.
fn expand_star_arguments(expression: &mut proto::Expression, columns: &[String]) {
    use proto::expression::ExprType;
    match expression.expr_type.as_mut() {
        Some(ExprType::UnresolvedFunction(function)) => {
            let mut arguments = Vec::with_capacity(function.arguments.len());
            for mut arg in std::mem::take(&mut function.arguments) {
                if matches!(&arg.expr_type, Some(ExprType::UnresolvedStar(star)) if star.unparsed_target.is_none())
                {
                    arguments.extend(columns.iter().map(|name| proto::Expression {
                        common: None,
                        expr_type: Some(ExprType::UnresolvedAttribute(
                            proto::expression::UnresolvedAttribute {
                                unparsed_identifier: quote_sql_identifier(name),
                                plan_id: None,
                                is_metadata_column: None,
                            },
                        )),
                    }));
                } else {
                    expand_star_arguments(&mut arg, columns);
                    arguments.push(arg);
                }
            }
            function.arguments = arguments;
        }
        Some(ExprType::Alias(alias)) => {
            if let Some(inner) = alias.expr.as_deref_mut() {
                expand_star_arguments(inner, columns);
            }
        }
        _ => {}
    }
}

fn spark_auto_name(expression: &proto::Expression) -> Option<String> {
    use proto::expression::ExprType;
    match expression.expr_type.as_ref()? {
        ExprType::Alias(_)
        | ExprType::UnresolvedAttribute(_)
        | ExprType::UnresolvedStar(_)
        | ExprType::UnresolvedRegex(_) => None,
        ExprType::ExpressionString(text) => engine_sql::spark_expression_name(&text.expression),
        // Already Spark's spelling, and not all of it parses back as SQL
        // (`WithField(...)`, `<lambda>(...)`, `-1 FOLLOWING`).
        ExprType::UpdateFields(_)
        | ExprType::CommonInlineUserDefinedFunction(_)
        | ExprType::Window(_) => spark_sql_text(expression),
        // F.extract(lit('YEAR'), c): `extract(YEAR FROM c)`, field as given.
        ExprType::UnresolvedFunction(function)
            if function.function_name.eq_ignore_ascii_case("extract")
                && function.arguments.len() == 2 =>
        {
            use proto::expression::literal::LiteralType;
            let field = match function.arguments[0].expr_type.as_ref()? {
                ExprType::Literal(proto::expression::Literal {
                    literal_type: Some(LiteralType::String(field)), ..
                }) => field.clone(),
                _ => return None,
            };
            let source = spark_auto_name(&function.arguments[1])
                .or_else(|| spark_sql_text(&function.arguments[1]))?;
            Some(format!("extract({field} FROM {source})"))
        }
        // Spark names a time window column `window` / `session_window`.
        ExprType::UnresolvedFunction(function)
            if function.function_name.eq_ignore_ascii_case("window") =>
        {
            Some("window".into())
        }
        ExprType::UnresolvedFunction(function)
            if function.function_name.eq_ignore_ascii_case("session_window") =>
        {
            Some("session_window".into())
        }
        _ => {
            let text = spark_sql_text(expression)?;
            engine_sql::spark_expression_name(&text).or(Some(text))
        }
    }
}

/// `expression` as Spark SQL text, for naming only.
fn spark_sql_text(expression: &proto::Expression) -> Option<String> {
    use proto::expression::ExprType;
    use proto::expression::literal::LiteralType;
    Some(match expression.expr_type.as_ref()? {
        ExprType::UnresolvedAttribute(attribute) => attribute.unparsed_identifier.clone(),
        ExprType::ExpressionString(text) => format!("({})", text.expression),
        ExprType::Literal(literal) => match literal.literal_type.as_ref()? {
            LiteralType::Null(_) => "NULL".into(),
            LiteralType::Boolean(value) => value.to_string(),
            LiteralType::Byte(value) | LiteralType::Short(value) | LiteralType::Integer(value) => {
                value.to_string()
            }
            LiteralType::Long(value) => value.to_string(),
            LiteralType::Float(value) => java_float_text(f64::from(*value))?,
            LiteralType::Double(value) => java_float_text(*value)?,
            LiteralType::Decimal(decimal) => decimal.value.clone(),
            LiteralType::String(text) => {
                format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            LiteralType::Date(days) => {
                let date = datafusion::arrow::temporal_conversions::date32_to_datetime(*days)?;
                format!("DATE '{}'", date.date())
            }
            _ => return None,
        },
        ExprType::Cast(cast) => {
            let target = match cast.cast_to_type.as_ref()? {
                proto::expression::cast::CastToType::Type(data_type) => {
                    spark_type_name(&connect_data_type(data_type).ok()?)
                }
                proto::expression::cast::CastToType::TypeStr(text) => text.to_ascii_uppercase(),
            };
            format!(
                "CAST({} AS {target})",
                spark_sql_text(cast.expr.as_deref()?)?
            )
        }
        ExprType::UnresolvedFunction(function) => {
            let args = function
                .arguments
                .iter()
                .map(spark_sql_text)
                .collect::<Option<Vec<_>>>()?;
            let name = function.function_name.to_ascii_lowercase();
            let binary = match name.as_str() {
                "+" | "-" | "*" | "/" | "%" | ">" | "<" | ">=" | "<=" | "=" | "<=>" | "&" | "|"
                | "^" => Some(name.as_str()),
                "==" => Some("="),
                "and" => Some("AND"),
                "or" => Some("OR"),
                _ => None,
            };
            match (name.as_str(), args.as_slice()) {
                (_, [left, right]) if binary.is_some() => {
                    format!("({left} {} {right})", binary?)
                }
                ("not" | "!", [value]) => format!("(NOT {value})"),
                ("negative", [value]) => format!("negative({value})"),
                ("isnull", [value]) => format!("({value} IS NULL)"),
                ("isnotnull", [value]) => format!("({value} IS NOT NULL)"),
                ("in", [value, rest @ ..]) if !rest.is_empty() => {
                    format!("({value} IN ({}))", rest.join(", "))
                }
                ("like", [value, pattern]) => format!("({value} LIKE {pattern})"),
                ("rlike", [value, pattern]) => format!("({value} RLIKE {pattern})"),
                ("when", _) if args.len() >= 2 => {
                    let mut text = String::from("CASE");
                    for pair in args.chunks(2) {
                        match pair {
                            [condition, value] => {
                                text.push_str(&format!(" WHEN {condition} THEN {value}"))
                            }
                            [otherwise] => text.push_str(&format!(" ELSE {otherwise}")),
                            _ => unreachable!("chunks(2)"),
                        }
                    }
                    text.push_str(" END");
                    text
                }
                ("count", [star]) if star == "*" => "count(*)".into(),
                ("aggregate", [array, zero, merge]) => format!(
                    "aggregate({array}, {zero}, {merge}, lambdafunction(namedlambdavariable(), namedlambdavariable()))"
                ),
                _ => {
                    // Operators and Connect-internal names have no SQL spelling.
                    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                        return None;
                    }
                    let distinct = if function.is_distinct {
                        "DISTINCT "
                    } else {
                        ""
                    };
                    format!("{name}({distinct}{})", args.join(", "))
                }
            }
        }
        ExprType::UnresolvedStar(star) if star.unparsed_target.is_none() => "*".into(),
        // `a[1]`, `m[k]`; struct fields become `s.f` once the type is known
        // (NativeQuery::select).
        ExprType::UnresolvedExtractValue(extract) => {
            let child = spark_sql_text(extract.child.as_deref()?)?;
            let key = spark_sql_text(extract.extraction.as_deref()?)?;
            let key = key
                .strip_prefix('\'')
                .and_then(|key| key.strip_suffix('\''))
                .unwrap_or(&key)
                .to_owned();
            format!("{child}[{key}]")
        }
        ExprType::UpdateFields(update) => {
            let mut operation = match update.value_expression.as_deref() {
                Some(value) => {
                    let text = spark_sql_text(value)?;
                    let text = engine_sql::spark_expression_name(&text).unwrap_or(text);
                    format!("WithField({text})")
                }
                None => "dropfield()".into(),
            };
            let base = spark_sql_text(update.struct_expression.as_deref()?)?;
            // `withField("n.r", v)` is `withField("n", n.withField("r", v))`.
            let path: Vec<&str> = update.field_name.split('.').collect();
            for depth in (1..path.len()).rev() {
                let inner_base = format!("{base}.{}", path[..depth].join("."));
                operation = format!("WithField(update_fields({inner_base}, {operation}))");
            }
            match base
                .strip_prefix("update_fields(")
                .and_then(|inner| inner.strip_suffix(')'))
            {
                Some(inner) => format!("update_fields({inner}, {operation})"),
                None => format!("update_fields({base}, {operation})"),
            }
        }
        ExprType::CommonInlineUserDefinedFunction(function) => {
            let args = function
                .arguments
                .iter()
                .map(spark_sql_text)
                .collect::<Option<Vec<_>>>()?;
            format!("{}({})", function.function_name, args.join(", "))
        }
        ExprType::NamedArgumentExpression(named) => {
            format!("{} => {}", named.key, spark_sql_text(named.value.as_deref()?)?)
        }
        ExprType::UnresolvedNamedLambdaVariable(_) => "namedlambdavariable()".into(),
        ExprType::LambdaFunction(lambda) => {
            let mut parts = vec![spark_sql_text(lambda.function.as_deref()?)?];
            parts.extend(
                lambda
                    .arguments
                    .iter()
                    .map(|_| "namedlambdavariable()".to_owned()),
            );
            format!("lambdafunction({})", parts.join(", "))
        }
        ExprType::Window(window) => spark_window_text(window)?,
        _ => return None,
    })
}

/// Spark's text for `f(...) OVER (...)`, frames spelled as Spark resolves
/// them by default.
fn spark_window_text(window: &proto::expression::Window) -> Option<String> {
    use proto::expression::ExprType;
    use proto::expression::sort_order::{NullOrdering, SortDirection};
    use proto::expression::window::window_frame::{FrameType, frame_boundary::Boundary};
    let function = window.window_function.as_deref()?;
    let ExprType::UnresolvedFunction(call) = function.expr_type.as_ref()? else {
        return None;
    };
    let name = call.function_name.to_ascii_lowercase();
    let args = call
        .arguments
        .iter()
        .map(spark_sql_text)
        .collect::<Option<Vec<_>>>()?;
    let ranking = matches!(
        name.as_str(),
        "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" | "ntile"
    );
    let mut offset_frame = None;
    let function_text = match name.as_str() {
        "rank" | "dense_rank" | "percent_rank" => format!("{}()", name.to_ascii_uppercase()),
        "lag" | "lead" => {
            let value = args.first()?;
            let offset = args.get(1).cloned().unwrap_or_else(|| "1".into());
            let default = args.get(2).cloned().unwrap_or_else(|| "NULL".into());
            let signed = if name == "lag" {
                format!("-{offset}")
            } else {
                offset.clone()
            };
            offset_frame = Some(format!("ROWS BETWEEN {signed} FOLLOWING AND {signed} FOLLOWING"));
            format!("{name}({value}, {offset}, {default})")
        }
        _ => spark_sql_text(function)?,
    };
    let mut spec = Vec::new();
    if !window.partition_spec.is_empty() {
        let parts = window
            .partition_spec
            .iter()
            .map(spark_sql_text)
            .collect::<Option<Vec<_>>>()?;
        spec.push(format!("PARTITION BY {}", parts.join(", ")));
    }
    if !window.order_spec.is_empty() {
        let parts = window
            .order_spec
            .iter()
            .map(|order| {
                let child = spark_sql_text(order.child.as_deref()?)?;
                let descending = order.direction == SortDirection::Descending as i32;
                let nulls_first = match NullOrdering::try_from(order.null_ordering).ok()? {
                    NullOrdering::SortNullsFirst => true,
                    NullOrdering::SortNullsLast => false,
                    NullOrdering::SortNullsUnspecified => !descending,
                };
                Some(format!(
                    "{child} {} NULLS {}",
                    if descending { "DESC" } else { "ASC" },
                    if nulls_first { "FIRST" } else { "LAST" }
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        spec.push(format!("ORDER BY {}", parts.join(", ")));
    }
    let frame = match window.frame_spec.as_deref() {
        Some(frame) => {
            let units = match FrameType::try_from(frame.frame_type).ok()? {
                FrameType::Row => "ROWS",
                FrameType::Range => "RANGE",
                _ => return None,
            };
            let bound = |boundary: Option<&proto::expression::window::window_frame::FrameBoundary>,
                         lower: bool|
             -> Option<String> {
                Some(match boundary?.boundary.as_ref()? {
                    Boundary::CurrentRow(_) => "CURRENT ROW".into(),
                    Boundary::Unbounded(_) if lower => "UNBOUNDED PRECEDING".into(),
                    Boundary::Unbounded(_) => "UNBOUNDED FOLLOWING".into(),
                    Boundary::Value(value) => format!("{} FOLLOWING", spark_sql_text(value)?),
                })
            };
            format!(
                "{units} BETWEEN {} AND {}",
                bound(frame.lower.as_deref(), true)?,
                bound(frame.upper.as_deref(), false)?
            )
        }
        None => match offset_frame {
            Some(frame) => frame,
            None if ranking => "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into(),
            None if window.order_spec.is_empty() => {
                "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING".into()
            }
            None => "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into(),
        },
    };
    spec.push(frame);
    Some(format!("{function_text} OVER ({})", spec.join(" ")))
}

/// Java's `Double.toString` spelling, which Spark uses for literal names.
fn java_float_text(value: f64) -> Option<String> {
    if !value.is_finite() {
        return None;
    }
    Some(if value.fract() == 0.0 && value.abs() < 1e7 {
        format!("{value:.1}")
    } else {
        value.to_string()
    })
}

/// `CREATE [OR REPLACE] [GLOBAL] TEMP[ORARY] VIEW [IF NOT EXISTS] name
/// [(columns)] AS query`, which DataFusion rejects.
#[derive(Debug, PartialEq)]
struct ManagedCreateTable {
    name: String,
    columns: Vec<(String, String)>,
    format: String,
    query: Option<String>,
    partition_by: Vec<String>,
    options: std::collections::HashMap<String, String>,
    /// Option keys in SQL order (`path` last when LOCATION is given).
    option_order: Vec<String>,
    replace: bool,
    if_not_exists: bool,
    properties: Vec<(String, String)>,
    /// `(column, comment)` from `COMMENT '...'` column options.
    column_comments: Vec<(String, String)>,
}

/// `sql` without `keyword (...)` (case-insensitive, outside quotes not
/// checked), and the text inside the parentheses.
fn take_paren_clause(sql: &str, keyword: &str) -> (String, Option<String>) {
    let upper = sql.to_ascii_uppercase();
    let Some(start) = upper.find(keyword) else {
        return (sql.to_owned(), None);
    };
    let after = start + keyword.len();
    let Some(open) = sql[after..].find('(').map(|offset| after + offset) else {
        return (sql.to_owned(), None);
    };
    if !sql[after..open].trim().is_empty() {
        return (sql.to_owned(), None);
    }
    let mut depth = 0;
    for (index, c) in sql[open..].char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    let close = open + index;
                    let inner = sql[open + 1..close].to_owned();
                    return (format!("{} {}", &sql[..start], &sql[close + 1..]), Some(inner));
                }
            }
            _ => {}
        }
    }
    (sql.to_owned(), None)
}

/// `CREATE [OR REPLACE] TABLE [IF NOT EXISTS] t [(cols)] USING fmt
/// [OPTIONS (...)] [PARTITIONED BY (...)] [AS query]` without LOCATION.
/// `'k' = 'v', k2 = 'v2'` (or bare keys for UNSET) as ordered pairs.
fn parse_sql_properties(clause: &str) -> Vec<(String, String)> {
    let mut items = Vec::new();
    let (mut current, mut quote) = (String::new(), None::<char>);
    for c in clause.chars() {
        match (c, quote) {
            ('\'' | '"' | '`', None) => quote = Some(c),
            (c, Some(q)) if c == q => quote = None,
            (',', None) => {
                items.push(std::mem::take(&mut current));
                continue;
            }
            _ => {}
        }
        current.push(c);
    }
    items.push(current);
    let unquote = |text: &str| {
        text.trim()
            .trim_matches(|c| c == '\'' || c == '"' || c == '`')
            .to_owned()
    };
    items
        .iter()
        .filter(|item| !item.trim().is_empty())
        .map(|item| {
            // The key ends at the first `=` or blank outside quotes
            // (Spark takes both `k = 'v'` and `k 'v'`).
            let item = item.trim();
            let mut quote = None::<char>;
            let end = item
                .char_indices()
                .find(|&(_, c)| match quote {
                    Some(q) => {
                        if c == q {
                            quote = None;
                        }
                        false
                    }
                    None if matches!(c, '\'' | '"' | '`') => {
                        quote = Some(c);
                        false
                    }
                    None => c == '=' || c.is_whitespace(),
                })
                .map_or(item.len(), |(at, _)| at);
            let value = item[end..].trim_start().trim_start_matches('=');
            (unquote(&item[..end]), unquote(value))
        })
        .collect()
}

impl ManagedCreateTable {
    fn ordered_options(&self) -> Vec<proto::OrderedOption> {
        let mut keys = self.option_order.clone();
        let mut rest = self
            .options
            .keys()
            .filter(|key| !keys.contains(key))
            .cloned()
            .collect::<Vec<_>>();
        rest.sort();
        keys.extend(rest);
        keys.into_iter()
            .filter_map(|key| {
                let value = self.options.get(&key)?.clone();
                Some(proto::OrderedOption { key, value })
            })
            .collect()
    }
}

fn parse_managed_create_table(sql: &str) -> Option<ManagedCreateTable> {
    use datafusion::sql::sqlparser::ast::{
        CreateTableOptions, HiveDistributionStyle, HiveIOFormat, Statement,
    };
    let head = sql.trim_start().get(..6)?;
    if !head.eq_ignore_ascii_case("CREATE") {
        return None;
    }
    // The Spark dialect does not parse these after USING; take them out.
    let (sql, partition_clause) = take_paren_clause(sql, "PARTITIONED BY");
    let (sql, properties_clause) = take_paren_clause(&sql, "TBLPROPERTIES");
    let (sql, options_clause) = take_paren_clause(&sql, "OPTIONS");
    let statements = engine_sql::parse_spark_sql(&sql)?;
    let [Statement::CreateTable(create)] = statements.as_slice() else {
        return None;
    };
    // Without USING, Spark 4 creates a data source table in
    // spark.sql.sources.default (parquet).
    let (format, formats_location) = match create.hive_formats.as_ref() {
        Some(formats) => match &formats.storage {
            Some(HiveIOFormat::Using { format }) => {
                (format.value.clone(), formats.location.clone())
            }
            None if formats.row_format.is_none() => ("parquet".into(), formats.location.clone()),
            _ => return None,
        },
        None => ("parquet".into(), None),
    };
    // LOCATION makes an external table, written like `saveAsTable` with `path`.
    let location = formats_location.or_else(|| create.location.clone());
    // Without columns or a query only LOCATION gives the schema (inferred).
    if create.temporary
        || (create.columns.is_empty() && create.query.is_none() && location.is_none())
    {
        return None;
    }
    let mut columns: Vec<(String, String)> = create
        .columns
        .iter()
        .map(|column| (column.name.value.clone(), column.data_type.to_string()))
        .collect();
    let mut partition_by = Vec::new();
    for part in partition_clause.iter().flat_map(|clause| clause.split(',')) {
        let mut words = part.split_whitespace();
        let Some(name) = words.next() else { continue };
        let name = name.trim_matches('`').to_owned();
        let data_type = words.collect::<Vec<_>>().join(" ");
        if !data_type.is_empty()
            && !columns.iter().any(|(column, _)| column.eq_ignore_ascii_case(&name))
        {
            columns.push((name.clone(), data_type));
        }
        partition_by.push(name);
    }
    if let HiveDistributionStyle::PARTITIONED { columns: parts } = &create.hive_distribution {
        for part in parts {
            partition_by.push(part.name.value.clone());
            if !columns.iter().any(|(name, _)| name.eq_ignore_ascii_case(&part.name.value)) {
                columns.push((part.name.value.clone(), part.data_type.to_string()));
            }
        }
    }
    let mut ordered: Vec<(String, String)> = match &create.table_options {
        CreateTableOptions::Options(options) | CreateTableOptions::With(options) => options
            .iter()
            .filter_map(|option| match option {
                datafusion::sql::sqlparser::ast::SqlOption::KeyValue { key, value } => Some((
                    key.value.clone(),
                    value.to_string().trim_matches('\'').to_owned(),
                )),
                _ => None,
            })
            .collect(),
        _ => Default::default(),
    };
    ordered.extend(options_clause.as_deref().map(parse_sql_properties).unwrap_or_default());
    if let Some(location) = location {
        ordered.push(("path".into(), location.trim_matches('\'').to_owned()));
    }
    let mut option_order: Vec<String> = Vec::new();
    for (key, _) in &ordered {
        if !option_order.contains(key) {
            option_order.push(key.clone());
        }
    }
    let options: std::collections::HashMap<String, String> = ordered.into_iter().collect();
    let mut properties = properties_clause
        .as_deref()
        .map(parse_sql_properties)
        .unwrap_or_default();
    let mut column_comments = Vec::new();
    for column in &create.columns {
        for option in &column.options {
            match &option.option {
                datafusion::sql::sqlparser::ast::ColumnOption::Default(expr) => {
                    properties.push((
                        format!("{COLUMN_DEFAULT_PREFIX}{}", column.name.value.to_lowercase()),
                        expr.to_string(),
                    ));
                }
                datafusion::sql::sqlparser::ast::ColumnOption::Comment(comment) => {
                    column_comments.push((column.name.value.clone(), comment.clone()));
                }
                _ => {}
            }
        }
    }
    let plain_comment = match &create.table_options {
        CreateTableOptions::Plain(options) => options.iter().find_map(|option| match option {
            datafusion::sql::sqlparser::ast::SqlOption::Comment(comment) => {
                Some(comment.to_string())
            }
            _ => None,
        }),
        _ => None,
    };
    if let Some(comment) = create
        .comment
        .as_ref()
        .map(ToString::to_string)
        .or(plain_comment)
    {
        properties.push((TABLE_COMMENT_PROPERTY.into(), comment));
    }
    Some(ManagedCreateTable {
        column_comments,
        properties,
        name: create.name.to_string().replace('`', ""),
        columns,
        format: format.to_ascii_lowercase(),
        query: create.query.as_ref().map(|query| query.to_string()),
        partition_by,
        options,
        option_order,
        replace: create.or_replace,
        if_not_exists: create.if_not_exists,
    })
}

struct TempViewSql {
    name: String,
    columns: Option<String>,
    body: String,
    replace: bool,
    global: bool,
    if_not_exists: bool,
    /// `CREATE VIEW` without TEMP: a catalog view.
    persistent: bool,
}

enum SetSql {
    List,
    Get(String),
    Set(String, String),
    Reset(Vec<String>),
}

/// Spark's `SET`, `SET key`, `SET key=value` and `RESET [key]`.
fn parse_set_sql(sql: &str) -> Option<SetSql> {
    let text = sql.trim().trim_end_matches(';').trim();
    let (head, rest) = text
        .split_once(char::is_whitespace)
        .map_or((text, ""), |(head, rest)| (head, rest.trim()));
    let clean = |key: &str| key.trim().trim_matches('`').to_owned();
    if head.eq_ignore_ascii_case("RESET") {
        return Some(SetSql::Reset(if rest.is_empty() {
            Vec::new()
        } else {
            vec![clean(rest)]
        }));
    }
    if !head.eq_ignore_ascii_case("SET") {
        return None;
    }
    // `SET TIME ZONE`, `SET VARIABLE`, `SET CATALOG` are other statements.
    let first = rest.split_whitespace().next().unwrap_or("");
    if ["TIME", "VAR", "VARIABLE", "CATALOG", "-v"]
        .iter()
        .any(|word| first.eq_ignore_ascii_case(word))
    {
        return None;
    }
    if rest.is_empty() {
        return Some(SetSql::List);
    }
    Some(match rest.split_once('=') {
        Some((key, value)) => SetSql::Set(
            clean(key),
            value.trim().trim_matches(|c| c == '\'' || c == '"').to_owned(),
        ),
        None => SetSql::Get(clean(rest)),
    })
}

/// The statement after `EXPLAIN [EXTENDED|FORMATTED|CODEGEN|COST]`.
/// `EXPLAIN [mode] <query>`: the query and Connect's ExplainMode number.
fn explain_sql_body(sql: &str) -> Option<(&str, i32)> {
    let rest = sql.trim_start();
    let rest = rest
        .get(..7)
        .filter(|word| word.eq_ignore_ascii_case("explain"))
        .and_then(|_| rest.get(7..))?;
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let rest = rest.trim_start();
    for (mode, number) in [("extended", 2), ("formatted", 5), ("codegen", 3), ("cost", 4)] {
        if rest.len() > mode.len()
            && rest[..mode.len()].eq_ignore_ascii_case(mode)
            && rest[mode.len()..].starts_with(char::is_whitespace)
        {
            return Some((rest[mode.len()..].trim_start(), number));
        }
    }
    Some((rest, 1))
}

/// Provider of catalog entries that are persistent views.
const CATALOG_VIEW_PROVIDER: &str = "view";

fn parse_temp_view_sql(sql: &str) -> Option<TempViewSql> {
    fn word<'a>(rest: &mut &'a str) -> Option<&'a str> {
        let trimmed = rest.trim_start();
        let end = trimmed
            .find(|c: char| c.is_whitespace() || c == '(')
            .unwrap_or(trimmed.len());
        let (head, tail) = trimmed.split_at(end);
        *rest = tail;
        (!head.is_empty()).then_some(head)
    }
    let mut rest = sql.trim().trim_end_matches(';');
    let mut next = || word(&mut rest).map(str::to_ascii_uppercase);
    if next()? != "CREATE" {
        return None;
    }
    let mut token = next()?;
    let replace = token == "OR";
    if replace {
        (next()? == "REPLACE").then_some(())?;
        token = next()?;
    }
    let global = token == "GLOBAL";
    if global {
        token = next()?;
    }
    let persistent = token == "VIEW" && !global;
    if !persistent {
        if token != "TEMP" && token != "TEMPORARY" {
            return None;
        }
        (next()? == "VIEW").then_some(())?;
    }
    let mut probe = rest;
    let mut if_not_exists = false;
    if word(&mut probe).is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
        let not = word(&mut probe)?;
        let exists = word(&mut probe)?;
        if !(not.eq_ignore_ascii_case("NOT") && exists.eq_ignore_ascii_case("EXISTS")) {
            return None;
        }
        rest = probe;
        if_not_exists = true;
    }
    let name = word(&mut rest)?.trim_matches('`').to_owned();
    let mut columns = None;
    let trimmed = rest.trim_start();
    if let Some(inner) = trimmed.strip_prefix('(') {
        let close = inner.find(')')?;
        columns = Some(inner[..close].to_owned());
        rest = &inner[close + 1..];
    }
    let mut after = rest;
    if !word(&mut after)?.eq_ignore_ascii_case("AS") {
        return None;
    }
    Some(TempViewSql {
        name,
        columns,
        body: after.trim().to_owned(),
        replace,
        global,
        if_not_exists,
        persistent,
    })
}

#[cfg(test)]
mod temp_view_sql_tests {
    use super::parse_temp_view_sql;

    #[test]
    fn parses_temp_view_headers() {
        let view = parse_temp_view_sql(
            "create or replace temp view t(a, b) as select * from values (1, 2)",
        )
        .unwrap();
        assert_eq!(view.name, "t");
        assert_eq!(view.columns.as_deref(), Some("a, b"));
        assert_eq!(view.body, "select * from values (1, 2)");
        assert!(view.replace && !view.global && !view.if_not_exists);
        let view =
            parse_temp_view_sql("CREATE GLOBAL TEMPORARY VIEW IF NOT EXISTS `v` AS SELECT 1;")
                .unwrap();
        assert!(view.global && view.if_not_exists && !view.replace);
        assert_eq!(view.name, "v");
        assert!(parse_temp_view_sql("CREATE VIEW v AS SELECT 1").is_some_and(|v| v.persistent));
    }
}

fn connect_named_column(expression: &proto::Expression) -> Result<String, ConnectError> {
    match expression.expr_type.as_ref() {
        Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
            Ok(attribute.unparsed_identifier.clone())
        }
        Some(proto::expression::ExprType::Alias(alias)) => alias
            .name
            .last()
            .cloned()
            .ok_or_else(|| ConnectError::UnsupportedPlan("column alias has no name".into())),
        _ => Err(ConnectError::UnsupportedPlan(
            "this operation requires named columns".into(),
        )),
    }
}

fn connect_metadata_to_arrow(
    metadata: Option<&str>,
) -> Result<HashMap<String, String>, ConnectError> {
    let Some(metadata) = metadata else {
        return Ok(HashMap::new());
    };
    let value: serde_json::Value = serde_json::from_str(metadata).map_err(|error| {
        ConnectError::UnsupportedPlan(format!("invalid Connect field metadata JSON: {error}"))
    })?;
    if !value.is_object() {
        return Err(ConnectError::UnsupportedPlan(
            "Connect field metadata must be a JSON object".into(),
        ));
    }
    Ok(HashMap::from([(
        CONNECT_METADATA_JSON_KEY.to_owned(),
        metadata.to_owned(),
    )]))
}

fn connect_metadata_to_field(
    metadata: Option<&str>,
) -> Result<Option<FieldMetadata>, ConnectError> {
    let metadata = connect_metadata_to_arrow(metadata)?;
    Ok((!metadata.is_empty()).then(|| FieldMetadata::from(metadata)))
}

pub(crate) fn arrow_metadata_to_connect(
    metadata: &datafusion::arrow::datatypes::Metadata,
) -> Option<String> {
    let entries = metadata
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<HashMap<_, _>>();
    if let Some(json) = entries.get(CONNECT_METADATA_JSON_KEY) {
        return Some(json.clone());
    }
    if entries.is_empty() {
        None
    } else {
        serde_json::to_string(&entries).ok()
    }
}

fn option_bool(options: &HashMap<String, &str>, name: &str) -> Result<Option<bool>, ConnectError> {
    let Some(value) = options.get(name) else {
        return Ok(None);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "CSV option {name} must be true or false"
        ))),
    }
}

fn option_char(
    options: &HashMap<String, &str>,
    names: &[&str],
    default: u8,
) -> Result<u8, ConnectError> {
    let Some((name, value)) = names
        .iter()
        .find_map(|name| options.get(*name).map(|value| (*name, *value)))
    else {
        return Ok(default);
    };
    Ok(parse_option_char(name, value)?.unwrap_or(0))
}

fn option_char_optional(
    options: &HashMap<String, &str>,
    name: &str,
) -> Result<Option<u8>, ConnectError> {
    options
        .get(name)
        .map(|value| parse_option_char(name, value))
        .unwrap_or(Ok(None))
}

fn parse_option_char(name: &str, value: &str) -> Result<Option<u8>, ConnectError> {
    if value.is_empty() {
        return Ok(None);
    }
    let mut bytes = value.bytes();
    let Some(byte) = bytes.next() else {
        return Ok(None);
    };
    if bytes.next().is_some() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "CSV option {name} must contain a single-byte character"
        )));
    }
    Ok(Some(byte))
}

fn csv_writer_options(
    options: &HashMap<String, String>,
) -> Result<datafusion::common::config::CsvOptions, ConnectError> {
    const SUPPORTED: &[&str] = &[
        "header",
        "sep",
        "delimiter",
        "quote",
        "escape",
        "nullvalue",
        "quoteall",
        "compression",
        "codec",
        // Read-side or table options a write ignores, as Spark does (a
        // `LOCATION` table keeps `path`).
        "path",
        "inferschema",
        "mode",
        "multiline",
        "enforceschema",
        "samplingratio",
        "columnnameofcorruptrecord",
        "pathglobfilter",
        "recursivefilelookup",
        "basepath",
    ];
    let mut normalized = HashMap::with_capacity(options.len());
    for (name, value) in options {
        let key = name.to_ascii_lowercase();
        if normalized.insert(key.clone(), value.as_str()).is_some() {
            return Err(ConnectError::UnsupportedPlan(format!(
                "CSV writer option {name:?} duplicates another option case-insensitively"
            )));
        }
    }
    let mut unsupported = normalized
        .keys()
        .filter(|name| !SUPPORTED.contains(&name.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    unsupported.sort();
    if !unsupported.is_empty() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "native CSV writer does not support options: {}",
            unsupported.join(", ")
        )));
    }

    if let (Some(sep), Some(delimiter)) = (normalized.get("sep"), normalized.get("delimiter")) {
        if sep != delimiter {
            return Err(ConnectError::UnsupportedPlan(
                "CSV writer options sep and delimiter must have the same value when both are set"
                    .into(),
            ));
        }
    }
    let separator = normalized
        .get("sep")
        .or_else(|| normalized.get("delimiter"))
        .copied()
        .unwrap_or(",");
    let delimiter = parse_option_char("sep", separator)?.ok_or_else(|| {
        ConnectError::UnsupportedPlan("CSV writer option sep cannot be empty".into())
    })?;
    let quote = match normalized.get("quote") {
        Some(value) => parse_option_char("quote", value)?.unwrap_or(0),
        None => b'"',
    };
    let escape = match normalized.get("escape") {
        Some(value) => parse_option_char("escape", value)?,
        None => Some(b'\\'),
    };
    let header = option_bool(&normalized, "header")?.unwrap_or(false);
    let mut writer_options = datafusion::common::config::CsvOptions::default()
        .with_has_header(header)
        .with_delimiter(delimiter)
        .with_quote(quote)
        .with_escape(escape);
    // Spark escapes quotes inside values (`\"`) instead of doubling them.
    writer_options.double_quote = Some(escape.is_none());
    if option_bool(&normalized, "quoteall")?.unwrap_or(false) {
        writer_options.quote_style = datafusion::common::parsers::CsvQuoteStyle::Always;
    }
    writer_options.null_value = normalized.get("nullvalue").map(|value| (*value).to_owned());
    Ok(writer_options)
}

/// Options only CSV reads/writes use (lower case).
const CSV_ONLY_OPTIONS: &[&str] = &[
    "header",
    "sep",
    "delimiter",
    "quote",
    "escape",
    "comment",
    "nullvalue",
    "emptyvalue",
    "nanvalue",
    "positiveinf",
    "negativeinf",
    "ignoreleadingwhitespace",
    "ignoretrailingwhitespace",
    "enforceschema",
    "maxcolumns",
    "maxcharspercolumn",
    "unescapedquotehandling",
    "charToEscapeQuoteEscaping",
    "quoteall",
    "escapequotes",
    "inferschema",
];
/// Options only JSON reads/writes use (lower case).
const JSON_ONLY_OPTIONS: &[&str] = &[
    "primitivesasstring",
    "prefersdecimal",
    "allowcomments",
    "allowunquotedfieldnames",
    "allowsinglequotes",
    "allownumericleadingzeros",
    "allownonnumericnumbers",
    "allowbackslashescapingallcharacters",
    "allowunquotedcontrolchars",
    "dropfieldifallnull",
    "ignorenullfields",
    "pretty",
];
/// Options only Parquet/ORC use (lower case).
const COLUMNAR_ONLY_OPTIONS: &[&str] = &[
    "mergeschema",
    "datetimerebasemode",
    "int96rebasemode",
    "parquet.compression",
    "orc.compress",
];

/// Spark ignores options that belong to other formats (`header` on a
/// Parquet read); those are dropped before a format validates its own.
fn without_foreign_options<'a>(
    format: &str,
    options: &HashMap<String, &'a str>,
) -> HashMap<String, &'a str> {
    let foreign: &[&[&str]] = match format {
        "csv" => &[JSON_ONLY_OPTIONS, COLUMNAR_ONLY_OPTIONS],
        "json" => &[CSV_ONLY_OPTIONS, COLUMNAR_ONLY_OPTIONS],
        _ => &[CSV_ONLY_OPTIONS, JSON_ONLY_OPTIONS],
    };
    options
        .iter()
        // Write-only options (a table keeps its writer's) do nothing on read.
        .filter(|(key, _)| !matches!(key.to_ascii_lowercase().as_str(), "compression" | "codec"))
        .filter(|(key, _)| {
            (format == "json" && key.as_str() == "inferschema")
                || !foreign
                    .iter()
                    .any(|list| list.iter().any(|k| k.eq_ignore_ascii_case(key)))
        })
        .map(|(key, value)| (key.clone(), *value))
        .collect()
}

fn validate_csv_options(options: &HashMap<String, &str>) -> Result<(), ConnectError> {
    const SUPPORTED: &[&str] = &[
        "sep",
        "delimiter",
        "header",
        "inferschema",
        "quote",
        "escape",
        "comment",
        "multiline",
        "linesep",
        "nullvalue",
        "encoding",
        // ponytail: malformed rows fail the read in every mode (no
        // PERMISSIVE nulls or DROPMALFORMED); well-formed input matches.
        "mode",
        "columnnameofcorruptrecord",
        "prefersdecimal",
        "pathglobfilter",
        "recursivefilelookup",
        "modifiedbefore",
        "modifiedafter",
        "basepath",
    ];
    if let Some(option) = options
        .keys()
        .find(|key| !SUPPORTED.contains(&key.as_str()))
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "native CSV reader does not implement option {option}"
        )));
    }
    Ok(())
}

fn validate_json_options(options: &HashMap<String, &str>) -> Result<(), ConnectError> {
    const SUPPORTED: &[&str] = &["multiline", "inferschema"];
    if let Some(option) = options
        .keys()
        .find(|key| !SUPPORTED.contains(&key.as_str()))
    {
        return Err(ConnectError::UnsupportedPlan(format!(
            "native JSON reader does not implement option {option}"
        )));
    }
    Ok(())
}

/// A SQL relation `input_file_*()` reads through a per-file tagged view.
enum TaggedSource {
    Table(catalog::CatalogTable),
    /// A temp view of a file read.
    View(String),
    /// `format.\`object-storage path\``.
    Path(String, String),
}

/// A batch `DataSource` read of `path`.
fn data_source_relation<'a>(
    format: &str,
    path: &str,
    options: impl Iterator<Item = (&'a String, &'a String)>,
    schema: Option<String>,
) -> proto::Relation {
    proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Read(proto::Read {
            is_streaming: false,
            read_type: Some(proto::read::ReadType::DataSource(proto::read::DataSource {
                format: Some(format.to_owned()),
                schema,
                options: options.map(|(key, value)| (key.clone(), value.clone())).collect(),
                paths: vec![path.to_owned()],
                predicates: Vec::new(),
                ..Default::default()
            })),
        })),
    }
}

fn escape_regex(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        if matches!(
            character,
            '\\' | '.' | '^' | '$' | '|' | '?' | '*' | '+' | '(' | ')' | '[' | ']' | '{' | '}'
        ) {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

/// Overlay JSON StructType field metadata while retaining IPC physical types.
/// PySpark supplies logical VectorUDT metadata in LocalRelation.schema rather
/// than the Arrow IPC fields, whose storage type is a plain struct.
fn local_relation_metadata_schema(physical: SchemaRef, declared: Option<&str>) -> Result<SchemaRef, ConnectError> {
    let Some(json) = declared.filter(|value| value.trim_start().starts_with('{')) else { return Ok(physical); };
    let value: serde_json::Value = serde_json::from_str(json).map_err(|error| ConnectError::UnsupportedPlan(format!("invalid LocalRelation schema JSON: {error}")))?;
    let fields = value.get("fields").and_then(serde_json::Value::as_array)
        .ok_or_else(|| ConnectError::UnsupportedPlan("LocalRelation JSON schema must have struct fields".into()))?;
    if fields.len() != physical.fields().len() { return Err(ConnectError::UnsupportedPlan("LocalRelation JSON schema field count differs from IPC data".into())); }
    let fields = physical.fields().iter().zip(fields).map(|(field,declared)| {
        let mut metadata = field.metadata().clone();
        if let Some(value) = declared.get("metadata") {
            metadata.extend(connect_metadata_to_arrow(Some(&value.to_string()))?);
        }
        Ok(field.as_ref().clone().with_metadata(metadata))
    }).collect::<Result<Vec<_>,ConnectError>>()?;
    Ok(Arc::new(Schema::new_with_metadata(fields, physical.metadata().clone())))
}

fn parse_spark_schema(schema_text: &str) -> Result<SchemaRef, ConnectError> {
    if schema_text.trim_start().starts_with('{') {
        return parse_spark_schema_json(schema_text);
    }
    let definitions = split_top_level(schema_text, ',')?;
    if definitions.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "native data source DDL schema has no fields".into(),
        ));
    }
    let fields = definitions
        .iter()
        .map(|definition| parse_spark_ddl_field(definition))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Applies an explicit Spark data-source schema by field name. ORC reads use
/// the file schema for decoding, then reorder/cast requested columns and fill
/// absent columns with typed NULL values, matching Spark's schema-on-read
/// behavior for a single file.
fn apply_data_source_schema(
    session: &NativeSession,
    query: NativeQuery,
    requested: SchemaRef,
) -> Result<NativeQuery, ConnectError> {
    let input_schema = query.arrow_schema();
    let case_sensitive = session
        .get_spark_config("spark.sql.caseSensitive")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let mut expressions = Vec::with_capacity(requested.fields().len());
    for requested_field in requested.fields() {
        let matches = input_schema
            .fields()
            .iter()
            .filter(|field| {
                if case_sensitive {
                    field.name() == requested_field.name()
                } else {
                    field.name().eq_ignore_ascii_case(requested_field.name())
                }
            })
            .collect::<Vec<_>>();
        let expression = match matches.as_slice() {
            [field] => col(field.name()),
            [] => lit(ScalarValue::Null),
            _ => {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "ORC schema field {:?} is ambiguous under spark.sql.caseSensitive={case_sensitive}",
                    requested_field.name()
                )));
            }
        };
        expressions.push(
            datafusion::logical_expr::expr_fn::cast(
                expression,
                requested_field.data_type().clone(),
            )
            .alias(requested_field.name()),
        );
    }
    query.select(expressions).map_err(ConnectError::Sql)
}

fn parse_spark_schema_json(schema_json: &str) -> Result<SchemaRef, ConnectError> {
    let value: serde_json::Value = serde_json::from_str(schema_json).map_err(|error| {
        ConnectError::UnsupportedPlan(format!(
            "native data source schema must be Spark StructType JSON: {error}"
        ))
    })?;
    if value.get("type").and_then(serde_json::Value::as_str) != Some("struct") {
        return Err(ConnectError::UnsupportedPlan(
            "native data source schema JSON must have top-level type struct".into(),
        ));
    }
    let fields = value
        .get("fields")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            ConnectError::UnsupportedPlan(
                "native data source schema JSON must describe a struct with fields".into(),
            )
        })?;
    let fields = fields
        .iter()
        .map(parse_spark_schema_field)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn schema_fields_to_ddl(
    fields: &datafusion::arrow::datatypes::Fields,
) -> Result<String, ConnectError> {
    fields
        .iter()
        .map(|field| {
            let mut definition = format!(
                "{} {}",
                quote_ddl_identifier(field.name()),
                arrow_type_to_spark_ddl(field.data_type())?
            );
            if !field.is_nullable() {
                definition.push_str(" NOT NULL");
            }
            if let Some(comment) = field_comment(field) {
                definition.push_str(&format!(" COMMENT '{}'", comment.replace('\'', "''")));
            }
            Ok(definition)
        })
        .collect::<Result<Vec<_>, ConnectError>>()
        .map(|definitions| definitions.join(", "))
}

/// Spark's `AMBIGUOUS_REFERENCE` for DataFusion's ambiguous column error,
/// listing the input columns of that name (internal qualifiers hidden).
fn spark_ambiguous_reference(
    error: datafusion::error::DataFusionError,
    schema: &datafusion::common::DFSchema,
) -> ConnectError {
    let field = match error.find_root() {
        datafusion::error::DataFusionError::SchemaError(schema_error, _) => match schema_error.as_ref() {
            datafusion::common::SchemaError::AmbiguousReference { field } => Some(field.name.clone()),
            _ => None,
        },
        _ => None,
    };
    let Some(name) = field else {
        return ConnectError::Sql(error);
    };
    let candidates: Vec<String> = schema
        .iter()
        .filter(|(_, candidate)| candidate.name().eq_ignore_ascii_case(&name))
        .map(|(qualifier, candidate)| match qualifier {
            Some(qualifier) if !qualifier.table().starts_with("__") => {
                format!("`{}`.`{}`", qualifier.table(), candidate.name())
            }
            _ => format!("`{}`", candidate.name()),
        })
        .collect();
    ConnectError::UnsupportedPlan(format!(
        "[AMBIGUOUS_REFERENCE] Reference `{name}` is ambiguous, could be: [{}]. SQLSTATE: 42704",
        candidates.join(", ")
    ))
}

fn quote_ddl_identifier(identifier: &str) -> String {
    if !identifier.is_empty()
        && identifier
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
        && identifier
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_alphabetic() || character == '_')
    {
        identifier.to_owned()
    } else {
        format!("`{}`", identifier.replace('`', "``"))
    }
}

fn arrow_type_to_spark_ddl(data_type: &ArrowDataType) -> Result<String, ConnectError> {
    use ArrowDataType as DataType;
    let ddl = match data_type {
        DataType::Null => "void".to_owned(),
        DataType::Boolean => "boolean".to_owned(),
        DataType::Int8 => "tinyint".to_owned(),
        DataType::Int16 => "smallint".to_owned(),
        DataType::Int32 => "int".to_owned(),
        DataType::Int64 => "bigint".to_owned(),
        DataType::Float32 => "float".to_owned(),
        DataType::Float64 => "double".to_owned(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string".to_owned(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary".to_owned(),
        DataType::Date32 | DataType::Date64 => "date".to_owned(),
        DataType::Timestamp(_, Some(_)) => "timestamp".to_owned(),
        DataType::Timestamp(_, None) => "timestamp_ntz".to_owned(),
        DataType::Decimal128(precision, scale) => format!("decimal({precision},{scale})"),
        DataType::Decimal256(precision, scale) => format!("decimal({precision},{scale})"),
        DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field) => {
            format!("array<{}>", arrow_type_to_spark_ddl(field.data_type())?)
        }
        DataType::FixedSizeList(field, _) => {
            format!("array<{}>", arrow_type_to_spark_ddl(field.data_type())?)
        }
        DataType::Struct(fields) => format!("struct<{}>", schema_fields_to_ddl(fields)?),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "map<{},{}>",
                arrow_type_to_spark_ddl(fields[0].data_type())?,
                arrow_type_to_spark_ddl(fields[1].data_type())?
            ),
            _ => {
                return Err(ConnectError::UnsupportedPlan(
                    "cannot convert malformed Arrow map schema to Spark DDL".into(),
                ));
            }
        },
        DataType::Time32(_) | DataType::Time64(_) => "time".to_owned(),
        other => {
            return Err(ConnectError::UnsupportedPlan(format!(
                "native JSON-to-DDL does not support Arrow type {other:?}"
            )));
        }
    };
    Ok(ddl)
}

fn parse_spark_ddl_field(definition: &str) -> Result<Field, ConnectError> {
    let (name, type_text) = parse_ddl_identifier_and_rest(definition.trim())?;
    let (type_text, comment) = split_ddl_comment(type_text);
    let field = parse_spark_ddl_field_type(name, type_text)?;
    Ok(with_field_comment(field, comment.as_deref()))
}

/// `<type> [NOT NULL] COMMENT '<text>'` → (`<type> [NOT NULL]`, text).
/// Options of a Connect message as `(key, value)` pairs in the order the
/// client sent them (ordered entries) or any order (plain maps).
pub(crate) trait OptionPairs {
    fn pairs(&self) -> Vec<(String, String)>;
}

impl OptionPairs for Vec<proto::OrderedOption> {
    fn pairs(&self) -> Vec<(String, String)> {
        self.iter().map(|o| (o.key.clone(), o.value.clone())).collect()
    }
}

impl OptionPairs for Vec<proto::CatalogOption> {
    fn pairs(&self) -> Vec<(String, String)> {
        self.iter().map(|o| (o.key.clone(), o.value.clone())).collect()
    }
}

impl OptionPairs for HashMap<String, String> {
    fn pairs(&self) -> Vec<(String, String)> {
        let mut pairs = self.iter().map(|(k, v)| (k.clone(), v.clone())).collect::<Vec<_>>();
        pairs.sort();
        pairs
    }
}

/// Options as a map (a later duplicate key wins, as protobuf maps decode).
pub(crate) fn option_map(options: &impl OptionPairs) -> HashMap<String, String> {
    options.pairs().into_iter().collect()
}

/// Options as wire-ordered `WriteOperation` entries.
pub(crate) fn ordered_options(options: &impl OptionPairs) -> Vec<proto::OrderedOption> {
    options
        .pairs()
        .into_iter()
        .map(|(key, value)| proto::OrderedOption { key, value })
        .collect()
}

fn split_ddl_comment(type_text: &str) -> (&str, Option<String>) {
    let trimmed = type_text.trim_end();
    if !trimmed.ends_with('\'') {
        return (type_text, None);
    }
    // The comment literal is the last quoted string; walk it backwards.
    let bytes = trimmed.as_bytes();
    let mut index = bytes.len() - 1;
    loop {
        let Some(open) = trimmed[..index].rfind('\'') else {
            return (type_text, None);
        };
        // `''` inside the literal is an escaped quote: keep walking.
        if open > 0 && bytes[open - 1] == b'\'' {
            index = open - 1;
            continue;
        }
        let head = trimmed[..open].trim_end();
        let Some(type_part) = head
            .len()
            .checked_sub("COMMENT".len())
            .filter(|&at| head[at..].eq_ignore_ascii_case("COMMENT"))
            .filter(|&at| at == 0 || head.as_bytes()[at - 1].is_ascii_whitespace())
            .map(|at| head[..at].trim_end())
        else {
            return (type_text, None);
        };
        let text = trimmed[open + 1..trimmed.len() - 1]
            .replace("''", "'")
            .replace("\\'", "'");
        return (type_part, Some(text));
    }
}

/// Spark keeps a column comment in the field metadata as `comment`.
fn field_comment(field: &Field) -> Option<String> {
    let json = field.metadata().get(CONNECT_METADATA_JSON_KEY)?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    value.get("comment")?.as_str().map(ToOwned::to_owned)
}

fn with_field_comment(field: Field, comment: Option<&str>) -> Field {
    let mut object = field
        .metadata()
        .get(CONNECT_METADATA_JSON_KEY)
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    match comment {
        Some(comment) => {
            object.insert("comment".into(), serde_json::Value::String(comment.to_owned()));
        }
        None => {
            object.remove("comment");
        }
    }
    let mut metadata = field.metadata().clone();
    if object.is_empty() {
        metadata.remove(CONNECT_METADATA_JSON_KEY);
    } else {
        metadata.insert(
            CONNECT_METADATA_JSON_KEY.to_owned(),
            serde_json::Value::Object(object).to_string(),
        );
    }
    field.with_metadata(metadata)
}

fn parse_spark_ddl_field_type(name: String, type_text: &str) -> Result<Field, ConnectError> {
    let upper = type_text.to_ascii_uppercase();
    let nullable = !upper.ends_with(" NOT NULL");
    let type_text = if nullable {
        type_text.trim()
    } else {
        type_text[..type_text.len() - " NOT NULL".len()].trim()
    };
    Ok(Field::new(name, parse_spark_ddl_type(type_text)?, nullable))
}

fn parse_ddl_identifier_and_rest(input: &str) -> Result<(String, &str), ConnectError> {
    let Some(first) = input.chars().next() else {
        return Err(ConnectError::UnsupportedPlan(
            "empty field in DDL schema".into(),
        ));
    };
    if first == '`' || first == '"' {
        let mut name = String::new();
        let mut chars = input[1..].char_indices().peekable();
        while let Some((offset, character)) = chars.next() {
            if character == first {
                if chars.peek().is_some_and(|(_, next)| *next == first) {
                    chars.next();
                    name.push(first);
                    continue;
                }
                let end = 1 + offset + character.len_utf8();
                let rest = input[end..].trim_start();
                if rest.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "DDL schema field has no data type".into(),
                    ));
                }
                return Ok((name, rest));
            }
            name.push(character);
        }
        return Err(ConnectError::UnsupportedPlan(
            "unterminated quoted field name in DDL schema".into(),
        ));
    }
    let split = input
        .find(char::is_whitespace)
        .ok_or_else(|| ConnectError::UnsupportedPlan("DDL schema field has no data type".into()))?;
    Ok((input[..split].to_owned(), input[split..].trim_start()))
}

fn parse_spark_ddl_type(type_text: &str) -> Result<ArrowDataType, ConnectError> {
    let type_text = type_text.trim();
    let lower = type_text.to_ascii_lowercase();
    if let Some(inner) = strip_type_arguments(type_text, "array") {
        let element_type = parse_spark_ddl_type(inner)?;
        return Ok(ArrowDataType::List(Arc::new(Field::new(
            "element",
            element_type,
            true,
        ))));
    }
    if let Some(inner) = strip_type_arguments(type_text, "map") {
        let parts = split_top_level(inner, ',')?;
        if parts.len() != 2 {
            return Err(ConnectError::UnsupportedPlan(
                "DDL map type requires key and value types".into(),
            ));
        }
        let entries = ArrowDataType::Struct(
            vec![
                Arc::new(Field::new("key", parse_spark_ddl_type(parts[0])?, false)),
                Arc::new(Field::new("value", parse_spark_ddl_type(parts[1])?, true)),
            ]
            .into(),
        );
        return Ok(ArrowDataType::Map(
            Arc::new(Field::new("entries", entries, false)),
            false,
        ));
    }
    if let Some(inner) = strip_type_arguments(type_text, "struct") {
        let fields = split_top_level(inner, ',')?
            .iter()
            .map(|field| {
                // Spark aceita `a:int` e `a int`.
                let Some(_) = find_top_level_delimiter(field, ':') else {
                    let (name, rest) = parse_ddl_identifier_and_rest(field.trim())?;
                    return Ok(Arc::new(Field::new(
                        name,
                        parse_spark_ddl_type(rest.trim())?,
                        true,
                    )));
                };
                let colon = find_top_level_delimiter(field, ':').ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "invalid nested struct field in DDL type: {field}"
                    ))
                })?;
                let nested_definition =
                    format!("{} {}", field[..colon].trim(), &field[colon + 1..]);
                let (name, trailing) = parse_ddl_identifier_and_rest(&nested_definition)?;
                if !trailing
                    .trim()
                    .eq_ignore_ascii_case(field[colon + 1..].trim())
                {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "invalid nested struct field in DDL type: {field}"
                    )));
                }
                let field_type = parse_spark_ddl_type(field[colon + 1..].trim())?;
                Ok(Arc::new(Field::new(name, field_type, true)))
            })
            .collect::<Result<Vec<_>, ConnectError>>()?;
        return Ok(ArrowDataType::Struct(fields.into()));
    }
    if lower == "decimal" || lower == "numeric" {
        return Ok(ArrowDataType::Decimal128(10, 0));
    }
    // Bare struct field list form sent by Connect clients for UDTF
    // return types: `a: int, b: string` (no `struct<...>` wrapper).
    if find_top_level_delimiter(type_text, ':').is_some() {
        let fields = split_top_level(type_text, ',')?
            .iter()
            .map(|field| {
                let colon = find_top_level_delimiter(field, ':').ok_or_else(|| {
                    ConnectError::UnsupportedPlan(format!(
                        "invalid struct field in DDL type: {field}"
                    ))
                })?;
                let name = field[..colon].trim().trim_matches('`').trim_matches('"');
                Ok(Arc::new(Field::new(
                    name,
                    parse_spark_ddl_type(field[colon + 1..].trim())?,
                    true,
                )))
            })
            .collect::<Result<Vec<_>, ConnectError>>()?;
        return Ok(ArrowDataType::Struct(fields.into()));
    }
    parse_spark_json_type(&serde_json::Value::String(lower))
}

fn strip_type_arguments<'a>(type_text: &'a str, name: &str) -> Option<&'a str> {
    let type_text = type_text.trim();
    let (prefix, suffix) = type_text.split_at_checked(name.len())?;
    if !prefix.eq_ignore_ascii_case(name) {
        return None;
    }
    suffix.trim().strip_prefix('<')?.strip_suffix('>')
}

fn split_top_level(input: &str, delimiter: char) -> Result<Vec<&str>, ConnectError> {
    let mut segments = Vec::new();
    let mut start = 0;
    let mut depth = 0i32;
    let mut quote = None;
    let mut chars = input.char_indices().peekable();
    while let Some((index, character)) = chars.next() {
        if let Some(active_quote) = quote {
            if character == active_quote {
                if chars.peek().is_some_and(|(_, next)| *next == active_quote) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }
        match character {
            '`' | '"' | '\'' => quote = Some(character),
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            _ if character == delimiter && depth == 0 => {
                let segment = input[start..index].trim();
                if segment.is_empty() {
                    return Err(ConnectError::UnsupportedPlan(
                        "empty field in DDL schema".into(),
                    ));
                }
                segments.push(segment);
                start = index + character.len_utf8();
            }
            _ => {}
        }
        if depth < 0 {
            return Err(ConnectError::UnsupportedPlan(
                "unbalanced brackets in DDL schema".into(),
            ));
        }
    }
    if quote.is_some() || depth != 0 {
        return Err(ConnectError::UnsupportedPlan(
            "unbalanced quotes or brackets in DDL schema".into(),
        ));
    }
    let segment = input[start..].trim();
    if !segment.is_empty() {
        segments.push(segment);
    } else if !input.trim().is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "empty field in DDL schema".into(),
        ));
    }
    Ok(segments)
}

fn find_top_level_delimiter(input: &str, delimiter: char) -> Option<usize> {
    let mut depth = 0i32;
    let mut quote = None;
    let mut chars = input.char_indices().peekable();
    while let Some((index, character)) = chars.next() {
        if let Some(active_quote) = quote {
            if character == active_quote {
                if chars.peek().is_some_and(|(_, next)| *next == active_quote) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
            continue;
        }
        match character {
            '`' | '"' | '\'' => quote = Some(character),
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            _ if character == delimiter && depth == 0 => return Some(index),
            _ => {}
        }
    }
    None
}

fn parse_spark_schema_field(field: &serde_json::Value) -> Result<Field, ConnectError> {
    let name = field
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ConnectError::UnsupportedPlan("schema field has no name".into()))?;
    let data_type = field
        .get("type")
        .ok_or_else(|| ConnectError::UnsupportedPlan(format!("schema field {name} has no type")))?;
    let nullable = field
        .get("nullable")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true);
    let metadata = field.get("metadata").map(|metadata| metadata.to_string());
    let arrow_metadata = connect_metadata_to_arrow(metadata.as_deref())?;
    Ok(Field::new(name, parse_spark_json_type(data_type)?, nullable).with_metadata(arrow_metadata))
}

fn parse_spark_json_type(value: &serde_json::Value) -> Result<ArrowDataType, ConnectError> {
    use ArrowDataType as DataType;
    if let Some(type_name) = value.as_str() {
        let lower = type_name.to_ascii_lowercase();
        return match lower.as_str() {
            "null" | "void" => Ok(DataType::Null),
            "boolean" => Ok(DataType::Boolean),
            "byte" | "tinyint" => Ok(DataType::Int8),
            "short" | "smallint" => Ok(DataType::Int16),
            "integer" | "int" => Ok(DataType::Int32),
            "long" | "bigint" => Ok(DataType::Int64),
            "float" => Ok(DataType::Float32),
            "double" => Ok(DataType::Float64),
            "string" => Ok(DataType::Utf8),
            "binary" => Ok(DataType::Binary),
            "date" => Ok(DataType::Date32),
            "timestamp" | "timestamp_ltz" => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            "timestamp_ntz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
            "time" => Ok(DataType::Time64(TimeUnit::Microsecond)),
            "calendarinterval" | "interval" => Ok(DataType::Interval(IntervalUnit::MonthDayNano)),
            _ if lower.starts_with("char(") || lower.starts_with("varchar(") => Ok(DataType::Utf8),
            _ if lower.starts_with("decimal(") => parse_decimal_type(&lower),
            _ => Err(ConnectError::UnsupportedPlan(format!(
                "native data source schema type {type_name} is not supported"
            ))),
        };
    }

    match value.get("type").and_then(serde_json::Value::as_str) {
        Some("struct") => {
            let fields = value
                .get("fields")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("nested struct schema has no fields".into())
                })?
                .iter()
                .map(parse_spark_schema_field)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(DataType::Struct(fields.into()))
        }
        Some("array") => {
            let element_type = value.get("elementType").ok_or_else(|| {
                ConnectError::UnsupportedPlan("array schema has no elementType".into())
            })?;
            let contains_null = value
                .get("containsNull")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(true);
            Ok(DataType::List(Arc::new(Field::new(
                "element",
                parse_spark_json_type(element_type)?,
                contains_null,
            ))))
        }
        Some("map") => {
            let key_type = value
                .get("keyType")
                .ok_or_else(|| ConnectError::UnsupportedPlan("map schema has no keyType".into()))?;
            let value_type = value.get("valueType").ok_or_else(|| {
                ConnectError::UnsupportedPlan("map schema has no valueType".into())
            })?;
            let value_nullable = value
                .get("valueContainsNull")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(true);
            let entries = DataType::Struct(
                vec![
                    Arc::new(Field::new("key", parse_spark_json_type(key_type)?, false)),
                    Arc::new(Field::new(
                        "value",
                        parse_spark_json_type(value_type)?,
                        value_nullable,
                    )),
                ]
                .into(),
            );
            Ok(DataType::Map(
                Arc::new(Field::new("entries", entries, false)),
                false,
            ))
        }
        Some(type_name) => Err(ConnectError::UnsupportedPlan(format!(
            "native data source schema type {type_name} is not supported"
        ))),
        None => Err(ConnectError::UnsupportedPlan(
            "native data source schema type must be a name or a complex type object".into(),
        )),
    }
}

fn parse_decimal_type(type_name: &str) -> Result<ArrowDataType, ConnectError> {
    let parameters = type_name
        .strip_prefix("decimal(")
        .and_then(|value| value.strip_suffix(')'))
        .ok_or_else(|| ConnectError::UnsupportedPlan("invalid decimal schema type".into()))?;
    let (precision, scale) = parameters.split_once(',').ok_or_else(|| {
        ConnectError::UnsupportedPlan("decimal schema type requires precision and scale".into())
    })?;
    let precision = precision
        .trim()
        .parse::<u8>()
        .map_err(|_| ConnectError::UnsupportedPlan("invalid decimal precision in schema".into()))?;
    let scale = scale
        .trim()
        .parse::<i8>()
        .map_err(|_| ConnectError::UnsupportedPlan("invalid decimal scale in schema".into()))?;
    Ok(ArrowDataType::Decimal128(precision, scale))
}

fn sample_arrow_batches(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    partitions: Vec<Vec<RecordBatch>>,
    sample: &proto::Sample,
) -> Result<Vec<Vec<RecordBatch>>, ConnectError> {
    let lower = sample.lower_bound;
    let upper = sample.upper_bound;
    let with_replacement = sample.with_replacement.unwrap_or(false);
    if !lower.is_finite() || !upper.is_finite() || lower < 0.0 || lower > upper {
        return Err(ConnectError::UnsupportedPlan(
            "Sample bounds must be finite, non-negative, and ordered".into(),
        ));
    }
    if with_replacement {
        if lower != 0.0 {
            return Err(ConnectError::UnsupportedPlan(
                "sampling with replacement requires a zero lower bound".into(),
            ));
        }
    } else if upper > 1.0 {
        return Err(ConnectError::UnsupportedPlan(
            "sampling without replacement requires an upper bound at most one".into(),
        ));
    }

    let seed = sample.seed.unwrap_or_else(|| rand::random::<i64>());
    let mut java_rng = JavaRandom::new(seed);
    let mut output = Vec::with_capacity(partitions.len());
    for (partition_index, batches) in partitions.into_iter().enumerate() {
        // Spark SQL SampleExec seeds BernoulliCellSampler with seed + partition
        // index. With replacement it uses PartitionwiseSampledRDD, which assigns
        // per-partition seeds from java.util.Random(seed).
        let partition_seed = if with_replacement {
            java_rng.next_long()
        } else {
            seed.wrapping_add(partition_index as i64)
        };
        let mut rng = SparkXorShiftRandom::new(partition_seed);
        let fraction = upper - lower;
        let mut poisson_gap = (with_replacement && fraction > 0.0 && fraction <= 0.4)
            .then(|| GapSamplingReplacement::new(fraction, &mut rng));
        // Above the gap fraction Spark's PoissonSampler draws from
        // commons-math's PoissonDistribution, reseeded per partition.
        let mut poisson = (with_replacement && poisson_gap.is_none())
            .then(|| commons_poisson::Poisson::new(fraction, partition_seed))
            .flatten();
        let mut output_partition = Vec::with_capacity(batches.len());
        for batch in batches {
            let mut indices = Vec::new();
            for row in 0..batch.num_rows() {
                let copies = if with_replacement {
                    if let Some(gap) = poisson_gap.as_mut() {
                        gap.sample(&mut rng)?
                    } else if let Some(poisson) = poisson.as_mut() {
                        poisson.sample()
                    } else if fraction <= 0.0 {
                        0
                    } else {
                        poisson_sample_count(&mut rng, fraction)?
                    }
                } else if fraction <= 0.0 {
                    0
                } else {
                    let value = rng.next_double();
                    usize::from(value >= lower && value < upper)
                };
                if copies == 0 {
                    continue;
                }
                let index = u32::try_from(row).map_err(|_| {
                    ConnectError::UnsupportedPlan("sample batch exceeds Arrow index range".into())
                })?;
                indices.try_reserve(copies).map_err(|error| {
                    ConnectError::UnsupportedPlan(format!("cannot allocate sampled rows: {error}"))
                })?;
                indices.extend(std::iter::repeat_n(index, copies));
            }
            let take_indices = UInt32Array::from(indices);
            let columns = batch
                .columns()
                .iter()
                .map(|column| {
                    datafusion::arrow::compute::take(column.as_ref(), &take_indices, None)
                        .map_err(ConnectError::Arrow)
                })
                .collect::<Result<Vec<_>, _>>()?;
            output_partition.push(RecordBatch::try_new(Arc::clone(schema), columns)?);
        }
        output.push(output_partition);
    }
    Ok(output)
}

fn poisson_sample_count(
    rng: &mut SparkXorShiftRandom,
    mut lambda: f64,
) -> Result<usize, ConnectError> {
    if lambda > u32::MAX as f64 {
        return Err(ConnectError::UnsupportedPlan(
            "replacement fraction exceeds the local Arrow row index range".into(),
        ));
    }
    let mut total = 0usize;
    while lambda > 0.0 {
        // Independent Poisson variables add, which keeps Knuth's exact sampler stable
        // when a caller requests a large replacement fraction.
        let rate = lambda.min(20.0);
        let stop = (-rate).exp();
        let mut product = 1.0;
        let mut count = 0usize;
        loop {
            product *= rng.next_double();
            if product <= stop {
                break;
            }
            count = count.checked_add(1).ok_or_else(|| {
                ConnectError::UnsupportedPlan("Poisson sample count overflowed".into())
            })?;
        }
        total = total.checked_add(count).ok_or_else(|| {
            ConnectError::UnsupportedPlan("Poisson sample count overflowed".into())
        })?;
        lambda -= rate;
    }
    Ok(total)
}

struct JavaRandom {
    seed: u64,
}

impl JavaRandom {
    fn new(seed: i64) -> Self {
        Self {
            seed: ((seed as u64) ^ 0x5deece66d) & ((1u64 << 48) - 1),
        }
    }

    fn next(&mut self, bits: u32) -> u32 {
        self.seed = self.seed.wrapping_mul(0x5deece66d).wrapping_add(0xb) & ((1u64 << 48) - 1);
        (self.seed >> (48 - bits)) as u32
    }

    fn next_long(&mut self) -> i64 {
        ((self.next(32) as i32 as i64) << 32).wrapping_add(self.next(32) as i32 as i64)
    }
}

struct SparkXorShiftRandom {
    seed: u64,
}

impl SparkXorShiftRandom {
    fn new(seed: i64) -> Self {
        Self {
            seed: spark_hash_seed(seed),
        }
    }

    fn next(&mut self, bits: u32) -> u32 {
        let mut next_seed = self.seed ^ self.seed.wrapping_shl(21);
        next_seed ^= next_seed >> 35;
        next_seed ^= next_seed.wrapping_shl(4);
        self.seed = next_seed;
        (next_seed & ((1u64 << bits) - 1)) as u32
    }

    /// `java.util.Random.nextInt(bound)`.
    fn next_int(&mut self, bound: i32) -> i32 {
        if bound & bound.wrapping_neg() == bound {
            return ((i64::from(bound) * i64::from(self.next(31))) >> 31) as i32;
        }
        loop {
            let bits = self.next(31) as i32;
            let value = bits % bound;
            if bits.wrapping_sub(value).wrapping_add(bound - 1) >= 0 {
                return value;
            }
        }
    }

    fn next_double(&mut self) -> f64 {
        let high = u64::from(self.next(26));
        let low = u64::from(self.next(27));
        ((high << 27) + low) as f64 / (1u64 << 53) as f64
    }
}

/// `UnsafeRow.hashCode` (Murmur3 seed 42 over the row's bytes) per row, for
/// the column types whose UnsafeRow layout is modelled; `None` otherwise.
fn spark_unsafe_row_hashes(batch: &RecordBatch) -> Option<Vec<i32>> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::{
        DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
        Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    };
    let fields = batch.num_columns();
    let bitset = fields.div_ceil(64) * 8;
    for column in batch.columns() {
        match column.data_type() {
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::Timestamp(TimeUnit::Microsecond, _)
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary => {}
            DataType::Decimal128(precision, _) if *precision <= 18 => {}
            _ => return None,
        }
    }
    let mut hashes = Vec::with_capacity(batch.num_rows());
    let mut row_bytes = Vec::new();
    for row in 0..batch.num_rows() {
        row_bytes.clear();
        row_bytes.resize(bitset + 8 * fields, 0);
        for (index, column) in batch.columns().iter().enumerate() {
            if column.is_null(row) {
                row_bytes[index / 8] |= 1 << (index % 8);
                continue;
            }
            let slot = bitset + 8 * index;
            let fixed: Option<[u8; 8]> = match column.data_type() {
                DataType::Boolean => Some((column.as_boolean().value(row) as i64).to_le_bytes()),
                DataType::Int8 => Some((column.as_primitive::<Int8Type>().value(row) as u8 as u64).to_le_bytes()),
                DataType::Int16 => Some((column.as_primitive::<Int16Type>().value(row) as u16 as u64).to_le_bytes()),
                DataType::Int32 => Some((column.as_primitive::<Int32Type>().value(row) as u32 as u64).to_le_bytes()),
                DataType::Date32 => Some((column.as_primitive::<Date32Type>().value(row) as u32 as u64).to_le_bytes()),
                DataType::Int64 => Some(column.as_primitive::<Int64Type>().value(row).to_le_bytes()),
                DataType::Timestamp(..) => Some(
                    column.as_primitive::<TimestampMicrosecondType>().value(row).to_le_bytes(),
                ),
                DataType::Float32 => {
                    let value = column.as_primitive::<Float32Type>().value(row);
                    let bits = if value.is_nan() { 0x7fc0_0000 } else { value.to_bits() };
                    Some(u64::from(bits).to_le_bytes())
                }
                DataType::Float64 => {
                    let value = column.as_primitive::<Float64Type>().value(row);
                    let bits = if value.is_nan() { 0x7ff8_0000_0000_0000 } else { value.to_bits() };
                    Some(bits.to_le_bytes())
                }
                DataType::Decimal128(..) => Some(
                    (column.as_primitive::<Decimal128Type>().value(row) as i64).to_le_bytes(),
                ),
                _ => None,
            };
            let bytes: &[u8] = match fixed {
                Some(value) => {
                    row_bytes[slot..slot + 8].copy_from_slice(&value);
                    continue;
                }
                None => match column.data_type() {
                    DataType::Utf8 => column.as_string::<i32>().value(row).as_bytes(),
                    DataType::LargeUtf8 => column.as_string::<i64>().value(row).as_bytes(),
                    DataType::Utf8View => column.as_string_view().value(row).as_bytes(),
                    DataType::Binary => column.as_binary::<i32>().value(row),
                    _ => return None,
                },
            };
            // Variable-length: (offset << 32 | size) in the slot, the bytes
            // appended word-aligned.
            let offset = row_bytes.len() as u64;
            let pointer = (offset << 32) | bytes.len() as u64;
            row_bytes[slot..slot + 8].copy_from_slice(&pointer.to_le_bytes());
            row_bytes.extend_from_slice(bytes);
            row_bytes.resize(row_bytes.len().div_ceil(8) * 8, 0);
        }
        hashes.push(spark_murmur3_bytes(&row_bytes, 42));
    }
    Some(hashes)
}

fn spark_hash_seed(seed: i64) -> u64 {
    let bytes = seed.to_be_bytes();
    let low = scala_bytes_hash(&bytes, 0x3c074a61);
    let high = scala_bytes_hash(&bytes, low);
    (u64::from(high as u32) << 32) | u64::from(low as u32)
}

fn scala_bytes_hash(bytes: &[u8], seed: i32) -> i32 {
    let mut hash = seed;
    let mut offset = 0usize;
    while offset + 4 <= bytes.len() {
        let block = i32::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
        ]);
        hash = scala_mix(hash, block);
        offset += 4;
    }
    let remaining = &bytes[offset..];
    if !remaining.is_empty() {
        let mut tail = i32::from(remaining[0]);
        if remaining.len() >= 2 {
            tail ^= i32::from(remaining[1]) << 8;
        }
        if remaining.len() == 3 {
            tail ^= i32::from(remaining[2]) << 16;
        }
        hash = scala_mix_last(hash, tail);
    }
    scala_finalize_hash(hash, bytes.len() as i32)
}

fn scala_mix(hash: i32, data: i32) -> i32 {
    let mixed = data
        .wrapping_mul(0xcc9e2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    (hash ^ mixed)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe6546b64_u32 as i32)
}

fn scala_mix_last(hash: i32, data: i32) -> i32 {
    let mixed = data
        .wrapping_mul(0xcc9e2d51_u32 as i32)
        .rotate_left(15)
        .wrapping_mul(0x1b873593);
    hash ^ mixed
}

fn scala_finalize_hash(hash: i32, length: i32) -> i32 {
    let mut value = hash ^ length;
    value ^= (value as u32 >> 16) as i32;
    value = value.wrapping_mul(0x85ebca6b_u32 as i32);
    value ^= (value as u32 >> 13) as i32;
    value = value.wrapping_mul(0xc2b2ae35_u32 as i32);
    value ^ (value as u32 >> 16) as i32
}

struct GapSamplingReplacement {
    fraction: f64,
    count_for_dropping: usize,
}

impl GapSamplingReplacement {
    fn new(fraction: f64, rng: &mut SparkXorShiftRandom) -> Self {
        let mut sampling = Self {
            fraction,
            count_for_dropping: 0,
        };
        sampling.advance(rng);
        sampling
    }

    fn sample(&mut self, rng: &mut SparkXorShiftRandom) -> Result<usize, ConnectError> {
        if self.count_for_dropping > 0 {
            self.count_for_dropping -= 1;
            Ok(0)
        } else {
            let count = self.poisson_at_least_one(rng)?;
            self.advance(rng);
            Ok(count)
        }
    }

    fn poisson_at_least_one(&self, rng: &mut SparkXorShiftRandom) -> Result<usize, ConnectError> {
        let zero_probability = (-self.fraction).exp();
        let mut product = zero_probability + (1.0 - zero_probability) * rng.next_double();
        let mut count = 1usize;
        product *= rng.next_double();
        while product > zero_probability {
            count = count.checked_add(1).ok_or_else(|| {
                ConnectError::UnsupportedPlan("Poisson sample count overflowed".into())
            })?;
            product *= rng.next_double();
        }
        Ok(count)
    }

    fn advance(&mut self, rng: &mut SparkXorShiftRandom) {
        let epsilon = 5e-11;
        let value = rng.next_double().max(epsilon);
        self.count_for_dropping = (value.ln() / -self.fraction).floor() as usize;
    }
}

fn connect_data_type(data_type: &proto::DataType) -> Result<ArrowDataType, ConnectError> {
    use proto::data_type::Kind;
    match data_type.kind.as_ref() {
        Some(Kind::Null(_)) => Ok(ArrowDataType::Null),
        Some(Kind::Binary(_)) => Ok(ArrowDataType::Binary),
        Some(Kind::Boolean(_)) => Ok(ArrowDataType::Boolean),
        Some(Kind::Byte(_)) => Ok(ArrowDataType::Int8),
        Some(Kind::Short(_)) => Ok(ArrowDataType::Int16),
        Some(Kind::Integer(_)) => Ok(ArrowDataType::Int32),
        Some(Kind::Long(_)) => Ok(ArrowDataType::Int64),
        Some(Kind::Float(_)) => Ok(ArrowDataType::Float32),
        Some(Kind::Double(_)) => Ok(ArrowDataType::Float64),
        Some(Kind::Decimal(decimal)) => {
            let precision = decimal.precision.unwrap_or(38);
            let scale = decimal.scale.unwrap_or(18);
            Ok(ArrowDataType::Decimal128(
                u8::try_from(precision).map_err(|_| {
                    ConnectError::UnsupportedPlan("decimal precision is outside Arrow range".into())
                })?,
                i8::try_from(scale).map_err(|_| {
                    ConnectError::UnsupportedPlan("decimal scale is outside Arrow range".into())
                })?,
            ))
        }
        Some(Kind::String(_) | Kind::Char(_) | Kind::VarChar(_)) => Ok(ArrowDataType::Utf8),
        Some(Kind::Date(_)) => Ok(ArrowDataType::Date32),
        Some(Kind::Timestamp(_)) => Ok(ArrowDataType::Timestamp(
            TimeUnit::Microsecond,
            Some("UTC".into()),
        )),
        Some(Kind::TimestampNtz(_)) => Ok(ArrowDataType::Timestamp(TimeUnit::Microsecond, None)),
        Some(Kind::TimestampNtzNanos(_)) => {
            Ok(ArrowDataType::Timestamp(TimeUnit::Nanosecond, None))
        }
        Some(Kind::TimestampLtzNanos(_)) => Ok(ArrowDataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        )),
        Some(Kind::Time(time)) => {
            let precision = time.precision.unwrap_or(6);
            if !(0..=9).contains(&precision) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "TIME precision must be between 0 and 9, received {precision}"
                )));
            }
            Ok(ArrowDataType::Time64(match precision {
                0 => TimeUnit::Second,
                1..=3 => TimeUnit::Millisecond,
                4..=6 => TimeUnit::Microsecond,
                _ => TimeUnit::Nanosecond,
            }))
        }
        Some(Kind::CalendarInterval(_)) => Ok(ArrowDataType::Interval(IntervalUnit::MonthDayNano)),
        Some(Kind::YearMonthInterval(_)) => Ok(ArrowDataType::Interval(IntervalUnit::YearMonth)),
        Some(Kind::DayTimeInterval(_)) => Ok(ArrowDataType::Interval(IntervalUnit::DayTime)),
        Some(Kind::Array(array)) => {
            let element = array.element_type.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("Array type has no element type".into())
            })?;
            Ok(ArrowDataType::List(Arc::new(Field::new(
                "item",
                connect_data_type(element)?,
                array.contains_null,
            ))))
        }
        Some(Kind::Struct(structure)) => Ok(ArrowDataType::Struct(
            structure
                .fields
                .iter()
                .map(|field| {
                    let data_type = field.data_type.as_ref().ok_or_else(|| {
                        ConnectError::UnsupportedPlan(format!(
                            "Struct field {} has no data type",
                            field.name
                        ))
                    })?;
                    let metadata = connect_metadata_to_arrow(field.metadata.as_deref())?;
                    Ok(
                        Field::new(&field.name, connect_data_type(data_type)?, field.nullable)
                            .with_metadata(metadata),
                    )
                })
                .collect::<Result<Vec<_>, ConnectError>>()?
                .into(),
        )),
        Some(Kind::Map(map)) => {
            let key = map
                .key_type
                .as_deref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("Map type has no key type".into()))?;
            let value = map.value_type.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("Map type has no value type".into())
            })?;
            let entries = Field::new(
                "entries",
                ArrowDataType::Struct(
                    vec![
                        Field::new("key", connect_data_type(key)?, false),
                        Field::new("value", connect_data_type(value)?, map.value_contains_null),
                    ]
                    .into(),
                ),
                false,
            );
            Ok(ArrowDataType::Map(Arc::new(entries), false))
        }
        Some(Kind::Udt(udt)) => match udt.sql_type.as_deref() {
            Some(sql_type) => connect_data_type(sql_type),
            None => Err(ConnectError::UnsupportedPlan(
                "UDT without SQL storage type is not supported".into(),
            )),
        },
        Some(Kind::Unparsed(unparsed)) => {
            // Clients may send a whole DDL struct definition as an
            // unparsed type string (e.g. transformWithState output schema
            // given as DDL); multi-field DDL parses as a struct schema.
            let definitions = split_top_level(&unparsed.data_type_string, ',')?;
            if definitions.len() > 1 {
                let schema = parse_spark_schema(&unparsed.data_type_string)?;
                Ok(ArrowDataType::Struct(schema.fields().clone().into()))
            } else {
                // `x int` (one field) is a struct too, as DataType.fromDDL.
                parse_spark_ddl_type(&unparsed.data_type_string).or_else(|type_error| {
                    parse_spark_schema(&unparsed.data_type_string)
                        .map(|schema| ArrowDataType::Struct(schema.fields().clone()))
                        .map_err(|_| type_error)
                })
            }
        }
        Some(Kind::Variant(_)) => Ok(engine_sql::variant_type()),
        Some(Kind::Geometry(_) | Kind::Geography(_)) | None => Err(ConnectError::UnsupportedPlan(
            "this Spark Connect data type has no native Arrow mapping yet".into(),
        )),
    }
}

fn encode_batches(
    schema: &datafusion::arrow::datatypes::Schema,
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> Result<Vec<u8>, ConnectError> {
    // Spark's output names (duplicate column names restored).
    let schema = engine_sql::spark_output_schema(&Arc::new(schema.clone()));
    let batches = batches
        .iter()
        .map(|batch| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                batch.columns().to_vec(),
                &datafusion::arrow::record_batch::RecordBatchOptions::new()
                    .with_row_count(Some(batch.num_rows())),
            )
            .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (schema, batches) = client_safe_batches(schema.as_ref(), &batches)?;
    let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref())?;
    for batch in &batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(writer.into_inner()?)
}

/// Spark Connect clients (PySpark `from_arrow_schema`) cannot convert
/// `string_view`/`binary_view` Arrow types: Spark's own server sends
/// plain utf8/binary. Convert view (and large) string/binary columns to
/// their plain counterparts recursively before encoding responses and
/// LocalRelations crossing to clients.
fn client_safe_batches(
    schema: &datafusion::arrow::datatypes::Schema,
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> Result<(SchemaRef, Vec<RecordBatch>), ConnectError> {
    fn normalize(dt: &ArrowDataType) -> ArrowDataType {
        match dt {
            ArrowDataType::Utf8View | ArrowDataType::LargeUtf8 => ArrowDataType::Utf8,
            ArrowDataType::BinaryView | ArrowDataType::LargeBinary => ArrowDataType::Binary,
            // Spark has no unsigned types: `regr_count` & co. are BIGINT.
            ArrowDataType::UInt8 => ArrowDataType::Int16,
            ArrowDataType::UInt16 => ArrowDataType::Int32,
            ArrowDataType::UInt32 | ArrowDataType::UInt64 => ArrowDataType::Int64,
            // Day-time intervals reach clients as Spark's DayTimeIntervalType.
            ArrowDataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano) => {
                ArrowDataType::Duration(datafusion::arrow::datatypes::TimeUnit::Microsecond)
            }
            ArrowDataType::Struct(fields) => ArrowDataType::Struct(
                fields
                    .iter()
                    .map(|field| {
                        (**field)
                            .clone()
                            .with_data_type(normalize(field.data_type()))
                    })
                    .collect::<Vec<_>>()
                    .into(),
            ),
            ArrowDataType::List(item) => ArrowDataType::List(std::sync::Arc::new(
                (**item).clone().with_data_type(normalize(item.data_type())),
            )),
            ArrowDataType::LargeList(item) => ArrowDataType::LargeList(std::sync::Arc::new(
                (**item).clone().with_data_type(normalize(item.data_type())),
            )),
            ArrowDataType::FixedSizeList(item, size) => ArrowDataType::FixedSizeList(
                std::sync::Arc::new((**item).clone().with_data_type(normalize(item.data_type()))),
                *size,
            ),
            ArrowDataType::Dictionary(index, value) => {
                ArrowDataType::Dictionary(index.clone(), Box::new(normalize(value)))
            }
            ArrowDataType::Map(entries, sorted) => ArrowDataType::Map(
                std::sync::Arc::new((**entries).clone().with_data_type(normalize(entries.data_type()))),
                *sorted,
            ),
            other => other.clone(),
        }
    }
    // Intervals with months: a year-month value cannot be collected (Spark's
    // NOT_IMPLEMENTED); a calendar interval stays MonthDayNano, which the
    // client refuses exactly as with Spark.
    let mut calendar = std::collections::HashSet::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if !matches!(
            field.data_type(),
            ArrowDataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)
        ) {
            continue;
        }
        let values = batches.iter().flat_map(|batch| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::IntervalMonthDayNanoArray>()
                .map(|a| a.iter().flatten().collect::<Vec<_>>())
                .unwrap_or_default()
        });
        let (mut months, mut rest) = (false, false);
        for value in values {
            months |= value.months != 0;
            rest |= value.days != 0 || value.nanoseconds != 0;
        }
        // A year-month typed value (Spark YEAR/MONTH intervals) versus a
        // calendar interval from make_interval and friends.
        let year_month = field
            .metadata()
            .get(engine_sql::SPARK_INTERVAL_TYPE_METADATA)
            .is_some_and(|kind| kind.starts_with("year") || kind == "month");
        let _ = rest;
        if year_month {
            return Err(ConnectError::UnsupportedPlan(
                "[NOT_IMPLEMENTED] Collecting a year-month interval value in Spark Connect is not implemented.".into(),
            ));
        }
        if months {
            calendar.insert(index);
        }
    }
    let safe_schema: SchemaRef = std::sync::Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                if calendar.contains(&index) {
                    return (**field).clone();
                }
                (**field)
                    .clone()
                    .with_data_type(normalize(field.data_type()))
            })
            .collect::<Vec<_>>(),
    ));
    if safe_schema.as_ref() == schema
        && batches
            .iter()
            .all(|batch| batch.schema().as_ref() == schema)
    {
        return Ok((std::sync::Arc::new(schema.clone()), batches.to_vec()));
    }
    let mut converted = Vec::with_capacity(batches.len());
    for batch in batches {
        let columns = safe_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let column = batch.column(index);
                if column.data_type() == field.data_type() {
                    Ok(column.clone())
                } else if let Some(intervals) = column.as_any().downcast_ref::<
                    datafusion::arrow::array::IntervalMonthDayNanoArray,
                >() {
                    let mut micros = Vec::with_capacity(intervals.len());
                    for value in intervals.iter() {
                        micros.push(match value {
                            None => None,
                            Some(value) => Some(
                                i64::from(value.days) * 86_400_000_000 + value.nanoseconds / 1_000,
                            ),
                        });
                    }
                    Ok(Arc::new(datafusion::arrow::array::DurationMicrosecondArray::from(micros))
                        as datafusion::arrow::array::ArrayRef)
                } else {
                    datafusion::arrow::compute::cast(column, field.data_type())
                        .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))
                }
            })
            .collect::<Result<Vec<_>, ConnectError>>()?;
        converted.push(
            RecordBatch::try_new(safe_schema.clone(), columns)
                .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?,
        );
    }
    Ok((safe_schema, converted))
}

fn connect_sort_order(
    order: &proto::expression::SortOrder,
    session: &NativeSession,
) -> Result<engine_sql::SortExpr, ConnectError> {
    let expression = order
        .child
        .as_ref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("SortOrder has no expression".into()))?;
    let ascending = order.direction != 2;
    let nulls_first = match order.null_ordering {
        1 => true,
        2 => false,
        _ => ascending,
    };
    Ok(connect_expression(expression, session)?.sort(ascending, nulls_first))
}

fn range_keys_equal_at(
    batches: &[RecordBatch],
    batch_starts: &[usize],
    key_columns: &[usize],
    left_row: usize,
    right_row: usize,
) -> Result<bool, ConnectError> {
    let left = range_key_at(batches, batch_starts, key_columns, left_row)?;
    let right = range_key_at(batches, batch_starts, key_columns, right_row)?;
    Ok(left
        .iter()
        .zip(&right)
        .all(|(left, right)| match (left, right) {
            (ScalarValue::Float16(Some(left)), ScalarValue::Float16(Some(right)))
                if left.is_nan() && right.is_nan() =>
            {
                true
            }
            (ScalarValue::Float32(Some(left)), ScalarValue::Float32(Some(right)))
                if left.is_nan() && right.is_nan() =>
            {
                true
            }
            (ScalarValue::Float64(Some(left)), ScalarValue::Float64(Some(right)))
                if left.is_nan() && right.is_nan() =>
            {
                true
            }
            _ => left == right,
        }))
}

/// Hash Spark SQL primitive partition values with Murmur3 x86_32 (seed 42).
///
/// Spark chains one finalized Murmur3 hash per expression, retaining the
/// previous hash as the next expression's seed. Values outside the primitive
/// types implemented here are rejected rather than partitioned with a
/// different hash than Spark.
/// Hive-style partition directory value formatting (Spark uses
/// `__HIVE_DEFAULT_PARTITION__` for nulls).
fn partition_dir_value(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Null => "__HIVE_DEFAULT_PARTITION__".to_string(),
        ScalarValue::Boolean(Some(value)) => value.to_string(),
        ScalarValue::Int8(Some(value)) => value.to_string(),
        ScalarValue::Int16(Some(value)) => value.to_string(),
        ScalarValue::Int32(Some(value)) => value.to_string(),
        ScalarValue::Int64(Some(value)) => value.to_string(),
        ScalarValue::UInt8(Some(value)) => value.to_string(),
        ScalarValue::UInt16(Some(value)) => value.to_string(),
        ScalarValue::UInt32(Some(value)) => value.to_string(),
        ScalarValue::UInt64(Some(value)) => value.to_string(),
        ScalarValue::Float32(Some(value)) => value.to_string(),
        ScalarValue::Float64(Some(value)) => value.to_string(),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => value.clone(),
        ScalarValue::Date32(Some(days)) => ScalarValue::Date32(Some(*days)).to_string(),
        other => other.to_string(),
    }
}

fn spark_murmur3_hash(value: &ScalarValue, seed: i32) -> Result<i32, ConnectError> {
    if value.is_null() {
        return Ok(seed);
    }
    match value {
        ScalarValue::Boolean(Some(value)) => Ok(spark_murmur3_hash_int(i32::from(*value), seed)),
        ScalarValue::Int8(Some(value)) => Ok(spark_murmur3_hash_int(i32::from(*value), seed)),
        ScalarValue::Int16(Some(value)) => Ok(spark_murmur3_hash_int(i32::from(*value), seed)),
        ScalarValue::Int32(Some(value)) | ScalarValue::Date32(Some(value)) => {
            Ok(spark_murmur3_hash_int(*value, seed))
        }
        ScalarValue::Int64(Some(value)) => Ok(spark_murmur3_hash_long(*value, seed)),
        ScalarValue::Float32(Some(value)) => {
            let bits = if *value == 0.0 {
                0
            } else if value.is_nan() {
                f32::NAN.to_bits()
            } else {
                value.to_bits()
            };
            Ok(spark_murmur3_hash_int(bits as i32, seed))
        }
        ScalarValue::Float64(Some(value)) => {
            let bits = if *value == 0.0 {
                0
            } else if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            };
            Ok(spark_murmur3_hash_long(bits as i64, seed))
        }
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => {
            Ok(spark_murmur3_hash_bytes(value.as_bytes(), seed))
        }
        ScalarValue::Binary(Some(value))
        | ScalarValue::BinaryView(Some(value))
        | ScalarValue::LargeBinary(Some(value))
        | ScalarValue::FixedSizeBinary(_, Some(value)) => Ok(spark_murmur3_hash_bytes(value, seed)),
        ScalarValue::TimestampSecond(Some(value), _) => {
            spark_hash_timestamp(*value, 1_000_000, seed)
        }
        ScalarValue::TimestampMillisecond(Some(value), _) => {
            spark_hash_timestamp(*value, 1_000, seed)
        }
        ScalarValue::TimestampMicrosecond(Some(value), _) => {
            Ok(spark_murmur3_hash_long(*value, seed))
        }
        ScalarValue::TimestampNanosecond(Some(value), _) => {
            Ok(spark_murmur3_hash_long(*value / 1_000, seed))
        }
        other => Err(ConnectError::UnsupportedPlan(format!(
            "local hash repartition does not yet support Spark Murmur3 hashing for {:?}",
            other.data_type()
        ))),
    }
}

fn spark_hash_timestamp(value: i64, multiplier: i64, seed: i32) -> Result<i32, ConnectError> {
    let micros = value.checked_mul(multiplier).ok_or_else(|| {
        ConnectError::UnsupportedPlan(
            "timestamp value overflows Spark microsecond representation during hash repartition"
                .into(),
        )
    })?;
    Ok(spark_murmur3_hash_long(micros, seed))
}

fn spark_murmur3_hash_int(value: i32, seed: i32) -> i32 {
    let mixed = spark_murmur3_mix_k1(value as u32);
    let hash = spark_murmur3_mix_h1(seed as u32, mixed);
    spark_murmur3_fmix(hash, 4) as i32
}

fn spark_murmur3_hash_long(value: i64, seed: i32) -> i32 {
    let value = value as u64;
    let hash = spark_murmur3_mix_h1(seed as u32, spark_murmur3_mix_k1(value as u32));
    let hash = spark_murmur3_mix_h1(hash, spark_murmur3_mix_k1((value >> 32) as u32));
    spark_murmur3_fmix(hash, 8) as i32
}

fn spark_murmur3_hash_bytes(value: &[u8], seed: i32) -> i32 {
    let mut chunks = value.chunks_exact(4);
    let mut hash = seed as u32;
    for chunk in &mut chunks {
        hash = spark_murmur3_mix_h1(
            hash,
            spark_murmur3_mix_k1(u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]])),
        );
    }
    // Spark's Murmur3_x86_32.hashUnsafeBytes mixes each tail byte
    // individually (not the standard packed-tail of MurmurHash3 x86_32).
    for byte in chunks.remainder() {
        hash = spark_murmur3_mix_h1(hash, spark_murmur3_mix_k1(u32::from(*byte)));
    }
    spark_murmur3_fmix(hash, value.len() as u32) as i32
}

fn spark_murmur3_mix_k1(mut value: u32) -> u32 {
    value = value.wrapping_mul(0xcc9e_2d51);
    value = value.rotate_left(15);
    value.wrapping_mul(0x1b87_3593)
}

fn spark_murmur3_mix_h1(hash: u32, value: u32) -> u32 {
    (hash ^ value)
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xe654_6b64)
}

fn spark_murmur3_fmix(mut hash: u32, length: u32) -> u32 {
    hash ^= length;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

fn range_key_at(
    batches: &[RecordBatch],
    batch_starts: &[usize],
    key_columns: &[usize],
    row_index: usize,
) -> Result<Vec<ScalarValue>, ConnectError> {
    let batch_index = batch_starts
        .partition_point(|start| *start <= row_index)
        .saturating_sub(1);
    let batch = batches.get(batch_index).ok_or_else(|| {
        ConnectError::UnsupportedPlan("range boundary points outside sorted input".into())
    })?;
    let local_row = row_index - batch_starts[batch_index];
    key_columns
        .iter()
        .map(|column| {
            let array = batch.column(*column);
            ScalarValue::try_from_array(array, local_row).map_err(ConnectError::from)
        })
        .collect()
}

fn connect_join_type(join_type: i32) -> Result<JoinType, ConnectError> {
    match join_type {
        1 => Ok(JoinType::Inner),
        2 => Ok(JoinType::Full),
        3 => Ok(JoinType::Left),
        4 => Ok(JoinType::Right),
        5 => Ok(JoinType::LeftAnti),
        6 => Ok(JoinType::LeftSemi),
        7 => Ok(JoinType::Inner),
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "join type {join_type} is not supported"
        ))),
    }
}

struct ProjectExplodeGenerator {
    outer: bool,
    with_position: bool,
    source_column: String,
    aliases: Vec<String>,
}

/// `inline`, `inline_outer`, `stack` and `json_tuple` in a DataFrame
/// projection: one row per array element (inline/stack), fields as columns.
fn plan_struct_generator(
    input: &NativeQuery,
    project: &proto::Project,
    session: &NativeSession,
    input_schema: &SchemaRef,
) -> Result<Option<NativeQuery>, ConnectError> {
    use datafusion::functions::core::expr_fn::{get_field, named_struct};
    use datafusion::functions_nested::expr_fn::make_array;
    const VALUE: &str = "__spark_generator_value";
    let found = project.expressions.iter().enumerate().find_map(|(index, expression)| {
        let (inner, aliases) = match expression.expr_type.as_ref() {
            Some(proto::expression::ExprType::Alias(alias)) => {
                (alias.expr.as_deref()?, alias.name.clone())
            }
            _ => (expression, Vec::new()),
        };
        let Some(proto::expression::ExprType::UnresolvedFunction(function)) =
            inner.expr_type.as_ref()
        else {
            return None;
        };
        let name = function.function_name.to_ascii_lowercase();
        matches!(name.as_str(), "inline" | "inline_outer" | "stack" | "json_tuple")
            .then(|| (index, name, function, aliases))
    });
    let Some((index, name, function, aliases)) = found else {
        return Ok(None);
    };
    let args = function
        .arguments
        .iter()
        .map(|argument| connect_expression(argument, session))
        .collect::<Result<Vec<_>, _>>()?;
    let (value, unnest, outer) = match name.as_str() {
        "inline" | "inline_outer" if args.len() == 1 => {
            (args[0].clone(), true, name == "inline_outer")
        }
        "stack" if !args.is_empty() => {
            let Expr::Literal(rows, _) = &args[0] else {
                return Err(ConnectError::UnsupportedPlan(
                    "stack requires a literal row count".into(),
                ));
            };
            let values = &args[1..];
            let rows = match rows.to_string().parse::<i64>() {
                Ok(rows) if rows > 0 => rows as usize,
                _ => {
                    return Err(ConnectError::UnsupportedPlan(
                        "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] stack requires a positive integer row count".into(),
                    ));
                }
            };
            // Rows past the values are all NULL; bound such padding.
            if rows > values.len().max(1) && rows > 10_000 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "stack row count {rows} exceeds its {} values",
                    values.len()
                )));
            }
            let columns = values.len().div_ceil(rows);
            let structs = (0..rows)
                .map(|row| {
                    named_struct(
                        (0..columns)
                            .flat_map(|column| {
                                let value = values
                                    .get(row * columns + column)
                                    .cloned()
                                    .unwrap_or(lit(datafusion::common::ScalarValue::Null));
                                [lit(format!("col{column}")), value]
                            })
                            .collect(),
                    )
                })
                .collect();
            (make_array(structs), true, false)
        }
        "json_tuple" if args.len() >= 2 => (
            session
                .call_native_function("json_tuple", args)
                .map_err(ConnectError::Sql)?,
            false,
            false,
        ),
        _ => return Ok(None),
    };
    // Other items evaluated first, the generator value beside them.
    let mut before = Vec::new();
    let mut items = Vec::new();
    for (position, expression) in project.expressions.iter().enumerate() {
        if position == index {
            items.push(value.clone().alias(VALUE));
            continue;
        }
        let expr = connect_project_expression(
            expression,
            session,
            &input.column_names(),
            input_schema,
        )?;
        before.push(position);
        items.push(expr);
    }
    let mut query = input.select(items)?;
    if unnest {
        let options = datafusion::common::UnnestOptions::new().with_preserve_nulls(outer);
        query = query.unnest_column_with_options(VALUE, options)?;
    }
    let schema = query.arrow_schema();
    let value_field = schema.field_with_name(VALUE)?.clone();
    let datafusion::arrow::datatypes::DataType::Struct(fields) = value_field.data_type() else {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{name} requires an array of structs, got {}",
            value_field.data_type()
        )));
    };
    if !aliases.is_empty() && aliases.len() != fields.len() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "[UDTF_ALIAS_NUMBER_MISMATCH] The number of aliases supplied in the AS clause does not match the number of columns output by the UDTF. Expected {} aliases, but got {}.",
            fields.len(),
            aliases.len()
        )));
    }
    let names = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let mut output = Vec::new();
    let mut others = names.iter().filter(|name| *name != VALUE);
    for position in 0..project.expressions.len() {
        if position == index {
            for (field_index, field) in fields.iter().enumerate() {
                let output_name = aliases
                    .get(field_index)
                    .cloned()
                    .unwrap_or_else(|| field.name().clone());
                output.push(get_field(col(VALUE), field.name().as_str()).alias(output_name));
            }
        } else if let Some(name) = others.next() {
            output.push(Expr::Column(datafusion::common::Column::new_unqualified(name)));
        }
    }
    let _ = before;
    Ok(Some(query.select(output)?))
}

/// The candidate rows of an as-of join: every right row on the keys within
/// the direction and tolerance, LEFT-joined to each numbered left row, with
/// the two as-of values projected as `__asof_lv`/`__asof_rv`.
fn as_of_join_candidates(join: &proto::AsOfJoin) -> Result<proto::Relation, ConnectError> {
    let expression = |expr_type| proto::Expression {
        common: None,
        expr_type: Some(expr_type),
    };
    let call = |name: &str, arguments: Vec<proto::Expression>| {
        expression(proto::expression::ExprType::UnresolvedFunction(
            proto::expression::UnresolvedFunction {
                function_name: name.into(),
                arguments,
                ..Default::default()
            },
        ))
    };
    let alias = |expr: proto::Expression, name: &str| {
        expression(proto::expression::ExprType::Alias(Box::new(
            proto::expression::Alias {
                expr: Some(Box::new(expr)),
                name: vec![name.into()],
                ..Default::default()
            },
        )))
    };
    let star = || {
        expression(proto::expression::ExprType::UnresolvedStar(
            proto::expression::UnresolvedStar::default(),
        ))
    };
    let missing = |what: &str| ConnectError::UnsupportedPlan(format!("AsOfJoin has no {what}"));
    let left = join.left.as_deref().ok_or_else(|| missing("left input"))?;
    let right = join.right.as_deref().ok_or_else(|| missing("right input"))?;
    let left_as_of = join.left_as_of.clone().ok_or_else(|| missing("left as-of column"))?;
    let right_as_of = join.right_as_of.clone().ok_or_else(|| missing("right as-of column"))?;
    // Wrap each side, keeping its plan id so `df.col` references resolve.
    let wrap = |side: &proto::Relation, extra: Vec<proto::Expression>| {
        let mut inner = side.clone();
        let common = inner.common.take();
        let mut expressions = vec![star()];
        expressions.extend(extra);
        proto::Relation {
            common,
            rel_type: Some(proto::relation::RelType::Project(Box::new(proto::Project {
                input: Some(Box::new(inner)),
                expressions,
            }))),
        }
    };
    // Inside its own side's wrapper an as-of column needs no plan id.
    let local = |mut expr: proto::Expression| {
        if let Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) =
            expr.expr_type.as_mut()
        {
            attribute.plan_id = None;
        }
        expr
    };
    let plan_id = |side: &proto::Relation| side.common.as_ref().and_then(|c| c.plan_id);
    let attribute = |name: &str, plan_id: Option<i64>| {
        expression(proto::expression::ExprType::UnresolvedAttribute(
            proto::expression::UnresolvedAttribute {
                unparsed_identifier: name.into(),
                plan_id,
                ..Default::default()
            },
        ))
    };
    let mut conditions = Vec::new();
    for name in &join.using_columns {
        conditions.push(call(
            "==",
            vec![attribute(name, plan_id(left)), attribute(name, plan_id(right))],
        ));
    }
    conditions.extend(join.join_expr.clone());
    let (l, r) = (left_as_of.clone(), right_as_of.clone());
    let exact = join.allow_exact_matches;
    match join.direction.to_ascii_lowercase().as_str() {
        "forward" => {
            conditions.push(call(if exact { ">=" } else { ">" }, vec![r.clone(), l.clone()]));
            if let Some(tolerance) = join.tolerance.clone() {
                conditions.push(call("<=", vec![r, call("+", vec![l, tolerance])]));
            }
        }
        "nearest" => {
            if !exact {
                conditions.push(call("!=", vec![r.clone(), l.clone()]));
            }
            if let Some(tolerance) = join.tolerance.clone() {
                conditions.push(call(
                    ">=",
                    vec![r.clone(), call("-", vec![l.clone(), tolerance.clone()])],
                ));
                conditions.push(call("<=", vec![r, call("+", vec![l, tolerance])]));
            }
        }
        _ => {
            conditions.push(call(if exact { "<=" } else { "<" }, vec![r.clone(), l.clone()]));
            if let Some(tolerance) = join.tolerance.clone() {
                conditions.push(call(">=", vec![r, call("-", vec![l, tolerance])]));
            }
        }
    }
    let condition = conditions
        .into_iter()
        .reduce(|a, b| call("and", vec![a, b]))
        .unwrap_or_else(|| {
            expression(proto::expression::ExprType::Literal(proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(true)),
                ..Default::default()
            }))
        });
    let joined = proto::Relation {
        common: None,
        rel_type: Some(proto::relation::RelType::Join(Box::new(proto::Join {
            left: Some(Box::new(wrap(
                left,
                vec![
                    alias(call("monotonically_increasing_id", vec![]), "__asof_lid"),
                    alias(local(left_as_of), "__asof_lv"),
                ],
            ))),
            right: Some(Box::new(wrap(
                right,
                vec![
                    alias(
                        expression(proto::expression::ExprType::Literal(
                            proto::expression::Literal {
                                literal_type: Some(
                                    proto::expression::literal::LiteralType::Boolean(true),
                                ),
                                ..Default::default()
                            },
                        )),
                        "__asof_rm",
                    ),
                    alias(local(right_as_of), "__asof_rv"),
                ],
            ))),
            join_condition: Some(condition),
            join_type: proto::join::JoinType::LeftOuter as i32,
            ..Default::default()
        }))),
    };
    Ok(joined)
}

/// `explode(<expression>)` in a Project: compute the collection as a
/// helper column first, explode that column, then drop the helper.
fn generator_source_rewrite(project: &proto::Project) -> Option<proto::Relation> {
    const SOURCE: &str = "__gen_src";
    let mut expressions = project.expressions.clone();
    let mut source = None;
    for expression in &mut expressions {
        let call = match expression.expr_type.as_mut() {
            Some(proto::expression::ExprType::Alias(alias)) => alias.expr.as_deref_mut(),
            _ => Some(&mut *expression),
        };
        let Some(proto::expression::ExprType::UnresolvedFunction(function)) =
            call.and_then(|call| call.expr_type.as_mut())
        else {
            continue;
        };
        if !matches!(
            function.function_name.to_ascii_lowercase().as_str(),
            "explode" | "explode_outer" | "posexplode" | "posexplode_outer"
        ) || function.arguments.len() != 1
            || matches!(
                function.arguments[0].expr_type,
                Some(proto::expression::ExprType::UnresolvedAttribute(_))
            )
        {
            continue;
        }
        let argument = std::mem::replace(
            &mut function.arguments[0],
            proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::UnresolvedAttribute(
                    proto::expression::UnresolvedAttribute {
                        unparsed_identifier: SOURCE.into(),
                        ..Default::default()
                    },
                )),
            },
        );
        source = Some(argument);
        break;
    }
    let source = source?;
    let relation = |rel_type| proto::Relation {
        common: None,
        rel_type: Some(rel_type),
    };
    let inner = relation(proto::relation::RelType::Project(Box::new(proto::Project {
        input: project.input.clone(),
        expressions: vec![
            proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::UnresolvedStar(
                    proto::expression::UnresolvedStar::default(),
                )),
            },
            proto::Expression {
                common: None,
                expr_type: Some(proto::expression::ExprType::Alias(Box::new(
                    proto::expression::Alias {
                        expr: Some(Box::new(source)),
                        name: vec![SOURCE.into()],
                        ..Default::default()
                    },
                ))),
            },
        ],
    })));
    let outer = relation(proto::relation::RelType::Project(Box::new(proto::Project {
        input: Some(Box::new(inner)),
        expressions,
    })));
    Some(relation(proto::relation::RelType::Drop(Box::new(proto::Drop {
        input: Some(Box::new(outer)),
        column_names: vec![SOURCE.into()],
        ..Default::default()
    }))))
}

fn project_explode_generator(
    expression: &proto::Expression,
) -> Result<Option<ProjectExplodeGenerator>, ConnectError> {
    let (expression, aliases) = match expression.expr_type.as_ref() {
        Some(proto::expression::ExprType::Alias(alias)) => (
            alias
                .expr
                .as_deref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("Alias has no expression".into()))?,
            alias.name.clone(),
        ),
        _ => (expression, Vec::new()),
    };
    let Some(proto::expression::ExprType::UnresolvedFunction(function)) =
        expression.expr_type.as_ref()
    else {
        return Ok(None);
    };
    let function_name = function.function_name.to_ascii_lowercase();
    let (outer, with_position) = match function_name.as_str() {
        "explode" => (false, false),
        "explode_outer" => (true, false),
        "posexplode" => (false, true),
        "posexplode_outer" => (true, true),
        _ => return Ok(None),
    };
    if function.is_distinct || function.arguments.len() != 1 {
        return Err(ConnectError::UnsupportedPlan(format!(
            "{function_name} requires one collection argument"
        )));
    }
    let Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) =
        function.arguments[0].expr_type.as_ref()
    else {
        return Err(ConnectError::UnsupportedPlan(format!(
            "native {function_name} currently requires a direct column reference"
        )));
    };
    Ok(Some(ProjectExplodeGenerator {
        outer,
        with_position,
        source_column: attribute.unparsed_identifier.clone(),
        aliases,
    }))
}

fn connect_project_expression(
    expression: &proto::Expression,
    session: &NativeSession,
    input_columns: &[String],
    input_schema: &SchemaRef,
) -> Result<Expr, ConnectError> {
    let Some(expr_type) = expression.expr_type.as_ref() else {
        return Err(ConnectError::UnsupportedPlan(
            "expression type is unset".into(),
        ));
    };
    if let proto::expression::ExprType::Alias(alias) = expr_type {
        let child = alias
            .expr
            .as_deref()
            .ok_or_else(|| ConnectError::UnsupportedPlan("Alias has no expression".into()))?;
        let name = alias
            .name
            .last()
            .ok_or_else(|| ConnectError::UnsupportedPlan("Alias has no output name".into()))?;
        if let Some(proto::expression::ExprType::Window(window)) = child.expr_type.as_ref() {
            return Ok(
                connect_window_expression(window, session, Some(input_schema.as_ref()))?
                    .alias(name),
            );
        }
        if let Some(value) = connect_to_json_struct_star(child, session, input_columns)? {
            let metadata = connect_metadata_to_field(alias.metadata.as_deref())?;
            return if let Some(metadata) = metadata {
                Ok(Expr::Alias(
                    datafusion::logical_expr::expr::Alias::new(value, None::<String>, name)
                        .with_metadata(Some(metadata)),
                ))
            } else {
                Ok(value.alias(name))
            };
        }
    } else if let Some(value) = connect_to_json_struct_star(expression, session, input_columns)? {
        return Ok(value);
    } else if let proto::expression::ExprType::Window(window) = expr_type {
        return connect_window_expression(window, session, Some(input_schema.as_ref()));
    }
    connect_expression(expression, session)
}

/// Spark Connect's DataFrame.toJSON emits `to_json(struct(*))`. The star is
/// valid inside the struct call, although the general expression translator
/// only handles stars at the Project root.
fn connect_to_json_struct_star(
    expression: &proto::Expression,
    session: &NativeSession,
    input_columns: &[String],
) -> Result<Option<Expr>, ConnectError> {
    let Some(proto::expression::ExprType::UnresolvedFunction(to_json)) =
        expression.expr_type.as_ref()
    else {
        return Ok(None);
    };
    if !to_json.function_name.eq_ignore_ascii_case("to_json") || to_json.arguments.len() != 1 {
        return Ok(None);
    }
    let Some(proto::expression::ExprType::UnresolvedFunction(struct_fn)) =
        to_json.arguments[0].expr_type.as_ref()
    else {
        return Ok(None);
    };
    if !struct_fn.function_name.eq_ignore_ascii_case("struct")
        || struct_fn.arguments.len() != 1
        || !matches!(
            struct_fn.arguments[0].expr_type.as_ref(),
            Some(proto::expression::ExprType::UnresolvedStar(_))
        )
    {
        return Ok(None);
    }
    let mut fields = Vec::with_capacity(input_columns.len() * 2);
    for name in input_columns {
        fields.push(lit(name.clone()));
        fields.push(col(name));
    }
    let row = session
        .call_native_function("named_struct", fields)
        .map_err(ConnectError::Sql)?;
    session
        .call_native_function("to_json", vec![row])
        .map(Some)
        .map_err(ConnectError::Sql)
}

fn connect_expression(
    expression: &proto::Expression,
    session: &NativeSession,
) -> Result<Expr, ConnectError> {
    match expression.expr_type.as_ref() {
        Some(proto::expression::ExprType::SubqueryExpression(subquery)) => {
            let plan = session.subquery_plan(subquery.plan_id).ok_or_else(|| {
                ConnectError::UnsupportedPlan(format!(
                    "subquery plan {} was not provided by WithRelations",
                    subquery.plan_id
                ))
            })?;
            let subquery_plan = datafusion::logical_expr::Subquery {
                outer_ref_columns: plan.all_out_ref_exprs(),
                subquery: plan,
                spans: Default::default(),
            };
            use proto::subquery_expression::SubqueryType;
            match SubqueryType::try_from(subquery.subquery_type) {
                Ok(SubqueryType::Scalar) => Ok(Expr::ScalarSubquery(subquery_plan)),
                Ok(SubqueryType::Exists) => Ok(Expr::Exists(
                    datafusion::logical_expr::expr::Exists::new(subquery_plan, false),
                )),
                Ok(SubqueryType::In) => {
                    let values = subquery
                        .in_subquery_values
                        .iter()
                        .map(|value| connect_expression(value, session))
                        .collect::<Result<Vec<_>, _>>()?;
                    let [value] = <[Expr; 1]>::try_from(values).map_err(|_| {
                        ConnectError::UnsupportedPlan(
                            "IN subquery with several values is not supported yet".into(),
                        )
                    })?;
                    Ok(Expr::InSubquery(datafusion::logical_expr::expr::InSubquery::new(
                        Box::new(value),
                        subquery_plan,
                        false,
                    )))
                }
                _ => Err(ConnectError::UnsupportedPlan(
                    "table-argument subqueries are not supported yet".into(),
                )),
            }
        }
        Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
            // Keep the typed case: Spark resolves case-insensitively and
            // names the output as typed.
            let column = datafusion::common::Column::from_qualified_name_ignore_case(
                &attribute.unparsed_identifier,
            );
            // `df.name` after a join whose sides share `name`: the side's alias.
            if column.relation.is_none() {
                if let Some(alias) = attribute
                    .plan_id
                    .and_then(|plan_id| session.join_side_alias(plan_id))
                {
                    let qualifier = match session.join_key_redirect(&alias, &column.name) {
                        Some(target) => target,
                        None => Some(alias),
                    };
                    return Ok(Expr::Column(datafusion::common::Column::new(
                        qualifier,
                        column.name,
                    )));
                }
            }
            Ok(Expr::Column(column))
        }
        Some(proto::expression::ExprType::ExpressionString(text)) => session
            .parse_sql_expr_unbound(&text.expression)
            .map_err(ConnectError::Sql),
        Some(proto::expression::ExprType::Alias(alias)) => {
            let expression = alias
                .expr
                .as_deref()
                .ok_or_else(|| ConnectError::UnsupportedPlan("Alias has no expression".into()))?;
            let name = alias
                .name
                .last()
                .ok_or_else(|| ConnectError::UnsupportedPlan("Alias has no output name".into()))?;
            let expression = connect_expression(expression, session)?;
            let metadata = connect_metadata_to_field(alias.metadata.as_deref())?;
            if metadata.is_some() {
                Ok(Expr::Alias(
                    datafusion::logical_expr::expr::Alias::new(expression, None::<String>, name)
                        .with_metadata(metadata),
                ))
            } else {
                Ok(expression.alias(name))
            }
        }
        Some(proto::expression::ExprType::Cast(cast)) => {
            let child = cast.expr.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("Cast has no input expression".into())
            })?;
            let target = match cast.cast_to_type.as_ref() {
                Some(proto::expression::cast::CastToType::Type(data_type)) => {
                    connect_data_type(data_type)?
                }
                Some(proto::expression::cast::CastToType::TypeStr(type_name)) => {
                    parse_spark_ddl_type(type_name)?
                }
                None => {
                    return Err(ConnectError::UnsupportedPlan(
                        "Cast has no target type".into(),
                    ));
                }
            };
            // Spark's TIMESTAMP (LTZ) casts interpret literals in the
            // session timezone; connect_data_type defaults to UTC, so
            // retarget tz-aware timestamps to the session timezone.
            let target = match target {
                ArrowDataType::Timestamp(unit, Some(_)) => ArrowDataType::Timestamp(
                    unit,
                    session
                        .get_spark_config("spark.sql.session.timeZone")
                        .filter(|tz| !tz.is_empty())
                        .map(|tz| std::sync::Arc::<str>::from(tz.as_str()))
                        .or_else(|| Some(std::sync::Arc::<str>::from("UTC"))),
                ),
                other => other,
            };
            let child = connect_expression(child, session)?;
            if cast.eval_mode == 3 {
                Ok(datafusion::logical_expr::expr_fn::try_cast(child, target))
            } else {
                Ok(datafusion::logical_expr::expr_fn::cast(child, target))
            }
        }
        Some(proto::expression::ExprType::Literal(literal)) => {
            Ok(lit(connect_literal_scalar(literal)?))
        }
        Some(proto::expression::ExprType::Window(window)) => {
            connect_window_expression(window, session, None)
        }
        Some(proto::expression::ExprType::UnresolvedNamedLambdaVariable(variable)) => {
            let name = variable.name_parts.last().ok_or_else(|| {
                ConnectError::UnsupportedPlan("Lambda variable has no name parts".into())
            })?;
            Ok(Expr::LambdaVariable(
                datafusion::logical_expr::expr::LambdaVariable::new(name.clone(), None),
            ))
        }
        Some(proto::expression::ExprType::LambdaFunction(function)) => {
            let body = function.function.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("Lambda function has no body".into())
            })?;
            if function.arguments.is_empty() || function.arguments.len() > 3 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "Lambda function expects 1 to 3 variables, got {}",
                    function.arguments.len()
                )));
            }
            let names = function
                .arguments
                .iter()
                .map(|argument| {
                    argument.name_parts.last().cloned().ok_or_else(|| {
                        ConnectError::UnsupportedPlan("Lambda variable has no name parts".into())
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut body = connect_expression(body, session)?;
            body = body
                .transform_down(|expression| match &expression {
                    Expr::Column(column) if column.relation.is_none() => {
                        let parameter = names
                            .iter()
                            .find(|name| column.name.eq_ignore_ascii_case(name));
                        if let Some(name) = parameter {
                            Ok(Transformed::yes(Expr::LambdaVariable(
                                datafusion::logical_expr::expr::LambdaVariable::new(
                                    name.clone(),
                                    None,
                                ),
                            )))
                        } else {
                            Ok(Transformed::no(expression))
                        }
                    }
                    Expr::Lambda(_) => {
                        Ok(Transformed::new(expression, false, TreeNodeRecursion::Jump))
                    }
                    _ => Ok(Transformed::no(expression)),
                })?
                .data;
            Ok(Expr::Lambda(datafusion::logical_expr::expr::Lambda::new(
                names, body,
            )))
        }
        Some(proto::expression::ExprType::UnresolvedFunction(function)) => {
            let name = function.function_name.to_ascii_lowercase();
            // F.extract(field, source) is Spark's date_part.
            if name == "extract" && function.arguments.len() == 2 {
                let args = function
                    .arguments
                    .iter()
                    .map(|argument| connect_expression(argument, session))
                    .collect::<Result<Vec<_>, _>>()?;
                return session
                    .call_native_function("date_part", args)
                    .map_err(ConnectError::Sql);
            }
            // F.count("*") sends count(*); Spark evaluates and names it count(1).
            if name == "count"
                && function.arguments.len() == 1
                && match function.arguments[0].expr_type.as_ref() {
                    Some(proto::expression::ExprType::UnresolvedStar(star)) => {
                        star.unparsed_target.is_none()
                    }
                    // F.count(F.expr("*"))
                    Some(proto::expression::ExprType::ExpressionString(text)) => {
                        text.expression.trim() == "*"
                    }
                    _ => false,
                }
            {
                return session
                    .call_native_function("count", vec![lit(1i32)])
                    .map_err(ConnectError::Sql);
            }
            let mut args = function
                .arguments
                .iter()
                .map(|argument| connect_expression(argument, session))
                .collect::<Result<Vec<_>, _>>()?;
            // Spark's assert_true(c) is assert_true(c, "'<c>' is not true!").
            if name == "assert_true" && args.len() == 1 {
                if let Some(condition) = spark_auto_name(&function.arguments[0])
                    .or_else(|| spark_sql_text(&function.arguments[0]))
                {
                    args.push(lit(format!("'{condition}' is not true!")));
                }
            }
            if name == "in" && args.len() >= 2 {
                let mut args = args;
                let value = args.remove(0);
                return Ok(value.in_list(args, false));
            }
            if name == "struct" && !args.is_empty() {
                // Spark preserves names for named expressions passed to struct();
                // DataFusion's struct() constructor instead labels fields c0, c1, ... .
                // Build the equivalent named_struct explicitly so Arrow's schema
                // matches Spark (with colN for unnamed expressions).
                let mut named_args = Vec::with_capacity(args.len() * 2);
                for (index, (argument, value)) in function.arguments.iter().zip(args).enumerate() {
                    let field_name = match argument.expr_type.as_ref() {
                        Some(proto::expression::ExprType::UnresolvedAttribute(attribute)) => {
                            attribute
                                .unparsed_identifier
                                .rsplit('.')
                                .next()
                                .unwrap_or(&attribute.unparsed_identifier)
                                .trim_matches('`')
                                .to_owned()
                        }
                        Some(proto::expression::ExprType::Alias(alias)) => alias
                            .name
                            .last()
                            .cloned()
                            .unwrap_or_else(|| format!("col{}", index + 1)),
                        _ => format!("col{}", index + 1),
                    };
                    named_args.push(lit(field_name));
                    named_args.push(value);
                }
                return session
                    .call_native_function("named_struct", named_args)
                    .map_err(ConnectError::Sql);
            }
            if name == "distributed_sequence_id" && args.is_empty() {
                // `DataFrame.zipWithIndex`: índice 0-based BIGINT NOT NULL na ordem das linhas.
                // ponytail: row_number() OVER () segue a ordem de entrada do plano; com várias
                // partições o DataFusion junta as partições sem garantir a ordem do Spark.
                let row_number = datafusion::functions_window::expr_fn::row_number();
                return Ok(datafusion::prelude::cast(row_number, ArrowDataType::Int64) - lit(1i64));
            }
            if name == "when" {
                if args.len() < 2 {
                    return Err(ConnectError::UnsupportedPlan(
                        "when requires at least one condition/value pair".into(),
                    ));
                }
                let has_else = args.len() % 2 == 1;
                let pair_end = if has_else { args.len() - 1 } else { args.len() };
                let when_then_expr = (0..pair_end)
                    .step_by(2)
                    .map(|index| {
                        (
                            Box::new(args[index].clone()),
                            Box::new(args[index + 1].clone()),
                        )
                    })
                    .collect();
                let else_expr = has_else.then(|| Box::new(args[pair_end].clone()));
                // Construct the logical CASE directly so DataFusion's analyzer
                // can choose the Spark common result type and insert casts after
                // it resolves the branch expressions against the input schema.
                return Ok(Expr::Case(datafusion::logical_expr::expr::Case::new(
                    None,
                    when_then_expr,
                    else_expr,
                )));
            }
            if function.is_distinct {
                if name == "count" && !args.is_empty() {
                    if args.len() == 1 {
                        return Ok(aggregate_functions::count_distinct(args[0].clone()));
                    }
                    let non_null = args
                        .iter()
                        .cloned()
                        .map(Expr::is_not_null)
                        .reduce(Expr::and)
                        .expect("count distinct has at least one argument");
                    let tuple = scalar_functions::r#struct(args);
                    return Ok(aggregate_functions::count(tuple)
                        .distinct()
                        .filter(non_null)
                        .build()?);
                }
                if args.len() == 1 {
                    let argument = args[0].clone();
                    match name.as_str() {
                        "sum" => return Ok(aggregate_functions::sum_distinct(argument)),
                        "min" => {
                            return Ok(aggregate_functions::min(argument).distinct().build()?);
                        }
                        "max" => {
                            return Ok(aggregate_functions::max(argument).distinct().build()?);
                        }
                        _ => {}
                    }
                }
                if matches!(name.as_str(), "listagg" | "string_agg") {
                    // spark_listagg deduplicates preserving first-seen order.
                    let mut agg_args = args.clone();
                    if agg_args.len() == 1 {
                        agg_args.push(lit(""));
                    }
                    return session
                        .call_native_function("spark_listagg", agg_args)
                        .map_err(ConnectError::Sql);
                }
                let expression = session
                    .call_native_function(&name, args)
                    .map_err(ConnectError::Sql)?;
                return match expression {
                    Expr::AggregateFunction(mut aggregate) => {
                        aggregate.params.distinct = true;
                        Ok(Expr::AggregateFunction(aggregate))
                    }
                    _ => Err(ConnectError::UnsupportedPlan(format!(
                        "function {name} does not resolve to a native aggregate"
                    ))),
                };
            }
            if matches!(name.as_str(), "listagg" | "string_agg") && !args.is_empty() {
                let mut agg_args = args;
                if agg_args.len() == 1 {
                    agg_args.push(lit(""));
                }
                return session
                    .call_native_function("string_agg", agg_args)
                    .map_err(ConnectError::Sql);
            }
            if name == "map_concat" && !args.is_empty() {
                return Ok(map_concat(args));
            }
            if matches!(name.as_str(), "map" | "create_map") {
                return Ok(spark_map(args));
            }
            if name == "regexp_extract_all" && (args.len() == 2 || args.len() == 3) {
                return Ok(regexp_extract_all(
                    args[0].clone(),
                    args[1].clone(),
                    args.get(2).cloned(),
                ));
            }
            if name == "regexp_extract" && (args.len() == 2 || args.len() == 3) {
                return Ok(regexp_extract(
                    args[0].clone(),
                    args[1].clone(),
                    args.get(2).cloned(),
                ));
            }
            if name == "like" && (args.len() == 2 || args.len() == 3) {
                let escape = match args.get(2) {
                    None => '\\',
                    Some(Expr::Literal(value, _)) => {
                        let mut characters =
                            value.try_as_str().flatten().unwrap_or_default().chars();
                        let Some(escape) = characters.next() else {
                            return Err(ConnectError::UnsupportedPlan(
                                "like escapeChar must be a non-null, single-character string literal"
                                    .into(),
                            ));
                        };
                        if characters.next().is_some() {
                            return Err(ConnectError::UnsupportedPlan(
                                "like escapeChar must be a non-null, single-character string literal"
                                    .into(),
                            ));
                        }
                        escape
                    }
                    Some(_) => {
                        return Err(ConnectError::UnsupportedPlan(
                            "like escapeChar must be a non-null, single-character string literal"
                                .into(),
                        ));
                    }
                };
                return session
                    .call_native_function(
                        "spark_like",
                        vec![
                            args[0].clone(),
                            args[1].clone(),
                            lit(escape.to_string()),
                            lit(false),
                        ],
                    )
                    .map_err(ConnectError::Sql);
            }
            if name == "ilike" && (args.len() == 2 || args.len() == 3) {
                let input = args[0].clone();
                let pattern = args[1].clone();
                if args.len() == 2 {
                    return Ok(input.ilike(pattern));
                }

                let escape = match &args[2] {
                    Expr::Literal(value, _) => value.try_as_str().flatten().and_then(|value| {
                        let mut chars = value.chars();
                        let first = chars.next()?;
                        chars.next().is_none().then_some(first)
                    }),
                    _ => None,
                }
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "ilike escapeChar must be a non-null, single-character string literal"
                            .into(),
                    )
                })?;
                return Ok(Expr::Like(datafusion::logical_expr::Like::new(
                    false,
                    Box::new(input),
                    Box::new(pattern),
                    Some(escape),
                    true,
                )));
            }
            if name == "array_contains" {
                return session
                    .call_native_function("spark_array_contains", args)
                    .map_err(ConnectError::Sql);
            }
            if args.len() == 1 {
                let argument = args[0].clone();
                match name.as_str() {
                    "count_if" => return Ok(count_if(argument)),
                    "any" | "some" | "bool_or" => {
                        return Ok(aggregate_functions::bool_or(argument));
                    }
                    "every" | "bool_and" => {
                        return Ok(aggregate_functions::bool_and(argument));
                    }
                    "validate_utf8" => return Ok(validate_utf8(argument)),
                    "try_validate_utf8" => return Ok(try_validate_utf8(argument)),
                    "from_base32" => return Ok(from_base32(argument)),
                    "to_base32" => return Ok(to_base32(argument)),
                    "vector_norm" => return Ok(vector_norm(argument, None)),
                    "vector_normalize" => return Ok(vector_normalize(argument, None)),
                    "vector_avg" => return Ok(vector_avg(argument)),
                    "vector_sum" => return Ok(vector_sum(argument)),
                    "sum" => return Ok(aggregate_functions::sum(argument)),
                    "min" => return Ok(aggregate_functions::min(argument)),
                    "max" => return Ok(aggregate_functions::max(argument)),
                    "count" => return Ok(aggregate_functions::count(argument)),
                    "zeroifnull" => return Ok(zeroifnull(argument)),
                    "nullifzero" => return Ok(nullifzero(argument)),
                    "not" => {
                        return session
                            .call_native_function("not", vec![argument])
                            .map_err(ConnectError::Sql);
                    }
                    "isnull" | "is_null" => return Ok(argument.is_null()),
                    "isnotnull" | "is_not_null" => return Ok(argument.is_not_null()),
                    "upper" => return Ok(scalar_functions::upper(argument)),
                    "lower" => return Ok(scalar_functions::lower(argument)),
                    "length" | "char_length" => {
                        // Resolve through the session registry: Spark's registered `length`
                        // provider also handles binary values, unlike DataFusion's
                        // string-only `character_length` expression helper.
                        return session
                            .call_native_function(&name, vec![argument])
                            .map_err(ConnectError::Sql);
                    }
                    "bitwise_not" => {
                        return session
                            .call_native_function("~", vec![argument])
                            .map_err(ConnectError::Sql);
                    }
                    "abs" => return Ok(scalar_functions::abs(argument)),
                    "sqrt" => return Ok(scalar_functions::sqrt(argument)),
                    "reverse" => return Ok(spark_reverse(argument)),
                    "initcap" => return Ok(scalar_functions::initcap(argument)),
                    "round" => return Ok(scalar_functions::round(vec![argument, lit(0_i32)])),
                    _ => {}
                }
            }
            if args.is_empty() && name == "count" {
                return Ok(aggregate_functions::count(lit(1_i32)));
            }
            if args.len() == 2 {
                let left = args[0].clone();
                let right = args[1].clone();
                match name.as_str() {
                    "equal_null" => return Ok(equal_null(left, right)),
                    "vector_cosine_similarity" => {
                        return Ok(vector_cosine_similarity(left, right));
                    }
                    "vector_inner_product" => return Ok(vector_inner_product(left, right)),
                    "vector_l2_distance" => return Ok(vector_l2_distance(left, right)),
                    "vector_norm" => return Ok(vector_norm(left, Some(right))),
                    "vector_normalize" => return Ok(vector_normalize(left, Some(right))),
                    "regexp_like" | "regexp" | "rlike" => {
                        return Ok(regexp_like(left, right));
                    }
                    "regexp_count" => return Ok(regexp_count(left, right)),
                    "regexp_substr" => return Ok(regexp_substr(left, right)),
                    "jaro_winkler_similarity" => {
                        return Ok(jaro_winkler_similarity(left, right));
                    }
                    "map_contains_key" => return Ok(map_contains_key(left, right)),
                    "equalto" | "eq" | "=" | "==" => return Ok(left.eq(right)),
                    "notequalto" | "neq" | "!=" | "<>" => return Ok(left.not_eq(right)),
                    "greaterthan" | "gt" | ">" => return Ok(left.gt(right)),
                    "greaterthanorequal" | "gte" | ">=" => return Ok(left.gt_eq(right)),
                    "lessthan" | "lt" | "<" => return Ok(left.lt(right)),
                    "lessthanorequal" | "lte" | "<=" => return Ok(left.lt_eq(right)),
                    "and" | "&&" => return Ok(left.and(right)),
                    "or" | "||" => return Ok(left.or(right)),
                    "add" | "+" => return Ok(left + right),
                    "subtract" | "-" => return Ok(left - right),
                    "multiply" | "*" => return Ok(left * right),
                    "divide" | "/" => return Ok(left / right),
                    "remainder" | "mod" | "%" => return Ok(left % right),
                    "&" | "|" | "^" => {
                        use datafusion::logical_expr::{BinaryExpr, Operator};
                        let op = match name.as_str() {
                            "&" => Operator::BitwiseAnd,
                            "|" => Operator::BitwiseOr,
                            _ => Operator::BitwiseXor,
                        };
                        return Ok(Expr::BinaryExpr(BinaryExpr::new(
                            Box::new(left),
                            op,
                            Box::new(right),
                        )));
                    }
                    "startswith" | "starts_with" => {
                        return session
                            .call_native_function("startswith", vec![left, right])
                            .map_err(ConnectError::Sql);
                    }
                    "endswith" | "ends_with" => {
                        return session
                            .call_native_function("endswith", vec![left, right])
                            .map_err(ConnectError::Sql);
                    }
                    "contains" => {
                        return session
                            .call_native_function("contains", vec![left, right])
                            .map_err(ConnectError::Sql);
                    }
                    "left" | "right" => {
                        return session
                            .call_native_function(&name, vec![left, right])
                            .map_err(ConnectError::Sql);
                    }
                    "coalesce" => return Ok(scalar_functions::coalesce(args)),
                    "round" => return Ok(scalar_functions::round(args)),
                    "substring" | "substr" => return Ok(scalar_functions::substr(left, right)),
                    "pow" | "power" => return Ok(scalar_functions::power(left, right)),
                    _ => {}
                }
            }
            if name == "coalesce" && !args.is_empty() {
                return Ok(scalar_functions::coalesce(args));
            }
            // Resolve registered aggregates such as avg through the Spark session registry,
            // preserving their decimal accumulator and return type in Connect plans.
            session
                .call_native_function(&name, args)
                .map_err(ConnectError::Sql)
        }
        Some(proto::expression::ExprType::CommonInlineUserDefinedFunction(function)) => {
            if function.is_distinct {
                return Err(ConnectError::UnsupportedPlan(
                    "DISTINCT is not supported for inline Python UDFs".into(),
                ));
            }
            let Some(proto::common_inline_user_defined_function::Function::PythonUdf(python)) =
                function.function.as_ref()
            else {
                return Err(ConnectError::UnsupportedPlan(
                    "inline Java/Scala UDFs require the postponed JVM bridge".into(),
                ));
            };
            if !matches!(python.eval_type, 100 | 101 | 200 | 202 | 250) {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "Python UDF eval_type {} is not supported by the local worker; SQL_BATCHED_UDF (100), SQL_ARROW_BATCHED_UDF (101), SQL_SCALAR_PANDAS_UDF (200), and SQL_GROUPED_AGG_PANDAS_UDF (202), and SQL_SCALAR_ARROW_UDF (250) are supported for bounded local batches",
                    python.eval_type
                )));
            }
            if !python.additional_includes.is_empty() {
                return Err(ConnectError::UnsupportedPlan(
                    "Python UDF additional_includes are not supported by the local worker yet"
                        .into(),
                ));
            }
            let output_type = python
                .output_type
                .as_ref()
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan("inline Python UDF has no output type".into())
                })
                .and_then(connect_data_type)?;
            // `f(col, b=lit(5))`: named arguments follow the positional ones.
            let mut kwargs = Vec::new();
            let mut arguments = Vec::with_capacity(function.arguments.len());
            for argument in &function.arguments {
                match argument.expr_type.as_ref() {
                    Some(proto::expression::ExprType::NamedArgumentExpression(named)) => {
                        let value = named.value.as_deref().ok_or_else(|| {
                            ConnectError::UnsupportedPlan("named argument has no value".into())
                        })?;
                        kwargs.push(named.key.clone());
                        arguments.push(connect_expression(value, session)?);
                    }
                    _ => arguments.push(connect_expression(argument, session)?),
                }
            }
            if python.eval_type == 202 {
                let udf = Arc::new(datafusion::logical_expr::AggregateUDF::new_from_impl(
                    python_udf::GroupedPandasUdf::new(
                        function.function_name.clone(),
                        python.command.clone(),
                        output_type,
                        python.python_ver.clone(),
                        arguments.len(),
                        function.deterministic,
                    ),
                ));
                return Ok(Expr::AggregateFunction(
                    datafusion::logical_expr::expr::AggregateFunction::new_udf(
                        udf,
                        arguments,
                        false,
                        None,
                        Vec::new(),
                        None,
                    ),
                ));
            }
            let udf = Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
                python_udf::PythonUdfFunction::new(
                    function.function_name.clone(),
                    python.command.clone(),
                    output_type,
                    python.python_ver.clone(),
                    arguments.len(),
                    python.eval_type,
                    function.deterministic,
                )
                .with_kwargs(&kwargs),
            ));
            Ok(Expr::ScalarFunction(
                datafusion::logical_expr::expr::ScalarFunction::new_udf(udf, arguments),
            ))
        }
        Some(proto::expression::ExprType::UpdateFields(update)) => {
            let base = update.struct_expression.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("UpdateFields has no struct expression".into())
            })?;
            let mut args = vec![
                connect_expression(base, session)?,
                lit(update.field_name.clone()),
            ];
            if let Some(value) = update.value_expression.as_deref() {
                args.push(connect_expression(value, session)?);
            }
            session
                .call_native_function("spark_update_fields", args)
                .map_err(ConnectError::Sql)
        }
        Some(proto::expression::ExprType::UnresolvedExtractValue(extract)) => {
            let child = extract.child.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("UnresolvedExtractValue has no child".into())
            })?;
            let extraction = extract.extraction.as_deref().ok_or_else(|| {
                ConnectError::UnsupportedPlan("UnresolvedExtractValue has no extraction".into())
            })?;
            let args = vec![
                connect_expression(child, session)?,
                connect_expression(extraction, session)?,
            ];
            session
                .call_native_function("spark_extract_value", args)
                .map_err(ConnectError::Sql)
        }
        Some(proto::expression::ExprType::CallFunction(call_function)) => {
            let args = call_function
                .arguments
                .iter()
                .map(|argument| connect_expression(argument, session))
                .collect::<Result<Vec<_>, _>>()?;
            session
                .call_native_function(&call_function.function_name, args)
                .map_err(ConnectError::Sql)
        }
        Some(_) => Err(ConnectError::UnsupportedPlan(
            "this expression has not been translated to a native Rust expression yet".into(),
        )),
        None => Err(ConnectError::UnsupportedPlan(
            "expression type is unset".into(),
        )),
    }
}

fn connect_window_expression(
    window: &proto::expression::Window,
    session: &NativeSession,
    input_schema: Option<&Schema>,
) -> Result<Expr, ConnectError> {
    let function = window
        .window_function
        .as_deref()
        .ok_or_else(|| ConnectError::UnsupportedPlan("Window has no function".into()))?;
    let function = match function.expr_type.as_ref() {
        Some(proto::expression::ExprType::UnresolvedFunction(unresolved))
            if matches!(
                unresolved
                    .function_name
                    .rsplit('.')
                    .next()
                    .unwrap_or(&unresolved.function_name)
                    .to_ascii_lowercase()
                    .as_str(),
                "row_number" | "rank" | "dense_rank" | "percent_rank" | "cume_dist" | "ntile"
            ) =>
        {
            let name = unresolved
                .function_name
                .rsplit('.')
                .next()
                .unwrap_or(&unresolved.function_name)
                .to_ascii_lowercase();
            let expected_arguments = usize::from(name == "ntile");
            if unresolved.arguments.len() != expected_arguments {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{name} expects {expected_arguments} arguments"
                )));
            }
            let udf = match name.as_str() {
                "row_number" => datafusion::functions_window::row_number::row_number_udwf(),
                "rank" => datafusion::functions_window::rank::rank_udwf(),
                "dense_rank" => datafusion::functions_window::rank::dense_rank_udwf(),
                "percent_rank" => datafusion::functions_window::rank::percent_rank_udwf(),
                "cume_dist" => datafusion::functions_window::cume_dist::cume_dist_udwf(),
                "ntile" => datafusion::functions_window::ntile::ntile_udwf(),
                _ => unreachable!(),
            };
            let args = unresolved
                .arguments
                .iter()
                .map(|argument| connect_expression(argument, session))
                .collect::<Result<Vec<_>, _>>()?;
            Expr::WindowFunction(Box::new(
                datafusion::logical_expr::expr::WindowFunction::new(udf, args),
            ))
        }
        Some(proto::expression::ExprType::UnresolvedFunction(unresolved))
            if matches!(
                unresolved
                    .function_name
                    .rsplit('.')
                    .next()
                    .unwrap_or(&unresolved.function_name)
                    .to_ascii_lowercase()
                    .as_str(),
                "first_value" | "last_value"
            ) =>
        {
            let name = unresolved
                .function_name
                .rsplit('.')
                .next()
                .unwrap_or(&unresolved.function_name)
                .to_ascii_lowercase();
            if unresolved.arguments.is_empty() || unresolved.arguments.len() > 2 {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "{name} expects one value and an optional ignoreNulls Boolean"
                )));
            }
            let value = connect_expression(&unresolved.arguments[0], session)?;
            let udf = match name.as_str() {
                "first_value" => spark_first_last::first_value_udwf(),
                "last_value" => spark_first_last::last_value_udwf(),
                _ => unreachable!(),
            };
            let mut window_function =
                datafusion::logical_expr::expr::WindowFunction::new(udf, vec![value]);
            if unresolved.arguments.len() == 2 {
                let ignore_nulls = match connect_expression(&unresolved.arguments[1], session)? {
                    Expr::Literal(ScalarValue::Boolean(Some(value)), _) => value,
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "{name} ignoreNulls must be a non-NULL Boolean literal, got {other}"
                        )));
                    }
                };
                window_function.params.null_treatment = Some(if ignore_nulls {
                    datafusion::logical_expr::expr::NullTreatment::IgnoreNulls
                } else {
                    datafusion::logical_expr::expr::NullTreatment::RespectNulls
                });
            }
            Expr::WindowFunction(Box::new(window_function))
        }
        Some(proto::expression::ExprType::UnresolvedFunction(unresolved))
            if matches!(
                unresolved
                    .function_name
                    .rsplit('.')
                    .next()
                    .unwrap_or(&unresolved.function_name)
                    .to_ascii_lowercase()
                    .as_str(),
                "lead" | "lag" | "nth_value"
            ) =>
        {
            let name = unresolved
                .function_name
                .rsplit('.')
                .next()
                .unwrap_or(&unresolved.function_name)
                .to_ascii_lowercase();
            let (udf, argument_count, ignore_nulls_index) = match name.as_str() {
                "lead" | "lag" if (1..=4).contains(&unresolved.arguments.len()) => (
                    if name == "lead" {
                        datafusion::functions_window::lead_lag::lead_udwf()
                    } else {
                        datafusion::functions_window::lead_lag::lag_udwf()
                    },
                    unresolved.arguments.len().min(3),
                    (unresolved.arguments.len() == 4).then_some(3),
                ),
                "nth_value" if (2..=3).contains(&unresolved.arguments.len()) => (
                    datafusion::functions_window::nth_value::nth_value_udwf(),
                    2,
                    (unresolved.arguments.len() == 3).then_some(2),
                ),
                "lead" | "lag" => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "{name} expects a value and optional offset, default, and ignoreNulls"
                    )));
                }
                "nth_value" => {
                    return Err(ConnectError::UnsupportedPlan(
                        "nth_value expects a value, positive offset, and optional ignoreNulls Boolean"
                            .into(),
                    ));
                }
                _ => unreachable!(),
            };
            let arguments = unresolved
                .arguments
                .iter()
                .take(argument_count)
                .map(|argument| connect_expression(argument, session))
                .collect::<Result<Vec<_>, _>>()?;
            if name == "nth_value" {
                let offset = match &arguments[1] {
                    Expr::Literal(value, _) => {
                        value.cast_to(&ArrowDataType::Int64).map_err(|e| {
                            ConnectError::Sql(datafusion::error::DataFusionError::from(e))
                        })?
                    }
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "nth_value offset must be a positive integer literal, got {other}"
                        )));
                    }
                };
                if !matches!(offset, ScalarValue::Int64(Some(value)) if value > 0) {
                    return Err(ConnectError::UnsupportedPlan(
                        "nth_value offset must be greater than zero".into(),
                    ));
                }
            }
            let mut window_function =
                datafusion::logical_expr::expr::WindowFunction::new(udf, arguments);
            if let Some(index) = ignore_nulls_index {
                let ignore_nulls = match connect_expression(&unresolved.arguments[index], session)?
                {
                    Expr::Literal(ScalarValue::Boolean(Some(value)), _) => value,
                    other => {
                        return Err(ConnectError::UnsupportedPlan(format!(
                            "{name} ignoreNulls must be a non-NULL Boolean literal, got {other}"
                        )));
                    }
                };
                window_function.params.null_treatment = Some(if ignore_nulls {
                    datafusion::logical_expr::expr::NullTreatment::IgnoreNulls
                } else {
                    datafusion::logical_expr::expr::NullTreatment::RespectNulls
                });
            }
            Expr::WindowFunction(Box::new(window_function))
        }
        _ => connect_expression(function, session)?,
    };
    let mut function = match function {
        Expr::WindowFunction(function) => *function,
        Expr::AggregateFunction(function) => {
            let params = function.params;
            let mut window_function =
                datafusion::logical_expr::expr::WindowFunction::new(function.func, params.args);
            window_function.params.filter = params.filter;
            window_function.params.null_treatment = params.null_treatment;
            window_function.params.distinct = params.distinct;
            window_function
        }
        _ => {
            return Err(ConnectError::UnsupportedPlan(
                "Connect Window requires a native window function".into(),
            ));
        }
    };
    let function_name = function.fun.name().to_ascii_lowercase();
    let spark_int_rank = matches!(
        function_name.as_str(),
        "row_number" | "rank" | "dense_rank" | "ntile"
    );
    let is_aggregate = matches!(
        function.fun,
        datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(_)
    );
    if !is_aggregate
        && !matches!(
        function_name.as_str(),
        "first_value"
            | "last_value"
            | "lead"
            | "lag"
            | "nth_value"
            | "row_number"
            | "rank"
            | "dense_rank"
            | "percent_rank"
            | "cume_dist"
            | "ntile"
    ) {
        return Err(ConnectError::UnsupportedPlan(format!(
            "Connect Window function {} is not supported natively",
            function.fun.name()
        )));
    }

    function.params.partition_by = window
        .partition_spec
        .iter()
        .map(|expression| connect_expression(expression, session))
        .collect::<Result<Vec<_>, _>>()?;
    function.params.order_by = window
        .order_spec
        .iter()
        .map(|order| connect_sort_order(order, session))
        .collect::<Result<Vec<_>, _>>()?;
    let range_order_type = if input_schema.is_some()
        && window.order_spec.len() == 1
        && window.frame_spec.as_deref().is_some_and(|frame| {
            proto::expression::window::window_frame::FrameType::try_from(frame.frame_type)
                .ok()
                == Some(proto::expression::window::window_frame::FrameType::Range)
                && [&frame.lower, &frame.upper].into_iter().any(|boundary| {
                    boundary.as_ref().is_some_and(|boundary| {
                        matches!(
                            boundary.boundary,
                            Some(proto::expression::window::window_frame::frame_boundary::Boundary::Value(_))
                        )
                    })
                })
        })
    {
        let order = function
            .params
            .order_by
            .first()
            .ok_or_else(|| ConnectError::UnsupportedPlan("RANGE frame has no ORDER BY expression".into()))?;
        let datafusion_schema = datafusion::common::DFSchema::try_from(input_schema.unwrap().clone())
            .map_err(|error| ConnectError::UnsupportedPlan(error.to_string()))?;
        Some(
            datafusion::logical_expr::ExprSchemable::get_type(
                order.expr.as_ref(),
                &datafusion_schema,
            )
            .map_err(|e| ConnectError::Sql(datafusion::error::DataFusionError::from(e)))?,
        )
    } else {
        None
    };

    function.params.window_frame = match window.frame_spec.as_deref() {
        Some(frame) => {
            connect_window_frame(frame, window.order_spec.len(), range_order_type, session)?
        }
        None => datafusion::logical_expr::WindowFrame::new(
            (!function.params.order_by.is_empty()).then_some(false),
        ),
    };
    let expression = Expr::WindowFunction(Box::new(function));
    if spark_int_rank {
        Ok(datafusion::logical_expr::expr_fn::cast(
            expression,
            ArrowDataType::Int32,
        ))
    } else {
        Ok(expression)
    }
}

fn connect_window_frame(
    frame: &proto::expression::window::WindowFrame,
    order_by_count: usize,
    range_order_type: Option<ArrowDataType>,
    session: &NativeSession,
) -> Result<datafusion::logical_expr::WindowFrame, ConnectError> {
    use datafusion::logical_expr::{WindowFrame, WindowFrameBound, WindowFrameUnits};
    use proto::expression::window::window_frame::{FrameType, frame_boundary::Boundary};

    let units = match FrameType::try_from(frame.frame_type).ok() {
        Some(FrameType::Row) => WindowFrameUnits::Rows,
        Some(FrameType::Range) => WindowFrameUnits::Range,
        _ => {
            return Err(ConnectError::UnsupportedPlan(
                "Connect window frame type is not supported".into(),
            ));
        }
    };
    let lower = frame.lower.as_deref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Window frame has no lower boundary".into())
    })?;
    let upper = frame.upper.as_deref().ok_or_else(|| {
        ConnectError::UnsupportedPlan("Window frame has no upper boundary".into())
    })?;
    let has_range_offset = matches!(units, WindowFrameUnits::Range)
        && [&lower.boundary, &upper.boundary]
            .into_iter()
            .any(|boundary| matches!(boundary, Some(Boundary::Value(_))));
    if has_range_offset && order_by_count != 1 {
        return Err(ConnectError::UnsupportedPlan(
            "RANGE frame offsets require exactly one ORDER BY expression".into(),
        ));
    }

    let boundary = |boundary: &proto::expression::window::window_frame::FrameBoundary,
                    is_lower: bool|
     -> Result<WindowFrameBound, ConnectError> {
        match boundary.boundary.as_ref() {
            Some(Boundary::CurrentRow(true)) => Ok(WindowFrameBound::CurrentRow),
            Some(Boundary::CurrentRow(false)) => Err(ConnectError::UnsupportedPlan(
                "Window current-row boundary must be true".into(),
            )),
            Some(Boundary::Unbounded(true)) => Ok(if is_lower {
                WindowFrameBound::Preceding(datafusion::common::ScalarValue::UInt64(None))
            } else {
                WindowFrameBound::Following(datafusion::common::ScalarValue::UInt64(None))
            }),
            Some(Boundary::Unbounded(false)) => Err(ConnectError::UnsupportedPlan(
                "Window unbounded boundary must be true".into(),
            )),
            Some(Boundary::Value(expression)) => {
                let expression = connect_expression(expression, session)?;
                let offset = connect_window_frame_offset(&expression).ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "ROWS/RANGE frame offsets must be constant signed integers".into(),
                    )
                })?;
                if offset == 0 {
                    return Ok(WindowFrameBound::CurrentRow);
                }
                let magnitude = offset.unsigned_abs();
                let magnitude = if matches!(units, WindowFrameUnits::Range) {
                    let magnitude = i64::try_from(magnitude).map_err(|_| {
                        ConnectError::UnsupportedPlan(
                            "RANGE frame offset exceeds the supported signed integer range".into(),
                        )
                    })?;
                    let magnitude = datafusion::common::ScalarValue::Int64(Some(magnitude));
                    match range_order_type.as_ref() {
                        Some(data_type) if data_type.is_numeric() => {
                            magnitude.cast_to(data_type).map_err(ConnectError::Sql)?
                        }
                        Some(data_type) => {
                            return Err(ConnectError::UnsupportedPlan(format!(
                                "numeric RANGE offsets require a numeric ORDER BY expression, got {data_type}"
                            )));
                        }
                        None => magnitude,
                    }
                } else {
                    datafusion::common::ScalarValue::UInt64(Some(magnitude))
                };
                Ok(if offset < 0 {
                    WindowFrameBound::Preceding(magnitude)
                } else {
                    WindowFrameBound::Following(magnitude)
                })
            }
            None => Err(ConnectError::UnsupportedPlan(
                "Window frame boundary is unset".into(),
            )),
        }
    };

    Ok(WindowFrame::new_bounds(
        units,
        boundary(lower, true)?,
        boundary(upper, false)?,
    ))
}

fn connect_window_frame_offset(expression: &Expr) -> Option<i64> {
    use datafusion::common::ScalarValue;

    match expression {
        Expr::Literal(value, _) => match value {
            ScalarValue::Int8(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int16(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int32(Some(value)) => Some(i64::from(*value)),
            ScalarValue::Int64(Some(value)) => Some(*value),
            ScalarValue::UInt8(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt16(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt32(Some(value)) => Some(i64::from(*value)),
            ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok(),
            _ => None,
        },
        Expr::Negative(expression) => connect_window_frame_offset(expression)?.checked_neg(),
        _ => None,
    }
}

pub mod server;

#[cfg(test)]
mod approx_quantile_resolver_tests {
    use super::resolve_approx_quantile_columns;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn case_sensitive_resolution_requires_exact_column_names() {
        let schema = Schema::new(vec![Field::new("Value", DataType::Int32, false)]);
        let exact = resolve_approx_quantile_columns(&schema, &["Value".into()], true)
            .expect("exact case-sensitive name should resolve");
        assert_eq!(exact, ["Value"]);

        let mismatched = resolve_approx_quantile_columns(&schema, &["value".into()], true)
            .expect_err("case-mismatched name should not resolve");
        assert!(mismatched.to_string().contains("does not exist"));
    }

    #[test]
    fn unicode_identifiers_use_spark_simple_case_mappings() {
        let schema = Schema::new(vec![Field::new("Σ", DataType::Int32, false)]);
        let resolved = resolve_approx_quantile_columns(&schema, &["ς".into()], false)
            .expect("Greek final sigma should match capital sigma like Java equalsIgnoreCase");
        assert_eq!(resolved, ["Σ"]);

        let kelvin_schema = Schema::new(vec![Field::new("K", DataType::Int32, false)]);
        let resolved = resolve_approx_quantile_columns(&kelvin_schema, &["k".into()], false)
            .expect("Kelvin sign should match K under Unicode case-insensitive resolution");
        assert_eq!(resolved, ["K"]);

        let sharp_s_schema = Schema::new(vec![Field::new("ß", DataType::Int32, false)]);
        let not_equal = resolve_approx_quantile_columns(&sharp_s_schema, &["s".into()], false)
            .expect_err("full uppercase expansion must not create a false identifier match");
        assert!(not_equal.to_string().contains("does not exist"));
    }
}

/// Materializa uma consulta para tabela em memória respeitando os limites locais.
async fn collect_memory_table_partitions(
    query: &engine_sql::NativeQuery,
) -> Result<Vec<Vec<datafusion::arrow::record_batch::RecordBatch>>, ConnectError> {
    const MAX_TABLE_ROWS: usize = 1_000_000;
    const MAX_TABLE_ARROW_BYTES: usize = 128 * 1024 * 1024;
    const MAX_TABLE_BATCHES: usize = 1_000_000;
    let mut total_rows = 0_usize;
    let mut total_bytes = 0_usize;
    let mut total_batches = 0_usize;
    let mut partitions = Vec::new();
    for mut stream in query.execute_stream_partitioned().await? {
        let mut partition = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            total_rows = total_rows.checked_add(batch.num_rows()).ok_or_else(|| {
                ConnectError::UnsupportedPlan("session-memory table row count overflow".into())
            })?;
            total_bytes = total_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or_else(|| {
                    ConnectError::UnsupportedPlan(
                        "session-memory table Arrow byte count overflow".into(),
                    )
                })?;
            total_batches = total_batches.checked_add(1).ok_or_else(|| {
                ConnectError::UnsupportedPlan("session-memory table batch count overflow".into())
            })?;
            if total_rows > MAX_TABLE_ROWS
                || total_bytes > MAX_TABLE_ARROW_BYTES
                || total_batches > MAX_TABLE_BATCHES
            {
                return Err(ConnectError::UnsupportedPlan(format!(
                    "session-memory table writes support at most {MAX_TABLE_ROWS} rows, {MAX_TABLE_ARROW_BYTES} Arrow bytes, or {MAX_TABLE_BATCHES} batches"
                )));
            }
            partition.push(batch);
        }
        partitions.push(partition);
    }
    Ok(partitions)
}

type TablePartitions = Vec<Vec<datafusion::arrow::record_batch::RecordBatch>>;

/// Conversões aceitas pela política ANSI de store assignment do Spark.
fn ansi_store_assignable(
    from: &datafusion::arrow::datatypes::DataType,
    to: &datafusion::arrow::datatypes::DataType,
) -> bool {
    use datafusion::arrow::datatypes::DataType::*;
    let numeric = |t: &datafusion::arrow::datatypes::DataType| {
        t.is_numeric() || matches!(t, Decimal128(..) | Decimal256(..))
    };
    let datetime =
        |t: &datafusion::arrow::datatypes::DataType| matches!(t, Date32 | Date64 | Timestamp(..));
    // Nested types element by element, whatever their field names and
    // nullability (table columns are nullable; the cast relaxes them).
    match (from, to) {
        (List(f) | LargeList(f) | FixedSizeList(f, _), List(t) | LargeList(t))
        | (Map(f, _), Map(t, _)) => return ansi_store_assignable(f.data_type(), t.data_type()),
        (Struct(f), Struct(t)) => {
            return f.len() == t.len()
                && f.iter()
                    .zip(t.iter())
                    .all(|(f, t)| ansi_store_assignable(f.data_type(), t.data_type()));
        }
        _ => {}
    }
    from == to
        || matches!(from, Null)
        || matches!(to, Utf8 | LargeUtf8 | Utf8View)
        || (numeric(from) && numeric(to))
        || (datetime(from) && datetime(to))
        || (matches!(from, Binary | LargeBinary | BinaryView)
            && matches!(to, Binary | LargeBinary | BinaryView))
}

/// Ajusta lotes ao schema de uma tabela existente: por nome (`saveAsTable`
/// append, V2 append) ou por posição (`insertInto`), com casts ANSI que
/// falham em overflow, como `spark.sql.storeAssignmentPolicy=ANSI`.
fn conform_to_table_schema(
    table: &str,
    input: &SchemaRef,
    partitions: TablePartitions,
    target: &SchemaRef,
    by_name: bool,
) -> Result<TablePartitions, ConnectError> {
    use datafusion::arrow::compute::{CastOptions, cast_with_options};
    let quoted = |fields: &datafusion::arrow::datatypes::Fields| {
        fields
            .iter()
            .map(|field| format!("`{}`", field.name()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    if !by_name && input.fields().len() != target.fields().len() {
        let reason = if input.fields().len() > target.fields().len() {
            ("TOO_MANY_DATA_COLUMNS", "too many data columns")
        } else {
            ("NOT_ENOUGH_DATA_COLUMNS", "not enough data columns")
        };
        return Err(ConnectError::UnsupportedPlan(format!(
            "[INSERT_COLUMN_ARITY_MISMATCH.{}] Cannot write to {table}, the reason is {}:\nTable columns: {}.\nData columns: {}.",
            reason.0,
            reason.1,
            quoted(target.fields()),
            quoted(input.fields())
        )));
    }
    let mut sources = Vec::with_capacity(target.fields().len());
    for (position, field) in target.fields().iter().enumerate() {
        let index = if by_name {
            // spark.sql.caseSensitive=false por padrão.
            let matches = input
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, candidate)| candidate.name().eq_ignore_ascii_case(field.name()))
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            match matches.as_slice() {
                [index] => *index,
                [] => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] Cannot write incompatible data for the table {table}: Cannot find data for the output column `{}`.",
                        field.name()
                    )));
                }
                _ => {
                    return Err(ConnectError::UnsupportedPlan(format!(
                        "[INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME] Cannot write incompatible data for the table {table}: Ambiguous column name in the input data `{}`.",
                        field.name()
                    )));
                }
            }
        } else {
            position
        };
        let from = input.field(index).data_type();
        if !ansi_store_assignable(from, field.data_type()) {
            return Err(ConnectError::UnsupportedPlan(format!(
                "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data for the table {table}: Cannot safely cast `{}` \"{}\" to \"{}\".",
                field.name(),
                spark_type_name(from),
                spark_type_name(field.data_type())
            )));
        }
        sources.push(index);
    }
    if by_name && input.fields().len() > target.fields().len() {
        let extra = input
            .fields()
            .iter()
            .enumerate()
            .filter(|(index, _)| !sources.contains(index))
            .map(|(_, field)| format!("`{}`", field.name()))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(ConnectError::UnsupportedPlan(format!(
            "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] Cannot write incompatible data for the table {table}: Cannot write extra columns {extra}."
        )));
    }
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    partitions
        .into_iter()
        .map(|partition| {
            partition
                .into_iter()
                .map(|batch| {
                    let columns = sources
                        .iter()
                        .zip(target.fields())
                        .map(|(&index, field)| {
                            let column = batch.column(index);
                            if column.data_type() == field.data_type() {
                                return Ok(column.clone());
                            }
                            let renamed =
                                engine_sql::spark_struct_cast::with_names_of(column, field.data_type())
                                    .map_err(ConnectError::Sql)?;
                            cast_with_options(&renamed, field.data_type(), &options).map_err(|_| {
                                ConnectError::UnsupportedPlan(format!(
                                    "[CAST_OVERFLOW_IN_TABLE_INSERT] Fail to assign a value of \"{}\" type to the \"{}\" type column or variable `{}` due to an overflow. Use `try_cast` on the input value to tolerate overflow and return NULL instead.",
                                    spark_type_name(column.data_type()),
                                    spark_type_name(field.data_type()),
                                    field.name()
                                ))
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    datafusion::arrow::record_batch::RecordBatch::try_new(target.clone(), columns)
                        .map_err(|error| {
                            ConnectError::UnsupportedPlan(format!(
                                "[NOT_NULL_ASSERT_VIOLATION] cannot write to table {table}: {error}"
                            ))
                        })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .collect()
}

/// Nome do tipo como o Spark imprime em mensagens (`"INT"`, `"STRING"`).
fn spark_type_name(data_type: &ArrowDataType) -> String {
    arrow_type_to_spark_ddl(data_type)
        .map(|name| name.to_ascii_uppercase())
        .unwrap_or_else(|_| data_type.to_string())
}

/// `StructType.catalogString`: `struct<a:int,b:string>`.
fn catalog_string(fields: &datafusion::arrow::datatypes::Fields) -> Result<String, ConnectError> {
    let fields = fields
        .iter()
        .map(|field| {
            Ok(format!(
                "{}:{}",
                field.name(),
                spark_simple_string(field.data_type())?
            ))
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;
    Ok(format!("struct<{}>", fields.join(",")))
}

/// `StructField`/`ArrayType`/`MapType.buildFormattedString` do Spark.
fn spark_tree_field(
    out: &mut String,
    prefix: &str,
    name: &str,
    data_type: &ArrowDataType,
    nullable: Option<bool>,
    nullable_label: &str,
    depth: i32,
) -> Result<(), ConnectError> {
    use ArrowDataType as DataType;
    if depth <= 0 {
        return Ok(());
    }
    let escaped = escape_meta_characters(name);
    out.push_str(&format!(
        "{prefix}-- {escaped}: {}",
        spark_type_name_for_tree(data_type)?
    ));
    if let Some(nullable) = nullable {
        out.push_str(&format!(" ({nullable_label} = {nullable})"));
    }
    out.push('\n');
    let child = format!("{prefix}    |");
    match data_type {
        DataType::Struct(fields) => {
            for field in fields {
                spark_tree_field(
                    out,
                    &child,
                    field.name(),
                    field.data_type(),
                    Some(field.is_nullable()),
                    "nullable",
                    depth - 1,
                )?;
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _) => {
            spark_tree_field(
                out,
                &child,
                "element",
                field.data_type(),
                Some(field.is_nullable()),
                "containsNull",
                depth - 1,
            )?;
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fields) = entries.data_type() {
                if fields.len() == 2 {
                    spark_tree_field(
                        out,
                        &child,
                        "key",
                        fields[0].data_type(),
                        None,
                        "",
                        depth - 1,
                    )?;
                    spark_tree_field(
                        out,
                        &child,
                        "value",
                        fields[1].data_type(),
                        Some(fields[1].is_nullable()),
                        "valueContainsNull",
                        depth - 1,
                    )?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

/// `DataType.typeName` do Spark (`integer`, `long`, `array`...).
fn spark_type_name_for_tree(data_type: &ArrowDataType) -> Result<String, ConnectError> {
    use ArrowDataType as DataType;
    Ok(match data_type {
        DataType::Int8 => "byte".into(),
        DataType::Int16 => "short".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "long".into(),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _) => "array".into(),
        DataType::Map(_, _) => "map".into(),
        DataType::Struct(_) => "struct".into(),
        DataType::Time32(_) | DataType::Time64(_) => "time(6)".into(),
        other => arrow_type_to_spark_ddl(other)?,
    })
}

/// Troca literais por colunas com o texto do Spark para gerar nomes como
/// `count(1)` em vez de `count(Int32(1))`.
fn spark_literal_names(expression: Expr) -> Result<Expr, datafusion::error::DataFusionError> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    Ok(expression
        .transform(|node| match &node {
            Expr::Literal(value, _) => {
                let text = value
                    .to_array()
                    .ok()
                    .and_then(|array| spark_pretty_string(&array, 0).ok())
                    .unwrap_or_else(|| value.to_string());
                Ok(Transformed::yes(Expr::Column(
                    datafusion::common::Column::new_unqualified(text),
                )))
            }
            _ => Ok(Transformed::no(node)),
        })?
        .data)
}

/// `DataType.simpleString` do Spark (`int`, `array<int>`, `struct<a:int>`).
fn spark_simple_string(data_type: &ArrowDataType) -> Result<String, ConnectError> {
    use ArrowDataType as DataType;
    Ok(match data_type {
        DataType::Struct(fields) => catalog_string(fields)?,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _) => {
            format!("array<{}>", spark_simple_string(field.data_type())?)
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "map<{},{}>",
                spark_simple_string(fields[0].data_type())?,
                spark_simple_string(fields[1].data_type())?
            ),
            _ => arrow_type_to_spark_ddl(data_type)?,
        },
        other => arrow_type_to_spark_ddl(other)?,
    })
}

/// Tabela ou view temporária resolvida por `spark.catalog.*`.
enum CatalogObject {
    Table(catalog::CatalogTable),
    TempView(String, SchemaRef),
}

struct CatalogDatabaseRow {
    name: String,
    description: Option<String>,
    location: String,
}

/// Separa `a.b.c` (com crases) nas partes normalizadas em minúsculas.
fn parse_name_parts(name: &str) -> Result<Vec<String>, ConnectError> {
    match catalog::parse_catalog_statement(&format!("DROP TABLE {name}")) {
        Some(Ok(catalog::CatalogStatement::DropTable { name, .. })) => Ok(name),
        _ => Err(ConnectError::UnsupportedPlan(format!(
            "[PARSE_SYNTAX_ERROR] Syntax error: invalid table identifier {name:?}."
        ))),
    }
}

/// Classe V1 do Spark para cada provider (`getSimpleName` em mensagens).
fn file_format_class(provider: &str) -> &str {
    match provider {
        "parquet" => "ParquetFileFormat",
        "csv" => "CSVFileFormat",
        "json" => "JsonFileFormat",
        "orc" => "OrcFileFormat",
        "text" => "TextFileFormat",
        other => other,
    }
}

/// `CatalogUtils.normalizePartCols`: casa nomes sem diferenciar caixa.
fn normalize_partition_columns(
    table_name: &str,
    fields: &datafusion::arrow::datatypes::Fields,
    columns: &[String],
) -> Result<Vec<String>, ConnectError> {
    normalize_columns(table_name, fields, columns, "partition")
}

fn normalize_columns(
    table_name: &str,
    fields: &datafusion::arrow::datatypes::Fields,
    columns: &[String],
    column_type: &str,
) -> Result<Vec<String>, ConnectError> {
    columns
        .iter()
        .map(|column| {
            fields
                .iter()
                .find(|field| field.name().eq_ignore_ascii_case(column))
                .map(|field| field.name().clone())
                .ok_or_else(|| {
                    let defined = fields
                        .iter()
                        .map(|field| format!("`{}`", field.name()))
                        .collect::<Vec<_>>()
                        .join(", ");
                    ConnectError::UnsupportedPlan(format!(
                        "[COLUMN_NOT_DEFINED_IN_TABLE] {column_type} column `{column}` is not defined in table {table_name}, defined table columns are: {defined}."
                    ))
                })
        })
        .collect()
}

/// `DataFrameWriter.isBucketed`/`assertNotBucketed` do Spark.
fn assert_not_bucketed(write: &proto::WriteOperation, operation: &str) -> Result<(), ConnectError> {
    if write.bucket_by.is_none() && !write.sort_column_names.is_empty() {
        return Err(ConnectError::UnsupportedPlan(
            "[SORT_BY_WITHOUT_BUCKETING] sortBy must be used together with bucketBy. SQLSTATE: 42601".into(),
        ));
    }
    if write.bucket_by.is_some() {
        return Err(ConnectError::UnsupportedPlan(
            if write.sort_column_names.is_empty() {
                format!(
                    "[_LEGACY_ERROR_TEMP_1312] '{operation}' does not support bucketBy right now."
                )
            } else {
                format!(
                    "[_LEGACY_ERROR_TEMP_1313] '{operation}' does not support bucketBy and sortBy right now."
                )
            },
        ));
    }
    Ok(())
}

/// `BucketSpec` pedido pelo writer, com a validação de `numBuckets` do Spark.
fn requested_bucket_spec(
    write: &proto::WriteOperation,
) -> Result<Option<catalog::BucketSpec>, ConnectError> {
    const MAX_BUCKETS: i32 = 100_000; // spark.sql.sources.bucketing.maxBuckets
    let Some(bucket) = write.bucket_by.as_ref() else {
        if !write.sort_column_names.is_empty() {
            return Err(ConnectError::UnsupportedPlan(
                "[SORT_BY_WITHOUT_BUCKETING] sortBy must be used together with bucketBy. SQLSTATE: 42601".into(),
            ));
        }
        return Ok(None);
    };
    if bucket.num_buckets <= 0 || bucket.num_buckets > MAX_BUCKETS {
        return Err(ConnectError::UnsupportedPlan(format!(
            "[INVALID_BUCKET_COUNT] Number of buckets should be greater than 0 but less than or equal to bucketing.maxBuckets (`{MAX_BUCKETS}`). Got `{}`.",
            bucket.num_buckets
        )));
    }
    Ok(Some(catalog::BucketSpec {
        num_buckets: bucket.num_buckets as usize,
        bucket_columns: bucket.bucket_column_names.clone(),
        sort_columns: write.sort_column_names.clone(),
    }))
}

/// `CatalogUtils.normalizeBucketSpec`: nomes resolvidos sem diferenciar maiúsculas.
fn normalize_bucket_spec(
    table_name: &str,
    fields: &datafusion::arrow::datatypes::Fields,
    spec: Option<catalog::BucketSpec>,
) -> Result<Option<catalog::BucketSpec>, ConnectError> {
    let Some(spec) = spec else {
        return Ok(None);
    };
    Ok(Some(catalog::BucketSpec {
        num_buckets: spec.num_buckets,
        bucket_columns: normalize_columns(table_name, fields, &spec.bucket_columns, "bucket")?,
        sort_columns: normalize_columns(table_name, fields, &spec.sort_columns, "sort")?,
    }))
}

/// Identificador SQL entre crases (dialeto Spark do parser).
fn quote_sql_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `overwrite(lit(true))` vira truncate no Spark.
fn is_literal_true(expression: Option<&proto::Expression>) -> bool {
    matches!(
        expression.and_then(|expression| expression.expr_type.as_ref()),
        Some(proto::expression::ExprType::Literal(
            proto::expression::Literal {
                literal_type: Some(proto::expression::literal::LiteralType::Boolean(true)),
                ..
            }
        ))
    )
}

/// `toSQLId`: cada parte do nome entre crases.
fn quote_name_parts(name: &str) -> String {
    name.split('.')
        .map(|part| format!("`{}`", part.trim_matches('`')))
        .collect::<Vec<_>>()
        .join(".")
}

#[cfg(test)]
mod restricted_sql_tests {
    use super::restricted_sql_ok;

    #[test]
    fn only_single_queries_and_table_inserts() {
        for ok in [
            "SELECT * FROM main.default.t",
            "  -- c\n WITH x AS (SELECT 1) SELECT * FROM x;",
            "INSERT INTO main.default.t VALUES (1, 'a')",
            "INSERT OVERWRITE TABLE main.default.t SELECT * FROM main.default.u",
            "(SELECT 1) UNION ALL (SELECT 2)",
        ] {
            assert!(restricted_sql_ok(ok), "{ok}");
        }
        for denied in [
            "SELECT 1; DROP TABLE main.default.t",
            "INSERT OVERWRITE DIRECTORY '/tmp/x' SELECT 1",
            "INSERT OVERWRITE LOCAL DIRECTORY '/tmp/x' SELECT 1",
            "FROM main.default.t INSERT OVERWRITE DIRECTORY '/tmp/x' SELECT *",
            "CREATE TABLE x AS SELECT 1",
            "SELECT * INTO newt FROM main.default.t",
            "SELECT 1 UNION SELECT * INTO newt FROM main.default.t",
            "WITH c AS (SELECT * INTO newt FROM main.default.t) SELECT 1",
            "SET spark.sql.warehouse.dir=/tmp",
            "CREATE TEMPORARY FUNCTION f AS 'x'",
            "ADD JAR /tmp/x.jar",
            "DROP TABLE main.default.t",
            "not sql at all",
        ] {
            assert!(!restricted_sql_ok(denied), "{denied}");
        }
    }

    #[tokio::test]
    async fn restricted_sessions_cannot_read_binary_file_paths() {
        let dir = std::env::temp_dir().join(format!("spark-rust-restricted-bin-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("secret"), "s").unwrap();
        let session = super::ConnectSession::for_principal(None, true);
        let query = format!("SELECT * FROM binaryFile.`{}`", dir.display());
        let error = session.run_sql_unmapped(&query).await.err().expect("denied");
        assert!(error.to_string().contains("INSUFFICIENT_PERMISSIONS"), "{error}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn restricted_sessions_cannot_read_file_tags() {
        let dir = std::env::temp_dir().join(format!("spark-rust-restricted-json-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("k=1")).unwrap();
        std::fs::write(dir.join("k=1").join("a.json"), "{\"a\":1}\n").unwrap();
        let session = super::ConnectSession::for_principal(None, true);
        let query = format!("SELECT input_file_name() FROM json.`{}`", dir.display());
        // Denied while planning (eager file tags) or by the analyzer rule.
        let error = match session.run_sql_unmapped(&query).await {
            Ok(query) => query.collect().await.err().expect("denied").to_string(),
            Err(error) => error.to_string(),
        };
        assert!(error.to_string().contains("INSUFFICIENT_PERMISSIONS"), "{error}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod local_relation_metadata_regression {
    use super::*;

    #[tokio::test]
    async fn local_relation_retains_json_field_metadata_in_plan_and_results() {
        let physical = Arc::new(Schema::new(vec![Field::new("value",ArrowDataType::Int32,false)]));
        let batch=RecordBatch::try_new(physical.clone(),vec![Arc::new(datafusion::arrow::array::Int32Array::from(vec![1,2]))]).unwrap();
        let mut data=Vec::new();
        { let mut writer=datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut data,&physical).unwrap();writer.write(&batch).unwrap();writer.finish().unwrap(); }
        let metadata=serde_json::json!({"ml_attr":{"num_attrs":1,"attrs":{"numeric":[{"idx":0,"name":"a"}]}},"tag":"retained"});
        let declared=serde_json::json!({"type":"struct","fields":[{"name":"value","type":"integer","nullable":false,"metadata":metadata}]}).to_string();
        let relation=proto::Relation{common:None,rel_type:Some(proto::relation::RelType::LocalRelation(proto::LocalRelation{data:Some(data),schema:Some(declared)}))};
        let session=ConnectSession::new();let query=session.plan_relation(&relation).await.unwrap();
        assert_eq!(serde_json::from_str::<serde_json::Value>(&arrow_metadata_to_connect(query.arrow_schema().field(0).metadata()).unwrap()).unwrap(),metadata);
        let batches=query.collect().await.unwrap();
        assert_eq!(batches.iter().map(|batch|batch.num_rows()).sum::<usize>(),2);
        assert_eq!(serde_json::from_str::<serde_json::Value>(&arrow_metadata_to_connect(batches[0].schema().field(0).metadata()).unwrap()).unwrap(),metadata);
    }
}

#[cfg(test)]
mod managed_create_table_tests {
    #[test]
    fn parses_using_without_location() {
        let create =
            super::parse_managed_create_table("CREATE TABLE tx1 (name STRING, age INT) USING parquet")
                .expect("parsed");
        assert_eq!(create.format, "parquet");
        assert_eq!(create.columns.len(), 2);
        assert!(super::parse_managed_create_table("CREATE TABLE t2 USING parquet AS SELECT 1 a").is_some());
        assert!(
            super::parse_managed_create_table("CREATE TABLE t (id INT, p INT) USING csv PARTITIONED BY (p)")
                .is_some_and(|c| c.partition_by == ["p"])
        );
    }
}

/// Table property holding `COMMENT ON TABLE`; Spark keeps the comment apart
/// from TBLPROPERTIES, so it is hidden from them.
const TABLE_COMMENT_PROPERTY: &str = "__spark_rust.comment";
/// Prefix of the column `DEFAULT` expressions kept with a table.
const COLUMN_DEFAULT_PREFIX: &str = "__spark_rust.default.";

/// TBLPROPERTIES as Spark shows them (internal entries left out).
fn visible_table_properties(
    properties: &std::collections::BTreeMap<String, String>,
) -> Vec<(&String, &String)> {
    properties
        .iter()
        .filter(|(key, _)| !key.starts_with("__spark_rust."))
        .collect()
}

/// `Created Time` of DESCRIBE EXTENDED: the location's modification time,
/// in Java's `Date.toString` layout (UTC).
/// `(format, path)` of `spark.read.format(f).load(path)` with no schema,
/// options or filters, over one existing local path.
fn plain_file_read(relation: &proto::Relation) -> Option<(String, String)> {
    let Some(proto::relation::RelType::Read(read)) = &relation.rel_type else {
        return None;
    };
    let Some(proto::read::ReadType::DataSource(source)) = &read.read_type else {
        return None;
    };
    let format = source.format.as_deref()?.to_ascii_lowercase();
    let [path] = source.paths.as_slice() else {
        return None;
    };
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    (matches!(format.as_str(), "json" | "parquet" | "orc" | "text")
        && source.schema.as_deref().is_none_or(str::is_empty)
        && source.options.is_empty()
        && source.predicates.is_empty()
        && !engine_sql::is_object_store_path(path)
        && std::path::Path::new(local).exists())
    .then(|| (format, local.to_owned()))
}

fn spark_created_time(location: &std::path::Path) -> String {
    let seconds = std::fs::metadata(location)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_secs() as i64);
    engine_sql::jvm_date_string(seconds)
}

/// Spark Connect does not ship nanosecond timestamps to clients: results and
/// schemas holding them fail with Spark's UNSUPPORTED_OPERATION.
fn reject_nanosecond_timestamps(schema: &Schema) -> Result<(), ConnectError> {
    fn find(data_type: &ArrowDataType) -> Option<&'static str> {
        use datafusion::arrow::datatypes::TimeUnit;
        match data_type {
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => Some("timestamp_ltz_nanos"),
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, None) => Some("timestamp_ntz_nanos"),
            ArrowDataType::List(f) | ArrowDataType::LargeList(f) | ArrowDataType::Map(f, _) => {
                find(f.data_type())
            }
            ArrowDataType::Struct(fields) => fields.iter().find_map(|f| find(f.data_type())),
            _ => None,
        }
    }
    match schema.fields().iter().find_map(|f| find(f.data_type())) {
        Some(name) => Err(ConnectError::UnsupportedPlan(format!(
            "[UNSUPPORTED_OPERATION] data type {name} {{\n  precision: 9\n}}\n is not supported."
        ))),
        None => Ok(()),
    }
}

const NANOS_FEATURE_NOT_ENABLED: &str = "[FEATURE_NOT_ENABLED] The feature Nanosecond-precision timestamp types is not enabled. Consider setting the config spark.sql.timestampNanosTypes.enabled to true to enable this capability. SQLSTATE: 56038";

/// `TIMESTAMP[_LTZ|_NTZ](p)` with p in 7..=9 outside quotes.
fn mentions_nanosecond_timestamp_type(sql: &str) -> bool {
    let upper = sql.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == b'\'' || c == b'"' || c == b'`' => quote = Some(c),
            None if upper[i..].starts_with("TIMESTAMP")
                && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')) =>
            {
                let mut rest = &upper[i + 9..];
                for suffix in ["_LTZ", "_NTZ"] {
                    if let Some(tail) = rest.strip_prefix(suffix) {
                        rest = tail;
                    }
                }
                let rest = rest.trim_start();
                if let Some(inner) = rest.strip_prefix('(') {
                    let digits = inner.trim_start().split(|c: char| !c.is_ascii_digit()).next();
                    if digits
                        .and_then(|d| d.parse::<u32>().ok())
                        .is_some_and(|p| (7..=9).contains(&p))
                    {
                        return true;
                    }
                }
            }
            None => {}
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod nanos_type_gate_tests {
    #[test]
    fn finds_nanosecond_types_outside_quotes() {
        assert!(super::mentions_nanosecond_timestamp_type("SELECT CAST(x AS TIMESTAMP(9))"));
        assert!(super::mentions_nanosecond_timestamp_type("select cast(x as timestamp_ntz (7))"));
        assert!(!super::mentions_nanosecond_timestamp_type("SELECT CAST(x AS TIMESTAMP(6))"));
        assert!(!super::mentions_nanosecond_timestamp_type("SELECT 'TIMESTAMP(9)'"));
        assert!(!super::mentions_nanosecond_timestamp_type("SELECT current_timestamp()"));
    }
}

/// Order `keys` like iterating Scala 2.13's `mutable.HashMap` that Spark's
/// freqItems collects into: by bucket `improved & (len - 1)`, then by the
/// improved hash. `len` is the table size after holding `peak` entries.
fn scala_hash_map_order(keys: &mut [ScalarValue], peak: usize) {
    let mut length = 16_usize;
    while peak as f64 > length as f64 * 0.75 {
        length *= 2;
    }
    let improved = |value: &ScalarValue| {
        let hash = spark_catalyst_hash(value);
        hash ^ ((hash as u32) >> 16) as i32
    };
    keys.sort_by_key(|value| {
        let hash = improved(value);
        ((hash as u32 as usize) & (length - 1), hash)
    });
}

/// Scala `##` of a Catalyst internal value (strings are `UTF8String`, hashed
/// with Murmur3 seed 42; numbers use Scala's cooperative numeric hash).
fn spark_catalyst_hash(value: &ScalarValue) -> i32 {
    fn long_hash(value: i64) -> i32 {
        if value as i32 as i64 == value {
            value as i32
        } else {
            (value ^ ((value as u64) >> 32) as i64) as i32
        }
    }
    fn double_hash(value: f64) -> i32 {
        let as_int = value as i32;
        if f64::from(as_int) == value {
            return as_int;
        }
        let as_long = value as i64;
        if as_long as f64 == value {
            return long_hash(as_long);
        }
        let as_float = value as f32;
        if f64::from(as_float) == value {
            // java.lang.Float.hashCode
            return as_float.to_bits() as i32;
        }
        // java.lang.Double.hashCode (NaN canonical).
        let bits = if value.is_nan() { 0x7ff8_0000_0000_0000 } else { value.to_bits() };
        (bits ^ (bits >> 32)) as i32
    }
    match value {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => spark_murmur3_bytes(text.as_bytes(), 42),
        ScalarValue::Boolean(Some(value)) => {
            if *value {
                1231
            } else {
                1237
            }
        }
        ScalarValue::Int8(Some(value)) => i32::from(*value),
        ScalarValue::Int16(Some(value)) => i32::from(*value),
        ScalarValue::Int32(Some(value)) => *value,
        ScalarValue::Int64(Some(value)) => long_hash(*value),
        ScalarValue::Float32(Some(value)) => {
            let value = *value;
            if f64::from(value as i32) == f64::from(value) {
                value as i32
            } else if (value as i64) as f32 == value {
                long_hash(value as i64)
            } else {
                // java.lang.Float.hashCode
                if value.is_nan() { 0x7fc0_0000 } else { value.to_bits() as i32 }
            }
        }
        ScalarValue::Float64(Some(value)) => double_hash(*value),
        ScalarValue::Date32(Some(value)) => *value,
        ScalarValue::TimestampMicrosecond(Some(value), _) => long_hash(*value),
        _ => 0,
    }
}

/// Spark's `Murmur3_x86_32.hashUnsafeBytes`: little-endian words, then each
/// remaining byte mixed on its own (sign-extended).
fn spark_murmur3_bytes(bytes: &[u8], seed: i32) -> i32 {
    fn mix_k1(k1: i32) -> i32 {
        k1.wrapping_mul(0xcc9e_2d51_u32 as i32)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    }
    fn mix_h1(h1: i32, k1: i32) -> i32 {
        (h1 ^ k1)
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64_u32 as i32)
    }
    let aligned = bytes.len() - bytes.len() % 4;
    let mut h1 = seed;
    for word in bytes[..aligned].chunks_exact(4) {
        h1 = mix_h1(h1, mix_k1(i32::from_le_bytes([word[0], word[1], word[2], word[3]])));
    }
    for &byte in &bytes[aligned..] {
        h1 = mix_h1(h1, mix_k1(i32::from(byte as i8)));
    }
    let mut h = h1 ^ bytes.len() as i32;
    h ^= ((h as u32) >> 16) as i32;
    h = h.wrapping_mul(0x85eb_ca6b_u32 as i32);
    h ^= ((h as u32) >> 13) as i32;
    h = h.wrapping_mul(0xc2b2_ae35_u32 as i32);
    h ^ ((h as u32) >> 16) as i32
}
