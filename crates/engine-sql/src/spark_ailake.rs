//! AI-Lake file support: standard Parquet data with AILK sections
//! (centroid + HNSW/IVF-PQ index) embedded before the footer, per
//! `docs/specs/FILE_FORMAT.md` of ailake-io/ai-lakehouse. Reading and
//! writing go through the upstream `ailake-file` Rust crate on both local
//! filesystems and cloud object storage (`s3://`, `gs://`, `abfss://`,
//! `oci://`), supporting single files, multi-file directories, configurable
//! vector storage/HNSW options, and kNN search via DataFrame options or the
//! `ailake_search(...)` SQL table-valued function.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeBinaryArray, Float32Array, Float32Builder, Float64Array, Int64Array,
    ListArray, ListBuilder, RecordBatch, UInt32Array,
};
use datafusion::arrow::compute::{concat_batches, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::Expr;

use crate::{spark_delta, spark_object_store};

const MAX_AILAKE_FILE_BYTES: u64 = 512 * 1024 * 1024;

/// Options for reading AI-Lake files or directories (including optional kNN pushdown).
#[derive(Debug, Clone, Default)]
pub struct AilakeReadOptions {
    /// Explicit vector column name to read/search (defaults to auto-discovery).
    pub embedding_column: Option<String>,
    /// When `true`, appends the decoded `List<Float32>` embedding column to returned rows.
    pub include_embeddings: bool,
    /// Optional query vector for kNN search over embedded HNSW/IVF-PQ indices.
    pub query_vector: Option<Vec<f32>>,
    /// Number of nearest neighbors to return when `query_vector` is set (default 10).
    pub k: Option<usize>,
    /// HNSW search beam width `ef` when `query_vector` is set (default 50).
    pub ef: Option<usize>,
}

/// Options for writing AI-Lake files or directories.
#[derive(Debug, Clone)]
pub struct AilakeWriteOptions {
    /// Vector column name in the input batches (defaults to `"embedding"` or sole vector column).
    pub embedding_column: Option<String>,
    /// Distance metric (`euclidean`/`l2`, `cosine`, `dot_product`/`inner_product`, `normalized_cosine`).
    pub metric: String,
    /// Vector storage precision (`f32`, `f16`, `i8`; defaults to `f16`).
    pub precision: Option<String>,
    /// Normalize vectors to unit L2 length before indexing.
    pub pre_normalize: bool,
    /// Optional HNSW `M` (connections per node).
    pub hnsw_m: Option<u32>,
    /// Optional HNSW `ef_construction`.
    pub hnsw_ef_construction: Option<u32>,
    /// Keep raw vectors alongside quantized/PQ index for reranking (default `true`).
    pub keep_raw_for_reranking: bool,
    /// Index algorithm (`"hnsw"` default, or `"auto"`).
    pub index_type: Option<String>,
    /// Overwrite existing target file/directory when `true`.
    pub overwrite: bool,
}

impl Default for AilakeWriteOptions {
    fn default() -> Self {
        Self {
            embedding_column: None,
            metric: "euclidean".to_owned(),
            precision: None,
            pre_normalize: false,
            hnsw_m: None,
            hnsw_ef_construction: None,
            keep_raw_for_reranking: true,
            index_type: None,
            overwrite: false,
        }
    }
}

fn parse_metric(name: &str) -> Result<ailake_core::VectorMetric> {
    Ok(match name.trim().to_ascii_lowercase().as_str() {
        "euclidean" | "l2" => ailake_core::VectorMetric::Euclidean,
        "cosine" => ailake_core::VectorMetric::Cosine,
        "dotproduct" | "dot_product" | "inner_product" | "ip" => {
            ailake_core::VectorMetric::DotProduct
        }
        "normalizedcosine" | "normalized_cosine" => ailake_core::VectorMetric::NormalizedCosine,
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported AiLake distance metric {other:?}"
            )));
        }
    })
}

fn parse_precision(name: &str) -> Result<ailake_core::VectorPrecision> {
    Ok(match name.trim().to_ascii_lowercase().as_str() {
        "f32" | "float32" | "float" => ailake_core::VectorPrecision::F32,
        "f16" | "float16" | "half" => ailake_core::VectorPrecision::F16,
        "i8" | "int8" => ailake_core::VectorPrecision::I8,
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported AiLake precision {other:?}; expected f32, f16, or i8"
            )));
        }
    })
}

/// Parse a query vector from a JSON array (`"[0.0, 1.0, 0.0]"`) or comma-separated floats (`"0.0, 1.0, 0.0"`).
pub fn parse_ailake_query_vector(raw: &str) -> Result<Vec<f32>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DataFusionError::Plan(
            "AiLake queryVector must not be empty".into(),
        ));
    }
    if trimmed.starts_with('[') {
        let parsed: Vec<f32> = serde_json::from_str(trimmed).map_err(|error| {
            DataFusionError::Plan(format!("invalid AiLake queryVector JSON {raw:?}: {error}"))
        })?;
        if parsed.is_empty() {
            return Err(DataFusionError::Plan(
                "AiLake queryVector must not be empty".into(),
            ));
        }
        if parsed.iter().any(|v| !v.is_finite()) {
            return Err(DataFusionError::Plan(
                "AiLake queryVector must contain only finite numbers".into(),
            ));
        }
        return Ok(parsed);
    }
    let mut out = Vec::new();
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.is_empty() {
            continue;
        }
        let value = token.parse::<f32>().map_err(|error| {
            DataFusionError::Plan(format!(
                "invalid float {token:?} in AiLake queryVector {raw:?}: {error}"
            ))
        })?;
        if !value.is_finite() {
            return Err(DataFusionError::Plan(
                "AiLake queryVector must contain only finite numbers".into(),
            ));
        }
        out.push(value);
    }
    if out.is_empty() {
        return Err(DataFusionError::Plan(
            "AiLake queryVector must not be empty".into(),
        ));
    }
    Ok(out)
}

/// Discover `(vector_column, dim)` from an AI-Lake file's bytes (works for
/// local files, object storage objects, two-pass KV files, and single-pass
/// trailer files).
fn discover_vector_column_from_bytes(
    bytes: &Bytes,
    preferred_column: Option<&str>,
) -> Result<(String, u32)> {
    use parquet::file::reader::FileReader as _;
    let parquet_reader =
        parquet::file::reader::SerializedFileReader::new(bytes.clone()).map_err(|error| {
            DataFusionError::Execution(format!("cannot read AiLake parquet footer: {error}"))
        })?;
    let probe_col = preferred_column.unwrap_or("");
    let ailk_reader = ailake_file::AilakeFileReader::new(bytes.clone(), probe_col, 0);
    let header = if let Some(col) = preferred_column {
        ailk_reader.read_header_for_column(col)
    } else {
        ailk_reader.read_header()
    }
    .map_err(|error| {
        DataFusionError::Plan(format!(
            "file has no valid AiLake AILK section (ailake.footer_offset / trailer): {error}"
        ))
    })?;
    let dim = header.dim;
    let element_bytes = match header.precision {
        ailake_file::Precision::F32 => 4_usize,
        ailake_file::Precision::F16 => 2_usize,
        ailake_file::Precision::I8 => 1_usize,
    };
    let vector_size = (dim as usize)
        .checked_mul(element_bytes)
        .ok_or_else(|| DataFusionError::Execution("AiLake vector size overflow".into()))?;
    let schema = parquet_reader.metadata().file_metadata().schema_descr();
    if let Some(col) = preferred_column {
        for index in 0..schema.num_columns() {
            let column = schema.column(index);
            if column.name() == col {
                let is_vector = matches!(
                    column.physical_type(),
                    parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
                ) && column.type_length() == vector_size as i32;
                if is_vector {
                    return Ok((column.name().to_string(), dim));
                }
                return Err(DataFusionError::Plan(format!(
                    "AiLake column {col:?} does not match FixedSizeBinary({vector_size}) for header dim {dim}"
                )));
            }
        }
        return Err(DataFusionError::Plan(format!(
            "AiLake embedding column {col:?} not found in file"
        )));
    }
    for index in 0..schema.num_columns() {
        let column = schema.column(index);
        let is_vector = matches!(
            column.physical_type(),
            parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
        ) && column.type_length() == vector_size as i32;
        if is_vector {
            return Ok((column.name().to_string(), dim));
        }
    }
    Err(DataFusionError::Plan(
        "AiLake file has no FixedSizeBinary vector column matching the header dim".into(),
    ))
}

fn is_ailake_data_file_name(name: &str) -> bool {
    if name.starts_with('.') || name.starts_with('_') {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".parquet") || lower.ends_with(".ailake")
}

fn is_single_file_target(path: &str) -> bool {
    let trimmed = path.trim_end_matches('/');
    let lower = trimmed.to_ascii_lowercase();
    lower.ends_with(".parquet") || lower.ends_with(".ailake")
}

fn collect_local_ailake_files(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with('.') || name_str.starts_with('_') {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            collect_local_ailake_files(&path, out)?;
        } else if path.is_file() && is_ailake_data_file_name(name_str) {
            out.push(path);
        }
    }
    Ok(())
}

async fn list_ailake_files(runtime: &Arc<RuntimeEnv>, path: &str) -> Result<Vec<String>> {
    let trimmed = path.trim();
    if spark_object_store::is_object_store_path(trimmed) {
        if spark_object_store::head_identity(runtime, trimmed)
            .await?
            .is_some()
        {
            return Ok(vec![trimmed.to_owned()]);
        }
        let prefix = trimmed.trim_end_matches('/');
        let mut rels: Vec<String> = spark_object_store::list_relative(runtime, prefix)
            .await?
            .into_iter()
            .filter(|rel| {
                !rel.split('/')
                    .any(|seg| seg.starts_with('.') || seg.starts_with('_'))
                    && rel
                        .rsplit('/')
                        .next()
                        .is_some_and(is_ailake_data_file_name)
            })
            .collect();
        rels.sort();
        if rels.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "no AiLake files found at {trimmed}"
            )));
        }
        return Ok(rels
            .into_iter()
            .map(|rel| format!("{prefix}/{rel}"))
            .collect());
    }

    let local = Path::new(trimmed);
    if local.is_file() {
        return Ok(vec![trimmed.to_owned()]);
    }
    if local.is_dir() {
        let mut files = Vec::new();
        collect_local_ailake_files(local, &mut files).map_err(|error| {
            DataFusionError::Execution(format!(
                "cannot list AiLake directory {}: {error}",
                local.display()
            ))
        })?;
        files.sort();
        if files.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "no AiLake files found in directory {}",
                local.display()
            )));
        }
        return Ok(files
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect());
    }
    Err(DataFusionError::Execution(format!(
        "cannot read AiLake path {trimmed}: file or directory not found"
    )))
}

async fn read_ailake_bytes(runtime: &Arc<RuntimeEnv>, path: &str) -> Result<Bytes> {
    if spark_object_store::is_object_store_path(path) {
        spark_object_store::get_bytes(runtime, path, MAX_AILAKE_FILE_BYTES).await
    } else {
        let raw = std::fs::read(path).map_err(|error| {
            DataFusionError::Execution(format!("cannot read AiLake file {path}: {error}"))
        })?;
        Ok(Bytes::from(raw))
    }
}

fn attach_embeddings_column(
    batch: RecordBatch,
    column_name: &str,
    embeddings: &[Vec<f32>],
) -> Result<RecordBatch> {
    if batch.schema().index_of(column_name).is_ok() {
        return Ok(batch);
    }
    let mut builder = ListBuilder::new(Float32Builder::new());
    for vec in embeddings {
        for &val in vec {
            builder.values().append_value(val);
        }
        builder.append(true);
    }
    let emb_array: ArrayRef = Arc::new(builder.finish());
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(
        column_name,
        emb_array.data_type().clone(),
        false,
    )));
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns.push(emb_array);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot append AiLake embedding column {column_name:?}: {error}"
        ))
    })
}

fn take_single_row(batch: &RecordBatch, row_idx: usize) -> Result<RecordBatch> {
    let idx = UInt32Array::from(vec![u32::try_from(row_idx).map_err(|_| {
        DataFusionError::Execution(format!("AiLake row index {row_idx} exceeds u32::MAX"))
    })?]);
    let cols = batch
        .columns()
        .iter()
        .map(|col| {
            take(col.as_ref(), &idx, None).map_err(|error| {
                DataFusionError::Execution(format!("cannot slice AiLake matched row: {error}"))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), cols).map_err(|error| {
        DataFusionError::Execution(format!("cannot build AiLake matched row batch: {error}"))
    })
}

fn append_knn_columns(
    batch: RecordBatch,
    row_ids: Vec<i64>,
    distances: Vec<f32>,
) -> Result<RecordBatch> {
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("_row_id", DataType::Int64, false)));
    fields.push(Arc::new(Field::new("_distance", DataType::Float32, false)));
    let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
    columns.push(Arc::new(Int64Array::from(row_ids)));
    columns.push(Arc::new(Float32Array::from(distances)));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|error| {
        DataFusionError::Execution(format!("cannot append AiLake kNN columns: {error}"))
    })
}

fn read_tabular_only_parquet(bytes: Bytes, vector_column: &str) -> Result<RecordBatch> {
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|error| {
        DataFusionError::Execution(format!("cannot open AiLake parquet section: {error}"))
    })?;
    let arrow_schema = builder.schema().clone();
    let parquet_schema = builder.metadata().file_metadata().schema_descr();
    let mut keep_leaves = Vec::new();
    for (col_idx, col) in parquet_schema.columns().iter().enumerate() {
        let root_name = col.path().parts().first().map(String::as_str).unwrap_or("");
        if root_name != vector_column {
            keep_leaves.push(col_idx);
        }
    }
    let mask = ProjectionMask::leaves(parquet_schema, keep_leaves);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|error| DataFusionError::Execution(format!("cannot build AiLake reader: {error}")))?;
    let batches: Vec<RecordBatch> = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| DataFusionError::Execution(format!("cannot read AiLake batches: {error}")))?;
    if batches.is_empty() {
        let fields: Vec<Arc<Field>> = arrow_schema
            .fields()
            .iter()
            .filter(|f| f.name() != vector_column)
            .cloned()
            .collect();
        return Ok(RecordBatch::new_empty(Arc::new(Schema::new(fields))));
    }
    concat_batches(&batches[0].schema(), &batches).map_err(|error| {
        DataFusionError::Execution(format!("cannot concat AiLake batches: {error}"))
    })
}

fn read_ailake_single_batch(
    bytes: &Bytes,
    column: &str,
    dim: u32,
    include_embeddings: bool,
    file_path: &str,
) -> Result<RecordBatch> {
    if include_embeddings {
        let reader = ailake_file::AilakeFileReader::new(bytes.clone(), column, dim);
        let (batch, embeddings) = reader.read_parquet().map_err(|error| {
            DataFusionError::Execution(format!("cannot read AiLake file {file_path}: {error}"))
        })?;
        attach_embeddings_column(batch, column, &embeddings)
    } else {
        read_tabular_only_parquet(bytes.clone(), column)
    }
}

/// Read one or more AI-Lake files (local or object storage) with full options,
/// including optional decoded embeddings and multi-file kNN vector search.
pub(crate) async fn read_ailake_batches_with_options(
    runtime: &Arc<RuntimeEnv>,
    path: &str,
    options: &AilakeReadOptions,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let files = list_ailake_files(runtime, path).await?;

    if let Some(query) = options.query_vector.as_deref() {
        let k = options.k.unwrap_or(10);
        let ef = options.ef.unwrap_or(50).max(k);

        struct LoadedFile {
            batch: RecordBatch,
        }
        let mut loaded_files: Vec<LoadedFile> = Vec::with_capacity(files.len());
        let mut hits: Vec<(f32, usize, usize, i64)> = Vec::new();
        let mut base_row_offset: i64 = 0;

        for (file_idx, file_path) in files.iter().enumerate() {
            let bytes = read_ailake_bytes(runtime, file_path).await?;
            let (column, dim) =
                discover_vector_column_from_bytes(&bytes, options.embedding_column.as_deref())?;
            if query.len() != dim as usize {
                return Err(DataFusionError::Plan(format!(
                    "AiLake query dimension {} does not match file dimension {dim} in {file_path}",
                    query.len()
                )));
            }
            let batch = read_ailake_single_batch(
                &bytes,
                &column,
                dim,
                options.include_embeddings,
                file_path,
            )?;
            let reader = ailake_file::AilakeFileReader::new(bytes, &column, dim);
            let num_rows = batch.num_rows();
            if k > 0 && num_rows > 0 {
                let index = reader.load_any_index_for_column(&column).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "cannot load AiLake index from {file_path}: {error}"
                    ))
                })?;
                for (row_id, dist) in index.search(query, k, ef) {
                    let local_row = row_id.as_usize();
                    if local_row < num_rows {
                        hits.push((dist, file_idx, local_row, base_row_offset + local_row as i64));
                    }
                }
            }
            base_row_offset += num_rows as i64;
            loaded_files.push(LoadedFile { batch });
        }

        hits.sort_by(|a, b| {
            a.0.total_cmp(&b.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
        hits.truncate(k);

        let base_schema = loaded_files[0].batch.schema();
        if hits.is_empty() {
            let empty = append_knn_columns(RecordBatch::new_empty(base_schema), vec![], vec![])?;
            return Ok((empty.schema(), vec![empty]));
        }

        let mut matched_batches = Vec::with_capacity(hits.len());
        let mut row_ids = Vec::with_capacity(hits.len());
        let mut distances = Vec::with_capacity(hits.len());
        for (dist, file_idx, local_row, global_row_id) in hits {
            matched_batches.push(take_single_row(&loaded_files[file_idx].batch, local_row)?);
            row_ids.push(global_row_id);
            distances.push(dist);
        }
        let combined = concat_batches(&base_schema, &matched_batches).map_err(|error| {
            DataFusionError::Execution(format!("cannot concat AiLake kNN results: {error}"))
        })?;
        let final_batch = append_knn_columns(combined, row_ids, distances)?;
        return Ok((final_batch.schema(), vec![final_batch]));
    }

    let mut out_batches = Vec::with_capacity(files.len());
    let mut schema: Option<SchemaRef> = None;
    for file_path in &files {
        let bytes = read_ailake_bytes(runtime, file_path).await?;
        let (column, dim) =
            discover_vector_column_from_bytes(&bytes, options.embedding_column.as_deref())?;
        let batch = read_ailake_single_batch(
            &bytes,
            &column,
            dim,
            options.include_embeddings,
            file_path,
        )?;
        if schema.is_none() {
            schema = Some(batch.schema());
        }
        out_batches.push(batch);
    }
    let schema = schema.ok_or_else(|| {
        DataFusionError::Execution(format!("no AiLake batches read from {path}"))
    })?;
    Ok((schema, out_batches))
}

fn resolve_embedding_column(schema: &SchemaRef, requested: Option<&str>) -> Result<(usize, String)> {
    if let Some(name) = requested {
        let idx = schema.index_of(name).map_err(|_| {
            DataFusionError::Plan(format!("AiLake embedding column {name:?} not found"))
        })?;
        return Ok((idx, name.to_owned()));
    }
    if let Ok(idx) = schema.index_of("embedding") {
        return Ok((idx, "embedding".to_owned()));
    }
    let candidates: Vec<(usize, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| {
            let is_vec = match f.data_type() {
                DataType::List(inner) => {
                    matches!(inner.data_type(), DataType::Float32 | DataType::Float64)
                }
                DataType::FixedSizeBinary(_) => true,
                _ => false,
            };
            is_vec.then(|| (i, f.name().clone()))
        })
        .collect();
    if candidates.len() == 1 {
        return Ok(candidates.into_iter().next().unwrap());
    }
    Err(DataFusionError::Plan(
        "AiLake write requires option 'embeddingColumn' (or a column named 'embedding' / single float-array vector column)".into(),
    ))
}

fn encode_ailake_bytes(
    batches: &[RecordBatch],
    options: &AilakeWriteOptions,
) -> Result<Bytes> {
    let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();
    if non_empty.is_empty() {
        return Err(DataFusionError::Plan(
            "AiLake write requires at least one non-empty batch".into(),
        ));
    }
    let schema = non_empty[0].schema();
    let (embedding_index, embedding_column) =
        resolve_embedding_column(&schema, options.embedding_column.as_deref())?;
    let owned_batches: Vec<RecordBatch> = non_empty.into_iter().cloned().collect();
    let embeddings = extract_embeddings(&owned_batches, embedding_index)?;
    let dim = embeddings.first().map(|v| v.len()).unwrap_or(0);
    if dim == 0 {
        return Err(DataFusionError::Plan(
            "AiLake embeddings must be non-empty".into(),
        ));
    }
    if embeddings.iter().any(|v| v.len() != dim) {
        return Err(DataFusionError::Plan(
            "AiLake embeddings must all have the same dimension".into(),
        ));
    }
    let tabular_batches: Vec<RecordBatch> = owned_batches
        .iter()
        .map(|batch| {
            let fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != embedding_index)
                .map(|(_, field)| field.as_ref().clone())
                .collect();
            let columns: Vec<ArrayRef> = batch
                .columns()
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != embedding_index)
                .map(|(_, column)| column.clone())
                .collect();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| {
            DataFusionError::Execution(format!("cannot build AiLake batch: {error}"))
        })?;
    let combined = concat_batches(&tabular_batches[0].schema(), &tabular_batches).map_err(
        |error| DataFusionError::Execution(format!("cannot concat AiLake batches: {error}")),
    )?;
    let mut policy = ailake_core::VectorStoragePolicy::default_f16(
        &embedding_column,
        dim as u32,
        parse_metric(&options.metric)?,
    );
    if let Some(precision_name) = options.precision.as_deref() {
        policy.precision = parse_precision(precision_name)?;
    }
    policy.pre_normalize = options.pre_normalize;
    policy.hnsw_m = options.hnsw_m;
    policy.hnsw_ef_construction = options.hnsw_ef_construction;
    policy.keep_raw_for_reranking = options.keep_raw_for_reranking;

    let mut writer = ailake_file::AilakeFileWriter::new(policy);
    if let Some(index_type) = options.index_type.as_deref() {
        match index_type.trim().to_ascii_lowercase().as_str() {
            "" | "hnsw" => {}
            "auto" => {
                writer = writer.with_auto_index();
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported AiLake indexType {other:?}; expected hnsw or auto"
                )));
            }
        }
    }
    writer.write(&combined, &embeddings).map_err(|error| {
        DataFusionError::Execution(format!("cannot write AiLake file: {error}"))
    })
}

/// Write an AI-Lake dataset (single file or directory) on local disk or object storage.
pub(crate) async fn write_ailake_batches_with_options(
    runtime: &Arc<RuntimeEnv>,
    path: &str,
    batches: &[RecordBatch],
    options: &AilakeWriteOptions,
) -> Result<()> {
    let bytes = encode_ailake_bytes(batches, options)?;
    let trimmed = path.trim();
    let remote = spark_object_store::is_object_store_path(trimmed);

    if remote {
        if is_single_file_target(trimmed) {
            spark_object_store::put(runtime, trimmed, bytes.to_vec()).await?;
        } else {
            let prefix = trimmed.trim_end_matches('/');
            if options.overwrite {
                spark_object_store::delete_all(runtime, prefix).await?;
            }
            let part_key = format!("{prefix}/part-00000-{}.parquet", spark_delta::new_uuid());
            spark_object_store::put(runtime, &part_key, bytes.to_vec()).await?;
            spark_object_store::put(runtime, &format!("{prefix}/_SUCCESS"), Vec::new()).await?;
        }
        return Ok(());
    }

    let local = Path::new(trimmed);
    if is_single_file_target(trimmed) && !local.is_dir() {
        if let Some(parent) = local.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "cannot create parent directory for AiLake file {}: {error}",
                        local.display()
                    ))
                })?;
            }
        }
        std::fs::write(local, &bytes).map_err(|error| {
            DataFusionError::Execution(format!(
                "cannot write AiLake file {}: {error}",
                local.display()
            ))
        })?;
        return Ok(());
    }

    if options.overwrite && local.exists() {
        if local.is_dir() {
            std::fs::remove_dir_all(local).map_err(|error| {
                DataFusionError::Execution(format!(
                    "cannot remove existing AiLake directory {}: {error}",
                    local.display()
                ))
            })?;
        } else {
            std::fs::remove_file(local).map_err(|error| {
                DataFusionError::Execution(format!(
                    "cannot remove existing AiLake file {}: {error}",
                    local.display()
                ))
            })?;
        }
    }
    std::fs::create_dir_all(local).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot create AiLake directory {}: {error}",
            local.display()
        ))
    })?;
    let part_path = local.join(format!("part-00000-{}.parquet", spark_delta::new_uuid()));
    std::fs::write(&part_path, &bytes).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot write AiLake file {}: {error}",
            part_path.display()
        ))
    })?;
    std::fs::write(local.join("_SUCCESS"), b"").map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot write AiLake _SUCCESS marker in {}: {error}",
            local.display()
        ))
    })?;
    Ok(())
}

fn extract_embeddings(batches: &[RecordBatch], column_index: usize) -> Result<Vec<Vec<f32>>> {
    let mut output = Vec::new();
    for batch in batches {
        let column = batch.column(column_index);
        match column.data_type() {
            DataType::List(_) => {
                let lists = column.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    DataFusionError::Execution("AiLake embedding column is not a list".into())
                })?;
                for row in 0..lists.len() {
                    if lists.is_null(row) {
                        return Err(DataFusionError::Execution(
                            "AiLake embedding row is null".into(),
                        ));
                    }
                    let values = lists.value(row);
                    let mut embedding = Vec::with_capacity(values.len());
                    if let Some(floats) = values.as_any().downcast_ref::<Float32Array>() {
                        for index in 0..floats.len() {
                            if floats.is_null(index) {
                                return Err(DataFusionError::Execution(
                                    "AiLake embedding element is null".into(),
                                ));
                            }
                            embedding.push(floats.value(index));
                        }
                    } else if let Some(floats) = values.as_any().downcast_ref::<Float64Array>() {
                        for index in 0..floats.len() {
                            if floats.is_null(index) {
                                return Err(DataFusionError::Execution(
                                    "AiLake embedding element is null".into(),
                                ));
                            }
                            embedding.push(floats.value(index) as f32);
                        }
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "unsupported AiLake embedding element type {}",
                            values.data_type()
                        )));
                    }
                    output.push(embedding);
                }
            }
            DataType::FixedSizeBinary(size) => {
                let binaries = column
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("AiLake embedding column is not binary".into())
                    })?;
                let size = *size as usize;
                for row in 0..binaries.len() {
                    if binaries.is_null(row) {
                        return Err(DataFusionError::Execution(
                            "AiLake embedding row is null".into(),
                        ));
                    }
                    let raw = binaries.value(row);
                    let embedding = if size % 4 == 0 && size >= 4 {
                        raw.chunks_exact(4)
                            .map(|chunk| f32::from_le_bytes(chunk.try_into().expect("4 bytes")))
                            .collect()
                    } else if size % 2 == 0 {
                        raw.chunks_exact(2)
                            .map(|chunk| {
                                half::f16::from_bits(u16::from_le_bytes([chunk[0], chunk[1]]))
                                    .to_f32()
                            })
                            .collect()
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "unsupported AiLake embedding byte width {size}"
                        )));
                    };
                    output.push(embedding);
                }
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "unsupported AiLake embedding column type {other}"
                )));
            }
        }
    }
    Ok(output)
}

/// kNN search over the HNSW/IVF-PQ index embedded in a local AiLake file.
pub fn ailake_vector_search(
    path: &Path,
    query: &[f32],
    k: usize,
    ef: usize,
) -> Result<Vec<(u64, f32)>> {
    let bytes = Bytes::from(std::fs::read(path).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot read AiLake file {}: {error}",
            path.display()
        ))
    })?);
    let (column, dim) = discover_vector_column_from_bytes(&bytes, None)?;
    if query.len() != dim as usize {
        return Err(DataFusionError::Plan(format!(
            "AiLake query dimension {} does not match file dimension {dim}",
            query.len()
        )));
    }
    let reader = ailake_file::AilakeFileReader::new(bytes, &column, dim);
    let index = reader.load_any_index_for_column(&column).map_err(|error| {
        DataFusionError::Execution(format!("cannot load AiLake index: {error}"))
    })?;
    Ok(index
        .search(query, k, ef)
        .into_iter()
        .map(|(row_id, distance)| (row_id.as_u64(), distance))
        .collect())
}

fn eval_f32_expr(expr: &Expr) -> Result<f32> {
    match expr {
        Expr::Literal(scalar, _) => scalar_to_f32(scalar),
        Expr::Negative(inner) => Ok(-eval_f32_expr(inner)?),
        Expr::Cast(cast) => eval_f32_expr(&cast.expr),
        Expr::TryCast(cast) => eval_f32_expr(&cast.expr),
        other => Err(DataFusionError::Plan(format!(
            "ailake_search query_vector element must be a numeric literal, got {other}"
        ))),
    }
}

fn scalar_to_f32(scalar: &ScalarValue) -> Result<f32> {
    let value = match scalar {
        ScalarValue::Float32(Some(v)) => *v,
        ScalarValue::Float64(Some(v)) => *v as f32,
        ScalarValue::Int8(Some(v)) => *v as f32,
        ScalarValue::Int16(Some(v)) => *v as f32,
        ScalarValue::Int32(Some(v)) => *v as f32,
        ScalarValue::Int64(Some(v)) => *v as f32,
        ScalarValue::UInt8(Some(v)) => *v as f32,
        ScalarValue::UInt16(Some(v)) => *v as f32,
        ScalarValue::UInt32(Some(v)) => *v as f32,
        ScalarValue::UInt64(Some(v)) => *v as f32,
        ScalarValue::Decimal128(Some(v), _, scale) => {
            (*v as f64 / 10_f64.powi(*scale as i32)) as f32
        }
        other => {
            return Err(DataFusionError::Plan(format!(
                "ailake_search query_vector element must be a non-null number, got {other:?}"
            )));
        }
    };
    if !value.is_finite() {
        return Err(DataFusionError::Plan(
            "ailake_search query_vector must contain only finite numbers".into(),
        ));
    }
    Ok(value)
}

fn eval_query_vector_expr(expr: &Expr) -> Result<Vec<f32>> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => {
            parse_ailake_query_vector(s)
        }
        Expr::Literal(ScalarValue::List(list), _) => {
            if list.len() != 1 || list.is_null(0) {
                return Err(DataFusionError::Plan(
                    "ailake_search query_vector must be a non-null array".into(),
                ));
            }
            let values = list.value(0);
            let mut out = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                let scalar = ScalarValue::try_from_array(values.as_ref(), i)?;
                out.push(scalar_to_f32(&scalar)?);
            }
            if out.is_empty() {
                return Err(DataFusionError::Plan(
                    "ailake_search query_vector must not be empty".into(),
                ));
            }
            Ok(out)
        }
        Expr::ScalarFunction(func)
            if matches!(
                func.name().to_ascii_lowercase().as_str(),
                "make_array" | "array"
            ) =>
        {
            if func.args.is_empty() {
                return Err(DataFusionError::Plan(
                    "ailake_search query_vector must not be empty".into(),
                ));
            }
            func.args.iter().map(eval_f32_expr).collect()
        }
        Expr::Cast(cast) => eval_query_vector_expr(&cast.expr),
        other => Err(DataFusionError::Plan(format!(
            "ailake_search expects query_vector as array(...) or JSON/CSV string literal, got {other}"
        ))),
    }
}

fn eval_usize_expr(expr: &Expr, name: &str) -> Result<usize> {
    match expr {
        Expr::Literal(
            ScalarValue::Int64(Some(v)),
            _,
        ) if *v >= 0 => Ok(*v as usize),
        Expr::Literal(
            ScalarValue::Int32(Some(v)),
            _,
        ) if *v >= 0 => Ok(*v as usize),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => Ok(*v as usize),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Ok(*v as usize),
        Expr::Cast(cast) => eval_usize_expr(&cast.expr, name),
        other => Err(DataFusionError::Plan(format!(
            "ailake_search {name} must be a non-negative integer literal, got {other}"
        ))),
    }
}

fn eval_string_expr(expr: &Expr, name: &str) -> Result<Option<String>> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v), _) => Ok(v.clone()),
        Expr::Literal(ScalarValue::Null, _) => Ok(None),
        Expr::Cast(cast) => eval_string_expr(&cast.expr, name),
        other => Err(DataFusionError::Plan(format!(
            "ailake_search {name} must be a string literal, got {other}"
        ))),
    }
}

fn eval_bool_expr(expr: &Expr, name: &str) -> Result<bool> {
    match expr {
        Expr::Literal(ScalarValue::Boolean(Some(v)), _) => Ok(*v),
        Expr::Cast(cast) => eval_bool_expr(&cast.expr, name),
        other => Err(DataFusionError::Plan(format!(
            "ailake_search {name} must be a boolean literal, got {other}"
        ))),
    }
}

/// SQL table-valued function:
/// `SELECT * FROM ailake_search(path, query_vector [, k [, ef [, column [, include_embeddings]]]])`
#[derive(Debug)]
pub(crate) struct AilakeSearchTableFunction {
    runtime: Arc<RuntimeEnv>,
}

impl AilakeSearchTableFunction {
    pub(crate) fn new(runtime: Arc<RuntimeEnv>) -> Self {
        Self { runtime }
    }
}

impl TableFunctionImpl for AilakeSearchTableFunction {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        if args.len() < 2 || args.len() > 6 {
            return Err(DataFusionError::Plan(format!(
                "ailake_search expects 2 to 6 arguments (path, query_vector[, k[, ef[, column[, include_embeddings]]]]), got {}",
                args.len()
            )));
        }
        let path = eval_string_expr(&args[0], "path")?.ok_or_else(|| {
            DataFusionError::Plan("ailake_search path must be a non-null string literal".into())
        })?;
        let query_vector = eval_query_vector_expr(&args[1])?;
        let k = if args.len() >= 3 {
            Some(eval_usize_expr(&args[2], "k")?)
        } else {
            Some(10)
        };
        let ef = if args.len() >= 4 {
            Some(eval_usize_expr(&args[3], "ef")?)
        } else {
            Some(50)
        };
        let embedding_column = if args.len() >= 5 {
            eval_string_expr(&args[4], "column")?.filter(|s| !s.trim().is_empty())
        } else {
            None
        };
        let include_embeddings = if args.len() >= 6 {
            eval_bool_expr(&args[5], "include_embeddings")?
        } else {
            false
        };

        let options = AilakeReadOptions {
            embedding_column,
            include_embeddings,
            query_vector: Some(query_vector),
            k,
            ef,
        };
        let runtime = Arc::clone(&self.runtime);
        let (schema, batches) = match tokio::runtime::Handle::try_current() {
            Ok(handle)
                if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
            {
                tokio::task::block_in_place(|| {
                    handle.block_on(read_ailake_batches_with_options(&runtime, &path, &options))
                })?
            }
            _ => {
                // Single-threaded tokio test runtime or sync caller: run on a
                // short-lived dedicated thread so we never nest `block_on`.
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|error| {
                            DataFusionError::Execution(format!(
                                "cannot start runtime for ailake_search: {error}"
                            ))
                        })?;
                    rt.block_on(read_ailake_batches_with_options(&runtime, &path, &options))
                })
                .join()
                .map_err(|_| DataFusionError::Execution("ailake_search worker panicked".into()))??
            }
        };
        Ok(Arc::new(MemTable::try_new(schema, vec![batches])?))
    }
}
