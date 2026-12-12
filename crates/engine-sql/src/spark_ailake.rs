//! AI-Lake file support: standard Parquet data with AILK sections
//! (centroid + HNSW index) embedded before the footer, per
//! `docs/specs/FILE_FORMAT.md` of ailake-io/ai-lakehouse. Reading and
//! writing go through the upstream `ailake-file` Rust crate; tabular
//! reads come from the embedded readers, which handle the extension by
//! following footer row-group offsets.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeBinaryArray, Float32Array, Float64Array, ListArray, RecordBatch,
};
use datafusion::arrow::datatypes::{DataType, Field, SchemaRef};
use datafusion::common::{DataFusionError, Result};

fn parse_metric(name: &str) -> Result<ailake_core::VectorMetric> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "euclidean" | "l2" => ailake_core::VectorMetric::Euclidean,
        "cosine" => ailake_core::VectorMetric::Cosine,
        "dotproduct" | "dot_product" | "inner_product" => ailake_core::VectorMetric::DotProduct,
        "normalizedcosine" | "normalized_cosine" => ailake_core::VectorMetric::NormalizedCosine,
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported AiLake distance metric {other:?}"
            )));
        }
    })
}

/// Discover (vector column, dim) from parquet footer KV + AILK header.
fn discover_vector_column(path: &Path, bytes: &[u8]) -> Result<(String, u32)> {
    let file = std::fs::File::open(path)
        .map_err(|error| DataFusionError::Execution(format!("cannot open AiLake file: {error}")))?;
    use parquet::file::reader::FileReader as _;
    let reader = parquet::file::reader::SerializedFileReader::new(file).map_err(|error| {
        DataFusionError::Execution(format!("cannot read AiLake parquet footer: {error}"))
    })?;
    let metadata = reader.metadata();
    let footer_offset = metadata
        .file_metadata()
        .key_value_metadata()
        .and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.key == "ailake.footer_offset")
                .and_then(|entry| entry.value.as_deref())
                .and_then(|value| value.parse::<usize>().ok())
        })
        .ok_or_else(|| {
            DataFusionError::Plan("file has no AiLake footer (ailake.footer_offset)".into())
        })?;
    if footer_offset + 16 > bytes.len() || &bytes[footer_offset..footer_offset + 4] != b"AILK" {
        return Err(DataFusionError::Plan(
            "invalid AiLake section offset".into(),
        ));
    }
    let dim = u32::from_le_bytes(
        bytes[footer_offset + 8..footer_offset + 12]
            .try_into()
            .expect("header dim slice"),
    );
    let precision = bytes[footer_offset + 12];
    let element_bytes = match precision {
        0 => 4_usize,
        1 => 2_usize,
        2 => 1_usize,
        other => {
            return Err(DataFusionError::Plan(format!(
                "unsupported AiLake precision byte {other}"
            )));
        }
    };
    let vector_size = (dim as usize)
        .checked_mul(element_bytes)
        .ok_or_else(|| DataFusionError::Execution("AiLake vector size overflow".into()))?;
    let schema = metadata.file_metadata().schema_descr();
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

pub(crate) async fn read_ailake_batches(path: &Path) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let bytes = std::fs::read(path).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot read AiLake file {}: {error}",
            path.display()
        ))
    })?;
    let (column, dim) = discover_vector_column(path, &bytes)?;
    let reader = ailake_file::AilakeFileReader::new(bytes::Bytes::from(bytes), &column, dim);
    let (batch, _embeddings) = reader
        .read_parquet()
        .map_err(|error| DataFusionError::Execution(format!("cannot read AiLake file: {error}")))?;
    let schema = batch.schema();
    Ok((schema, vec![batch]))
}

pub(crate) fn write_ailake_batches(
    path: &Path,
    batches: &[RecordBatch],
    embedding_column: &str,
    metric_name: &str,
) -> Result<()> {
    if batches.is_empty() {
        return Err(DataFusionError::Plan(
            "AiLake write requires at least one batch".into(),
        ));
    }
    let schema = batches[0].schema();
    let embedding_index = schema.index_of(embedding_column).map_err(|_| {
        DataFusionError::Plan(format!(
            "AiLake embedding column {embedding_column:?} not found"
        ))
    })?;
    let embeddings = extract_embeddings(batches, embedding_index)?;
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
    let tabular_batches: Vec<RecordBatch> = batches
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
            RecordBatch::try_new(
                Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
                columns,
            )
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| {
            DataFusionError::Execution(format!("cannot build AiLake batch: {error}"))
        })?;
    let combined =
        datafusion::arrow::compute::concat_batches(&tabular_batches[0].schema(), &tabular_batches)
            .map_err(|error| {
                DataFusionError::Execution(format!("cannot concat AiLake batches: {error}"))
            })?;
    let policy = ailake_core::VectorStoragePolicy::default_f16(
        embedding_column,
        dim as u32,
        parse_metric(metric_name)?,
    );
    let bytes = ailake_file::AilakeFileWriter::new(policy)
        .write(&combined, &embeddings)
        .map_err(|error| {
            DataFusionError::Execution(format!("cannot write AiLake file: {error}"))
        })?;
    std::fs::write(path, &bytes).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot write AiLake file {}: {error}",
            path.display()
        ))
    })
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

/// kNN search over the HNSW index embedded in an AiLake file.
pub fn ailake_vector_search(
    path: &Path,
    query: &[f32],
    k: usize,
    ef: usize,
) -> Result<Vec<(u64, f32)>> {
    let bytes = std::fs::read(path).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot read AiLake file {}: {error}",
            path.display()
        ))
    })?;
    let (column, dim) = discover_vector_column(path, &bytes)?;
    if query.len() != dim as usize {
        return Err(DataFusionError::Plan(format!(
            "AiLake query dimension {} does not match file dimension {dim}",
            query.len()
        )));
    }
    let reader = ailake_file::AilakeFileReader::new(bytes::Bytes::from(bytes), &column, dim);
    let index = reader.load_index().map_err(|error| {
        DataFusionError::Execution(format!("cannot load AiLake index: {error}"))
    })?;
    Ok(index
        .search(query, k, ef)
        .into_iter()
        .map(|(row_id, distance)| (row_id.as_u64(), distance))
        .collect())
}
