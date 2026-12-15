//! Leitura ORC nativa com ponte IPC entre Arrow 59 (orc-rust) e Arrow 60
//! (DataFusion). A conversão é feita lote a lote para limitar o pico de memória.

use arrow59::array::RecordBatchReader;
use datafusion::arrow::ipc::reader::StreamReader as Arrow60StreamReader;
use datafusion::arrow::record_batch::RecordBatch as Arrow60RecordBatch;
use datafusion::common::DataFusionError;
use orc_rust::arrow_reader::ArrowReaderBuilder;
use orc_rust::projection::ProjectionMask;
use std::fs::File;
use std::io::Cursor;
use std::sync::Arc;

fn bridge_batch(
    batch: &arrow59::record_batch::RecordBatch,
) -> Result<Arrow60RecordBatch, DataFusionError> {
    let mut bytes = Vec::new();
    {
        let mut writer =
            arrow_ipc59::writer::StreamWriter::try_new(&mut bytes, batch.schema().as_ref())
                .map_err(|error| {
                    DataFusionError::Execution(format!("ORC Arrow IPC encode failed: {error}"))
                })?;
        writer.write(batch).map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow IPC batch encode failed: {error}"))
        })?;
        writer.finish().map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow IPC stream finish failed: {error}"))
        })?;
    }
    let mut reader = Arrow60StreamReader::try_new(Cursor::new(bytes), None).map_err(|error| {
        DataFusionError::Execution(format!("ORC Arrow 59→60 schema conversion failed: {error}"))
    })?;
    reader
        .next()
        .transpose()
        .map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 59→60 batch conversion failed: {error}"))
        })?
        .ok_or_else(|| {
            DataFusionError::Execution("ORC Arrow IPC conversion returned no batch".into())
        })
}

/// Read ORC into DataFusion Arrow batches. `columns`, when supplied, is a
/// case-sensitive list of top-level field names and is pushed into ORC decode.
pub(crate) fn read_orc_batches(
    path: &str,
    columns: Option<&[String]>,
) -> Result<
    (
        datafusion::arrow::datatypes::SchemaRef,
        Vec<Arrow60RecordBatch>,
    ),
    DataFusionError,
> {
    let file = File::open(path).map_err(|error| {
        DataFusionError::Execution(format!("failed to open ORC file {path:?}: {error}"))
    })?;
    read_orc_from(file, path, columns)
}

/// Read ORC already in memory (an object storage download).
pub(crate) fn read_orc_bytes(
    bytes: bytes::Bytes,
    path: &str,
    columns: Option<&[String]>,
) -> Result<
    (
        datafusion::arrow::datatypes::SchemaRef,
        Vec<Arrow60RecordBatch>,
    ),
    DataFusionError,
> {
    read_orc_from(bytes, path, columns)
}

fn read_orc_from<R: orc_rust::reader::ChunkReader>(
    file: R,
    path: &str,
    columns: Option<&[String]>,
) -> Result<
    (
        datafusion::arrow::datatypes::SchemaRef,
        Vec<Arrow60RecordBatch>,
    ),
    DataFusionError,
> {
    let mut builder = ArrowReaderBuilder::try_new(file).map_err(|error| {
        DataFusionError::Execution(format!(
            "failed to read ORC metadata from {path:?}: {error}"
        ))
    })?;
    if let Some(columns) = columns {
        let projection = {
            let root = builder.file_metadata().root_data_type();
            for name in columns {
                if !root.children().iter().any(|field| field.name() == name) {
                    return Err(DataFusionError::Plan(format!(
                        "ORC projection column {name:?} was not found in {path:?}"
                    )));
                }
            }
            ProjectionMask::named_roots(root, columns)
        };
        builder = builder.with_projection(projection);
    }
    let reader = builder.build();
    let schema59 = reader.schema();
    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| {
            DataFusionError::Execution(format!("failed while decoding ORC file {path:?}: {error}"))
        })?;
        batches.push(bridge_batch(&batch)?);
    }
    // IPC schema conversion is also needed for empty ORC files.
    let schema = if let Some(batch) = batches.first() {
        batch.schema()
    } else {
        let mut bytes = Vec::new();
        let mut writer = arrow_ipc59::writer::StreamWriter::try_new(&mut bytes, schema59.as_ref())
            .map_err(|error| {
                DataFusionError::Execution(format!("ORC Arrow IPC schema encode failed: {error}"))
            })?;
        writer.finish().map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow IPC schema finish failed: {error}"))
        })?;
        let reader = Arrow60StreamReader::try_new(Cursor::new(bytes), None).map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 59→60 schema conversion failed: {error}"))
        })?;
        reader.schema()
    };
    // Retain owned schema independently of any batch.
    let schema = Arc::new(schema.as_ref().clone());
    Ok((schema, batches))
}
