//! ORC writer local: primitive columns, nested in structs, lists and maps;
//! validated before calling the encoder.

use arrow_ipc59::reader::StreamReader as Arrow59StreamReader;
use arrow59::datatypes::SchemaRef as Arrow59SchemaRef;
use arrow59::record_batch::RecordBatch as Arrow59RecordBatch;
use datafusion::arrow::datatypes::{DataType as Arrow60DataType, SchemaRef as Arrow60SchemaRef};
use datafusion::arrow::ipc::writer::StreamWriter as Arrow60StreamWriter;
use datafusion::arrow::record_batch::RecordBatch as Arrow60RecordBatch;
use datafusion::common::DataFusionError;
use orc_rust::arrow_writer::ArrowWriterBuilder;
use orc_rust::compression::CompressionType;
use std::fs::File;
use std::io::Cursor;

fn ensure_supported_schema(
    schema: &datafusion::arrow::datatypes::Schema,
) -> Result<(), DataFusionError> {
    for field in schema.fields() {
        ensure_supported_type(field.name(), field.data_type())?;
    }
    Ok(())
}

/// Leaf types the ORC encoder writes, nested in structs, lists and maps.
fn ensure_supported_type(name: &str, data_type: &Arrow60DataType) -> Result<(), DataFusionError> {
    match data_type {
        Arrow60DataType::Boolean
        | Arrow60DataType::Int8
        | Arrow60DataType::Int16
        | Arrow60DataType::Int32
        | Arrow60DataType::Int64
        | Arrow60DataType::Float32
        | Arrow60DataType::Float64
        | Arrow60DataType::Date32
        | Arrow60DataType::Utf8
        | Arrow60DataType::LargeUtf8
        | Arrow60DataType::Binary
        | Arrow60DataType::LargeBinary
        | Arrow60DataType::Timestamp(_, None)
        | Arrow60DataType::Decimal128(_, 0..) => Ok(()),
        Arrow60DataType::Timestamp(_, Some(timezone)) if timezone.as_ref() == "UTC" => Ok(()),
        Arrow60DataType::Timestamp(_, Some(timezone)) => Err(DataFusionError::Plan(format!(
            "native ORC writer only supports UTC timestamp timezone, column {name:?} has {timezone}"
        ))),
        Arrow60DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|field| ensure_supported_type(name, field.data_type())),
        Arrow60DataType::List(field) | Arrow60DataType::LargeList(field) => {
            ensure_supported_type(name, field.data_type())
        }
        Arrow60DataType::Map(entries, _) => ensure_supported_type(name, entries.data_type()),
        other => Err(DataFusionError::Plan(format!(
            "native ORC writer does not support column {name:?} with type {other}"
        ))),
    }
}

fn to_arrow59_schema(schema: &Arrow60SchemaRef) -> Result<Arrow59SchemaRef, DataFusionError> {
    let mut bytes = Vec::new();
    let mut writer =
        Arrow60StreamWriter::try_new(&mut bytes, schema.as_ref()).map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 60 schema IPC encode failed: {error}"))
        })?;
    writer.finish().map_err(|error| {
        DataFusionError::Execution(format!("ORC Arrow 60 schema IPC finish failed: {error}"))
    })?;
    let reader = Arrow59StreamReader::try_new(Cursor::new(bytes), None).map_err(|error| {
        DataFusionError::Execution(format!("ORC Arrow 60→59 schema conversion failed: {error}"))
    })?;
    Ok(reader.schema())
}

fn to_arrow59_batch(batch: &Arrow60RecordBatch) -> Result<Arrow59RecordBatch, DataFusionError> {
    let mut bytes = Vec::new();
    {
        let mut writer = Arrow60StreamWriter::try_new(&mut bytes, batch.schema().as_ref())
            .map_err(|error| {
                DataFusionError::Execution(format!("ORC Arrow 60 IPC encode failed: {error}"))
            })?;
        writer.write(batch).map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 60 IPC batch encode failed: {error}"))
        })?;
        writer.finish().map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 60 IPC finish failed: {error}"))
        })?;
    }
    let mut reader = Arrow59StreamReader::try_new(Cursor::new(bytes), None).map_err(|error| {
        DataFusionError::Execution(format!("ORC Arrow 60→59 batch conversion failed: {error}"))
    })?;
    reader
        .next()
        .transpose()
        .map_err(|error| {
            DataFusionError::Execution(format!("ORC Arrow 60→59 batch decode failed: {error}"))
        })?
        .ok_or_else(|| {
            DataFusionError::Execution("ORC Arrow IPC conversion returned no batch".into())
        })
}

/// View string/binary types (DataFusion's defaults) as the plain ones the
/// ORC encoder takes, at any depth.
fn without_views(data_type: &Arrow60DataType) -> Arrow60DataType {
    use std::sync::Arc;
    let field = |f: &datafusion::arrow::datatypes::FieldRef| {
        Arc::new(
            f.as_ref()
                .clone()
                .with_data_type(without_views(f.data_type())),
        )
    };
    match data_type {
        Arrow60DataType::Utf8View => Arrow60DataType::Utf8,
        Arrow60DataType::BinaryView => Arrow60DataType::Binary,
        // Same instants; the encoder writes zoned timestamps as UTC.
        Arrow60DataType::Timestamp(unit, Some(_)) => {
            Arrow60DataType::Timestamp(*unit, Some("UTC".into()))
        }
        Arrow60DataType::Struct(fields) => {
            Arrow60DataType::Struct(fields.iter().map(field).collect())
        }
        Arrow60DataType::List(f) => Arrow60DataType::List(field(f)),
        Arrow60DataType::LargeList(f) => Arrow60DataType::LargeList(field(f)),
        Arrow60DataType::Map(f, sorted) => Arrow60DataType::Map(field(f), *sorted),
        other => other.clone(),
    }
}

/// Spark's ORC codec name (`compression` option or
/// `spark.sql.orc.compression.codec`) as the writer's compression and the
/// part file extension Spark gives it.
pub fn orc_codec(name: &str) -> Result<(Option<CompressionType>, &'static str), DataFusionError> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "none" | "uncompressed" => (None, ""),
        "snappy" => (Some(CompressionType::Snappy), ".snappy"),
        "zlib" => (Some(CompressionType::Zlib), ".zlib"),
        "zstd" => (Some(CompressionType::Zstd), ".zstd"),
        "lz4" => (Some(CompressionType::Lz4), ".lz4"),
        "lzo" | "brotli" => {
            return Err(DataFusionError::NotImplemented(format!(
                "ORC compression codec {name} is not available in the native writer"
            )));
        }
        _ => {
            return Err(DataFusionError::Execution(format!(
                "[_JVM_EXCEPTION:java.lang.IllegalArgumentException] Codec [{name}] is not available. Available codecs are uncompressed, lzo, brotli, lz4, snappy, zlib, none, zstd."
            )));
        }
    })
}

/// Spark's default ORC codec (`spark.sql.orc.compression.codec`).
pub const DEFAULT_ORC_CODEC: &str = "zstd";

pub(crate) fn write_orc_file(
    path: &str,
    schema: Arrow60SchemaRef,
    batches: &[Arrow60RecordBatch],
) -> Result<(), DataFusionError> {
    write_orc_file_with(path, schema, batches, DEFAULT_ORC_CODEC)
}

pub(crate) fn write_orc_file_with(
    path: &str,
    schema: Arrow60SchemaRef,
    batches: &[Arrow60RecordBatch],
    codec: &str,
) -> Result<(), DataFusionError> {
    let (compression, _) = orc_codec(codec)?;
    let schema: Arrow60SchemaRef = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                f.as_ref()
                    .clone()
                    .with_data_type(without_views(f.data_type()))
            })
            .collect::<Vec<_>>(),
    ));
    let batches = batches
        .iter()
        .map(|batch| {
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| datafusion::arrow::compute::cast(column, field.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            Arrow60RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| DataFusionError::Execution(format!("ORC column cast failed: {error}")))?;
    let batches = batches.as_slice();
    ensure_supported_schema(schema.as_ref())?;
    let schema59 = to_arrow59_schema(&schema)?;
    let file = File::create(path).map_err(|error| {
        DataFusionError::Execution(format!("failed to create ORC file {path:?}: {error}"))
    })?;
    let mut builder = ArrowWriterBuilder::new(file, schema59);
    if let Some(compression) = compression {
        builder = builder.with_compression(compression);
    }
    let mut writer = builder
        .try_build()
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to initialize ORC writer for {path:?}: {error}"
            ))
        })?;
    for batch in batches {
        let batch = to_arrow59_batch(batch)?;
        writer.write(&batch).map_err(|error| {
            DataFusionError::Execution(format!("failed to encode ORC batch for {path:?}: {error}"))
        })?;
    }
    writer.close().map_err(|error| {
        DataFusionError::Execution(format!("failed to finalize ORC file {path:?}: {error}"))
    })
}
