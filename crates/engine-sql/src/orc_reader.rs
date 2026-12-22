//! Leitura ORC nativa com ponte IPC entre Arrow 59 (orc-rust) e Arrow 60
//! (DataFusion). A conversão é feita lote a lote para limitar o pico de memória.

use arrow59::array::RecordBatchReader;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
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
    let builder = ArrowReaderBuilder::try_new(file).map_err(|error| {
        DataFusionError::Execution(format!(
            "failed to read ORC metadata from {path:?}: {error}"
        ))
    })?;
    let reader = project(builder, path, columns)?.build();
    let schema59 = reader.schema();
    let mut batches = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| {
            DataFusionError::Execution(format!("failed while decoding ORC file {path:?}: {error}"))
        })?;
        batches.push(bridge_batch(&batch)?);
    }
    finish(schema59, batches)
}

/// ORC from object storage through range reads: only the footer and the
/// stripes of the projected columns are fetched, never the whole object.
pub(crate) async fn read_orc_object(
    store: Arc<dyn object_store::ObjectStore>,
    key: object_store::path::Path,
    path: &str,
    columns: Option<&[String]>,
) -> Result<
    (
        datafusion::arrow::datatypes::SchemaRef,
        Vec<Arrow60RecordBatch>,
    ),
    DataFusionError,
> {
    use futures::StreamExt;
    let reader = ObjectChunkReader {
        store,
        key,
        size: None,
    };
    let builder = ArrowReaderBuilder::try_new_async(reader)
        .await
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to read ORC metadata from {path:?}: {error}"
            ))
        })?;
    let mut stream = project(builder, path, columns)?.build_async();
    let schema59 = stream.schema();
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|error| {
            DataFusionError::Execution(format!("failed while decoding ORC file {path:?}: {error}"))
        })?;
        batches.push(bridge_batch(&batch)?);
    }
    finish(schema59, batches)
}

/// Range reads on an object store object, for the async ORC reader.
struct ObjectChunkReader {
    store: Arc<dyn object_store::ObjectStore>,
    key: object_store::path::Path,
    size: Option<u64>,
}

impl orc_rust::reader::AsyncChunkReader for ObjectChunkReader {
    fn len(&mut self) -> futures::future::BoxFuture<'_, std::io::Result<u64>> {
        Box::pin(async move {
            if let Some(size) = self.size {
                return Ok(size);
            }
            let meta = object_store::ObjectStoreExt::head(self.store.as_ref(), &self.key)
                .await
                .map_err(std::io::Error::other)?;
            self.size = Some(meta.size);
            Ok(meta.size)
        })
    }

    fn get_bytes(
        &mut self,
        offset_from_start: u64,
        length: u64,
    ) -> futures::future::BoxFuture<'_, std::io::Result<bytes::Bytes>> {
        Box::pin(async move {
            object_store::ObjectStoreExt::get_range(
                self.store.as_ref(),
                &self.key,
                offset_from_start..offset_from_start + length,
            )
            .await
            .map_err(std::io::Error::other)
        })
    }
}

fn project<R>(
    mut builder: ArrowReaderBuilder<R>,
    path: &str,
    columns: Option<&[String]>,
) -> Result<ArrowReaderBuilder<R>, DataFusionError> {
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
    Ok(builder)
}

fn finish(
    schema59: arrow59::datatypes::SchemaRef,
    batches: Vec<Arrow60RecordBatch>,
) -> Result<
    (
        datafusion::arrow::datatypes::SchemaRef,
        Vec<Arrow60RecordBatch>,
    ),
    DataFusionError,
> {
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
    // Spark timestamps are microseconds; ORC decodes nanoseconds.
    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_data_type(micros(f.data_type())))
            .collect::<Vec<_>>(),
    ));
    let batches = batches
        .iter()
        .map(|batch| {
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            Arrow60RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            DataFusionError::Execution(format!("ORC timestamp cast failed: {error}"))
        })?;
    Ok((schema, batches))
}

/// `data_type` with nanosecond timestamps as microseconds, at any depth.
fn micros(data_type: &DataType) -> DataType {
    let field = |f: &datafusion::arrow::datatypes::FieldRef| {
        Arc::new(f.as_ref().clone().with_data_type(micros(f.data_type())))
    };
    match data_type {
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
        }
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    #[tokio::test]
    async fn reads_orc_from_object_store_by_ranges() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batch = Arrow60RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..1000)),
                Arc::new(StringArray::from_iter_values(
                    (0..1000).map(|i| format!("v{i}")),
                )),
            ],
        )
        .unwrap();
        let file = std::env::temp_dir().join(format!("sr-orc-{}.orc", std::process::id()));
        let local = file.to_string_lossy().into_owned();
        crate::orc_writer::write_orc_file(&local, schema, &[batch]).unwrap();
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let key = object_store::path::Path::from("t/part.orc");
        object_store::ObjectStoreExt::put(
            store.as_ref(),
            &key,
            std::fs::read(&file).unwrap().into(),
        )
        .await
        .unwrap();
        let _ = std::fs::remove_file(&file);
        let columns = vec!["s".to_string()];
        let (schema, batches) = read_orc_object(store, key, "mem://t/part.orc", Some(&columns))
            .await
            .unwrap();
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1000);
    }
}
