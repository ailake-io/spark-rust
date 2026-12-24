//! Local Parquet output laid out as Spark's `FileFormatWriter` does: one
//! file per non-empty partition, named by the partition id, and partition 0
//! always writes one (an empty file keeps the schema of an empty result).

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use futures::StreamExt;

/// Staged name of partition `index`'s file (see [`partition_of`]); the job
/// id keeps concurrent writes promoted into one directory apart.
fn staged_name(index: usize, job: &str) -> String {
    format!("part-{index:05}-{job}.parquet")
}

/// The partition id of a file this writer staged.
pub(crate) fn partition_of(file: &std::path::Path) -> Option<usize> {
    let name = file.file_name()?.to_str()?;
    let (digits, job) = name.strip_prefix("part-")?.split_once('-')?;
    (digits.len() == 5 && job.ends_with(".parquet"))
        .then(|| digits.parse().ok())
        .flatten()
}

/// `data_type` without view types at any depth: they land in the Parquet
/// Arrow-schema hint, and files of one table must merge (Spark's read back
/// as plain strings).
pub(crate) fn without_views(data_type: &DataType) -> DataType {
    let field = |field: &FieldRef| {
        Arc::new(field.as_ref().clone().with_data_type(without_views(field.data_type())))
    };
    match data_type {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::List(item) => DataType::List(field(item)),
        DataType::LargeList(item) => DataType::LargeList(field(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(field(item), *size),
        DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        other => other.clone(),
    }
}

/// Writes `frame`'s partitions under `dir` with the Parquet `codec`
/// (`snappy`, `gzip(6)`...); returns DataFusion's `count` batch.
pub(crate) async fn write_partitions(
    frame: DataFrame,
    dir: &str,
    codec: &str,
) -> Result<Vec<RecordBatch>> {
    let compression = codec
        .parse()
        .map_err(|error| DataFusionError::Plan(format!("parquet codec {codec}: {error}")))?;
    let properties = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let context = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let schema = plan.schema();
    std::fs::create_dir_all(dir)?;
    let job = crate::uuid_v4_string();
    let tasks = (0..plan.properties().partitioning.partition_count()).map(|index| {
        let (plan, context, schema, properties) = (
            Arc::clone(&plan),
            Arc::clone(&context),
            Arc::clone(&schema),
            properties.clone(),
        );
        let file = std::path::Path::new(dir).join(staged_name(index, &job));
        async move {
            let mut stream = plan.execute(index, context)?;
            let mut writer = None;
            let mut rows = 0_u64;
            let open = || -> Result<ArrowWriter<std::fs::File>> {
                Ok(ArrowWriter::try_new(
                    std::fs::File::create(&file)?,
                    Arc::clone(&schema),
                    Some(properties.clone()),
                )?)
            };
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                if writer.is_none() {
                    writer = Some(open()?);
                }
                rows += batch.num_rows() as u64;
                writer.as_mut().expect("opened").write(&batch)?;
            }
            if writer.is_none() && index == 0 {
                writer = Some(open()?);
            }
            if let Some(writer) = writer {
                writer.close()?;
            }
            Ok::<_, DataFusionError>(rows)
        }
    });
    let rows: u64 = futures::future::try_join_all(tasks)
        .await?
        .into_iter()
        .sum();
    let count = Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]));
    Ok(vec![RecordBatch::try_new(
        count,
        vec![Arc::new(UInt64Array::from(vec![rows]))],
    )?])
}

#[cfg(test)]
mod tests {
    #[test]
    fn staged_names_carry_the_partition() {
        let file = std::path::PathBuf::from("/x").join(super::staged_name(7, "a1-b2"));
        assert_eq!(super::partition_of(&file), Some(7));
        assert_eq!(
            super::partition_of(std::path::Path::new("/x/ab_0.parquet")),
            None
        );
    }

    #[test]
    fn views_are_plain_at_any_depth() {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        let nested = |t| {
            let item = DataType::Struct(Fields::from(vec![Field::new("k", t, true)]));
            DataType::List(std::sync::Arc::new(Field::new("element", item, true)))
        };
        assert_eq!(super::without_views(&nested(DataType::Utf8View)), nested(DataType::Utf8));
    }
}
