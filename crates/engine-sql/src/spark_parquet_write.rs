//! Local Parquet output laid out as Spark's `FileFormatWriter` does: one
//! file per non-empty partition, named by the partition id, and partition 0
//! always writes one (an empty file keeps the schema of an empty result).

use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use futures::StreamExt;

use crate::spark_rebase::RebaseMode;

/// Buffered file writer that computes Hadoop's 512-byte chunk CRC32 sidecar
/// (`crc\0` + `512i32` + big-endian CRC32 per 512-byte chunk) on the fly
/// while writing, avoiding a second sequential read of the entire output file.
struct CrcBufWriter {
    inner: BufWriter<std::fs::File>,
    crc_path: PathBuf,
    crc_buf: Vec<u8>,
    tail: [u8; 512],
    tail_len: usize,
}

impl CrcBufWriter {
    const CHUNK_BYTES: usize = 512;
    const BUF_CAPACITY: usize = 256 * 1024;

    fn create(path: &std::path::Path) -> std::io::Result<Self> {
        let file = std::fs::File::create(path)?;
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let crc_path = path.with_file_name(format!(".{name}.crc"));
        let mut crc_buf = Vec::with_capacity(4096);
        crc_buf.extend_from_slice(b"crc\0");
        crc_buf.extend_from_slice(&(Self::CHUNK_BYTES as i32).to_be_bytes());
        Ok(Self {
            inner: BufWriter::with_capacity(Self::BUF_CAPACITY, file),
            crc_path,
            crc_buf,
            tail: [0u8; Self::CHUNK_BYTES],
            tail_len: 0,
        })
    }

    fn update_crc(&mut self, mut bytes: &[u8]) {
        if self.tail_len > 0 {
            let take = (Self::CHUNK_BYTES - self.tail_len).min(bytes.len());
            self.tail[self.tail_len..self.tail_len + take].copy_from_slice(&bytes[..take]);
            self.tail_len += take;
            bytes = &bytes[take..];
            if self.tail_len == Self::CHUNK_BYTES {
                self.crc_buf
                    .extend_from_slice(&crc32fast::hash(&self.tail).to_be_bytes());
                self.tail_len = 0;
            }
        }
        let mut chunks = bytes.chunks_exact(Self::CHUNK_BYTES);
        for chunk in &mut chunks {
            self.crc_buf
                .extend_from_slice(&crc32fast::hash(chunk).to_be_bytes());
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            self.tail[..rem.len()].copy_from_slice(rem);
            self.tail_len = rem.len();
        }
    }

    fn finish(mut self) -> std::io::Result<()> {
        self.inner.flush()?;
        if self.tail_len > 0 {
            let crc = crc32fast::hash(&self.tail[..self.tail_len]);
            self.crc_buf.extend_from_slice(&crc.to_be_bytes());
            self.tail_len = 0;
        }
        std::fs::write(&self.crc_path, &self.crc_buf)?;
        Ok(())
    }
}

impl Write for CrcBufWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.update_crc(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Spark's Parquet write confs (`spark.sql.parquet.outputTimestampType`,
/// `datetimeRebaseModeInWrite`, `int96RebaseModeInWrite`) and the session
/// time zone LEGACY rebasing uses.
#[derive(Clone, Debug)]
pub struct ParquetWriteOptions {
    pub output_timestamp_type: String,
    pub datetime: RebaseMode,
    pub int96: RebaseMode,
    pub session_time_zone: String,
}

impl Default for ParquetWriteOptions {
    fn default() -> Self {
        Self {
            output_timestamp_type: "INT96".into(),
            datetime: RebaseMode::Corrected,
            int96: RebaseMode::Corrected,
            session_time_zone: "UTC".into(),
        }
    }
}

impl ParquetWriteOptions {
    fn int96_output(&self) -> bool {
        self.output_timestamp_type.eq_ignore_ascii_case("INT96")
    }

    /// `ParquetWriteSupport`'s footer metadata for `schema`.
    pub(crate) fn key_value_metadata(&self, schema: &Schema) -> Vec<(String, String)> {
        let mut entries = vec![
            ("org.apache.spark.version".to_owned(), "4.3.0".to_owned()),
            (
                "org.apache.spark.sql.parquet.row.metadata".to_owned(),
                crate::spark_delta::arrow_schema_to_spark_json(schema),
            ),
        ];
        if self.datetime == RebaseMode::Legacy {
            entries.push(("org.apache.spark.legacyDateTime".into(), String::new()));
        }
        if self.int96 == RebaseMode::Legacy {
            entries.push(("org.apache.spark.legacyINT96".into(), String::new()));
        }
        if self.datetime == RebaseMode::Legacy || self.int96 == RebaseMode::Legacy {
            entries.push(("org.apache.spark.timeZone".into(), self.session_time_zone.clone()));
        }
        entries
    }

    /// `frame` with its values as Spark encodes them: TIMESTAMP_MILLIS
    /// output in milliseconds, dates and TIMESTAMPs rebased (or checked)
    /// per the write modes. `int96_top_level`: top-level TIMESTAMPs are
    /// written as INT96 (the int96 mode applies to them).
    // ponytail: nested TIMESTAMPs are always INT64 micros (see Int96Writer),
    // so they follow the datetime mode.
    pub(crate) fn prepare(&self, frame: DataFrame, int96_top_level: bool, partition_by: &[String]) -> Result<DataFrame> {
        use datafusion::arrow::datatypes::TimeUnit;
        use datafusion::logical_expr::{Expr, ExprSchemable};
        let millis = self.output_timestamp_type.eq_ignore_ascii_case("TIMESTAMP_MILLIS");
        let schema = frame.schema().clone();
        let mut changed = false;
        let columns = schema
            .iter()
            .map(|(qualifier, field)| {
                let mut column = Expr::Column(datafusion::common::Column::from((qualifier, field)));
                // Partition values are path strings, never rebased.
                if !crate::spark_rebase::has_datetimes(field.data_type()) || partition_by.contains(field.name()) {
                    return Ok(column);
                }
                let top_int96 = int96_top_level && matches!(field.data_type(), DataType::Timestamp(_, Some(_)));
                let ts = if top_int96 { self.int96 } else { self.datetime };
                if self.datetime != RebaseMode::Corrected || ts != RebaseMode::Corrected {
                    column = crate::spark_rebase::rebase_expr(true, self.datetime, ts, top_int96, &self.session_time_zone, column);
                    changed = true;
                }
                if millis {
                    let target = with_timestamp_unit(field.data_type(), TimeUnit::Millisecond);
                    if target != *field.data_type() {
                        column = column.cast_to(&target, &schema)?;
                        changed = true;
                    }
                }
                Ok(column.alias(field.name()))
            })
            .collect::<Result<Vec<_>>>()?;
        if changed { frame.select(columns) } else { Ok(frame) }
    }
}

/// `data_type` with every TIMESTAMP (time-zone aware) in `unit`.
fn with_timestamp_unit(data_type: &DataType, unit: datafusion::arrow::datatypes::TimeUnit) -> DataType {
    let field = |field: &FieldRef| Arc::new(field.as_ref().clone().with_data_type(with_timestamp_unit(field.data_type(), unit)));
    match data_type {
        DataType::Timestamp(_, Some(zone)) => DataType::Timestamp(unit, Some(zone.clone())),
        DataType::List(item) => DataType::List(field(item)),
        DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        other => other.clone(),
    }
}

/// A Parquet file whose top-level TIMESTAMP columns are INT96 (Spark's
/// default `outputTimestampType`), which the Arrow writer cannot encode:
/// the other columns go through Arrow column writers, INT96 ones through
/// the typed column writer.
struct Int96Writer {
    file: datafusion::parquet::file::writer::SerializedFileWriter<CrcBufWriter>,
    factory: datafusion::parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    /// Per top-level field: its leaves, or `None` for an INT96 column.
    leaves: Vec<Option<std::ops::Range<usize>>>,
    writers: Vec<Option<datafusion::parquet::arrow::arrow_writer::ArrowColumnWriter>>,
    int96: Vec<(Vec<datafusion::parquet::data_type::Int96>, Vec<i16>)>,
    rows: usize,
    row_groups: usize,
}

const MAX_ROW_GROUP_ROWS: usize = 1024 * 1024;

impl Int96Writer {
    fn try_new(file: CrcBufWriter, schema: SchemaRef, properties: WriterProperties) -> Result<Self> {
        use datafusion::parquet::basic::{Repetition, Type as Physical};
        use datafusion::parquet::schema::types::Type;
        let plain = datafusion::parquet::arrow::ArrowSchemaConverter::new()
            .with_coerce_types(properties.coerce_types())
            .convert(&schema)?;
        let root = plain.root_schema();
        let mut fields = Vec::new();
        let mut leaves = Vec::new();
        let mut next_leaf = 0;
        for (index, (arrow, parquet)) in schema.fields().iter().zip(root.get_fields()).enumerate() {
            let count = (0..plain.num_columns()).filter(|leaf| plain.get_column_root_idx(*leaf) == index).count();
            if matches!(arrow.data_type(), DataType::Timestamp(_, Some(_))) {
                let repetition = if arrow.is_nullable() { Repetition::OPTIONAL } else { Repetition::REQUIRED };
                fields.push(Arc::new(
                    Type::primitive_type_builder(arrow.name(), Physical::INT96).with_repetition(repetition).build()?,
                ));
                leaves.push(None);
            } else {
                fields.push(parquet.clone());
                leaves.push(Some(next_leaf..next_leaf + count));
            }
            next_leaf += count;
        }
        let int96_root = Type::group_type_builder(root.name()).with_fields(fields).build()?;
        let mut builder = properties.clone().into_builder();
        for field in schema.fields().iter().filter(|f| matches!(f.data_type(), DataType::Timestamp(_, Some(_)))) {
            // Spark's INT96 columns carry no statistics.
            builder = builder.set_column_statistics_enabled(
                datafusion::parquet::schema::types::ColumnPath::from(field.name().as_str()),
                datafusion::parquet::file::properties::EnabledStatistics::None,
            );
        }
        let properties = Arc::new(builder.build());
        let file = datafusion::parquet::file::writer::SerializedFileWriter::new(
            file,
            Arc::new(int96_root),
            Arc::clone(&properties),
        )?;
        // Arrow column writers for the plain schema; INT96 leaves unused.
        let shadow = datafusion::parquet::file::writer::SerializedFileWriter::new(
            std::io::sink(),
            plain.root_schema_ptr(),
            properties,
        )?;
        let factory = datafusion::parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory::try_new(&shadow, Arc::clone(&schema))?;
        let int96 = schema.fields().iter().map(|_| (Vec::new(), Vec::new())).collect();
        let mut writer = Self { file, factory, schema, leaves, writers: Vec::new(), int96, rows: 0, row_groups: 0 };
        writer.open_row_group()?;
        Ok(writer)
    }

    fn open_row_group(&mut self) -> Result<()> {
        self.writers = self.factory.create_column_writers(self.row_groups)?.into_iter().map(Some).collect();
        Ok(())
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let take = (MAX_ROW_GROUP_ROWS - self.rows).min(batch.num_rows() - offset);
            self.write_slice(&batch.slice(offset, take))?;
            offset += take;
            if self.rows == MAX_ROW_GROUP_ROWS {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn write_slice(&mut self, batch: &RecordBatch) -> Result<()> {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::TimestampMicrosecondType;
        for (index, (field, array)) in self.schema.fields().iter().zip(batch.columns()).enumerate() {
            match &self.leaves[index] {
                Some(range) => {
                    let leaves = datafusion::parquet::arrow::arrow_writer::compute_leaves(field, array)?;
                    for (leaf, column) in range.clone().zip(leaves) {
                        self.writers[leaf].as_mut().expect("open row group").write(&column)?;
                    }
                }
                None => {
                    let DataType::Timestamp(_, zone) = field.data_type() else { unreachable!("INT96 columns are TIMESTAMPs") };
                    let unit = DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, zone.clone());
                    let micros = datafusion::arrow::compute::cast(array, &unit)?;
                    let micros = micros.as_primitive::<TimestampMicrosecondType>();
                    let (values, levels) = &mut self.int96[index];
                    for row in 0..micros.len() {
                        if micros.is_null(row) {
                            levels.push(0);
                            continue;
                        }
                        levels.push(1);
                        values.push(int96(micros.value(row)));
                    }
                }
            }
        }
        self.rows += batch.num_rows();
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        use datafusion::parquet::data_type::Int96Type;
        let mut writers = std::mem::take(&mut self.writers);
        let mut group = self.file.next_row_group()?;
        for (index, field) in self.schema.fields().iter().enumerate() {
            match &self.leaves[index] {
                Some(range) => {
                    for leaf in range.clone() {
                        writers[leaf].take().expect("leaf writer").close()?.append_to_row_group(&mut group)?;
                    }
                }
                None => {
                    let (values, levels) = std::mem::take(&mut self.int96[index]);
                    let mut column = group.next_column()?.expect("INT96 column");
                    let levels = field.is_nullable().then_some(levels.as_slice());
                    column.typed::<Int96Type>().write_batch(&values, levels, None)?;
                    column.close()?;
                }
            }
        }
        group.close()?;
        self.rows = 0;
        self.row_groups += 1;
        self.open_row_group()
    }

    fn close(mut self) -> Result<()> {
        if self.rows > 0 {
            self.flush()?;
        }
        let writer = self.file.into_inner()?;
        writer.finish()?;
        Ok(())
    }
}

/// Spark's INT96 timestamp: nanoseconds of the day, then the Julian day.
fn int96(micros: i64) -> datafusion::parquet::data_type::Int96 {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let day = micros.div_euclid(MICROS_PER_DAY) + 2_440_588;
    let nanos = (micros.rem_euclid(MICROS_PER_DAY) * 1000) as u64;
    let mut value = datafusion::parquet::data_type::Int96::new();
    value.set_data(nanos as u32, (nanos >> 32) as u32, day as u32);
    value
}

enum FileWriter {
    Arrow(ArrowWriter<CrcBufWriter>),
    Int96(Box<Int96Writer>),
}

impl FileWriter {
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::Arrow(writer) => Ok(writer.write(batch)?),
            Self::Int96(writer) => writer.write(batch),
        }
    }

    fn close(self) -> Result<()> {
        match self {
            Self::Arrow(writer) => {
                let inner = writer.into_inner()?;
                inner.finish()?;
                Ok(())
            }
            Self::Int96(writer) => writer.close(),
        }
    }
}

/// Whether `schema` has top-level TIMESTAMPs `options` writes as INT96.
pub(crate) fn int96_columns(schema: &Schema, options: &ParquetWriteOptions) -> bool {
    options.int96_output()
        && schema.fields().iter().any(|field| matches!(field.data_type(), DataType::Timestamp(_, Some(_))))
}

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
    options: &ParquetWriteOptions,
) -> Result<Vec<RecordBatch>> {
    let context = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    write_physical_plan_partitions(plan, context, dir, codec, options).await
}

pub(crate) async fn write_physical_plan_partitions(
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    context: Arc<datafusion::execution::TaskContext>,
    dir: &str,
    codec: &str,
    options: &ParquetWriteOptions,
) -> Result<Vec<RecordBatch>> {
    let compression = codec
        .parse()
        .map_err(|error| DataFusionError::Plan(format!("parquet codec {codec}: {error}")))?;
    let schema = plan.schema();
    let metadata = options
        .key_value_metadata(&schema)
        .into_iter()
        .map(|(key, value)| datafusion::parquet::file::metadata::KeyValue::new(key, value))
        .collect();
    let properties = WriterProperties::builder()
        .set_compression(compression)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_key_value_metadata(Some(metadata))
        .build();
    let int96 = int96_columns(&schema, options);
    std::fs::create_dir_all(dir)?;
    let job = crate::uuid_v4_string();
    let partition_count = plan.properties().partitioning.partition_count();
    let write_partition = |index: usize| {
        let (plan, context, schema, properties, int96) = (
            Arc::clone(&plan),
            Arc::clone(&context),
            Arc::clone(&schema),
            properties.clone(),
            int96,
        );
        let file = std::path::Path::new(dir).join(staged_name(index, &job));
        async move {
            let mut stream = plan.execute(index, context)?;
            let mut writer = None;
            let mut rows = 0_u64;
            let open = || -> Result<FileWriter> {
                let output = CrcBufWriter::create(&file)?;
                if int96 {
                    return Ok(FileWriter::Int96(Box::new(Int96Writer::try_new(
                        output,
                        Arc::clone(&schema),
                        properties.clone(),
                    )?)));
                }
                // Spark's footer has no Arrow schema hint.
                let options = datafusion::parquet::arrow::arrow_writer::ArrowWriterOptions::new()
                    .with_properties(properties.clone())
                    .with_skip_arrow_metadata(true);
                Ok(FileWriter::Arrow(ArrowWriter::try_new_with_options(output, Arc::clone(&schema), options)?))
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
    };
    let rows: u64 = if partition_count <= 1 {
        let mut total = 0_u64;
        for index in 0..partition_count {
            total += write_partition(index).await?;
        }
        total
    } else {
        // Spawn each partition as an independent Tokio task so Parquet encoding
        // and compression run in parallel across CPU cores. On the first failure,
        // abort and await all remaining partition tasks before returning so the
        // caller can safely clean up the staging directory without races.
        let mut tasks = tokio::task::JoinSet::new();
        for index in 0..partition_count {
            tasks.spawn(write_partition(index));
        }
        let mut total = 0_u64;
        let mut first_err: Option<DataFusionError> = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(rows)) => total += rows,
                Ok(Err(err)) => {
                    first_err = Some(err);
                    tasks.abort_all();
                    break;
                }
                Err(join_err) => {
                    first_err = Some(DataFusionError::Execution(format!(
                        "parquet partition write task failed: {join_err}"
                    )));
                    tasks.abort_all();
                    break;
                }
            }
        }
        if let Some(err) = first_err {
            while tasks.join_next().await.is_some() {}
            return Err(err);
        }
        total
    };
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
    fn int96_is_nanos_of_day_then_julian_day() {
        assert_eq!(super::int96(0).data(), &[0, 0, 2_440_588]);
        for micros in [-30_610_176_812_000_000_i64, -1, 1_577_847_600_123_456] {
            assert_eq!(super::int96(micros).to_micros(), micros);
        }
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

    #[test]
    fn crc_buf_writer_matches_write_hadoop_crc() {
        use std::io::Write;
        let dir = tempfile::tempdir().expect("tempdir");
        for (idx, len) in [0_usize, 1, 511, 512, 513, 1024, 1500, 300_000].into_iter().enumerate() {
            let data: Vec<u8> = (0..len).map(|i| ((i * 31 + idx * 17) & 0xff) as u8).collect();
            let streamed = dir.path().join(format!("streamed-{idx}.bin"));
            let mut w = super::CrcBufWriter::create(&streamed).expect("create");
            // Write in odd chunk sizes to exercise partial-tail buffering.
            for chunk in data.chunks(137) {
                w.write_all(chunk).expect("write");
            }
            w.finish().expect("finish");

            let reference = dir.path().join(format!("ref-{idx}.bin"));
            std::fs::write(&reference, &data).expect("write ref");
            crate::write_hadoop_crc(&reference).expect("ref crc");

            let got_data = std::fs::read(&streamed).expect("read streamed");
            assert_eq!(got_data, data, "payload mismatch for len={len}");
            let got_crc = std::fs::read(dir.path().join(format!(".streamed-{idx}.bin.crc")))
                .expect("read streamed crc");
            let want_crc = std::fs::read(dir.path().join(format!(".ref-{idx}.bin.crc")))
                .expect("read ref crc");
            assert_eq!(got_crc, want_crc, "crc mismatch for len={len}");
        }
    }

    #[tokio::test]
    async fn write_partitions_aborts_and_awaits_sibling_tasks_on_error() {
        use std::fmt;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::error::{DataFusionError, Result};
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
        use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::{
            DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
            SendableRecordBatchStream,
        };

        struct ActiveGuard(Arc<AtomicBool>);
        impl Drop for ActiveGuard {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }

        #[derive(Debug)]
        struct OneFailingOneSlowExec {
            schema: Arc<Schema>,
            props: Arc<PlanProperties>,
            slow_active: Arc<AtomicBool>,
            slow_started: Arc<tokio::sync::Notify>,
        }

        impl DisplayAs for OneFailingOneSlowExec {
            fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "OneFailingOneSlowExec")
            }
        }

        impl ExecutionPlan for OneFailingOneSlowExec {
            fn name(&self) -> &str {
                "OneFailingOneSlowExec"
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.props
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }
            fn apply_expressions(
                &self,
                _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
            ) -> Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            fn with_new_children(
                self: Arc<Self>,
                _: Vec<Arc<dyn ExecutionPlan>>,
            ) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }
            fn execute(
                &self,
                partition: usize,
                _: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                let schema = Arc::clone(&self.schema);
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
                )?;
                if partition == 0 {
                    let started = Arc::clone(&self.slow_started);
                    let s = futures::stream::unfold(0_u8, move |step| {
                        let batch = batch.clone();
                        let started = Arc::clone(&started);
                        async move {
                            match step {
                                0 => Some((Ok(batch), 1)),
                                1 => {
                                    // Wait until partition 1 is actively writing, then fail.
                                    started.notified().await;
                                    Some((
                                        Err(DataFusionError::Execution("injected partition-0 error".into())),
                                        2,
                                    ))
                                }
                                _ => None,
                            }
                        }
                    });
                    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, s)))
                } else {
                    let active = Arc::clone(&self.slow_active);
                    let started = Arc::clone(&self.slow_started);
                    active.store(true, Ordering::SeqCst);
                    let guard = ActiveGuard(active);
                    let s = futures::stream::unfold((0_u64, guard), move |(i, guard)| {
                        let batch = batch.clone();
                        let started = Arc::clone(&started);
                        async move {
                            if i == 0 {
                                started.notify_waiters();
                                return Some((Ok(batch), (1, guard)));
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            if i < 500 {
                                Some((Ok(batch), (i + 1, guard)))
                            } else {
                                None
                            }
                        }
                    });
                    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, s)))
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(2),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let slow_active = Arc::new(AtomicBool::new(false));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(OneFailingOneSlowExec {
            schema: Arc::clone(&schema),
            props,
            slow_active: Arc::clone(&slow_active),
            slow_started: Arc::new(tokio::sync::Notify::new()),
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let staged = dir.path().join("staging");
        let context = Arc::new(TaskContext::default());
        let res = super::write_physical_plan_partitions(
            plan,
            context,
            &staged.to_string_lossy(),
            "snappy",
            &super::ParquetWriteOptions::default(),
        )
        .await;
        assert!(res.is_err(), "expected partition-0 failure to propagate");
        assert!(
            !slow_active.load(Ordering::SeqCst),
            "sibling partition-1 writer task must be aborted and awaited before returning"
        );
        // Caller can immediately clean up staging without competing with any live writer.
        std::fs::remove_dir_all(&staged).expect("cleanup staging after failure");
        assert!(!staged.exists());
    }
}
