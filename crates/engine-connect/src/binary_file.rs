//! Spark's `binaryFile` data source: one row per file with
//! `path`, `modificationTime`, `length` and `content`, plus `k=v`
//! partition columns. Rows come in Spark's scan order: files are not
//! splittable, packed largest first into `FilePartition`s.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::ConnectError;
use crate::file_selection::{SelectedFile, list_files, partition_type};

struct File {
    selected: SelectedFile,
    uri: String,
    length: u64,
    modified: i64,
}

fn data_fields() -> Vec<Field> {
    vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("modificationTime", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("length", DataType::Int64, false),
        Field::new("content", DataType::Binary, true),
    ]
}

/// Spark accepts a user schema only when it is the source's own (names and
/// types; nullability aside).
pub(crate) fn check_user_schema(schema: &Schema) -> Result<(), ConnectError> {
    let expected = data_fields();
    let same = schema.fields().len() == expected.len()
        && schema.fields().iter().zip(&expected).all(|(given, want)| {
            given.name() == want.name()
                && match want.data_type() {
                    DataType::Timestamp(..) => matches!(given.data_type(), DataType::Timestamp(..)),
                    other => given.data_type() == other,
                }
        });
    if same {
        return Ok(());
    }
    let shown = |fields: Vec<(&str, &DataType, bool)>| {
        let fields = fields
            .into_iter()
            .map(|(name, data_type, nullable)| {
                let scala = match data_type {
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "StringType".to_owned(),
                    DataType::Timestamp(_, Some(_)) => "TimestampType".to_owned(),
                    DataType::Timestamp(_, None) => "TimestampNTZType".to_owned(),
                    DataType::Int64 => "LongType".to_owned(),
                    DataType::Int32 => "IntegerType".to_owned(),
                    DataType::Int16 => "ShortType".to_owned(),
                    DataType::Int8 => "ByteType".to_owned(),
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BinaryType".to_owned(),
                    DataType::Boolean => "BooleanType".to_owned(),
                    DataType::Float64 => "DoubleType".to_owned(),
                    DataType::Float32 => "FloatType".to_owned(),
                    DataType::Date32 => "DateType".to_owned(),
                    other => format!("{other}"),
                };
                format!("StructField({name},{scala},{nullable})")
            })
            .collect::<Vec<_>>();
        format!("StructType({})", fields.join(","))
    };
    Err(ConnectError::UnsupportedPlan(format!(
        "{}java.lang.IllegalArgumentException] requirement failed: \nBinary file data source expects dataSchema: {},\nbut got: {}.\n        ",
        crate::JVM_EXCEPTION_PREFIX,
        shown(expected.iter().map(|f| (f.name().as_str(), f.data_type(), f.is_nullable())).collect()),
        shown(schema.fields().iter().map(|f| (f.name().as_str(), f.data_type(), f.is_nullable())).collect()),
    )))
}

pub(crate) fn read(
    path: &str,
    options: &HashMap<String, &str>,
) -> Result<(SchemaRef, Vec<Vec<RecordBatch>>), ConnectError> {
    let unsupported = options
        .keys()
        .filter(|key| {
            !crate::file_selection::FILE_SELECTION_OPTIONS.contains(&key.as_str())
                && !matches!(key.as_str(), "path" | "paths")
        })
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        return Err(ConnectError::UnsupportedPlan(format!(
            "native binaryFile reader does not yet support options: {}",
            unsupported.join(", ")
        )));
    }
    let mut files = Vec::new();
    let mut total = 0_u64;
    for selected in list_files(path, options).map_err(ConnectError::UnsupportedPlan)? {
        let meta = std::fs::metadata(&selected.path)
            .map_err(|error| ConnectError::UnsupportedPlan(format!("{}: {error}", selected.path)))?;
        let absolute = std::path::absolute(&selected.path)
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|_| selected.path.clone());
        let modified = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map_or(0, |duration| duration.as_micros() as i64);
        if meta.len() == 0 {
            // Spark's scan drops empty files.
            continue;
        }
        total = total.saturating_add(meta.len());
        files.push(File {
            uri: format!("file:{}", engine_sql::spark_input_file::uri_path(&absolute)),
            length: meta.len(),
            modified,
            selected,
        });
    }
    crate::input_file::check_total_bytes(total)?;

    // Hadoop lists a directory in readdir order; FilePartition then sorts
    // by length, descending (stable), and packs next-fit.
    let mut listing = HashMap::new();
    for file in &files {
        let parent = std::path::Path::new(&file.selected.path).parent().map(|p| p.to_path_buf());
        if let Some(parent) = parent.filter(|parent| !listing.contains_key(parent)) {
            let names = std::fs::read_dir(&parent)
                .map(|entries| entries.flatten().map(|e| e.file_name()).collect::<Vec<_>>())
                .unwrap_or_default();
            listing.insert(parent, names);
        }
    }
    let position = |file: &File| {
        let path = std::path::Path::new(&file.selected.path);
        path.parent()
            .and_then(|parent| listing.get(parent))
            .and_then(|names| names.iter().position(|name| Some(name.as_os_str()) == path.file_name()))
    };
    files.sort_by(|a, b| position(a).cmp(&position(b)).then_with(|| a.selected.path.cmp(&b.selected.path)));
    files.sort_by(|a, b| b.length.cmp(&a.length));
    const MAX_PARTITION_BYTES: u64 = 128 << 20;
    const OPEN_COST: u64 = 4 << 20;
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get()) as u64;
    let sum: u64 = files.iter().map(|file| file.length + OPEN_COST).sum();
    let max_split = MAX_PARTITION_BYTES.min(OPEN_COST.max(sum / cores));
    let mut groups: Vec<Vec<File>> = Vec::new();
    let mut current_size = 0;
    for file in files {
        if groups.last().is_none_or(|group| !group.is_empty() && current_size + file.length > max_split) {
            groups.push(Vec::new());
            current_size = 0;
        }
        current_size += file.length + OPEN_COST;
        groups.last_mut().expect("group").push(file);
    }

    let all: Vec<SelectedFile> = groups.iter().flatten().map(|file| file.selected.clone()).collect();
    let mut partition_columns: Vec<String> = Vec::new();
    for file in &all {
        for (key, _) in &file.partitions {
            if !partition_columns.contains(key) {
                partition_columns.push(key.clone());
            }
        }
    }
    let partition_types: Vec<DataType> =
        partition_columns.iter().map(|column| partition_type(&all, column)).collect();
    let mut fields = data_fields();
    for (column, data_type) in partition_columns.iter().zip(&partition_types) {
        fields.push(Field::new(column, data_type.clone(), true));
    }
    let schema = Arc::new(Schema::new(fields));

    let mut partitions = Vec::with_capacity(groups.len());
    for group in groups {
        let mut contents = Vec::with_capacity(group.len());
        for file in &group {
            contents.push(std::fs::read(&file.selected.path).map_err(|error| {
                ConnectError::UnsupportedPlan(format!("{}: {error}", file.selected.path))
            })?);
        }
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(group.iter().map(|file| file.uri.as_str()))),
            Arc::new(
                TimestampMicrosecondArray::from_iter_values(group.iter().map(|file| file.modified))
                    .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from_iter_values(group.iter().map(|file| file.length as i64))),
            Arc::new(BinaryArray::from_iter_values(contents.iter())),
        ];
        for (column, data_type) in partition_columns.iter().zip(&partition_types) {
            let values = group.iter().map(|file| {
                file.selected
                    .partitions
                    .iter()
                    .find(|(key, _)| key == column)
                    .and_then(|(_, value)| value.clone())
            });
            columns.push(match data_type {
                DataType::Int32 => Arc::new(values.map(|v| v.and_then(|v| v.parse().ok())).collect::<Int32Array>()),
                DataType::Int64 => Arc::new(values.map(|v| v.and_then(|v| v.parse().ok())).collect::<Int64Array>()),
                DataType::Float64 => Arc::new(values.map(|v| v.and_then(|v| v.parse().ok())).collect::<Float64Array>()),
                _ => Arc::new(values.collect::<StringArray>()),
            });
        }
        partitions.push(vec![RecordBatch::try_new(schema.clone(), columns).map_err(|error| {
            ConnectError::UnsupportedPlan(format!("binaryFile batch: {error}"))
        })?]);
    }
    if partitions.is_empty() {
        partitions.push(Vec::new());
    }
    Ok((schema, partitions))
}
