//! Native Apache Iceberg table reading (spec v1/v2): resolve the current
//! snapshot from `metadata/*.metadata.json`, walk its manifest list and
//! manifests (AVRO), read the live parquet data files, and apply position
//! and equality deletes. Partition values come from manifest entries.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::context::SessionContext;

fn resolve_table_path(root: &Path, raw: &str) -> PathBuf {
    let cleaned = raw.strip_prefix("file://").unwrap_or(raw);
    let direct = PathBuf::from(cleaned);
    if direct.exists() {
        return direct;
    }
    for segment in ["/data/", "/metadata/"] {
        if let Some(index) = cleaned.find(segment) {
            let candidate = root.join(&cleaned[index + 1..]);
            if candidate.exists() {
                return candidate;
            }
        }
    }
    if let Some(file_name) = Path::new(cleaned).file_name() {
        for candidate in [
            root.join("data").join(file_name),
            root.join("metadata").join(file_name),
        ] {
            if candidate.exists() {
                return candidate;
            }
        }
    }
    direct
}

fn normalize_data_path(raw: &str) -> String {
    let cleaned = raw.strip_prefix("file://").unwrap_or(raw);
    for segment in ["/data/", "/metadata/"] {
        if let Some(index) = cleaned.find(segment) {
            return cleaned[index + 1..].to_string();
        }
    }
    cleaned.to_string()
}

fn iceberg_type_to_arrow(value: &serde_json::Value) -> Result<DataType> {
    match value {
        serde_json::Value::String(name) => Ok(match name.as_str() {
            "boolean" => DataType::Boolean,
            "int" => DataType::Int32,
            "long" => DataType::Int64,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "date" => DataType::Date32,
            "time" => DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond),
            "timestamp" => {
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
            }
            "timestamptz" => DataType::Timestamp(
                datafusion::arrow::datatypes::TimeUnit::Microsecond,
                Some("UTC".into()),
            ),
            "string" => DataType::Utf8,
            "binary" => DataType::Binary,
            "uuid" => DataType::FixedSizeBinary(16),
            other if other.starts_with("decimal(") => {
                let inner = other
                    .strip_prefix("decimal(")
                    .and_then(|rest| rest.strip_suffix(')'))
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!("invalid decimal type {other}"))
                    })?;
                let (precision, scale) = inner.split_once(',').ok_or_else(|| {
                    DataFusionError::Plan(format!("invalid decimal type {other}"))
                })?;
                DataType::Decimal128(
                    precision.trim().parse().map_err(|_| {
                        DataFusionError::Plan(format!("invalid decimal type {other}"))
                    })?,
                    scale.trim().parse().map_err(|_| {
                        DataFusionError::Plan(format!("invalid decimal type {other}"))
                    })?,
                )
            }
            other if other.starts_with("fixed[") => {
                let size: i32 = other
                    .strip_prefix("fixed[")
                    .and_then(|rest| rest.strip_suffix(']'))
                    .and_then(|size| size.parse().ok())
                    .ok_or_else(|| DataFusionError::Plan(format!("invalid fixed type {other}")))?;
                DataType::FixedSizeBinary(size)
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported Iceberg type {other}"
                )));
            }
        }),
        serde_json::Value::Object(object) => {
            let type_name = object
                .get("type")
                .and_then(|v| v.as_str())
                .ok_or_else(|| DataFusionError::Plan("Iceberg type missing".into()))?;
            match type_name {
                "list" => {
                    let element =
                        iceberg_type_to_arrow(object.get("element").ok_or_else(|| {
                            DataFusionError::Plan("list missing element".into())
                        })?)?;
                    let required = object
                        .get("element-required")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    Ok(DataType::List(Arc::new(Field::new(
                        "element", element, !required,
                    ))))
                }
                "map" => {
                    let key = iceberg_type_to_arrow(
                        object
                            .get("key")
                            .ok_or_else(|| DataFusionError::Plan("map missing key".into()))?,
                    )?;
                    let value_type = iceberg_type_to_arrow(
                        object
                            .get("value")
                            .ok_or_else(|| DataFusionError::Plan("map missing value".into()))?,
                    )?;
                    let value_required = object
                        .get("value-required")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    Ok(DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", key, false),
                                    Field::new("value", value_type, !value_required),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ))
                }
                "struct" => iceberg_fields_to_arrow(object),
                other => Err(DataFusionError::Plan(format!(
                    "unsupported Iceberg type {other}"
                ))),
            }
        }
        _ => Err(DataFusionError::Plan("invalid Iceberg type".into())),
    }
}

fn iceberg_fields_to_arrow(
    object: &serde_json::Map<String, serde_json::Value>,
) -> Result<DataType> {
    let fields = object
        .get("fields")
        .and_then(|v| v.as_array())
        .ok_or_else(|| DataFusionError::Plan("struct missing fields".into()))?;
    let mut arrow_fields = Vec::with_capacity(fields.len());
    for field in fields {
        let name = field
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| DataFusionError::Plan("field missing name".into()))?;
        let required = field
            .get("required")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let data_type = iceberg_type_to_arrow(
            field
                .get("type")
                .ok_or_else(|| DataFusionError::Plan("field missing type".into()))?,
        )?;
        arrow_fields.push(Field::new(name, data_type, !required));
    }
    Ok(DataType::Struct(arrow_fields.into()))
}

fn select_metadata_file(root: &Path) -> Result<PathBuf> {
    let metadata_dir = root.join("metadata");
    let hint = metadata_dir.join("version-hint.text");
    if let Ok(text) = std::fs::read_to_string(&hint) {
        if let Ok(version) = text.trim().parse::<u64>() {
            let prefix = format!("{version:05}-");
            if let Ok(entries) = std::fs::read_dir(&metadata_dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(&prefix) && name.ends_with(".metadata.json") {
                        return Ok(entry.path());
                    }
                }
            }
        }
    }
    let mut candidates: Vec<(u64, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(&metadata_dir).map_err(|error| {
        DataFusionError::Execution(format!("cannot read Iceberg metadata dir: {error}"))
    })? {
        let entry = entry.map_err(|error| {
            DataFusionError::Execution(format!("cannot read Iceberg metadata entry: {error}"))
        })?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(prefix) = name.split('-').next() {
            if let Ok(version) = prefix.parse::<u64>() {
                if name.ends_with(".metadata.json") {
                    candidates.push((version, entry.path()));
                }
            }
        }
    }
    candidates.sort();
    candidates
        .into_iter()
        .last()
        .map(|(_, path)| path)
        .ok_or_else(|| DataFusionError::Plan("no Iceberg metadata file found".into()))
}

#[derive(Clone, Debug)]
struct ManifestEntry {
    status: i32,
    file_path: String,
    file_format: String,
    partition: HashMap<String, ScalarValue>,
    equality_ids: Vec<i64>,
}

fn struct_string_field(array: &StructArray, field: &str, row: usize) -> Option<String> {
    let index = array.fields().iter().position(|f| f.name() == field)?;
    let column = array.column(index);
    if column.is_null(row) {
        return None;
    }
    column
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|values| values.value(row).to_owned())
}

async fn read_avro_batches(context: &SessionContext, path: &Path) -> Result<Vec<RecordBatch>> {
    context
        .read_avro(path.to_string_lossy().as_ref(), Default::default())
        .await?
        .collect()
        .await
}

async fn read_manifest_entries(
    context: &SessionContext,
    manifest_path: &Path,
) -> Result<Vec<ManifestEntry>> {
    let batches = read_avro_batches(context, manifest_path).await?;
    let mut entries = Vec::new();
    for batch in &batches {
        let Some(status_index) = batch.schema().index_of("status").ok() else {
            continue;
        };
        let statuses = batch
            .column(status_index)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Plan("manifest status is not Int32".into()))?;
        let data_file_index = batch
            .schema()
            .index_of("data_file")
            .map_err(|_| DataFusionError::Plan("manifest entry missing data_file".into()))?;
        let data_files = batch
            .column(data_file_index)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DataFusionError::Plan("manifest data_file is not a struct".into()))?;
        for row in 0..batch.num_rows() {
            let status = statuses.value(row);
            if status == 2 {
                continue;
            }
            let Some(file_path) = struct_string_field(data_files, "file_path", row) else {
                continue;
            };
            let file_format =
                struct_string_field(data_files, "file_format", row).unwrap_or_default();
            let mut partition = HashMap::new();
            if let Some(partition_index) = data_files
                .fields()
                .iter()
                .position(|f| f.name() == "partition")
            {
                let partition_struct = data_files
                    .column(partition_index)
                    .as_any()
                    .downcast_ref::<StructArray>();
                if let Some(partition_struct) = partition_struct {
                    if !partition_struct.is_null(row) {
                        for (field_index, field) in partition_struct.fields().iter().enumerate() {
                            let column = partition_struct.column(field_index);
                            let value = ScalarValue::try_from_array(column, row)?;
                            partition.insert(field.name().clone(), value);
                        }
                    }
                }
            }
            let equality_ids = data_files
                .fields()
                .iter()
                .position(|f| f.name() == "equality_ids")
                .and_then(|index| {
                    let column = data_files.column(index);
                    if column.is_null(row) {
                        return None;
                    }
                    let lists = column
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::ListArray>()?;
                    let values = lists.value(row);
                    let ints = values.as_any().downcast_ref::<Int32Array>()?;
                    Some(
                        (0..ints.len())
                            .map(|i| i64::from(ints.value(i)))
                            .collect::<Vec<_>>(),
                    )
                })
                .unwrap_or_default();
            entries.push(ManifestEntry {
                status,
                file_path,
                file_format,
                partition,
                equality_ids,
            });
        }
    }
    Ok(entries)
}

/// Read an Iceberg table directory (Hadoop-style layout:
/// `<table>/metadata/*.metadata.json` + parquet data files).
struct EqualityDelete {
    partition: HashMap<String, ScalarValue>,
    columns: Vec<String>,
    rows: Vec<Vec<ScalarValue>>,
}

pub(crate) async fn read_iceberg_table(
    context: &SessionContext,
    root: &Path,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let metadata_path = select_metadata_file(root)?;
    let metadata_text = std::fs::read_to_string(&metadata_path).map_err(|error| {
        DataFusionError::Execution(format!("cannot read Iceberg metadata: {error}"))
    })?;
    let metadata: serde_json::Value = serde_json::from_str(&metadata_text)
        .map_err(|error| DataFusionError::Plan(format!("invalid Iceberg metadata: {error}")))?;
    let current_schema_id = metadata
        .get("current-schema-id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let schema_value = metadata
        .get("schemas")
        .and_then(|v| v.as_array())
        .and_then(|schemas| {
            schemas
                .iter()
                .find(|schema| {
                    schema.get("schema-id").and_then(|id| id.as_i64()) == Some(current_schema_id)
                })
                .or_else(|| schemas.first())
        })
        .ok_or_else(|| DataFusionError::Plan("Iceberg metadata has no schema".into()))?;
    let schema_object = schema_value
        .as_object()
        .ok_or_else(|| DataFusionError::Plan("Iceberg schema is not an object".into()))?;
    let DataType::Struct(fields) = iceberg_fields_to_arrow(schema_object)? else {
        return Err(DataFusionError::Plan(
            "Iceberg schema is not a struct".into(),
        ));
    };
    let schema: SchemaRef = Arc::new(Schema::new(fields.to_vec()));
    // Iceberg field-id -> column name, for equality-delete matching.
    let mut id_to_name: HashMap<i64, String> = HashMap::new();
    if let Some(schema_fields) = schema_value.get("fields").and_then(|v| v.as_array()) {
        for field in schema_fields {
            if let (Some(id), Some(name)) = (
                field.get("id").and_then(|v| v.as_i64()),
                field.get("name").and_then(|v| v.as_str()),
            ) {
                id_to_name.insert(id, name.to_string());
            }
        }
    }

    let current_snapshot_id = metadata.get("current-snapshot-id").and_then(|v| v.as_i64());
    let snapshot = metadata
        .get("snapshots")
        .and_then(|v| v.as_array())
        .and_then(|snapshots| {
            snapshots
                .iter()
                .find(|s| s.get("snapshot-id").and_then(|v| v.as_i64()) == current_snapshot_id)
                .or_else(|| snapshots.last())
        })
        .ok_or_else(|| DataFusionError::Plan("Iceberg table has no snapshot".into()))?;
    let manifest_list_path = snapshot
        .get("manifest-list")
        .and_then(|v| v.as_str())
        .ok_or_else(|| DataFusionError::Plan("Iceberg snapshot has no manifest list".into()))?;
    let manifest_list_batches =
        read_avro_batches(context, &resolve_table_path(root, manifest_list_path)).await?;

    let mut data_entries: Vec<ManifestEntry> = Vec::new();
    let mut position_deletes: Vec<ManifestEntry> = Vec::new();
    let mut equality_deletes: Vec<ManifestEntry> = Vec::new();
    for batch in &manifest_list_batches {
        let manifest_path_index = batch
            .schema()
            .index_of("manifest_path")
            .map_err(|_| DataFusionError::Plan("manifest list missing manifest_path".into()))?;
        let paths = batch
            .column(manifest_path_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Plan("manifest_path is not string".into()))?;
        let content_index = batch.schema().index_of("content").ok();
        for row in 0..batch.num_rows() {
            if paths.is_null(row) {
                continue;
            }
            let content = content_index
                .and_then(|index| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .map(|values| values.value(row))
                })
                .unwrap_or(0);
            let manifest_path = resolve_table_path(root, paths.value(row));
            let entries = read_manifest_entries(context, &manifest_path).await?;
            match content {
                0 => data_entries.extend(entries),
                1 => position_deletes.extend(entries),
                2 => equality_deletes.extend(entries),
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "unsupported Iceberg manifest content {other}"
                    )));
                }
            }
        }
    }

    // Apply position deletes: (normalized data file path, row position).
    let mut deleted_positions: HashMap<String, HashSet<i64>> = HashMap::new();
    for entry in &position_deletes {
        if !entry.file_format.eq_ignore_ascii_case("parquet") {
            return Err(DataFusionError::Plan(format!(
                "unsupported position delete format {}",
                entry.file_format
            )));
        }
        let resolved = resolve_table_path(root, &entry.file_path);
        let batches = context
            .read_parquet(resolved.to_string_lossy().as_ref(), Default::default())
            .await?
            .collect()
            .await?;
        for batch in &batches {
            let file_paths = batch
                .column(batch.schema().index_of("file_path").map_err(|_| {
                    DataFusionError::Plan("position delete file missing file_path".into())
                })?)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Plan("position delete file_path not string".into())
                })?;
            let positions = batch
                .column(batch.schema().index_of("pos").map_err(|_| {
                    DataFusionError::Plan("position delete file missing pos".into())
                })?)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| DataFusionError::Plan("position delete pos not Int64".into()))?;
            for row in 0..batch.num_rows() {
                if file_paths.is_null(row) || positions.is_null(row) {
                    continue;
                }
                deleted_positions
                    .entry(normalize_data_path(file_paths.value(row)))
                    .or_default()
                    .insert(positions.value(row));
            }
        }
    }

    // Equality deletes: rows of delete files matched on equality columns
    // within the same partition.
    let mut eq_deletes: Vec<EqualityDelete> = Vec::new();
    for entry in &equality_deletes {
        if !entry.file_format.eq_ignore_ascii_case("parquet") {
            return Err(DataFusionError::Plan(format!(
                "unsupported equality delete format {}",
                entry.file_format
            )));
        }
        let resolved = resolve_table_path(root, &entry.file_path);
        let batches = context
            .read_parquet(resolved.to_string_lossy().as_ref(), Default::default())
            .await?
            .collect()
            .await?;
        let columns: Vec<String> = entry
            .equality_ids
            .iter()
            .filter_map(|id| id_to_name.get(id).cloned())
            .collect();
        for batch in &batches {
            let mut rows: Vec<Vec<ScalarValue>> = Vec::new();
            for row in 0..batch.num_rows() {
                let mut values = Vec::with_capacity(columns.len());
                for column in &columns {
                    let index = batch.schema().index_of(column).map_err(|_| {
                        DataFusionError::Plan(format!(
                            "equality delete file missing column {column}"
                        ))
                    })?;
                    values.push(ScalarValue::try_from_array(batch.column(index), row)?);
                }
                rows.push(values);
            }
            eq_deletes.push(EqualityDelete {
                partition: entry.partition.clone(),
                columns: columns.clone(),
                rows,
            });
        }
    }

    let mut all_batches: Vec<RecordBatch> = Vec::new();
    for entry in &data_entries {
        if entry.status == 2 {
            continue;
        }
        if !entry.file_format.eq_ignore_ascii_case("parquet") {
            return Err(DataFusionError::Plan(format!(
                "unsupported Iceberg data file format {}",
                entry.file_format
            )));
        }
        let resolved = resolve_table_path(root, &entry.file_path);
        let batches = context
            .read_parquet(resolved.to_string_lossy().as_ref(), Default::default())
            .await?
            .collect()
            .await?;
        let normalized = normalize_data_path(&entry.file_path);
        let mut position_offset: i64 = 0;
        for batch in &batches {
            let projected = project_to_iceberg_schema(batch, entry, &schema, &id_to_name)?;
            let input_rows = i64::try_from(projected.num_rows()).unwrap_or(0);
            let kept = apply_deletes(
                projected,
                &normalized,
                position_offset,
                &deleted_positions,
                &eq_deletes,
            )?;
            position_offset += input_rows;
            all_batches.push(kept);
        }
    }
    Ok((schema, all_batches))
}

fn project_to_iceberg_schema(
    batch: &RecordBatch,
    entry: &ManifestEntry,
    schema: &SchemaRef,
    _id_to_name: &HashMap<i64, String>,
) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        match batch.schema().index_of(name) {
            Ok(index) => {
                let column = batch.column(index);
                let casted = if column.data_type() == field.data_type() {
                    column.clone()
                } else {
                    cast(column, field.data_type())?
                };
                columns.push(casted);
            }
            Err(_) => {
                // Partition column lives only in the manifest.
                let scalar = entry.partition.get(name).cloned().unwrap_or_else(|| {
                    ScalarValue::try_from(field.data_type()).expect("null scalar")
                });
                let casted = if scalar.data_type() == *field.data_type() {
                    scalar
                } else {
                    scalar.cast_to(field.data_type())?
                };
                columns.push(ScalarValue::iter_to_array(std::iter::repeat_n(
                    casted,
                    batch.num_rows(),
                ))?);
            }
        }
    }
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| DataFusionError::Execution(format!("cannot build Iceberg batch: {error}")))
}

fn apply_deletes(
    batch: RecordBatch,
    normalized_path: &str,
    start_pos: i64,
    deleted_positions: &HashMap<String, HashSet<i64>>,
    eq_deletes: &[EqualityDelete],
) -> Result<RecordBatch> {
    if deleted_positions.is_empty() && eq_deletes.is_empty() {
        return Ok(batch);
    }
    let schema = batch.schema();
    let file_positions = deleted_positions.get(normalized_path);
    let mut keep: Vec<bool> = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let mut drop_row = false;
        if let Some(positions) = file_positions {
            if positions.contains(&(start_pos + row as i64)) {
                drop_row = true;
            }
        }
        if !drop_row {
            for delete in eq_deletes {
                // Partition must match (when the delete file declares the
                // same partition values as this row's partition columns).
                let partition_matches = delete.partition.iter().all(|(name, value)| {
                    schema.index_of(name).map_or(true, |index| {
                        let cell = ScalarValue::try_from_array(batch.column(index), row)
                            .expect("row scalar");
                        let expected = value
                            .cast_to(&cell.data_type())
                            .unwrap_or_else(|_| value.clone());
                        cell == expected
                    })
                });
                if !partition_matches {
                    continue;
                }
                let matches_row = delete.rows.iter().any(|delete_row| {
                    delete
                        .columns
                        .iter()
                        .zip(delete_row)
                        .all(|(column, expected)| {
                            schema.index_of(column).map_or(true, |index| {
                                let cell = ScalarValue::try_from_array(batch.column(index), row)
                                    .expect("row scalar");
                                let expected = expected
                                    .cast_to(&cell.data_type())
                                    .unwrap_or_else(|_| expected.clone());
                                cell == expected
                            })
                        })
                });
                if matches_row {
                    drop_row = true;
                    break;
                }
            }
        }
        keep.push(!drop_row);
    }
    if keep.iter().all(|kept| *kept) {
        return Ok(batch);
    }
    let mask = datafusion::arrow::array::BooleanArray::from(keep);
    datafusion::arrow::compute::filter_record_batch(&batch, &mask).map_err(|error| {
        DataFusionError::Execution(format!("cannot apply Iceberg deletes: {error}"))
    })
}
