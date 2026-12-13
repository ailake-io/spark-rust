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

use crate::spark_delta::{scalar_to_partition_string, urlencode_segment};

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

// ---------------------------------------------------------------------------
// Iceberg writing (append / overwrite via new snapshots)
// ---------------------------------------------------------------------------

fn avro_write_long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        if zigzag < 0x80 {
            out.push(zigzag as u8);
            break;
        }
        out.push(((zigzag & 0x7f) | 0x80) as u8);
        zigzag >>= 7;
    }
}

fn avro_encode(
    schema: &serde_json::Value,
    value: &serde_json::Value,
    out: &mut Vec<u8>,
) -> Result<()> {
    match schema {
        serde_json::Value::String(name) => match name.as_str() {
            "null" => Ok(()),
            "boolean" => {
                out.push(if value.as_bool().unwrap_or(false) {
                    1
                } else {
                    0
                });
                Ok(())
            }
            "int" | "long" => {
                let number = value.as_i64().unwrap_or(0);
                avro_write_long(out, number);
                Ok(())
            }
            "float" => {
                out.extend_from_slice(&(value.as_f64().unwrap_or(0.0) as f32).to_le_bytes());
                Ok(())
            }
            "double" => {
                out.extend_from_slice(&value.as_f64().unwrap_or(0.0).to_le_bytes());
                Ok(())
            }
            "string" => {
                let text = value.as_str().unwrap_or_default();
                avro_write_long(out, text.len() as i64);
                out.extend_from_slice(text.as_bytes());
                Ok(())
            }
            "bytes" => {
                let bytes = value
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|item| item.as_u64().map(|number| number as u8))
                            .collect::<Vec<u8>>()
                    })
                    .unwrap_or_default();
                avro_write_long(out, bytes.len() as i64);
                out.extend_from_slice(&bytes);
                Ok(())
            }
            other => Err(DataFusionError::Plan(format!(
                "unsupported Avro primitive type {other}"
            ))),
        },
        serde_json::Value::Array(branches) => {
            // Unions by null: ["null", T] shapes only (Iceberg manifests).
            if value.is_null() {
                let index = branches
                    .iter()
                    .position(|branch| branch.as_str() == Some("null"))
                    .unwrap_or(0);
                avro_write_long(out, index as i64);
                return Ok(());
            }
            let named = branches
                .iter()
                .enumerate()
                .find(|(_, branch)| branch.as_str() != Some("null"))
                .ok_or_else(|| DataFusionError::Plan("Avro union has no non-null branch".into()))?;
            avro_write_long(out, named.0 as i64);
            avro_encode(named.1, value, out)
        }
        serde_json::Value::Object(object) => {
            let type_name = object
                .get("type")
                .and_then(|v| v.as_str())
                .ok_or_else(|| DataFusionError::Plan("Avro schema missing type".into()))?;
            match type_name {
                "record" => {
                    let fields =
                        object
                            .get("fields")
                            .and_then(|v| v.as_array())
                            .ok_or_else(|| {
                                DataFusionError::Plan("Avro record missing fields".into())
                            })?;
                    let record = value.as_object().ok_or_else(|| {
                        DataFusionError::Plan("Avro record value is not an object".into())
                    })?;
                    for field in fields {
                        let field_name =
                            field.get("name").and_then(|v| v.as_str()).ok_or_else(|| {
                                DataFusionError::Plan("Avro field missing name".into())
                            })?;
                        let field_schema = field.get("type").ok_or_else(|| {
                            DataFusionError::Plan("Avro field missing type".into())
                        })?;
                        match record.get(field_name) {
                            Some(field_value) => avro_encode(field_schema, field_value, out)?,
                            None => {
                                let fallback = field
                                    .get("default")
                                    .cloned()
                                    .unwrap_or(serde_json::Value::Null);
                                avro_encode(field_schema, &fallback, out)?;
                            }
                        }
                    }
                    Ok(())
                }
                "array" => {
                    let items = value.as_array().ok_or_else(|| {
                        DataFusionError::Plan("Avro array value is not an array".into())
                    })?;
                    let item_schema = object
                        .get("items")
                        .ok_or_else(|| DataFusionError::Plan("Avro array missing items".into()))?;
                    if items.is_empty() {
                        avro_write_long(out, 0);
                    } else {
                        avro_write_long(out, items.len() as i64);
                        for item in items {
                            avro_encode(item_schema, item, out)?;
                        }
                        avro_write_long(out, 0);
                    }
                    Ok(())
                }
                "map" => {
                    let values_schema = object
                        .get("values")
                        .ok_or_else(|| DataFusionError::Plan("Avro map missing values".into()))?;
                    let key_schema = object
                        .get("keys")
                        .cloned()
                        .unwrap_or(serde_json::json!("string"));
                    let entries = value.as_object().ok_or_else(|| {
                        DataFusionError::Plan("Avro map value is not an object".into())
                    })?;
                    if entries.is_empty() {
                        avro_write_long(out, 0);
                    } else {
                        avro_write_long(out, entries.len() as i64);
                        for (key, entry_value) in entries {
                            let key_value = if key_schema.as_str() == Some("long")
                                || key_schema.as_str() == Some("int")
                            {
                                let parsed: i64 = key.parse().unwrap_or(0);
                                serde_json::json!(parsed)
                            } else {
                                serde_json::Value::String(key.clone())
                            };
                            avro_encode(&key_schema, &key_value, out)?;
                            avro_encode(values_schema, entry_value, out)?;
                        }
                        avro_write_long(out, 0);
                    }
                    Ok(())
                }
                "enum" => {
                    let symbols = object
                        .get("symbols")
                        .and_then(|v| v.as_array())
                        .ok_or_else(|| DataFusionError::Plan("Avro enum missing symbols".into()))?;
                    let symbol = value.as_str().unwrap_or_default();
                    let index = symbols
                        .iter()
                        .position(|candidate| candidate.as_str() == Some(symbol))
                        .unwrap_or(0);
                    avro_write_long(out, index as i64);
                    Ok(())
                }
                "fixed" => {
                    let bytes = value
                        .as_array()
                        .map(|items| {
                            items
                                .iter()
                                .filter_map(|item| item.as_u64().map(|number| number as u8))
                                .collect::<Vec<u8>>()
                        })
                        .unwrap_or_default();
                    out.extend_from_slice(&bytes);
                    Ok(())
                }
                other => Err(DataFusionError::Plan(format!(
                    "unsupported Avro schema type {other}"
                ))),
            }
        }
        _ => Err(DataFusionError::Plan("invalid Avro schema".into())),
    }
}

fn write_avro_ocf(
    path: &Path,
    schema: &serde_json::Value,
    records: &[serde_json::Value],
) -> Result<()> {
    let mut block: Vec<u8> = Vec::new();
    for record in records {
        avro_encode(schema, record, &mut block)?;
    }
    let sync: [u8; 16] = {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).expect("getrandom available");
        bytes
    };
    let mut out: Vec<u8> = Vec::new();
    out.extend_from_slice(b"Obj\x01");
    // Header metadata map: avro.schema + avro.codec=null
    let schema_text = schema.to_string();
    let mut header_map: Vec<u8> = Vec::new();
    avro_write_long(&mut header_map, 2);
    for (key, value) in [
        ("avro.schema", schema_text.as_str()),
        ("avro.codec", "null"),
    ] {
        avro_write_long(&mut header_map, key.len() as i64);
        header_map.extend_from_slice(key.as_bytes());
        avro_write_long(&mut header_map, value.len() as i64);
        header_map.extend_from_slice(value.as_bytes());
    }
    avro_write_long(&mut header_map, 0);
    // Rebuild header properly: map written into `out` after magic.
    out.extend_from_slice(&header_map);
    out.extend_from_slice(&sync);
    if !records.is_empty() {
        avro_write_long(&mut out, records.len() as i64);
        avro_write_long(&mut out, block.len() as i64);
        out.extend_from_slice(&block);
        out.extend_from_slice(&sync);
    }
    std::fs::write(path, &out).map_err(|e| {
        DataFusionError::Execution(format!("cannot write Avro file {}: {e}", path.display()))
    })
}

fn manifest_partition_avro_schema(
    spec_fields: &[serde_json::Value],
    fields_by_id: &HashMap<i64, &serde_json::Value>,
) -> Result<serde_json::Value> {
    let mut fields = Vec::new();
    for entry in spec_fields {
        let source_id = entry
            .get("source-id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| DataFusionError::Plan("partition field missing source-id".into()))?;
        let name = entry
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| DataFusionError::Plan("partition field missing name".into()))?;
        let source = fields_by_id.get(&source_id).ok_or_else(|| {
            DataFusionError::Plan(format!("partition source field {source_id} not in schema"))
        })?;
        let source_type = source
            .get("type")
            .ok_or_else(|| DataFusionError::Plan("schema field missing type".into()))?;
        // Partition tuple fields carry the partition-spec field-id (1000+),
        // not the source column id (matches pyiceberg/Spark writers).
        let partition_field_id = entry
            .get("field-id")
            .and_then(|v| v.as_i64())
            .unwrap_or(source_id);
        let required = source
            .get("required")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let base_type = iceberg_type_to_avro_schema(source_type)?;
        if required {
            fields.push(serde_json::json!({
                "name": name,
                "type": base_type,
                "field-id": partition_field_id,
            }));
        } else {
            fields.push(serde_json::json!({
                "name": name,
                "type": ["null", base_type],
                "field-id": partition_field_id,
                "default": null_field_default(source_type),
            }));
        }
    }
    Ok(serde_json::json!({
        "type": "record",
        "name": "r102",
        "fields": fields,
    }))
}

fn null_field_default(_source_type: &serde_json::Value) -> serde_json::Value {
    serde_json::Value::Null
}

fn iceberg_type_to_avro_schema(value: &serde_json::Value) -> Result<serde_json::Value> {
    match value {
        serde_json::Value::String(name) => Ok(match name.as_str() {
            "boolean" => serde_json::json!("boolean"),
            "int" => serde_json::json!("int"),
            "long" => serde_json::json!("long"),
            "float" => serde_json::json!("float"),
            "double" => serde_json::json!("double"),
            "date" => serde_json::json!({"type": "int", "logicalType": "date"}),
            "time" => serde_json::json!({"type": "long", "logicalType": "time-micros"}),
            "timestamp" => serde_json::json!({"type": "long", "logicalType": "timestamp-micros"}),
            "timestamptz" => serde_json::json!({"type": "long", "logicalType": "timestamp-micros"}),
            "string" => serde_json::json!("string"),
            "binary" => serde_json::json!("bytes"),
            "uuid" => serde_json::json!({"type": "fixed", "name": "uuid", "size": 16}),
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
                let precision: i32 = precision
                    .trim()
                    .parse()
                    .map_err(|_| DataFusionError::Plan(format!("invalid decimal type {other}")))?;
                let size = (precision as usize).div_ceil(7).max(1) + 1;
                serde_json::json!({
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": precision,
                    "scale": scale.trim().parse::<i32>().map_err(|_| DataFusionError::Plan(format!("invalid decimal type {other}")))?,
                    "size": size,
                })
            }
            other if other.starts_with("fixed[") => {
                let size: i32 = other
                    .strip_prefix("fixed[")
                    .and_then(|rest| rest.strip_suffix(']'))
                    .and_then(|size| size.parse().ok())
                    .ok_or_else(|| DataFusionError::Plan(format!("invalid fixed type {other}")))?;
                serde_json::json!({"type": "fixed", "name": "fixed", "size": size})
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "unsupported Iceberg partition type {other}"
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
                        iceberg_type_to_avro_schema(object.get("element").ok_or_else(|| {
                            DataFusionError::Plan("list missing element".into())
                        })?)?;
                    let mut array = serde_json::json!({"type": "array", "items": element});
                    if let Some(element_id) = object.get("element-id") {
                        array["element-id"] = element_id.clone();
                    }
                    Ok(array)
                }
                "map" => {
                    let key_type = object
                        .get("key")
                        .ok_or_else(|| DataFusionError::Plan("map missing key".into()))?;
                    let key = iceberg_type_to_avro_schema(key_type)?;
                    let value = iceberg_type_to_avro_schema(
                        object
                            .get("value")
                            .ok_or_else(|| DataFusionError::Plan("map missing value".into()))?,
                    )?;
                    let key_id = object.get("key-id").cloned();
                    let value_id = object.get("value-id").cloned();
                    if key_type.as_str() == Some("string") {
                        let mut map =
                            serde_json::json!({"type": "map", "keys": "string", "values": value});
                        if let Some(key_id) = key_id {
                            map["key-id"] = key_id;
                        }
                        if let Some(value_id) = value_id {
                            map["value-id"] = value_id;
                        }
                        Ok(map)
                    } else {
                        let record_name = match (&key_id, &value_id) {
                            (Some(k), Some(v)) => format!("k{}_v{}", k, v),
                            _ => "key_value".to_string(),
                        };
                        let mut key_field = serde_json::json!({"name": "key", "type": key});
                        if let Some(key_id) = key_id {
                            key_field["field-id"] = key_id;
                        }
                        let mut value_field = serde_json::json!({"name": "value", "type": value});
                        if let Some(value_id) = value_id {
                            value_field["field-id"] = value_id;
                        }
                        Ok(
                            serde_json::json!({"type": "array", "logicalType": "map", "items": {
                                "type": "record", "name": record_name,
                                "fields": [key_field, value_field],
                            }}),
                        )
                    }
                }
                "struct" => {
                    let fields = object
                        .get("fields")
                        .and_then(|v| v.as_array())
                        .ok_or_else(|| DataFusionError::Plan("struct missing fields".into()))?;
                    let mut avro_fields = Vec::new();
                    for field in fields {
                        let name = field.get("name").and_then(|v| v.as_str()).unwrap_or("");
                        let required = field
                            .get("required")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                        let field_type =
                            iceberg_type_to_avro_schema(field.get("type").ok_or_else(|| {
                                DataFusionError::Plan("field missing type".into())
                            })?)?;
                        let mut avro_field = if required {
                            serde_json::json!({"name": name, "type": field_type})
                        } else {
                            serde_json::json!({"name": name, "type": ["null", field_type], "default": null})
                        };
                        if let Some(field_id) = field.get("id") {
                            avro_field["field-id"] = field_id.clone();
                        }
                        avro_fields.push(avro_field);
                    }
                    Ok(
                        serde_json::json!({"type": "record", "name": "struct", "fields": avro_fields}),
                    )
                }
                other => Err(DataFusionError::Plan(format!(
                    "unsupported Iceberg type {other}"
                ))),
            }
        }
        _ => Err(DataFusionError::Plan("invalid Iceberg type".into())),
    }
}

fn scalar_to_avro_json(value: &ScalarValue) -> serde_json::Value {
    match value {
        ScalarValue::Null => serde_json::Value::Null,
        ScalarValue::Boolean(Some(v)) => serde_json::json!(v),
        ScalarValue::Int8(Some(v)) => serde_json::json!(v),
        ScalarValue::Int16(Some(v)) => serde_json::json!(v),
        ScalarValue::Int32(Some(v)) => serde_json::json!(v),
        ScalarValue::Int64(Some(v)) => serde_json::json!(v),
        ScalarValue::Float32(Some(v)) => serde_json::json!(v),
        ScalarValue::Float64(Some(v)) => serde_json::json!(v),
        ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => serde_json::json!(v),
        ScalarValue::Date32(Some(days)) => serde_json::json!(days),
        ScalarValue::TimestampMicrosecond(Some(micros), _) => serde_json::json!(micros),
        ScalarValue::TimestampSecond(Some(secs), _) => serde_json::json!(secs * 1_000_000),
        ScalarValue::TimestampMillisecond(Some(ms), _) => serde_json::json!(ms * 1_000),
        ScalarValue::TimestampNanosecond(Some(ns), _) => serde_json::json!(ns / 1_000),
        ScalarValue::Binary(Some(bytes)) => {
            serde_json::Value::Array(bytes.iter().map(|b| serde_json::json!(b)).collect())
        }
        ScalarValue::FixedSizeBinary(_, Some(bytes)) => {
            serde_json::Value::Array(bytes.iter().map(|b| serde_json::json!(b)).collect())
        }
        _ => serde_json::Value::Null,
    }
}

fn new_snapshot_id() -> i64 {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).expect("getrandom available");
    let mut id = i64::from_le_bytes(bytes);
    if id == i64::MIN {
        id = i64::MAX;
    }
    id.abs().max(1)
}

/// Append (or overwrite, by not referencing previous manifests) a snapshot
/// of parquet data files to an Iceberg table at `root`.
pub(crate) async fn write_iceberg_table(
    context: &SessionContext,
    root: &Path,
    batches: &[RecordBatch],
    partition_columns: &[String],
    clustering_columns: &[String],
    overwrite: bool,
) -> Result<()> {
    use datafusion::arrow::array::BooleanArray;
    use datafusion::arrow::compute::filter_record_batch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;

    let metadata_dir = root.join("metadata");
    let existing_metadata_path = if metadata_dir.is_dir() {
        select_metadata_file(root).ok()
    } else {
        None
    };
    let mut metadata: serde_json::Value = if let Some(path) = &existing_metadata_path {
        let text = std::fs::read_to_string(path).map_err(|e| {
            DataFusionError::Execution(format!("cannot read Iceberg metadata: {e}"))
        })?;
        serde_json::from_str(&text)
            .map_err(|e| DataFusionError::Plan(format!("invalid Iceberg metadata: {e}")))?
    } else {
        serde_json::json!({})
    };
    let is_new = existing_metadata_path.is_none();
    let schema: SchemaRef = if is_new {
        let first = batches.first().ok_or_else(|| {
            DataFusionError::Plan("Iceberg write requires at least one batch".into())
        })?;
        first.schema()
    } else {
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
                    .find(|s| {
                        s.get("schema-id").and_then(|id| id.as_i64()) == Some(current_schema_id)
                    })
                    .or_else(|| schemas.first())
            })
            .ok_or_else(|| DataFusionError::Plan("Iceberg table has no schema".into()))?;
        let object = schema_value
            .as_object()
            .ok_or_else(|| DataFusionError::Plan("Iceberg schema is not an object".into()))?;
        let DataType::Struct(fields) = iceberg_fields_to_arrow(object)? else {
            return Err(DataFusionError::Plan(
                "Iceberg schema is not a struct".into(),
            ));
        };
        Arc::new(Schema::new(fields.to_vec()))
    };

    // Partition spec: existing table keeps its spec; new tables derive it.
    let default_spec_id = metadata
        .get("default-spec-id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let existing_spec_fields: Vec<serde_json::Value> = metadata
        .get("partition-specs")
        .and_then(|v| v.as_array())
        .and_then(|specs| {
            specs.iter().find(|spec| {
                spec.get("spec-id").and_then(|id| id.as_i64()) == Some(default_spec_id)
            })
        })
        .and_then(|spec| spec.get("fields"))
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let spec_fields: Vec<serde_json::Value> = if is_new {
        partition_columns
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let field_id = schema.index_of(name).map(|i| i as i64 + 1).unwrap_or(0);
                serde_json::json!({
                    "source-id": field_id,
                    "field-id": 1000 + index as i64,
                    "transform": "identity",
                    "name": name,
                })
            })
            .collect()
    } else {
        existing_spec_fields.clone()
    };
    let spec_partition_names: Vec<String> = spec_fields
        .iter()
        .filter_map(|field| {
            field
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .collect();

    // Group rows by partition signature (spec field order).
    let mut groups: Vec<(Vec<(String, ScalarValue)>, Vec<(usize, usize)>)> = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        for row in 0..batch.num_rows() {
            let mut signature: Vec<(String, ScalarValue)> = Vec::new();
            for column in &spec_partition_names {
                let index = batch.schema().index_of(column).map_err(|_| {
                    DataFusionError::Plan(format!(
                        "Iceberg batch is missing partition column {column:?}"
                    ))
                })?;
                signature.push((
                    column.clone(),
                    ScalarValue::try_from_array(batch.column(index), row)?,
                ));
            }
            match groups
                .iter()
                .position(|(existing, _)| existing == &signature)
            {
                Some(position) => groups[position].1.push((batch_index, row)),
                None => groups.push((signature, vec![(batch_index, row)])),
            }
        }
    }

    std::fs::create_dir_all(root.join("data"))
        .map_err(|e| DataFusionError::Execution(format!("cannot create Iceberg data dir: {e}")))?;
    std::fs::create_dir_all(&metadata_dir).map_err(|e| {
        DataFusionError::Execution(format!("cannot create Iceberg metadata dir: {e}"))
    })?;
    let now_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let snapshot_id = new_snapshot_id();
    let previous_sequence = metadata
        .get("last-sequence-number")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let sequence_number = previous_sequence + 1;

    let fields_by_id: HashMap<i64, &serde_json::Value> = if is_new {
        HashMap::new()
    } else {
        let mut map = HashMap::new();
        if let Some(schema_value) =
            metadata
                .get("schemas")
                .and_then(|v| v.as_array())
                .and_then(|schemas| {
                    let current = metadata
                        .get("current-schema-id")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    schemas
                        .iter()
                        .find(|s| s.get("schema-id").and_then(|id| id.as_i64()) == Some(current))
                })
        {
            if let Some(fields) = schema_value.get("fields").and_then(|v| v.as_array()) {
                for field in fields {
                    if let Some(id) = field.get("id").and_then(|v| v.as_i64()) {
                        map.insert(id, field);
                    }
                }
            }
        }
        map
    };
    let partition_schema = if is_new {
        let mut fields_by_id_new: HashMap<i64, serde_json::Value> = HashMap::new();
        for (index, field) in schema.fields().iter().enumerate() {
            fields_by_id_new.insert(
                index as i64 + 1,
                serde_json::json!({
                    "id": index as i64 + 1,
                    "name": field.name(),
                    "type": arrow_field_to_iceberg_type_value(field),
                    "required": !field.is_nullable(),
                }),
            );
        }
        let owned: Vec<serde_json::Value> = fields_by_id_new.into_values().collect();
        let refs: HashMap<i64, &serde_json::Value> = owned
            .iter()
            .enumerate()
            .map(|(i, v)| (i as i64 + 1, v))
            .collect();
        let _ = refs;
        // Build directly from the Arrow schema for new tables.
        let mut avro_fields = Vec::new();
        for entry in &spec_fields {
            let name = entry
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            let field = schema
                .field_with_name(name)
                .expect("partition field in schema");
            let source_id = entry.get("source-id").and_then(|v| v.as_i64()).unwrap_or(0);
            let partition_field_id = entry
                .get("field-id")
                .and_then(|v| v.as_i64())
                .unwrap_or(source_id);
            let type_value = arrow_field_to_iceberg_type_value(field);
            let base_type = iceberg_type_to_avro_schema(&type_value)?;
            if field.is_nullable() {
                avro_fields.push(serde_json::json!({
                    "name": name,
                    "type": ["null", base_type],
                    "field-id": partition_field_id,
                    "default": null_field_default(&type_value),
                }));
            } else {
                avro_fields.push(serde_json::json!({
                    "name": name,
                    "type": base_type,
                    "field-id": partition_field_id,
                }));
            }
        }
        serde_json::json!({"type": "record", "name": "r102", "fields": avro_fields})
    } else {
        manifest_partition_avro_schema(&spec_fields, &fields_by_id)?
    };

    // Iceberg column ids by name, embedded as PARQUET:field_id metadata in
    // the data files (pyiceberg/Spark require them to map parquet columns).
    let mut column_id_by_name: HashMap<String, i64> = HashMap::new();
    if is_new {
        for (index, field) in schema.fields().iter().enumerate() {
            column_id_by_name.insert(field.name().clone(), index as i64 + 1);
        }
    } else {
        for (id, field) in &fields_by_id {
            if let Some(name) = field.get("name").and_then(|v| v.as_str()) {
                column_id_by_name.insert(name.to_string(), *id);
            }
        }
    }

    let manifest_uuid = uuid_string();
    let manifest_path_rel = format!("metadata/{manifest_uuid}-m0.avro");
    let mut manifest_entries: Vec<serde_json::Value> = Vec::new();
    let mut added_rows: i64 = 0;
    let mut added_bytes: i64 = 0;
    for (signature, members) in &groups {
        let mut partition_dir = root.join("data");
        for (column, value) in signature {
            let text = scalar_to_partition_string(value)?;
            partition_dir.push(format!(
                "{}={}",
                column,
                urlencode_segment(text.as_deref().unwrap_or("__HIVE_DEFAULT_PARTITION__"))
            ));
        }
        std::fs::create_dir_all(&partition_dir).map_err(|e| {
            DataFusionError::Execution(format!("cannot create Iceberg partition dir: {e}"))
        })?;
        let file_name = format!("00000-0-{}.parquet", uuid_string());
        let file_path = partition_dir.join(&file_name);
        let mut by_batch: HashMap<usize, Vec<bool>> = HashMap::new();
        for (batch_index, row) in members {
            let entry = by_batch.entry(*batch_index).or_default();
            if entry.is_empty() {
                entry.resize(batches[*batch_index].num_rows(), false);
            }
            entry[*row] = true;
        }
        let mut combined: Option<RecordBatch> = None;
        for (batch_index, mask) in &by_batch {
            let filtered =
                filter_record_batch(&batches[*batch_index], &BooleanArray::from(mask.clone()))
                    .map_err(|e| {
                        DataFusionError::Execution(format!("cannot filter Iceberg partition: {e}"))
                    })?;
            combined = Some(match combined {
                None => filtered,
                Some(existing) => datafusion::arrow::compute::concat_batches(
                    &existing.schema(),
                    &[existing, filtered],
                )
                .map_err(|e| {
                    DataFusionError::Execution(format!("cannot concat Iceberg batches: {e}"))
                })?,
            });
        }
        let combined = combined
            .ok_or_else(|| DataFusionError::Plan("empty Iceberg partition group".into()))?;
        // Rebuild the batch with PARQUET:field_id metadata so Iceberg
        // readers (pyiceberg/Spark) can map parquet columns to table ids.
        let combined = {
            let with_ids: Schema = Schema::new(
                combined
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| {
                        let id = column_id_by_name.get(field.name()).copied().unwrap_or(0);
                        iceberg_field_with_id(field, id)
                    })
                    .collect::<Vec<_>>(),
            );
            RecordBatch::try_new(
                Arc::new(with_ids),
                combined
                    .columns()
                    .iter()
                    .map(|column| Arc::clone(column))
                    .collect::<Vec<_>>(),
            )
            .map_err(|e| {
                DataFusionError::Execution(format!("cannot stamp Iceberg field ids: {e}"))
            })?
        };
        let file = std::fs::File::create(&file_path).map_err(|e| {
            DataFusionError::Execution(format!("cannot create Iceberg data file: {e}"))
        })?;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer =
            ArrowWriter::try_new(file, combined.schema(), Some(props)).map_err(|e| {
                DataFusionError::Execution(format!("cannot create Iceberg parquet writer: {e}"))
            })?;
        writer.write(&combined).map_err(|e| {
            DataFusionError::Execution(format!("cannot write Iceberg parquet: {e}"))
        })?;
        writer.close().map_err(|e| {
            DataFusionError::Execution(format!("cannot close Iceberg parquet writer: {e}"))
        })?;
        let size = std::fs::metadata(&file_path)
            .map(|m| m.len() as i64)
            .unwrap_or(0);
        added_rows += combined.num_rows() as i64;
        added_bytes += size;
        let mut partition_object = serde_json::Map::new();
        for (column, value) in signature {
            partition_object.insert(column.clone(), scalar_to_avro_json(value));
        }
        manifest_entries.push(serde_json::json!({
            "status": 1,
            "snapshot_id": snapshot_id,
            "sequence_number": sequence_number,
            "data_sequence_number": sequence_number,
            "file_sequence_number": sequence_number,
            "data_file": {
                "content": 0,
                "file_path": file_path.to_string_lossy().to_string(),
                "file_format": "PARQUET",
                "partition": partition_object,
                "record_count": combined.num_rows() as i64,
                "file_size_in_bytes": size,
                "column_sizes": [],
                "value_counts": [],
                "null_value_counts": [],
                "nan_value_counts": [],
                "lower_bounds": [],
                "upper_bounds": [],
                "key_metadata": null,
                "split_offsets": null,
                "equality_ids": null,
                "sort_order_id": 0,
            }
        }));
    }

    let manifest_schema = serde_json::json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "field-id": 1, "default": null},
            {"name": "sequence_number", "type": ["null", "long"], "field-id": 3, "default": null},
            {"name": "file_sequence_number", "type": ["null", "long"], "field-id": 4, "default": null},
            {"name": "data_file", "type": {
                "type": "record", "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "field-id": 134},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101},
                    {"name": "partition", "type": partition_schema, "field-id": 102},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                    {"name": "column_sizes", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k117_v118", "fields": [{"name": "key", "type": "int", "field-id": 117}, {"name": "value", "type": "long", "field-id": 118}]}}], "field-id": 108, "default": null},
                    {"name": "value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k119_v120", "fields": [{"name": "key", "type": "int", "field-id": 119}, {"name": "value", "type": "long", "field-id": 120}]}}], "field-id": 109, "default": null},
                    {"name": "null_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k121_v122", "fields": [{"name": "key", "type": "int", "field-id": 121}, {"name": "value", "type": "long", "field-id": 122}]}}], "field-id": 110, "default": null},
                    {"name": "nan_value_counts", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k138_v139", "fields": [{"name": "key", "type": "int", "field-id": 138}, {"name": "value", "type": "long", "field-id": 139}]}}], "field-id": 137, "default": null},
                    {"name": "lower_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k126_v127", "fields": [{"name": "key", "type": "int", "field-id": 126}, {"name": "value", "type": "bytes", "field-id": 127}]}}], "field-id": 125, "default": null},
                    {"name": "upper_bounds", "type": ["null", {"type": "array", "logicalType": "map", "items": {"type": "record", "name": "k129_v130", "fields": [{"name": "key", "type": "int", "field-id": 129}, {"name": "value", "type": "bytes", "field-id": 130}]}}], "field-id": 128, "default": null},
                    {"name": "key_metadata", "type": ["null", "bytes"], "field-id": 131, "default": null},
                    {"name": "split_offsets", "type": ["null", {"type": "array", "items": "long", "element-id": 133}], "field-id": 132, "default": null},
                    {"name": "equality_ids", "type": ["null", {"type": "array", "items": "long", "element-id": 136}], "field-id": 135, "default": null},
                    {"name": "sort_order_id", "type": ["null", "int"], "field-id": 140, "default": null},
                ],
            }, "field-id": 2},
        ],
    });
    let manifest_abs_path = root.join(&manifest_path_rel);
    write_avro_ocf(&manifest_abs_path, &manifest_schema, &manifest_entries)?;
    let manifest_length = std::fs::metadata(&manifest_abs_path)
        .map(|m| m.len() as i64)
        .unwrap_or(0);

    // Carry over previous manifests unless overwriting.
    let mut list_entries: Vec<serde_json::Value> = Vec::new();
    let mut total_rows = added_rows;
    let mut total_files: i64 = manifest_entries.len() as i64;
    let mut total_size = added_bytes;
    if !overwrite {
        if let Some(previous_list) = metadata
            .get("snapshots")
            .and_then(|v| v.as_array())
            .and_then(|snaps| {
                snaps.iter().find(|s| {
                    s.get("snapshot-id").and_then(|v| v.as_i64())
                        == metadata.get("current-snapshot-id").and_then(|v| v.as_i64())
                })
            })
            .and_then(|snap| snap.get("manifest-list"))
            .and_then(|v| v.as_str())
        {
            let previous_batches =
                read_avro_batches(context, &resolve_table_path(root, previous_list)).await?;
            for batch in &previous_batches {
                for row in 0..batch.num_rows() {
                    let mut entry = serde_json::Map::new();
                    entry.insert(
                        "manifest_path".to_string(),
                        serde_json::json!(
                            scalar_at(batch, "manifest_path", row)?
                                .cast_to(&DataType::Utf8)?
                                .to_string()
                        ),
                    );
                    let get_i64 = |name: &str| -> i64 {
                        batch
                            .schema()
                            .index_of(name)
                            .ok()
                            .and_then(|index| {
                                ScalarValue::try_from_array(batch.column(index), row).ok()
                            })
                            .and_then(|value| match value {
                                ScalarValue::Int32(Some(v)) => Some(i64::from(v)),
                                ScalarValue::Int64(Some(v)) => Some(v),
                                _ => None,
                            })
                            .unwrap_or(0)
                    };
                    entry.insert(
                        "manifest_length".into(),
                        serde_json::json!(get_i64("manifest_length")),
                    );
                    entry.insert(
                        "partition_spec_id".into(),
                        serde_json::json!(get_i64("partition_spec_id")),
                    );
                    entry.insert("content".into(), serde_json::json!(get_i64("content")));
                    entry.insert(
                        "sequence_number".into(),
                        serde_json::json!(get_i64("sequence_number")),
                    );
                    entry.insert(
                        "added_snapshot_id".into(),
                        serde_json::json!(get_i64("added_snapshot_id")),
                    );
                    entry.insert(
                        "added_files_count".into(),
                        serde_json::json!(get_i64("added_files_count")),
                    );
                    entry.insert(
                        "existing_files_count".into(),
                        serde_json::json!(get_i64("existing_files_count")),
                    );
                    entry.insert(
                        "deleted_files_count".into(),
                        serde_json::json!(get_i64("deleted_data_files_count")),
                    );
                    entry.insert(
                        "added_rows_count".into(),
                        serde_json::json!(get_i64("added_rows_count")),
                    );
                    entry.insert(
                        "existing_rows_count".into(),
                        serde_json::json!(get_i64("existing_rows_count")),
                    );
                    entry.insert(
                        "deleted_rows_count".into(),
                        serde_json::json!(get_i64("deleted_rows_count")),
                    );
                    entry.insert("partitions".into(), serde_json::Value::Null);
                    entry.insert("key_metadata".into(), serde_json::Value::Null);
                    total_rows += get_i64("existing_rows_count") + get_i64("added_rows_count");
                    total_files += get_i64("existing_files_count") + get_i64("added_files_count");
                    list_entries.push(serde_json::Value::Object(entry));
                }
            }
        }
    }
    list_entries.push(serde_json::json!({
        "manifest_path": manifest_abs_path.to_string_lossy().to_string(),
        "manifest_length": manifest_length,
        "partition_spec_id": default_spec_id,
        "content": 0,
        "sequence_number": sequence_number,
        "added_snapshot_id": snapshot_id,
        "min_sequence_number": sequence_number,
        "added_files_count": manifest_entries.len() as i64,
        "existing_files_count": 0,
        "deleted_files_count": 0,
        "added_rows_count": added_rows,
        "existing_rows_count": 0,
        "deleted_rows_count": 0,
        "partitions": null,
        "key_metadata": null,
    }));
    let manifest_list_name = format!("snap-{snapshot_id}-0-{}.avro", uuid_string());
    let manifest_list_path = metadata_dir.join(&manifest_list_name);
    let manifest_list_schema = serde_json::json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {"name": "partitions", "type": ["null", {"type": "array", "element-id": 508, "items": {
                "type": "record", "name": "r508", "fields": [
                    {"name": "contains_null", "type": "boolean", "field-id": 509},
                    {"name": "contains_nan", "type": ["null", "boolean"], "field-id": 518, "default": null},
                    {"name": "lower_bound", "type": ["null", "bytes"], "field-id": 510, "default": null},
                    {"name": "upper_bound", "type": ["null", "bytes"], "field-id": 511, "default": null},
                ],
            }}], "field-id": 507, "default": null},
            {"name": "key_metadata", "type": ["null", "bytes"], "field-id": 519, "default": null},
        ],
    });
    write_avro_ocf(&manifest_list_path, &manifest_list_schema, &list_entries)?;

    if is_new {
        let last_column_id = schema.fields().len() as i64;
        let last_partition_id = 1000 + spec_fields.len() as i64 - 1;
        metadata = serde_json::json!({
            "format-version": 2,
            "table-uuid": uuid_string(),
            "location": root.to_string_lossy().to_string(),
            "last-sequence-number": 0,
            "last-updated-ms": now_millis,
            "last-column-id": last_column_id,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": schema.fields().iter().enumerate().map(|(i, field)| {
                    serde_json::json!({
                        "id": i as i64 + 1,
                        "name": field.name(),
                        "type": arrow_field_to_iceberg_type_value(field),
                        "required": !field.is_nullable(),
                    })
                }).collect::<Vec<_>>(),
            }],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": spec_fields}],
            "default-spec-id": 0,
            "last-partition-id": last_partition_id,
            "properties": {},
            "current-snapshot-id": null,
            "refs": {},
            "sort-orders": [{"order-id": 0, "fields": clustering_columns.iter().filter_map(|column| {
                schema.fields().iter().position(|f| f.name() == column).map(|idx| {
                    serde_json::json!({
                        "name": column,
                        "transform": "identity",
                        "direction": "asc",
                        "null-order": "nulls-last",
                        "field-id": idx as i64 + 1,
                    })
                })
            }).collect::<Vec<_>>()}],
            "default-sort-order-id": 0,
            "snapshots": [],
            "statistics": [],
        });
    }
    let operation = if overwrite { "overwrite" } else { "append" };
    let snapshot = serde_json::json!({
        "snapshot-id": snapshot_id,
        "timestamp-ms": now_millis,
        "manifest-list": manifest_list_path.to_string_lossy().to_string(),
        "summary": {
            "operation": operation,
            "spark.app.id": "spark-rust",
            "added-data-files": manifest_entries.len().to_string(),
            "added-records": added_rows.to_string(),
            "added-files-size": added_bytes.to_string(),
            "changed-partition-count": "0",
            "total-records": total_rows.to_string(),
            "total-files-size": total_size.to_string(),
            "total-data-files": total_files.to_string(),
            "total-delete-files": "0",
            "total-position-deletes": "0",
            "total-equality-deletes": "0",
        },
        "schema-id": metadata.get("current-schema-id").and_then(|v| v.as_i64()).unwrap_or(0),
        "sequence-number": sequence_number,
    });
    if let Some(snapshots) = metadata.get_mut("snapshots").and_then(|v| v.as_array_mut()) {
        snapshots.push(snapshot);
    } else {
        metadata["snapshots"] = serde_json::json!([snapshot]);
    }
    metadata["current-snapshot-id"] = serde_json::json!(snapshot_id);
    metadata["last-sequence-number"] = serde_json::json!(sequence_number);
    metadata["last-updated-ms"] = serde_json::json!(now_millis);

    let version = existing_metadata_path
        .as_ref()
        .and_then(|path| {
            path.file_name().and_then(|name| {
                name.to_string_lossy()
                    .split('-')
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        })
        .map(|v| v + 1)
        .unwrap_or(0);
    let new_metadata_path =
        metadata_dir.join(format!("{version:05}-{}.metadata.json", uuid_string()));
    std::fs::write(
        &new_metadata_path,
        serde_json::to_string(&metadata).map_err(|e| {
            DataFusionError::Execution(format!("cannot serialize Iceberg metadata: {e}"))
        })?,
    )
    .map_err(|e| DataFusionError::Execution(format!("cannot write Iceberg metadata: {e}")))?;
    std::fs::write(metadata_dir.join("version-hint.text"), version.to_string()).map_err(|e| {
        DataFusionError::Execution(format!("cannot write Iceberg version hint: {e}"))
    })?;
    Ok(())
}

fn uuid_string() -> String {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).expect("getrandom available");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

fn arrow_field_to_iceberg_type_value(field: &Field) -> serde_json::Value {
    arrow_type_to_iceberg_json(field.data_type())
}

/// Clone an Arrow field adding `PARQUET:field_id` metadata (recursively,
/// mirroring the nested ids assigned by `arrow_type_to_iceberg_json`).
fn iceberg_field_with_id(field: &Field, id: i64) -> Field {
    let data_type = match field.data_type() {
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(index, child)| iceberg_field_with_id(child, index as i64 + 1))
                .collect(),
        ),
        DataType::List(child) => DataType::List(Arc::new(iceberg_field_with_id(child, 1))),
        DataType::Map(entries, sorted) => {
            let stamped = match entries.data_type() {
                DataType::Struct(entry_fields) => {
                    let new_fields = entry_fields
                        .iter()
                        .enumerate()
                        .map(|(index, child)| iceberg_field_with_id(child, index as i64 + 1))
                        .collect();
                    DataType::Struct(new_fields)
                }
                other => other.clone(),
            };
            DataType::Map(
                Arc::new(Field::new(entries.name(), stamped, entries.is_nullable())),
                *sorted,
            )
        }
        other => other.clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.insert("PARQUET:field_id".to_string(), id.to_string());
    Field::new(field.name(), data_type, field.is_nullable()).with_metadata(metadata)
}

fn arrow_type_to_iceberg_json(data_type: &DataType) -> serde_json::Value {
    match data_type {
        DataType::Boolean => serde_json::json!("boolean"),
        DataType::Int8 => serde_json::json!("int"),
        DataType::Int16 => serde_json::json!("int"),
        DataType::Int32 => serde_json::json!("int"),
        DataType::Int64 => serde_json::json!("long"),
        DataType::Float32 => serde_json::json!("float"),
        DataType::Float64 => serde_json::json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            serde_json::json!("string")
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            serde_json::json!("binary")
        }
        DataType::FixedSizeBinary(size) => serde_json::json!(format!("fixed[{size}]")),
        DataType::Date32 | DataType::Date64 => serde_json::json!("date"),
        DataType::Timestamp(_, None) => serde_json::json!("timestamp_ntz"),
        DataType::Timestamp(_, Some(_)) => serde_json::json!("timestamptz"),
        DataType::Time32(_) | DataType::Time64(_) => serde_json::json!("time"),
        DataType::Decimal128(precision, scale) => {
            serde_json::json!(format!("decimal({precision},{scale})"))
        }
        DataType::List(field) => serde_json::json!({
            "type": "list",
            "element-id": 1,
            "element": arrow_type_to_iceberg_json(field.data_type()),
            "element-required": !field.is_nullable(),
        }),
        DataType::Struct(fields) => serde_json::json!({
            "type": "struct",
            "fields": fields.iter().enumerate().map(|(i, field)| {
                serde_json::json!({
                    "id": i as i64 + 1,
                    "name": field.name(),
                    "type": arrow_type_to_iceberg_json(field.data_type()),
                    "required": !field.is_nullable(),
                })
            }).collect::<Vec<_>>(),
        }),
        DataType::Map(field, _) => {
            let DataType::Struct(entries) = field.data_type() else {
                unreachable!("map entries")
            };
            serde_json::json!({
                "type": "map",
                "key-id": 1,
                "key": arrow_type_to_iceberg_json(entries[0].data_type()),
                "value-id": 2,
                "value": arrow_type_to_iceberg_json(entries[1].data_type()),
                "value-required": !entries[1].is_nullable(),
            })
        }
        other => serde_json::json!(other.to_string()),
    }
}

fn scalar_at(batch: &RecordBatch, field: &str, row: usize) -> Result<ScalarValue> {
    let index = batch
        .schema()
        .index_of(field)
        .map_err(|_| DataFusionError::Plan(format!("column {field} not found")))?;
    ScalarValue::try_from_array(batch.column(index), row)
}
