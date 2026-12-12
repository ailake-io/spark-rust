//! Native Delta Lake table reading: replay `_delta_log` (JSON commits and
//! parquet checkpoints) to find the active files, then read their parquet
//! data with partition columns restored from the log values.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::context::SessionContext;

#[derive(Clone, Debug)]
struct AddFile {
    partition_values: HashMap<String, Option<String>>,
}

#[derive(Default)]
struct DeltaState {
    schema_string: Option<String>,
    partition_columns: Vec<String>,
    active: HashMap<String, AddFile>,
    order: Vec<String>,
}

impl DeltaState {
    fn apply_add(&mut self, path: String, partition_values: HashMap<String, Option<String>>) {
        if !self.active.contains_key(&path) {
            self.order.push(path.clone());
        }
        self.active.insert(path, AddFile { partition_values });
    }

    fn apply_remove(&mut self, path: &str) {
        if self.active.remove(path).is_some() {
            self.order.retain(|existing| existing != path);
        }
    }

    fn apply_metadata(&mut self, value: &serde_json::Value) {
        if let Some(schema) = value.get("schemaString").and_then(|v| v.as_str()) {
            self.schema_string = Some(schema.to_string());
        }
        if let Some(columns) = value.get("partitionColumns").and_then(|v| v.as_array()) {
            self.partition_columns = columns
                .iter()
                .filter_map(|column| column.as_str().map(str::to_owned))
                .collect();
        }
    }
}

fn parse_log_version(name: &str) -> Option<(u64, LogKind)> {
    if let Some(stem) = name.strip_suffix(".json") {
        if stem.len() >= 10 && stem.bytes().all(|b| b.is_ascii_digit()) {
            return stem.parse().ok().map(|version| (version, LogKind::Json));
        }
        return None;
    }
    if name.contains(".checkpoint") && name.ends_with(".parquet") {
        let digits = name.split('.').next()?;
        if digits.len() >= 10 && digits.bytes().all(|b| b.is_ascii_digit()) {
            return digits
                .parse()
                .ok()
                .map(|version| (version, LogKind::Checkpoint));
        }
    }
    None
}

#[derive(Clone, Copy, PartialEq)]
enum LogKind {
    Json,
    Checkpoint,
}

fn partition_map_from_json(value: &serde_json::Value) -> HashMap<String, Option<String>> {
    let mut map = HashMap::new();
    if let Some(object) = value.as_object() {
        for (key, entry) in object {
            map.insert(key.clone(), entry.as_str().map(str::to_owned));
        }
    }
    map
}

fn apply_json_action(state: &mut DeltaState, line: &str) -> Result<()> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
        return Ok(());
    };
    let Some(object) = value.as_object() else {
        return Ok(());
    };
    if let Some(metadata) = object.get("metaData") {
        state.apply_metadata(metadata);
    } else if let Some(add) = object.get("add") {
        if let Some(path) = add.get("path").and_then(|v| v.as_str()) {
            let partitions = add
                .get("partitionValues")
                .map(partition_map_from_json)
                .unwrap_or_default();
            state.apply_add(path.to_string(), partitions);
        }
    } else if let Some(remove) = object.get("remove") {
        if let Some(path) = remove.get("path").and_then(|v| v.as_str()) {
            state.apply_remove(path);
        }
    }
    Ok(())
}

struct CheckpointActions {
    adds: Vec<(String, HashMap<String, Option<String>>)>,
    removes: Vec<String>,
    metadata: Option<serde_json::Value>,
}

async fn read_checkpoint_actions(
    context: &SessionContext,
    path: &Path,
) -> Result<CheckpointActions> {
    let batches = context
        .read_parquet(path.to_string_lossy().as_ref(), Default::default())
        .await?
        .collect()
        .await?;
    let mut actions = CheckpointActions {
        adds: Vec::new(),
        removes: Vec::new(),
        metadata: None,
    };
    for batch in &batches {
        let schema = batch.schema();
        let get_struct = |name: &str| -> Result<Option<&datafusion::arrow::array::StructArray>> {
            match schema.index_of(name) {
                Ok(index) => Ok(batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StructArray>()),
                Err(_) => Ok(None),
            }
        };
        let struct_string = |array: &datafusion::arrow::array::StructArray,
                             field: &str,
                             row: usize|
         -> Option<String> {
            let index = array.fields().iter().position(|f| f.name() == field)?;
            let column = array.column(index);
            if column.is_null(row) {
                return None;
            }
            column
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|values| values.value(row).to_owned())
        };
        if let Some(adds) = get_struct("add")? {
            for row in 0..adds.len() {
                if adds.is_null(row) {
                    continue;
                }
                let Some(path) = struct_string(adds, "path", row) else {
                    continue;
                };
                let mut partitions = HashMap::new();
                if let Some(index) = adds
                    .fields()
                    .iter()
                    .position(|f| f.name() == "partitionValues")
                {
                    // partitionValues handled below via map column extraction
                    if let Some(map) = adds
                        .column(index)
                        .as_any()
                        .downcast_ref::<datafusion::arrow::array::MapArray>()
                    {
                        let entries = map.value(row);
                        let entries = entries
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::StructArray>()
                            .expect("map entries are struct");
                        let keys = entries
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("map keys are strings");
                        let values = entries
                            .column(1)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("map values are strings");
                        for entry in 0..keys.len() {
                            if keys.is_null(entry) {
                                continue;
                            }
                            partitions.insert(
                                keys.value(entry).to_owned(),
                                if values.is_null(entry) {
                                    None
                                } else {
                                    Some(values.value(entry).to_owned())
                                },
                            );
                        }
                    }
                }
                actions.adds.push((path, partitions));
            }
        }
        if let Some(removes) = get_struct("remove")? {
            for row in 0..removes.len() {
                if removes.is_null(row) {
                    continue;
                }
                if let Some(path) = struct_string(removes, "path", row) {
                    actions.removes.push(path);
                }
            }
        }
        if let Some(metadata) = get_struct("metaData")? {
            for row in 0..metadata.len() {
                if metadata.is_null(row) {
                    continue;
                }
                let schema_string = struct_string(metadata, "schemaString", row);
                let partition_columns = metadata
                    .fields()
                    .iter()
                    .position(|f| f.name() == "partitionColumns")
                    .and_then(|index| {
                        let column = metadata.column(index);
                        let lists = column
                            .as_any()
                            .downcast_ref::<datafusion::arrow::array::ListArray>()?;
                        let values = lists.value(row);
                        let strings = values.as_any().downcast_ref::<StringArray>()?;
                        Some(
                            (0..strings.len())
                                .filter(|i| !strings.is_null(*i))
                                .map(|i| strings.value(i).to_owned())
                                .collect::<Vec<_>>(),
                        )
                    });
                if let Some(schema_string) = schema_string {
                    let mut value = serde_json::json!({});
                    value["schemaString"] = serde_json::Value::String(schema_string);
                    if let Some(columns) = partition_columns {
                        value["partitionColumns"] = serde_json::Value::Array(
                            columns.into_iter().map(serde_json::Value::from).collect(),
                        );
                    }
                    actions.metadata = Some(value);
                }
            }
        }
    }
    Ok(actions)
}

/// Spark schema-JSON type (e.g. `"long"`, `{"type":"array",...}`) to Arrow.
fn spark_json_type_to_arrow(value: &serde_json::Value) -> Result<DataType> {
    match value {
        serde_json::Value::String(name) => {
            Ok(match name.as_str() {
                "string" => DataType::Utf8,
                "long" => DataType::Int64,
                "integer" => DataType::Int32,
                "short" => DataType::Int16,
                "byte" => DataType::Int8,
                "boolean" => DataType::Boolean,
                "double" => DataType::Float64,
                "float" => DataType::Float32,
                "date" => DataType::Date32,
                "timestamp" => {
                    DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
                }
                "timestamp_ntz" => {
                    DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None)
                }
                "binary" => DataType::Binary,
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
                    let precision: u8 = precision.trim().parse().map_err(|_| {
                        DataFusionError::Plan(format!("invalid decimal type {other}"))
                    })?;
                    let scale: i8 = scale.trim().parse().map_err(|_| {
                        DataFusionError::Plan(format!("invalid decimal type {other}"))
                    })?;
                    DataType::Decimal128(precision, scale)
                }
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "unsupported Delta schema type {other}"
                    )));
                }
            })
        }
        serde_json::Value::Object(object) => {
            let type_name = object
                .get("type")
                .and_then(|v| v.as_str())
                .ok_or_else(|| DataFusionError::Plan("Delta schema type missing".into()))?;
            match type_name {
                "array" => {
                    let element =
                        spark_json_type_to_arrow(object.get("elementType").ok_or_else(|| {
                            DataFusionError::Plan("array missing elementType".into())
                        })?)?;
                    let contains_null = object
                        .get("containsNull")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true);
                    Ok(DataType::List(Arc::new(Field::new(
                        "element",
                        element,
                        contains_null,
                    ))))
                }
                "map" => {
                    let key = spark_json_type_to_arrow(
                        object
                            .get("keyType")
                            .ok_or_else(|| DataFusionError::Plan("map missing keyType".into()))?,
                    )?;
                    let value_type =
                        spark_json_type_to_arrow(object.get("valueType").ok_or_else(|| {
                            DataFusionError::Plan("map missing valueType".into())
                        })?)?;
                    let value_contains_null = object
                        .get("valueContainsNull")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true);
                    Ok(DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![
                                    Field::new("key", key, false),
                                    Field::new("value", value_type, value_contains_null),
                                ]
                                .into(),
                            ),
                            false,
                        )),
                        false,
                    ))
                }
                "struct" => spark_struct_fields_to_arrow(object),
                other => Err(DataFusionError::Plan(format!(
                    "unsupported Delta schema type {other}"
                ))),
            }
        }
        _ => Err(DataFusionError::Plan("invalid Delta schema type".into())),
    }
}

fn spark_struct_fields_to_arrow(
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
        let nullable = field
            .get("nullable")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let data_type = spark_json_type_to_arrow(
            field
                .get("type")
                .ok_or_else(|| DataFusionError::Plan("field missing type".into()))?,
        )?;
        arrow_fields.push(Field::new(name, data_type, nullable));
    }
    Ok(DataType::Struct(arrow_fields.into()))
}

fn delta_schema_from_string(schema_string: &str) -> Result<SchemaRef> {
    let parsed: serde_json::Value = serde_json::from_str(schema_string)
        .map_err(|error| DataFusionError::Plan(format!("invalid Delta schemaString: {error}")))?;
    let object = parsed
        .as_object()
        .ok_or_else(|| DataFusionError::Plan("Delta schemaString is not an object".into()))?;
    let fields_type = spark_struct_fields_to_arrow(object)?;
    let DataType::Struct(fields) = fields_type else {
        unreachable!("struct type expected")
    };
    Ok(Arc::new(Schema::new(fields.to_vec())))
}

fn partition_value_scalar(text: Option<&str>, data_type: &DataType) -> Result<ScalarValue> {
    let Some(text) = text else {
        return Ok(ScalarValue::try_from(data_type)?);
    };
    let bad = || {
        DataFusionError::Execution(format!(
            "cannot parse partition value {text:?} as {data_type}"
        ))
    };
    Ok(match data_type {
        DataType::Utf8 => ScalarValue::Utf8(Some(text.to_string())),
        DataType::Int64 => ScalarValue::Int64(Some(text.parse().map_err(|_| bad())?)),
        DataType::Int32 => ScalarValue::Int32(Some(text.parse().map_err(|_| bad())?)),
        DataType::Int16 => ScalarValue::Int16(Some(text.parse().map_err(|_| bad())?)),
        DataType::Int8 => ScalarValue::Int8(Some(text.parse().map_err(|_| bad())?)),
        DataType::Float64 => ScalarValue::Float64(Some(text.parse().map_err(|_| bad())?)),
        DataType::Float32 => ScalarValue::Float32(Some(text.parse().map_err(|_| bad())?)),
        DataType::Boolean => ScalarValue::Boolean(Some(match text {
            "true" => true,
            "false" => false,
            _ => return Err(bad()),
        })),
        DataType::Date32 => {
            let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| bad())?;
            ScalarValue::Date32(Some(
                date.signed_duration_since(
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch valid"),
                )
                .num_days() as i32,
            ))
        }
        DataType::Decimal128(_, _) => ScalarValue::Utf8(Some(text.to_string()))
            .cast_to(data_type)
            .map_err(|_| bad())?,
        DataType::Timestamp(unit, tz) => {
            let naive = chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S"))
                .map_err(|_| bad())?;
            let micros = naive.and_utc().timestamp_micros();
            match unit {
                datafusion::arrow::datatypes::TimeUnit::Second => {
                    ScalarValue::TimestampSecond(Some(micros.div_euclid(1_000_000)), tz.clone())
                }
                datafusion::arrow::datatypes::TimeUnit::Millisecond => {
                    ScalarValue::TimestampMillisecond(Some(micros.div_euclid(1_000)), tz.clone())
                }
                datafusion::arrow::datatypes::TimeUnit::Nanosecond => {
                    ScalarValue::TimestampNanosecond(Some(micros.saturating_mul(1_000)), tz.clone())
                }
                _ => ScalarValue::TimestampMicrosecond(Some(micros), tz.clone()),
            }
        }
        _ => {
            return Err(DataFusionError::Execution(format!(
                "unsupported Delta partition column type {data_type}"
            )));
        }
    })
}

/// Read a Delta table at `root` (local path) using the session context for
/// the underlying parquet files.
pub(crate) async fn read_delta_table(
    context: &SessionContext,
    root: &Path,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let log_dir = root.join("_delta_log");
    let mut json_logs: Vec<(u64, PathBuf)> = Vec::new();
    let mut checkpoints: Vec<(u64, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(&log_dir).map_err(|error| {
        DataFusionError::Execution(format!(
            "cannot read Delta log {}: {error}",
            log_dir.display()
        ))
    })? {
        let entry = entry.map_err(|error| {
            DataFusionError::Execution(format!("cannot read Delta log entry: {error}"))
        })?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".crc") {
            continue;
        }
        if let Some((version, kind)) = parse_log_version(&name) {
            match kind {
                LogKind::Json => json_logs.push((version, entry.path())),
                LogKind::Checkpoint => checkpoints.push((version, entry.path())),
            }
        }
    }
    json_logs.sort();
    checkpoints.sort();

    let mut state = DeltaState::default();
    let mut start_version = 0_u64;
    if let Some((version, path)) = checkpoints.last() {
        let checkpoint = read_checkpoint_actions(context, path).await?;
        if let Some(metadata) = &checkpoint.metadata {
            state.apply_metadata(metadata);
        }
        for (path, partitions) in checkpoint.adds {
            state.apply_add(path, partitions);
        }
        for path in checkpoint.removes {
            state.apply_remove(&path);
        }
        start_version = version + 1;
    }
    for (version, path) in &json_logs {
        if *version < start_version {
            continue;
        }
        let text = std::fs::read_to_string(path).map_err(|error| {
            DataFusionError::Execution(format!("cannot read Delta log {}: {error}", path.display()))
        })?;
        for line in text.lines() {
            if !line.trim().is_empty() {
                apply_json_action(&mut state, line)?;
            }
        }
    }

    let schema_string = state
        .schema_string
        .clone()
        .ok_or_else(|| DataFusionError::Plan("Delta table has no metadata schema".into()))?;
    let schema = delta_schema_from_string(&schema_string)?;
    let partition_columns = state.partition_columns.clone();

    let mut all_batches: Vec<RecordBatch> = Vec::new();
    let mut ordered_paths = state.order.clone();
    ordered_paths.sort();
    for relative_path in &ordered_paths {
        let Some(add) = state.active.get(relative_path) else {
            continue;
        };
        // Delta paths are URL-encoded relative paths.
        let decoded_path = urlencoding_decode(relative_path);
        let file_path = root.join(&decoded_path);
        let file_batches = context
            .read_parquet(file_path.to_string_lossy().as_ref(), Default::default())
            .await?
            .collect()
            .await?;
        for batch in file_batches {
            let projected = project_to_delta_schema(&batch, add, &schema, &partition_columns)?;
            all_batches.push(projected);
        }
    }
    Ok((schema, all_batches))
}

fn urlencoding_decode(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0_usize;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                output.push(byte);
                index += 3;
                continue;
            }
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn project_to_delta_schema(
    batch: &RecordBatch,
    add: &AddFile,
    schema: &SchemaRef,
    partition_columns: &[String],
) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        if partition_columns.iter().any(|column| column == name) {
            let scalar = partition_value_scalar(
                add.partition_values.get(name).and_then(|v| v.as_deref()),
                field.data_type(),
            )?;
            let repeated =
                ScalarValue::iter_to_array(std::iter::repeat_n(scalar, batch.num_rows()))?;
            columns.push(repeated);
            continue;
        }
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
                return Err(DataFusionError::Execution(format!(
                    "Delta data file is missing column {name}"
                )));
            }
        }
    }
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| DataFusionError::Execution(format!("cannot build Delta batch: {error}")))
}
