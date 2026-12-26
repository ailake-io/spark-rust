//! Native Delta Lake table reading: replay `_delta_log` (JSON commits and
//! parquet checkpoints) to find the active files, then read their parquet
//! data with partition columns restored from the log values.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::context::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};

fn store_error(error: object_store::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Where a Delta table lives: a local directory, or a prefix in object
/// storage (`s3://`, `gs://`, `abfss://`, ...) reached through the session's
/// object store registry. Paths given to it are relative to the table root,
/// as they appear on disk (already URL-decoded once).
pub(crate) enum DeltaRoot {
    Local(PathBuf),
    Remote {
        store: Arc<dyn ObjectStore>,
        url: url::Url,
    },
}

impl DeltaRoot {
    pub(crate) fn new(context: &SessionContext, root: &str) -> Result<Self> {
        let trimmed = root.trim_end_matches('/');
        if !trimmed.contains("://") || trimmed.starts_with("file://") {
            let local = trimmed.strip_prefix("file://").unwrap_or(trimmed);
            return Ok(Self::Local(PathBuf::from(if local.is_empty() {
                "/"
            } else {
                local
            })));
        }
        let url = url::Url::parse(trimmed)
            .map_err(|e| DataFusionError::Plan(format!("invalid Delta table path {root}: {e}")))?;
        let store_url = datafusion::execution::object_store::ObjectStoreUrl::parse(
            &url[..url::Position::BeforePath],
        )?;
        let store = context.runtime_env().object_store(&store_url)?;
        Ok(Self::Remote { store, url })
    }

    /// Object key of `relative` under the table root. The root comes from a
    /// URL (decoded once); `relative` is used verbatim, so a partition
    /// directory such as `k=a%20b` is the same key Spark writes.
    pub(crate) fn key(url: &url::Url, relative: &str) -> Result<ObjectPath> {
        let invalid = |e: object_store::path::Error| {
            DataFusionError::Plan(format!("invalid Delta object path: {e}"))
        };
        let base = ObjectPath::from_url_path(url.path()).map_err(invalid)?;
        let relative = relative.trim_start_matches('/');
        if relative.is_empty() {
            return Ok(base);
        }
        ObjectPath::parse(format!("{base}/{relative}")).map_err(invalid)
    }

    /// Read one parquet file of the table. Remote files are fetched by exact
    /// key, not through a URL that would be percent-decoded again.
    async fn read_parquet(
        &self,
        context: &SessionContext,
        relative: &str,
    ) -> Result<Vec<RecordBatch>> {
        match self {
            Self::Local(root) => {
                context
                    .read_parquet(
                        root.join(relative).to_string_lossy().as_ref(),
                        Default::default(),
                    )
                    .await?
                    .collect()
                    .await
            }
            Self::Remote { store, url } => {
                let bytes = store
                    .get(&Self::key(url, relative)?)
                    .await
                    .map_err(store_error)?
                    .bytes()
                    .await
                    .map_err(store_error)?;
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)?
                    .build()?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(DataFusionError::from)
            }
        }
    }

    /// The table location as written into table metadata.
    pub(crate) fn location(&self) -> String {
        match self {
            Self::Local(root) => root.to_string_lossy().trim_end_matches('/').to_string(),
            Self::Remote { url, .. } => url.as_str().trim_end_matches('/').to_string(),
        }
    }

    pub(crate) fn is_remote(&self) -> bool {
        matches!(self, Self::Remote { .. })
    }

    /// Location string for `SessionContext::read_parquet`.
    pub(crate) fn file_url(&self, relative: &str) -> String {
        match self {
            Self::Local(root) => root.join(relative).to_string_lossy().into_owned(),
            Self::Remote { url, .. } => {
                format!("{}/{relative}", url.as_str().trim_end_matches('/'))
            }
        }
    }

    async fn list_log(&self) -> Result<Vec<String>> {
        self.list_dir("_delta_log").await
    }

    /// Names of the files directly in directory `relative` of the table;
    /// empty when it does not exist.
    pub(crate) async fn list_dir(&self, relative: &str) -> Result<Vec<String>> {
        match self {
            Self::Local(root) => {
                let log_dir = root.join(relative);
                if !log_dir.is_dir() {
                    return Ok(Vec::new());
                }
                let mut names = Vec::new();
                for entry in std::fs::read_dir(&log_dir).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "cannot read Delta log {}: {error}",
                        log_dir.display()
                    ))
                })? {
                    let entry = entry.map_err(|error| {
                        DataFusionError::Execution(format!("cannot read Delta log entry: {error}"))
                    })?;
                    names.push(entry.file_name().to_string_lossy().into_owned());
                }
                Ok(names)
            }
            Self::Remote { store, url } => {
                let prefix = Self::key(url, relative)?;
                let listing = store
                    .list_with_delimiter(Some(&prefix))
                    .await
                    .map_err(store_error)?;
                Ok(listing
                    .objects
                    .iter()
                    .filter_map(|object| object.location.filename().map(str::to_owned))
                    .collect())
            }
        }
    }

    pub(crate) async fn is_delta_table(&self) -> Result<bool> {
        Ok(!self.list_log().await?.is_empty())
    }

    pub(crate) async fn read_text(&self, relative: &str) -> Result<String> {
        match self {
            Self::Local(root) => {
                let path = root.join(relative);
                std::fs::read_to_string(&path).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "cannot read Delta log {}: {error}",
                        path.display()
                    ))
                })
            }
            Self::Remote { store, url } => {
                let bytes = store
                    .get(&Self::key(url, relative)?)
                    .await
                    .map_err(store_error)?
                    .bytes()
                    .await
                    .map_err(store_error)?;
                String::from_utf8(bytes.to_vec()).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "Delta log {relative} is not UTF-8: {error}"
                    ))
                })
            }
        }
    }

    async fn exists(&self, relative: &str) -> Result<bool> {
        match self {
            Self::Local(root) => Ok(root.join(relative).exists()),
            Self::Remote { store, url } => match store.head(&Self::key(url, relative)?).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(error) => Err(store_error(error)),
            },
        }
    }

    pub(crate) async fn put(&self, relative: &str, bytes: Vec<u8>) -> Result<()> {
        match self {
            Self::Local(root) => {
                let path = root.join(relative);
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        DataFusionError::Execution(format!("cannot create Delta dir: {e}"))
                    })?;
                }
                std::fs::write(&path, bytes).map_err(|error| {
                    DataFusionError::Execution(format!("cannot write Delta file: {error}"))
                })
            }
            Self::Remote { store, url } => {
                store
                    .put(&Self::key(url, relative)?, PutPayload::from(bytes))
                    .await
                    .map_err(store_error)?;
                Ok(())
            }
        }
    }

    /// Create `relative` only if it does not exist; `Ok(false)` when another
    /// writer got there first. This is the Delta commit protocol.
    pub(crate) async fn put_if_absent(&self, relative: &str, bytes: Vec<u8>) -> Result<bool> {
        match self {
            Self::Local(root) => {
                let final_path = root.join(relative);
                if let Some(parent) = final_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        DataFusionError::Execution(format!("cannot create Delta log dir: {e}"))
                    })?;
                }
                let tmp_path = PathBuf::from(format!(
                    "{}.tmp-{}",
                    final_path.display(),
                    new_uuid().replace('-', "")
                ));
                std::fs::write(&tmp_path, &bytes).map_err(|e| {
                    DataFusionError::Execution(format!("cannot write Delta log: {e}"))
                })?;
                let linked = std::fs::hard_link(&tmp_path, &final_path);
                let _ = std::fs::remove_file(&tmp_path);
                match linked {
                    Ok(()) => Ok(true),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                    Err(error) => Err(DataFusionError::Execution(format!(
                        "cannot commit Delta log: {error}"
                    ))),
                }
            }
            Self::Remote { store, url } => {
                match store
                    .put_opts(
                        &Self::key(url, relative)?,
                        PutPayload::from(bytes),
                        PutMode::Create.into(),
                    )
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
                    Err(error) => Err(store_error(error)),
                }
            }
        }
    }

    /// Sorted `(version, relative path)` of JSON commits and checkpoints.
    async fn log_files(&self) -> Result<(Vec<(u64, String)>, Vec<(u64, String)>)> {
        let mut json_logs = Vec::new();
        let mut checkpoints = Vec::new();
        for name in self.list_log().await? {
            if name.ends_with(".crc") {
                continue;
            }
            if let Some((version, kind)) = parse_log_version(&name) {
                let relative = format!("_delta_log/{name}");
                match kind {
                    LogKind::Json => json_logs.push((version, relative)),
                    LogKind::Checkpoint => checkpoints.push((version, relative)),
                }
            }
        }
        json_logs.sort();
        checkpoints.sort();
        Ok((json_logs, checkpoints))
    }
}

#[derive(Clone, Debug)]
struct AddFile {
    partition_values: HashMap<String, Option<String>>,
}

#[derive(Default)]
struct DeltaState {
    table_id: Option<String>,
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
        if let Some(id) = value.get("id").and_then(|v| v.as_str()) {
            self.table_id = Some(id.to_string());
        }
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
    root: &DeltaRoot,
    path: &str,
) -> Result<CheckpointActions> {
    let batches = root.read_parquet(context, path).await?;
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
pub(crate) async fn load_delta_state(
    context: &SessionContext,
    root: &DeltaRoot,
) -> Result<(DeltaState, u64)> {
    let (json_logs, checkpoints) = root.log_files().await?;
    if json_logs.is_empty() && checkpoints.is_empty() {
        return Err(DataFusionError::Execution(format!(
            "{} is not a Delta table (no _delta_log)",
            root.file_url("")
        )));
    }

    let mut state = DeltaState::default();
    let mut start_version = 0_u64;
    if let Some((version, path)) = checkpoints.last() {
        let checkpoint = read_checkpoint_actions(context, root, path).await?;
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
        let text = root.read_text(path).await?;
        for line in text.lines() {
            if !line.trim().is_empty() {
                apply_json_action(&mut state, line)?;
            }
        }
    }
    let next_version = json_logs
        .iter()
        .map(|(version, _)| *version)
        .chain(checkpoints.iter().map(|(version, _)| *version))
        .max()
        .map(|version| version + 1)
        .unwrap_or(0);
    Ok((state, next_version))
}

pub(crate) async fn read_delta_table(
    context: &SessionContext,
    root: &DeltaRoot,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let (state, _) = load_delta_state(context, root).await?;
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
        let file_batches = root.read_parquet(context, &decoded_path).await?;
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

// ---------------------------------------------------------------------------
// Delta writing (append / overwrite)
// ---------------------------------------------------------------------------

pub(crate) fn new_uuid() -> String {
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

fn arrow_type_to_spark_json(data_type: &DataType) -> serde_json::Value {
    match data_type {
        DataType::Boolean => serde_json::json!("boolean"),
        DataType::Int8 => serde_json::json!("byte"),
        DataType::Int16 => serde_json::json!("short"),
        DataType::Int32 => serde_json::json!("integer"),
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
        DataType::Timestamp(_, Some(_)) => serde_json::json!("timestamp"),
        DataType::Decimal128(precision, scale) => {
            serde_json::json!(format!("decimal({precision},{scale})"))
        }
        DataType::List(field) => serde_json::json!({
            "type": "array",
            "elementType": arrow_type_to_spark_json(field.data_type()),
            "containsNull": field.is_nullable(),
        }),
        DataType::FixedSizeList(field, _) => serde_json::json!({
            "type": "array",
            "elementType": arrow_type_to_spark_json(field.data_type()),
            "containsNull": field.is_nullable(),
        }),
        DataType::Map(field, _) => {
            let DataType::Struct(entries) = field.data_type() else {
                unreachable!("map entries are struct");
            };
            serde_json::json!({
                "type": "map",
                "keyType": arrow_type_to_spark_json(entries[0].data_type()),
                "valueType": arrow_type_to_spark_json(entries[1].data_type()),
                "valueContainsNull": entries[1].is_nullable(),
            })
        }
        DataType::Struct(fields) => serde_json::json!({
            "type": "struct",
            "fields": fields
                .iter()
                .map(|field| {
                    serde_json::json!({
                        "name": field.name(),
                        "type": arrow_type_to_spark_json(field.data_type()),
                        "nullable": field.is_nullable(),
                        "metadata": {},
                    })
                })
                .collect::<Vec<_>>(),
        }),
        other => serde_json::json!(other.to_string()),
    }
}

pub(crate) fn arrow_schema_to_spark_json(schema: &Schema) -> String {
    let fields: Vec<serde_json::Value> = schema
        .fields()
        .iter()
        .map(|field| {
            serde_json::json!({
                "name": field.name(),
                "type": arrow_type_to_spark_json(field.data_type()),
                "nullable": field.is_nullable(),
                "metadata": {},
            })
        })
        .collect();
    serde_json::json!({"type": "struct", "fields": fields}).to_string()
}

pub(crate) fn scalar_to_partition_string(value: &ScalarValue) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }
    let casted = value.cast_to(&DataType::Utf8)?;
    Ok(match casted {
        ScalarValue::Utf8(Some(text)) => Some(text),
        _ => None,
    })
}

pub(crate) fn urlencode_segment(segment: &str) -> String {
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                encoded.push(byte as char)
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

fn stats_json(batch: &RecordBatch) -> String {
    let mut min_values = serde_json::Map::new();
    let mut max_values = serde_json::Map::new();
    let mut null_counts = serde_json::Map::new();
    let to_json_value = |scalar: &ScalarValue| -> Option<serde_json::Value> {
        match scalar {
            ScalarValue::Boolean(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Int8(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Int16(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Int32(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Int64(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Float32(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Float64(Some(v)) => Some(serde_json::json!(v)),
            ScalarValue::Utf8(Some(v)) | ScalarValue::Utf8View(Some(v)) => {
                Some(serde_json::json!(v))
            }
            _ => None,
        }
    };
    for field in batch.schema().fields() {
        let column = batch.column(
            batch
                .schema()
                .index_of(field.name())
                .expect("field in batch"),
        );
        let mut nulls = 0_i64;
        let mut min: Option<ScalarValue> = None;
        let mut max: Option<ScalarValue> = None;
        for row in 0..batch.num_rows() {
            let scalar = ScalarValue::try_from_array(column, row).expect("row scalar");
            if scalar.is_null() {
                nulls += 1;
                continue;
            }
            let replace_min = match (
                &min,
                scalar.partial_cmp(&min.clone().unwrap_or(scalar.clone())),
            ) {
                (None, _) => true,
                (Some(current), _) => scalar.partial_cmp(current) == Some(std::cmp::Ordering::Less),
            };
            if replace_min {
                min = Some(scalar.clone());
            }
            let replace_max = match (
                &max,
                scalar.partial_cmp(&max.clone().unwrap_or(scalar.clone())),
            ) {
                (None, _) => true,
                (Some(current), _) => {
                    scalar.partial_cmp(current) == Some(std::cmp::Ordering::Greater)
                }
            };
            if replace_max {
                max = Some(scalar.clone());
            }
        }
        null_counts.insert(field.name().clone(), serde_json::json!(nulls));
        if let Some(value) = min.as_ref().and_then(to_json_value) {
            min_values.insert(field.name().clone(), value);
        }
        if let Some(value) = max.as_ref().and_then(to_json_value) {
            max_values.insert(field.name().clone(), value);
        }
    }
    serde_json::json!({
        "numRecords": batch.num_rows(),
        "minValues": min_values,
        "maxValues": max_values,
        "nullCount": null_counts,
    })
    .to_string()
}

/// Append or overwrite a Delta table at `root` with `batches` (full schema
/// rows). Existing schema is preserved on overwrite unless the table is new.
pub(crate) async fn write_delta_table(
    context: &SessionContext,
    root: &DeltaRoot,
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

    let (state, mut next_version) = if root.is_delta_table().await? {
        load_delta_state(context, root).await?
    } else {
        (DeltaState::default(), 0)
    };
    let is_new_table = state.schema_string.is_none();
    // Like Spark: appends/overwrites keep the table's partitioning; a
    // different partitionBy is an error.
    let partition_columns: &[String] = if is_new_table || partition_columns.is_empty() {
        if is_new_table {
            partition_columns
        } else {
            &state.partition_columns
        }
    } else if partition_columns == state.partition_columns.as_slice() {
        partition_columns
    } else {
        return Err(DataFusionError::Plan(format!(
            "Delta partitioning {partition_columns:?} does not match the table's {:?}",
            state.partition_columns
        )));
    };
    let schema: SchemaRef = if is_new_table {
        let Some(first) = batches.first() else {
            return Err(DataFusionError::Plan(
                "Delta write requires at least one batch".into(),
            ));
        };
        first.schema()
    } else {
        delta_schema_from_string(state.schema_string.as_deref().expect("checked above"))?
    };
    for column in partition_columns {
        if schema.field_with_name(column).is_err() {
            return Err(DataFusionError::Plan(format!(
                "Delta partition column {column:?} is not in the schema"
            )));
        }
    }

    // Group rows by partition signature.
    let mut groups: Vec<(Vec<(String, Option<String>)>, Vec<usize>)> = Vec::new();
    let mut group_index: HashMap<Vec<(String, Option<String>)>, usize> = HashMap::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut signature: Vec<(String, Option<String>)> =
                Vec::with_capacity(partition_columns.len());
            for column in partition_columns {
                let index = batch.schema().index_of(column).map_err(|_| {
                    DataFusionError::Plan(format!(
                        "Delta batch is missing partition column {column:?}"
                    ))
                })?;
                let scalar = ScalarValue::try_from_array(batch.column(index), row)?;
                signature.push((column.clone(), scalar_to_partition_string(&scalar)?));
            }
            match group_index.get(&signature) {
                Some(&index) => groups[index].1.push(row),
                None => {
                    group_index.insert(signature.clone(), groups.len());
                    groups.push((signature, vec![row]));
                }
            }
        }
    }

    let now_millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    let mut actions: Vec<serde_json::Value> = Vec::new();
    let operation = if overwrite { "WRITE" } else { "WRITE" };
    actions.push(serde_json::json!({
        "commitInfo": {
            "timestamp": now_millis,
            "operation": operation,
            "operationParameters": {
                "mode": if overwrite { "Overwrite" } else { "Append" },
                "partitionBy": serde_json::to_string(&partition_columns).unwrap_or_default(),
            },
            "engineInfo": "spark-rust",
            "txnId": new_uuid(),
        }
    }));
    if is_new_table {
        actions.push(serde_json::json!({
            "protocol": {"minReaderVersion": 1, "minWriterVersion": 2}
        }));
        let mut configuration = serde_json::Map::new();
        if !clustering_columns.is_empty() {
            configuration.insert(
                "delta.clusteringColumn".to_string(),
                serde_json::Value::String(clustering_columns.join(",")),
            );
        }
        actions.push(serde_json::json!({
            "metaData": {
                "id": new_uuid(),
                "name": serde_json::Value::Null,
                "description": serde_json::Value::Null,
                "format": {"provider": "parquet", "options": {}},
                "schemaString": arrow_schema_to_spark_json(&schema),
                "partitionColumns": partition_columns,
                "configuration": configuration,
                "createdTime": now_millis,
            }
        }));
    }

    let mut removers: Vec<serde_json::Value> = Vec::new();
    if overwrite && !is_new_table {
        for path in &state.order {
            let Some(add) = state.active.get(path) else {
                continue;
            };
            let mut partition_values = serde_json::Map::new();
            for (key, value) in &add.partition_values {
                partition_values.insert(
                    key.clone(),
                    value.as_ref().map_or(serde_json::Value::Null, |v| {
                        serde_json::Value::String(v.clone())
                    }),
                );
            }
            removers.push(serde_json::json!({
                "remove": {
                    "path": path,
                    "dataChange": true,
                    "deletionTimestamp": now_millis,
                    "extendedFileMetadata": true,
                    "partitionValues": partition_values,
                }
            }));
        }
    }

    let mut add_actions: Vec<serde_json::Value> = Vec::new();
    let mut batch_offset = 0_usize;
    for (signature, rows) in &groups {
        let mut mask: Vec<bool> = vec![false; batches.iter().map(|b| b.num_rows()).sum()];
        for &row in rows {
            mask[batch_offset + row] = true;
        }
        let _ = mask;
        // Rows come from possibly several batches; filter per batch below.
        let _ = &signature;
        break;
    }
    // Per-batch filtering keeps row indices local to each batch.
    let mut global_row = 0_usize;
    let signature_of_row =
        |batch: &RecordBatch, row: usize| -> Result<Vec<(String, Option<String>)>> {
            let mut signature = Vec::with_capacity(partition_columns.len());
            for column in partition_columns {
                let index = batch
                    .schema()
                    .index_of(column)
                    .expect("partition column validated");
                let scalar = ScalarValue::try_from_array(batch.column(index), row)?;
                signature.push((column.clone(), scalar_to_partition_string(&scalar)?));
            }
            Ok(signature)
        };
    let mut group_rows: HashMap<Vec<(String, Option<String>)>, Vec<(usize, usize)>> =
        HashMap::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        for row in 0..batch.num_rows() {
            let signature = signature_of_row(batch, row)?;
            group_rows
                .entry(signature)
                .or_default()
                .push((batch_index, row));
        }
        global_row += batch.num_rows();
    }
    let _ = global_row;
    let mut signatures: Vec<Vec<(String, Option<String>)>> = group_rows.keys().cloned().collect();
    signatures.sort();
    for signature in &signatures {
        let members = &group_rows[signature];
        let mut relative_path = String::new();
        for (column, value) in signature {
            relative_path.push_str(&format!(
                "{}={}/",
                column,
                urlencode_segment(value.as_deref().unwrap_or("__HIVE_DEFAULT_PARTITION__"))
            ));
        }
        relative_path.push_str(&format!(
            "part-00000-{}-c000.snappy.parquet",
            new_uuid().replace('-', "")
        ));
        let relative_encoded = relative_path
            .split('/')
            .map(urlencode_segment)
            .collect::<Vec<_>>()
            .join("/");
        let mut written_batches: Vec<RecordBatch> = Vec::new();
        for (batch_index, _) in members.iter().map(|(batch_index, _)| (*batch_index, ())) {
            match written_batches.iter().position(|_| false) {
                _ => {}
            }
            let _ = batch_index;
        }
        // Materialize this partition's rows batch by batch.
        let mut by_batch: HashMap<usize, Vec<bool>> = HashMap::new();
        for (batch_index, row) in members {
            let entry = by_batch.entry(*batch_index).or_default();
            if entry.is_empty() {
                entry.resize(batches[*batch_index].num_rows(), false);
            }
            entry[*row] = true;
        }
        let mut total_rows = 0_usize;
        let mut first_batch: Option<RecordBatch> = None;
        for (batch_index, mask) in &by_batch {
            let mask_array = BooleanArray::from(mask.clone());
            let filtered =
                filter_record_batch(&batches[*batch_index], &mask_array).map_err(|error| {
                    DataFusionError::Execution(format!("cannot filter Delta partition: {error}"))
                })?;
            total_rows += filtered.num_rows();
            match &mut first_batch {
                None => first_batch = Some(filtered),
                Some(accumulated) => {
                    let first = accumulated.clone();
                    *accumulated = datafusion::arrow::compute::concat_batches(
                        &first.schema(),
                        &[first, filtered],
                    )
                    .map_err(|error| {
                        DataFusionError::Execution(format!("cannot concat Delta batches: {error}"))
                    })?;
                }
            }
        }
        let partition_batch = first_batch
            .ok_or_else(|| DataFusionError::Plan("Delta partition group has no rows".into()))?;
        let schema_for_write = partition_batch.schema();
        let mut file: Vec<u8> = Vec::new();
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(&mut file, schema_for_write.clone(), Some(props))
            .map_err(|error| {
                DataFusionError::Execution(format!("cannot create Delta parquet writer: {error}"))
            })?;
        writer.write(&partition_batch).map_err(|error| {
            DataFusionError::Execution(format!("cannot write Delta parquet: {error}"))
        })?;
        writer.close().map_err(|error| {
            DataFusionError::Execution(format!("cannot close Delta parquet writer: {error}"))
        })?;
        let size = file.len() as u64;
        root.put(&relative_path, file).await?;
        let mut partition_values = serde_json::Map::new();
        for (column, value) in signature {
            partition_values.insert(
                column.clone(),
                value.as_ref().map_or(serde_json::Value::Null, |v| {
                    serde_json::Value::String(v.clone())
                }),
            );
        }
        add_actions.push(serde_json::json!({
            "add": {
                "path": relative_encoded,
                "partitionValues": partition_values,
                "size": size,
                "modificationTime": now_millis,
                "dataChange": true,
                "stats": stats_json(&partition_batch),
                "tags": null,
                "baseRowId": null,
                "defaultRowCommitVersion": null,
                "clusteringProvider": null,
            }
        }));
        let _ = total_rows;
    }

    actions.extend(removers);
    actions.extend(add_actions);
    let content = actions
        .iter()
        .map(|action| action.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";

    // Atomic commit: create the next log version only if absent, retrying
    // the following version on contention.
    for _attempt in 0..16 {
        let relative = format!("_delta_log/{next_version:020}.json");
        if root
            .put_if_absent(&relative, content.clone().into_bytes())
            .await?
        {
            return Ok(());
        }
        next_version += 1;
    }
    Err(DataFusionError::Execution(
        "cannot commit Delta log after retries".into(),
    ))
}

// ---------------------------------------------------------------------------
// Change Data Feed (Spark `changes()` / CDC streaming source): replay log
// actions in a version range, emitting inserted/deleted rows tagged with
// _change_type/_commit_version/_commit_timestamp. `cdc` actions (written
// by Spark Delta with CDF enabled) already carry those columns and are
// passed through. Updates written as remove+add pairs appear as
// delete+insert (Spark's update_preimage/postimage pairing requires CDF
// cdc files, which are honored when present).
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct DeltaCdfOptions {
    pub start_version: Option<u64>,
    pub end_version: Option<u64>,
    pub start_ts_ms: Option<i64>,
    pub end_ts_ms: Option<i64>,
}

struct CdfFileAction {
    kind: &'static str,
    path: String,
    partition_values: HashMap<String, Option<String>>,
}

pub(crate) async fn read_delta_cdf(
    context: &SessionContext,
    root: &DeltaRoot,
    options: &DeltaCdfOptions,
) -> Result<(SchemaRef, Vec<RecordBatch>, u64)> {
    use datafusion::arrow::array::{
        ArrayRef as CDFArrayRef, StringArray, TimestampMicrosecondArray,
    };
    use datafusion::arrow::datatypes::{Field as CDFField, TimeUnit};

    let (json_logs, checkpoints) = root.log_files().await?;
    if json_logs.is_empty() && checkpoints.is_empty() {
        return Err(DataFusionError::Execution(format!(
            "{} is not a Delta table (no _delta_log)",
            root.file_url("")
        )));
    }
    let latest_version = json_logs
        .iter()
        .map(|(version, _)| *version)
        .chain(checkpoints.iter().map(|(version, _)| *version))
        .max()
        .unwrap_or(0);
    let end_version = options
        .end_version
        .unwrap_or(latest_version)
        .min(latest_version.max(end_or_zero(options.end_version)));
    let start_version = options.start_version.unwrap_or(0);

    // Target schema at end_version: replay metadata actions in order.
    let mut schema_string: Option<String> = None;
    let mut partition_columns: Vec<String> = Vec::new();
    let mut apply_metadata = |value: &serde_json::Value,
                              schema_string: &mut Option<String>,
                              partition_columns: &mut Vec<String>| {
        if let Some(text) = value
            .pointer("/metaData/schemaString")
            .and_then(|v| v.as_str())
        {
            *schema_string = Some(text.to_string());
        }
        if let Some(parts) = value
            .pointer("/metaData/partitionColumns")
            .and_then(|v| v.as_array())
        {
            *partition_columns = parts
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
        }
    };
    if let Some((checkpoint_version, checkpoint_path)) = checkpoints
        .iter()
        .filter(|(version, _)| *version <= end_version)
        .last()
    {
        let checkpoint = read_checkpoint_actions(context, root, checkpoint_path).await?;
        if let Some(metadata) = &checkpoint.metadata {
            apply_metadata(metadata, &mut schema_string, &mut partition_columns);
        }
        let _ = checkpoint_version;
    }
    for (version, path) in &json_logs {
        if *version > end_version {
            break;
        }
        let text = root.read_text(path).await?;
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(line).map_err(|error| {
                DataFusionError::Execution(format!("invalid Delta log action: {error}"))
            })?;
            apply_metadata(&value, &mut schema_string, &mut partition_columns);
        }
    }
    let schema_string = schema_string
        .ok_or_else(|| DataFusionError::Plan("Delta table has no metadata schema".into()))?;
    let data_schema = delta_schema_from_string(&schema_string)?;
    let mut target_fields: Vec<CDFField> =
        data_schema.fields().iter().map(|f| (**f).clone()).collect();
    target_fields.push(CDFField::new("_change_type", DataType::Utf8, false));
    target_fields.push(CDFField::new("_commit_version", DataType::Utf8, false));
    target_fields.push(CDFField::new(
        "_commit_timestamp",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        true,
    ));
    let target_schema = Arc::new(Schema::new(target_fields));

    let in_range = |version: u64, ts_ms: Option<i64>| -> bool {
        if version < start_version || version > end_version {
            return false;
        }
        if let (Some(start), Some(ts)) = (options.start_ts_ms, ts_ms) {
            if ts < start {
                return false;
            }
        }
        if let (Some(end), Some(ts)) = (options.end_ts_ms, ts_ms) {
            if ts > end {
                return false;
            }
        }
        true
    };

    let mut batches: Vec<RecordBatch> = Vec::new();

    // Checkpoint adds surface as inserts at the checkpoint version.
    if let Some((checkpoint_version, checkpoint_path)) = checkpoints
        .iter()
        .filter(|(version, _)| *version <= end_version)
        .last()
        .cloned()
    {
        if in_range(checkpoint_version, None) {
            let checkpoint = read_checkpoint_actions(context, root, &checkpoint_path).await?;
            for (relative_path, partition_values) in &checkpoint.adds {
                let rows = read_cdf_file(
                    context,
                    root,
                    relative_path,
                    partition_values,
                    &data_schema,
                    &partition_columns,
                    "insert",
                    checkpoint_version,
                    None,
                )
                .await?;
                batches.extend(rows);
            }
        }
    }

    let json_start_version = checkpoints
        .iter()
        .map(|(version, _)| *version)
        .max()
        .map(|v| v + 1)
        .unwrap_or(0);
    for (version, path) in &json_logs {
        if *version > end_version {
            break;
        }
        if *version < json_start_version {
            continue;
        }
        let text = root.read_text(path).await?;
        let mut commit_ts: Option<i64> = None;
        let mut actions: Vec<CdfFileAction> = Vec::new();
        for line in text.lines() {
            if line.trim().is_empty() {
                continue;
            }
            let value: serde_json::Value = serde_json::from_str(line).map_err(|error| {
                DataFusionError::Execution(format!("invalid Delta log action: {error}"))
            })?;
            if let Some(ts) = value
                .pointer("/commitInfo/timestamp")
                .and_then(|v| v.as_i64())
            {
                commit_ts = Some(ts);
            }
            for (key, kind) in [("add", "insert"), ("remove", "delete"), ("cdc", "cdc")] {
                if let Some(action) = value.get(key) {
                    let path = action
                        .get("path")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                    let partition_values = action
                        .get("partitionValues")
                        .map(partition_map_from_json)
                        .unwrap_or_default();
                    actions.push(CdfFileAction {
                        kind,
                        path,
                        partition_values,
                    });
                }
            }
        }
        if !in_range(*version, commit_ts) {
            continue;
        }
        for action in actions {
            let rows = read_cdf_file(
                context,
                root,
                &action.path,
                &action.partition_values,
                &data_schema,
                &partition_columns,
                action.kind,
                *version,
                commit_ts,
            )
            .await?;
            batches.extend(rows);
        }
    }
    Ok((target_schema, batches, latest_version))
}

fn end_or_zero(end: Option<u64>) -> u64 {
    end.unwrap_or(0)
}

async fn read_cdf_file(
    context: &SessionContext,
    root: &DeltaRoot,
    relative_path: &str,
    partition_values: &HashMap<String, Option<String>>,
    data_schema: &SchemaRef,
    partition_columns: &[String],
    kind: &str,
    version: u64,
    commit_ts_ms: Option<i64>,
) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use datafusion::arrow::compute::concat_batches;
    let decoded_path = urlencoding_decode(relative_path);
    if kind == "delete" && !root.exists(&decoded_path).await? {
        // Physically removed data files cannot resurrect deleted rows.
        return Ok(Vec::new());
    }
    let file_batches = root.read_parquet(context, &decoded_path).await?;
    let mut out = Vec::new();
    for batch in &file_batches {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(data_schema.fields().len() + 3);
        for field in data_schema.fields() {
            let name = field.name();
            if partition_columns.iter().any(|column| column == name) {
                let scalar = partition_value_scalar(
                    partition_values.get(name).and_then(|v| v.as_deref()),
                    field.data_type(),
                )?;
                columns.push(ScalarValue::iter_to_array(std::iter::repeat_n(
                    scalar,
                    batch.num_rows(),
                ))?);
                continue;
            }
            match batch.schema().index_of(name) {
                Ok(index) => {
                    let column = batch.column(index);
                    columns.push(if column.data_type() == field.data_type() {
                        column.clone()
                    } else {
                        cast(column, field.data_type())?
                    });
                }
                Err(_) => {
                    let null_scalar = ScalarValue::Null.cast_to(field.data_type())?;
                    columns.push(ScalarValue::iter_to_array(std::iter::repeat_n(
                        null_scalar,
                        batch.num_rows(),
                    ))?);
                }
            }
        }
        let (change_type, commit_version, commit_ts) = if kind == "cdc" {
            let from_file = |col: &str| batch.schema().index_of(col).ok();
            let read_str = |col: &str| -> Option<Vec<Option<String>>> {
                from_file(col).map(|idx| {
                    batch
                        .column(idx)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .map(|arr| {
                            (0..arr.len())
                                .map(|i| {
                                    if arr.is_null(i) {
                                        None
                                    } else {
                                        Some(arr.value(i).to_string())
                                    }
                                })
                                .collect()
                        })
                        .unwrap_or_default()
                })
            };
            let types = read_str("_change_type");
            let versions = read_str("_commit_version");
            let make =
                |values: &Option<Vec<Option<String>>>, fallback: &str, rows: usize| -> ArrayRef {
                    match values {
                        Some(values) if values.len() == rows => Arc::new(StringArray::from(
                            values.iter().map(|v| v.as_deref()).collect::<Vec<_>>(),
                        ))
                            as ArrayRef,
                        _ => Arc::new(StringArray::from(vec![fallback; rows])) as ArrayRef,
                    }
                };
            let ts_col: Option<ArrayRef> =
                from_file("_commit_timestamp").map(|idx| batch.column(idx).clone());
            (
                make(&types, "insert", batch.num_rows()),
                make(&versions, &version.to_string(), batch.num_rows()),
                ts_col,
            )
        } else {
            (
                Arc::new(StringArray::from(vec![kind; batch.num_rows()])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    version.to_string();
                    batch.num_rows()
                ])) as ArrayRef,
                None::<ArrayRef>,
            )
        };
        columns.push(change_type);
        columns.push(commit_version);
        match commit_ts {
            Some(existing) => columns.push(existing),
            None => {
                let scalar = match commit_ts_ms {
                    Some(ts) => ScalarValue::TimestampMicrosecond(Some(ts * 1000), None),
                    None => ScalarValue::TimestampMicrosecond(None, None),
                };
                columns.push(ScalarValue::iter_to_array(std::iter::repeat_n(
                    scalar,
                    batch.num_rows(),
                ))?);
            }
        }
        let mut target_fields_data: Vec<datafusion::arrow::datatypes::Field> =
            data_schema.fields().iter().map(|f| (**f).clone()).collect();
        target_fields_data.push(datafusion::arrow::datatypes::Field::new(
            "_change_type",
            DataType::Utf8,
            false,
        ));
        target_fields_data.push(datafusion::arrow::datatypes::Field::new(
            "_commit_version",
            DataType::Utf8,
            false,
        ));
        target_fields_data.push(datafusion::arrow::datatypes::Field::new(
            "_commit_timestamp",
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None),
            true,
        ));
        let target_schema = Arc::new(Schema::new(target_fields_data));
        out.push(RecordBatch::try_new(target_schema, columns)?);
    }
    Ok(out)
}

#[cfg(test)]
mod object_store_tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;

    #[tokio::test]
    async fn delta_round_trip_on_object_store() {
        let context = SessionContext::new();
        let url = url::Url::parse("s3://bucket").unwrap();
        context.register_object_store(&url, Arc::new(object_store::memory::InMemory::new()));
        let root = DeltaRoot::new(&context, "s3://bucket/tables/t/").unwrap();
        assert!(!root.is_delta_table().await.unwrap());

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Utf8, true),
        ]));
        let batch = |ids: Vec<i64>, keys: Vec<&str>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(StringArray::from(keys)) as ArrayRef,
                ],
            )
            .unwrap()
        };
        let partitions = vec!["k".to_string()];
        write_delta_table(
            &context,
            &root,
            &[batch(vec![1, 2], vec!["a", "b"])],
            &partitions,
            &[],
            false,
        )
        .await
        .unwrap();
        write_delta_table(
            &context,
            &root,
            &[batch(vec![3], vec!["a b"])],
            &[],
            &[],
            false,
        )
        .await
        .unwrap();
        assert!(root.is_delta_table().await.unwrap());
        // Partition value "a b" lives under the literal key `k=a%20b/`, as
        // Spark writes it.
        let DeltaRoot::Remote { store, .. } = &root else {
            unreachable!()
        };
        let listing = store
            .list_with_delimiter(Some(&ObjectPath::from("tables/t")))
            .await
            .unwrap();
        let dirs: Vec<String> = listing
            .common_prefixes
            .iter()
            .map(|p| p.to_string())
            .collect();
        assert!(dirs.contains(&"tables/t/k=a%20b".to_string()), "{dirs:?}");
        let count = |batches: &[RecordBatch]| batches.iter().map(|b| b.num_rows()).sum::<usize>();
        let (_, batches) = read_delta_table(&context, &root).await.unwrap();
        assert_eq!(count(&batches), 3);

        write_delta_table(
            &context,
            &root,
            &[batch(vec![9], vec!["z"])],
            &partitions,
            &[],
            true,
        )
        .await
        .unwrap();
        let (_, batches) = read_delta_table(&context, &root).await.unwrap();
        assert_eq!(count(&batches), 1);

        let (_, changes, latest) = read_delta_cdf(&context, &root, &DeltaCdfOptions::default())
            .await
            .unwrap();
        assert_eq!(latest, 2);
        assert_eq!(count(&changes), 3 + 3 + 1);

        // A version that already exists is never overwritten.
        assert!(
            !root
                .put_if_absent("_delta_log/00000000000000000000.json", b"{}".to_vec())
                .await
                .unwrap()
        );
    }
}
