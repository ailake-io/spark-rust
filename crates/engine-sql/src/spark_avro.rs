//! Spark's Avro SQL functions: `from_avro`, `to_avro` and `schema_of_avro`.
//!
//! Values are bare Avro datums (no container header, no single-object
//! prefix), as in Spark. Types follow Spark's `SchemaConverters`: records are
//! structs, `[T, "null"]` unions are nullable `T`, other unions become
//! `struct<member0, member1, ...>`, enums are strings, fixed is binary, and
//! `timestamp-*` / `local-timestamp-*` are TIMESTAMP / TIMESTAMP_NTZ.

use std::sync::Arc;

use arrow_avro::codec::Tz;
use arrow_avro::reader::{Decoder, DecoderMode, ReaderBuilder};
use arrow_avro::schema::{AvroSchema, SCHEMA_METADATA_KEY, SchemaStore};
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::AvroBinaryFormat;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Date32Array, ListArray, MapArray, RecordBatch,
    ArrayData, StructArray, TimestampMicrosecondArray, UInt32Array, make_array, new_null_array,
};
use datafusion::arrow::compute::{cast, concat, take};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, Fields, Schema, TimeUnit, TimestampMicrosecondType, UnionMode,
};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

const WRAPPER_FIELD: &str = "value";
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum DatetimeRebaseMode {
    #[default]
    Exception,
    Corrected,
    Legacy,
}

impl DatetimeRebaseMode {
    fn parse(value: &str) -> Result<Self> {
        match value.to_ascii_uppercase().as_str() {
            "EXCEPTION" => Ok(Self::Exception),
            "CORRECTED" => Ok(Self::Corrected),
            "LEGACY" => Ok(Self::Legacy),
            _ => Err(DataFusionError::Execution(format!(
                "[INVALID_DATETIME_REBASE_MODE] Unsupported from_avro datetimeRebaseMode {value:?}. Acceptable modes are EXCEPTION, CORRECTED and LEGACY."
            ))),
        }
    }
}

fn rebase_julian_day_to_gregorian(day: i32) -> Result<i32> {
    crate::spark_rebase::julian_to_gregorian_days(day)
}

fn rebase_date(day: i32, mode: DatetimeRebaseMode) -> Result<i32> {
    match mode {
        DatetimeRebaseMode::Corrected => Ok(day),
        DatetimeRebaseMode::Exception if day < crate::spark_rebase::LAST_SWITCH_GREGORIAN_DAY => {
            Err(DataFusionError::Execution(
                "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME] Avro date is ambiguous between the Julian and Gregorian calendars; set datetimeRebaseMode to LEGACY or CORRECTED.".to_string(),
            ))
        }
        DatetimeRebaseMode::Exception => Ok(day),
        DatetimeRebaseMode::Legacy => rebase_julian_day_to_gregorian(day),
    }
}

fn rebase_timestamp(micros: i64, mode: DatetimeRebaseMode, session_timezone: &str) -> Result<i64> {
    match mode {
        DatetimeRebaseMode::Corrected => Ok(micros),
        DatetimeRebaseMode::Exception if micros < crate::spark_rebase::LAST_SWITCH_TS_MICROS => {
            Err(DataFusionError::Execution(
                "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME] Avro timestamp is ambiguous between the Julian and Gregorian calendars; set datetimeRebaseMode to LEGACY or CORRECTED.".to_string(),
            ))
        }
        DatetimeRebaseMode::Exception => Ok(micros),
        DatetimeRebaseMode::Legacy => {
            crate::spark_rebase::julian_to_gregorian_micros(session_timezone, micros)
        }
    }
}

/// Apply Spark's `from_avro` read rebasing after Arrow has decoded the datum.
/// Avro timestamps are normalized to UTC by `decoder`; local timestamps without
/// a timezone remain unchanged, matching Spark's Avro deserializer.
fn rebase_avro_array(
    array: &ArrayRef,
    mode: DatetimeRebaseMode,
    session_timezone: &str,
) -> Result<ArrayRef> {
    Ok(match array.data_type() {
        DataType::Date32 => {
            let values = array
                .as_primitive::<Date32Type>()
                .iter()
                .map(|value| value.map(|day| rebase_date(day, mode)).transpose())
                .collect::<Result<Vec<_>>>()?;
            Arc::new(Date32Array::from(values))
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)) => {
            let values = array
                .as_primitive::<TimestampMicrosecondType>()
                .iter()
                .map(|value| {
                    value
                        .map(|micros| rebase_timestamp(micros, mode, session_timezone))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                TimestampMicrosecondArray::from(values).with_timezone_opt(Some(timezone.clone())),
            )
        }
        DataType::Struct(fields) => {
            let structure = array.as_struct();
            let columns = structure
                .columns()
                .iter()
                .map(|column| rebase_avro_array(column, mode, session_timezone))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                structure.nulls().cloned(),
            )?)
        }
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            Arc::new(ListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                rebase_avro_array(list.values(), mode, session_timezone)?,
                list.nulls().cloned(),
            )?)
        }
        DataType::Map(entries, sorted) => {
            let map = array.as_map();
            let entry_array: ArrayRef = Arc::new(map.entries().clone());
            let rebased = rebase_avro_array(&entry_array, mode, session_timezone)?;
            Arc::new(MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                rebased.as_struct().clone(),
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        _ => array.clone(),
    })
}

fn plan_error(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

/// The Avro schema as a top-level record: records stay as they are, any
/// other type becomes the only field of a wrapper record, whose datum is
/// byte-for-byte the field's datum.
fn record_schema(json: &str) -> Result<(String, bool)> {
    let value: serde_json::Value = serde_json::from_str(json)
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}: {json}")))?;
    let is_record = value.get("type").and_then(|t| t.as_str()) == Some("record");
    if is_record {
        return Ok((json.to_string(), true));
    }
    let wrapper = serde_json::json!({
        "type": "record",
        "name": "sparkRustAvroWrapper",
        "fields": [{"name": WRAPPER_FIELD, "type": value}],
    });
    Ok((wrapper.to_string(), false))
}

fn decoder(json: &str, reader_json: Option<&str>, rows: usize) -> Result<(Decoder, bool)> {
    let (record, is_record) = record_schema(json)?;
    let mut store = SchemaStore::new();
    let fingerprint = store
        .register(AvroSchema::new(record))
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}")))?;
    let mut builder = ReaderBuilder::new()
        .with_writer_schema_store(store)
        .with_active_fingerprint(fingerprint)
        .with_decoder_mode(DecoderMode::UnframedDatum)
        .with_batch_size(rows.max(1))
        .with_tz(Tz::Utc);
    if let Some(reader_json) = reader_json {
        let (reader_record, reader_is_record) = record_schema(reader_json)?;
        if reader_is_record != is_record {
            return Err(plan_error(
                "avroSchema must have the same top-level record/primitive shape as jsonFormatSchema",
            ));
        }
        builder = builder.with_reader_schema(AvroSchema::new(reader_record));
    }
    let decoder = builder
        .build_decoder()
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}")))?;
    Ok((decoder, is_record))
}

/// The Arrow type a decoded Avro value has once shaped like Spark's.
fn spark_type(data_type: &DataType) -> Result<DataType> {
    Ok(match data_type {
        DataType::Dictionary(_, _) | DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::FixedSizeBinary(_) | DataType::BinaryView | DataType::LargeBinary => {
            DataType::Binary
        }
        DataType::Timestamp(_, zone) => DataType::Timestamp(
            TimeUnit::Microsecond,
            zone.as_ref().map(|_| Arc::from("UTC")),
        ),
        DataType::Struct(fields) => DataType::Struct(spark_fields(fields)?),
        DataType::List(item) | DataType::LargeList(item) => {
            DataType::List(Arc::new(spark_field(item)?))
        }
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(spark_field(entries)?), *sorted),
        DataType::Union(fields, _) => DataType::Struct(
            fields
                .iter()
                .filter(|(_, field)| field.data_type() != &DataType::Null)
                .enumerate()
                .map(|(index, (_, field))| {
                    Ok(Field::new(
                        format!("member{index}"),
                        spark_type(field.data_type())?,
                        true,
                    ))
                })
                .collect::<Result<Vec<_>>>()?
                .into(),
        ),
        other => other.clone(),
    })
}

fn spark_field(field: &Field) -> Result<Field> {
    Ok(Field::new(
        field.name(),
        spark_type(field.data_type())?,
        field.is_nullable(),
    ))
}

fn spark_fields(fields: &Fields) -> Result<Fields> {
    Ok(fields
        .iter()
        .map(|f| spark_field(f))
        .collect::<Result<Vec<_>>>()?
        .into())
}

/// `array` converted to `spark_type(array.data_type())`.
fn to_spark(array: &ArrayRef) -> Result<ArrayRef> {
    let target = spark_type(array.data_type())?;
    Ok(match array.data_type() {
        DataType::Struct(_) => {
            let array = array.as_struct();
            let DataType::Struct(fields) = &target else {
                unreachable!()
            };
            let columns = array
                .columns()
                .iter()
                .map(to_spark)
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                array.nulls().cloned(),
            )?)
        }
        DataType::List(_) | DataType::LargeList(_) => {
            let array = if matches!(array.data_type(), DataType::LargeList(_)) {
                let DataType::LargeList(item) = array.data_type() else {
                    unreachable!()
                };
                cast(array, &DataType::List(item.clone()))?
            } else {
                array.clone()
            };
            let list = array.as_list::<i32>();
            let DataType::List(item) = &target else {
                unreachable!()
            };
            Arc::new(ListArray::try_new(
                item.clone(),
                list.offsets().clone(),
                to_spark(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        DataType::Map(_, sorted) => {
            let map = array.as_map();
            let DataType::Map(entries, _) = &target else {
                unreachable!()
            };
            let DataType::Struct(entry_fields) = entries.data_type() else {
                unreachable!()
            };
            let inner: ArrayRef = Arc::new(map.entries().clone());
            let converted = to_spark(&inner)?;
            Arc::new(MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                StructArray::try_new(
                    entry_fields.clone(),
                    converted.as_struct().columns().to_vec(),
                    None,
                )?,
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        DataType::Union(fields, mode) => {
            let union = array.as_union();
            let DataType::Struct(members) = &target else {
                unreachable!()
            };
            let mut columns = Vec::new();
            let mut row_valid = vec![false; union.len()];
            for (type_id, field) in fields.iter() {
                if field.data_type() == &DataType::Null {
                    continue;
                }
                let indices: UInt32Array = (0..union.len())
                    .map(|row| {
                        (union.type_id(row) == type_id).then(|| {
                            row_valid[row] = true;
                            match mode {
                                UnionMode::Dense => union.value_offset(row) as u32,
                                UnionMode::Sparse => row as u32,
                            }
                        })
                    })
                    .collect();
                columns.push(take(
                    to_spark(union.child(type_id))?.as_ref(),
                    &indices,
                    None,
                )?);
            }
            let nulls = datafusion::arrow::buffer::NullBuffer::from(row_valid);
            Arc::new(StructArray::try_new(members.clone(), columns, Some(nulls))?)
        }
        _ if &target == array.data_type() => array.clone(),
        _ => cast(array, &target)?,
    })
}

/// Spark's `DataType.sql` (as `schema_of_avro` prints it).
fn sql_type(data_type: &DataType) -> Result<String> {
    let quote = |name: &str| {
        let plain = name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if plain {
            name.to_string()
        } else {
            format!("`{}`", name.replace('`', "``"))
        }
    };
    Ok(match data_type {
        DataType::Null => "VOID".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Utf8 => "STRING".into(),
        DataType::Binary => "BINARY".into(),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Decimal128(precision, scale) => format!("DECIMAL({precision},{scale})"),
        DataType::List(item) => format!("ARRAY<{}>", sql_type(item.data_type())?),
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(plan_error("malformed map type"));
            };
            format!(
                "MAP<{}, {}>",
                sql_type(kv[0].data_type())?,
                sql_type(kv[1].data_type())?
            )
        }
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|field| {
                    Ok(format!(
                        "{}: {}{}",
                        quote(field.name()),
                        sql_type(field.data_type())?,
                        if field.is_nullable() { "" } else { " NOT NULL" }
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            format!("STRUCT<{}>", fields.join(", "))
        }
        other => {
            return Err(plan_error(format!(
                "no Spark type for Avro-derived Arrow type {other}"
            )));
        }
    })
}

/// The Spark type `from_avro` returns for `json`, and whether it can be null
/// on its own (a non-record schema keeps the wrapper field's nullability).
fn output_field(json: &str, reader_json: Option<&str>) -> Result<Field> {
    let (decoder, is_record) = decoder(json, reader_json, 1)?;
    let schema = decoder.schema();
    let field = if is_record {
        Field::new(
            "from_avro",
            DataType::Struct(schema.fields().clone()),
            false,
        )
    } else {
        let inner = schema.field(0);
        Field::new("from_avro", inner.data_type().clone(), inner.is_nullable())
    };
    spark_field(&field)
}

fn constant_string(value: Option<&ScalarValue>, what: &str) -> Result<String> {
    match value {
        Some(ScalarValue::Utf8(Some(text)))
        | Some(ScalarValue::LargeUtf8(Some(text)))
        | Some(ScalarValue::Utf8View(Some(text))) => Ok(text.clone()),
        _ => Err(plan_error(format!(
            "{what} must be a constant, non-null STRING"
        ))),
    }
}

/// `(key, value)` pairs of a constant `map<string,string>` option argument.
fn options(value: Option<&ScalarValue>) -> Result<Vec<(String, String)>> {
    let Some(ScalarValue::Map(map)) = value else {
        return match value {
            None | Some(ScalarValue::Null) => Ok(Vec::new()),
            Some(_) => Err(plan_error("options must be a constant MAP<STRING, STRING>")),
        };
    };
    let mut out = Vec::new();
    if map.is_empty() || map.is_null(0) {
        return Ok(out);
    }
    let entries = map.value(0);
    let keys = cast(entries.column(0), &DataType::Utf8)?;
    let values = cast(entries.column(1), &DataType::Utf8)?;
    for (key, value) in keys
        .as_string::<i32>()
        .iter()
        .zip(values.as_string::<i32>().iter())
    {
        out.push((
            key.unwrap_or_default().to_string(),
            value.unwrap_or_default().to_string(),
        ));
    }
    Ok(out)
}

fn scalar_argument(args: &ScalarFunctionArgs, index: usize) -> Option<ScalarValue> {
    match args.args.get(index) {
        Some(ColumnarValue::Scalar(value)) => Some(value.clone()),
        _ => None,
    }
}

/// Spark's Avro file-read options (`AvroOptions`) the per-file reader
/// applies.
#[derive(Clone, Debug, Default)]
pub struct AvroFileOptions {
    /// `avroSchema` / `avroSchemaUrl` contents: the reader schema.
    pub avro_schema: Option<String>,
    /// `datetimeRebaseMode`, else `spark.sql.avro.datetimeRebaseModeInRead`:
    /// applies to files without Spark's version metadata.
    pub rebase_mode: String,
    pub positional: bool,
    /// `stableIdentifierPrefixForUnionType` when stable identifiers are on.
    pub union_prefix: Option<String>,
    pub session_time_zone: String,
    pub case_sensitive: bool,
}

impl AvroFileOptions {
    /// From the read options (any case) and the session's settings.
    pub fn new(options: &[(String, String)], conf_rebase_mode: &str, session_time_zone: &str, case_sensitive: bool) -> Self {
        let get = |name: &str| options.iter().find(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, v)| v.clone());
        Self {
            avro_schema: get("avroSchema"),
            rebase_mode: get("datetimeRebaseMode").unwrap_or_else(|| conf_rebase_mode.to_owned()),
            positional: get("positionalFieldMatching").is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
            union_prefix: union_prefix(options),
            session_time_zone: session_time_zone.to_owned(),
            case_sensitive,
        }
    }
}

fn file_bytes(path: &str) -> Result<Vec<u8>> {
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    std::fs::read(local).map_err(|error| DataFusionError::Execution(format!("{path}: {error}")))
}

/// The header metadata of a data file, reading only its head when the
/// header fits there.
fn file_metadata(path: &str) -> Option<std::collections::HashMap<String, Vec<u8>>> {
    use std::io::Read;
    let local = path.strip_prefix("file://").or_else(|| path.strip_prefix("file:")).unwrap_or(path);
    let mut head = Vec::new();
    std::fs::File::open(local).ok()?.take(1 << 20).read_to_end(&mut head).ok()?;
    crate::avro_writer::header_metadata(&head).or_else(|| crate::avro_writer::header_metadata(&file_bytes(path).ok()?))
}

/// `DataSourceUtils.datetimeRebaseSpec`: files Spark wrote say how they
/// were written; others follow the configured mode.
fn file_rebase_mode(meta: &std::collections::HashMap<String, Vec<u8>>, configured: &str) -> Result<DatetimeRebaseMode> {
    match meta.get("org.apache.spark.version") {
        Some(version) if version.as_slice() < b"3.0.0".as_slice() => Ok(DatetimeRebaseMode::Legacy),
        Some(_) if meta.contains_key("org.apache.spark.legacyDateTime") => Ok(DatetimeRebaseMode::Legacy),
        Some(_) => Ok(DatetimeRebaseMode::Corrected),
        None => DatetimeRebaseMode::parse(configured),
    }
}

/// Whether reading `files` needs the per-file reader: a Spark option or a
/// file whose dates and timestamps must be rebased (or checked).
pub fn avro_needs_file_reader(files: &[String], options: &AvroFileOptions) -> bool {
    options.avro_schema.is_some()
        || options.positional
        || options.union_prefix.is_some()
        || files.iter().any(|file| {
            let meta = file_metadata(file).unwrap_or_default();
            file_rebase_mode(&meta, &options.rebase_mode).map_or(true, |mode| mode != DatetimeRebaseMode::Corrected)
        })
}

/// The catalyst schema Spark reads `files` with: `avroSchema`'s, else the
/// first file's (`AvroUtils.inferSchema`), every field nullable.
pub fn avro_data_schema(files: &[String], options: &AvroFileOptions) -> Result<Schema> {
    let json = match &options.avro_schema {
        Some(json) => json.clone(),
        None => {
            let first = files.first().ok_or_else(|| plan_error("no Avro files"))?;
            file_metadata(first)
                .and_then(|meta| meta.get("avro.schema").and_then(|s| String::from_utf8(s.clone()).ok()))
                .ok_or_else(|| DataFusionError::Execution(format!("{first}: not an Avro data file")))?
        }
    };
    avro_schema_data_type(&json, options)
}

/// The schema for a remote Avro file whose bytes have already been fetched
/// from an object store. When `avroSchema` is absent, infer from its OCF
/// header just as [`avro_data_schema`] does for a local file.
pub fn avro_data_schema_from_bytes(
    path: &str,
    bytes: &[u8],
    options: &AvroFileOptions,
) -> Result<Schema> {
    let json = match &options.avro_schema {
        Some(json) => json.clone(),
        None => crate::avro_writer::header_metadata(bytes)
            .and_then(|meta| meta.get("avro.schema").and_then(|s| String::from_utf8(s.clone()).ok()))
            .ok_or_else(|| DataFusionError::Execution(format!("{path}: not an Avro data file")))?,
    };
    avro_schema_data_type(&json, options)
}

fn avro_schema_data_type(json: &str, options: &AvroFileOptions) -> Result<Schema> {
    let field = output_field(&json, None)?;
    let data_type = match &options.union_prefix {
        Some(prefix) => stable_union_names(field.data_type(), &avro_json(json)?, prefix)?,
        None => field.data_type().clone(),
    };
    let DataType::Struct(fields) = data_type else {
        return Err(plan_error("Avro data files must hold records"));
    };
    Ok(Schema::new(fields.iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()))
}

/// Spark's file reader resolves the top-level record by fields even when the
/// writer and reader record names differ. Add the writer's full name as a
/// reader alias so Arrow's Avro resolver accepts the same schema evolution.
fn reader_schema_with_writer_alias(reader_json: &str, writer_json: &str) -> Result<String> {
    let mut reader: serde_json::Value = serde_json::from_str(reader_json)
        .map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}: {reader_json}")))?;
    let writer: serde_json::Value = serde_json::from_str(writer_json)
        .map_err(|error| plan_error(format!("invalid writer Avro schema: {error}")))?;
    if reader.get("type").and_then(serde_json::Value::as_str) != Some("record")
        || writer.get("type").and_then(serde_json::Value::as_str) != Some("record")
    {
        return Ok(reader_json.to_owned());
    }
    let full_name = |schema: &serde_json::Value| {
        let name = schema.get("name")?.as_str()?;
        if name.contains('.') {
            Some(name.to_owned())
        } else {
            schema
                .get("namespace")
                .and_then(serde_json::Value::as_str)
                .map(|namespace| format!("{namespace}.{name}"))
                .or_else(|| Some(name.to_owned()))
        }
    };
    let Some(writer_name) = full_name(&writer) else {
        return Ok(reader_json.to_owned());
    };
    if full_name(&reader).as_deref() == Some(writer_name.as_str()) {
        return Ok(reader_json.to_owned());
    }
    let Some(record) = reader.as_object_mut() else {
        return Ok(reader_json.to_owned());
    };
    let aliases = record
        .entry("aliases")
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    let Some(aliases) = aliases.as_array_mut() else {
        return Err(plan_error("Avro record aliases must be a JSON array"));
    };
    if !aliases
        .iter()
        .any(|alias| alias.as_str() == Some(writer_name.as_str()))
    {
        aliases.push(serde_json::Value::String(writer_name));
    }
    serde_json::to_string(&reader).map_err(|error| {
        plan_error(format!(
            "cannot encode Avro reader schema with writer alias: {error}"
        ))
    })
}

/// One Avro data file read as Spark's `AvroFileFormat` reads it, its rows
/// shaped as `target` (by name, or by position with
/// `positionalFieldMatching`; missing columns are NULL).
pub fn read_avro_file(path: &str, target: &Schema, options: &AvroFileOptions) -> Result<Vec<RecordBatch>> {
    let bytes = file_bytes(path)?;
    read_avro_file_from_bytes(path, &bytes, target, options)
}

/// Read an Avro object whose bytes were obtained from an object store.
pub fn read_avro_file_from_bytes(
    path: &str,
    bytes: &[u8],
    target: &Schema,
    options: &AvroFileOptions,
) -> Result<Vec<RecordBatch>> {
    let meta = crate::avro_writer::header_metadata(&bytes)
        .ok_or_else(|| DataFusionError::Execution(format!("{path}: not an Avro data file")))?;
    let mode = file_rebase_mode(&meta, &options.rebase_mode)?;
    let writer_json = meta.get("avro.schema").and_then(|s| String::from_utf8(s.clone()).ok()).unwrap_or_default();
    let mut builder = ReaderBuilder::new().with_tz(Tz::Utc).with_batch_size(8192);
    if let Some(json) = &options.avro_schema {
        builder = builder.with_reader_schema(AvroSchema::new(reader_schema_with_writer_alias(
            json,
            &writer_json,
        )?));
    }
    let reader = builder
        .build(std::io::BufReader::new(std::io::Cursor::new(bytes)))
        .map_err(|error| DataFusionError::Execution(format!("{path}: {error}")))?;
    let schema_json = options.avro_schema.clone().unwrap_or(writer_json);
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|error| DataFusionError::Execution(format!("{path}: {error}")))?;
        let rows = batch.num_rows();
        let mut record: ArrayRef = to_spark(&(Arc::new(StructArray::from(batch)) as ArrayRef))?;
        if let Some(prefix) = &options.union_prefix {
            let renamed = stable_union_names(record.data_type(), &avro_json(&schema_json)?, prefix)?;
            record = make_array(retype(record.to_data(), &renamed)?);
        }
        let record = rebase_avro_array(&record, mode, &options.session_time_zone)?;
        let record = record.as_struct();
        let names = record.column_names();
        let columns = target
            .fields()
            .iter()
            .enumerate()
            .map(|(position, field)| {
                let index = if options.positional {
                    (position < names.len()).then_some(position)
                } else if options.case_sensitive {
                    names.iter().position(|name| name == field.name())
                } else {
                    names.iter().position(|name| name.eq_ignore_ascii_case(field.name()))
                };
                match index {
                    Some(index) if record.column(index).data_type() == field.data_type() => Ok(record.column(index).clone()),
                    Some(index) => Ok(cast(record.column(index), field.data_type())?),
                    None => Ok(new_null_array(field.data_type(), rows)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        out.push(RecordBatch::try_new(Arc::new(target.clone()), columns)?);
    }
    Ok(out)
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FromAvroFunction {
    signature: Signature,
    default_datetime_rebase_mode: DatetimeRebaseMode,
}

impl FromAvroFunction {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_default_mode(crate::AvroDatetimeRebaseMode::Exception)
    }

    pub(crate) fn with_default_mode(mode: crate::AvroDatetimeRebaseMode) -> Self {
        let default_datetime_rebase_mode = match mode {
            crate::AvroDatetimeRebaseMode::Exception => DatetimeRebaseMode::Exception,
            crate::AvroDatetimeRebaseMode::Corrected => DatetimeRebaseMode::Corrected,
            crate::AvroDatetimeRebaseMode::Legacy => DatetimeRebaseMode::Legacy,
        };
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            default_datetime_rebase_mode,
        }
    }
}

impl ScalarUDFImpl for FromAvroFunction {
    fn name(&self) -> &str {
        "from_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // The real type comes from return_field_from_args; erroring here would
        // break planning of unrelated expressions.
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(plan_error(
                "from_avro expects (data, jsonFormatSchema[, options])",
            ));
        }
        let schema = constant_string(args.scalar_arguments[1], "from_avro jsonFormatSchema")?;
        let options = options(args.scalar_arguments.get(2).copied().flatten())?;
        let reader_schema = options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case("avroSchema"))
            .map(|(_, value)| value.clone());
        let field = output_field(&schema, reader_schema.as_deref())?;
        let field = match union_prefix(&options) {
            Some(prefix) => {
                let renamed = stable_union_names(
                    field.data_type(),
                    &avro_json(reader_schema.as_deref().unwrap_or(&schema))?,
                    &prefix,
                )?;
                field.with_data_type(renamed)
            }
            None => field,
        };
        Ok(Arc::new(Field::new(
            self.name(),
            field.data_type().clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input_type = args.arg_fields.first().map(|field| field.data_type());
        if let Some(input_type) = input_type.filter(|t| {
            !matches!(
                t,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
            )
        }) {
            return Err(DataFusionError::Plan(format!(
                // Spark 4.3.0 fails this type check inside the runtime
                // replacement and reports it as an internal error.
                "[INTERNAL_ERROR] Cannot resolve the runtime replaceable expression \"from_avro\". The replacement is unresolved: from_avro needs a BINARY input, got {input_type}. SQLSTATE: XX000"
            )));
        }
        let schema = constant_string(
            scalar_argument(&args, 1).as_ref(),
            "from_avro jsonFormatSchema",
        )?;
        let session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.as_str().to_owned())
            .unwrap_or_else(|| "UTC".to_owned());
        let mut permissive = false;
        let mut reader_schema = None;
        let mut datetime_rebase_mode = self.default_datetime_rebase_mode;
        let option_pairs = options(scalar_argument(&args, 2).as_ref())?;
        let stable_unions = union_prefix(&option_pairs).is_some();
        for (key, value) in option_pairs {
            match key.to_ascii_lowercase().as_str() {
                "mode" if value.eq_ignore_ascii_case("PERMISSIVE") => permissive = true,
                "mode" if value.eq_ignore_ascii_case("FAILFAST") => permissive = false,
                "mode" => {
                    return Err(DataFusionError::Execution(format!(
                        "[PARSE_MODE_UNSUPPORTED] The function from_avro doesn't support the {value} mode. Acceptable modes are PERMISSIVE and FAILFAST."
                    )));
                }
                "avroschema" => reader_schema = Some(value),
                "datetimerebasemode" => datetime_rebase_mode = DatetimeRebaseMode::parse(&value)?,
                // Spark ignores the rest (file and writer options).
                _ => {}
            }
        }
        let rows = args.number_rows;
        let data = args.args[0].to_array(rows)?;
        let data = cast(&data, &DataType::Binary)?;
        let data = data.as_binary::<i32>();

        // Decode the non-null, well-formed rows; `slots` maps output rows to
        // decoded rows. A failed row leaves the decoder in an unknown state,
        // so it is rebuilt and the rows since the last flush decoded again.
        let (mut decoder, is_record) = decoder(&schema, reader_schema.as_deref(), rows)?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut pending: Vec<usize> = Vec::new();
        let mut slots: Vec<Option<u32>> = Vec::with_capacity(rows);
        let mut decoded = 0u32;
        for row in 0..rows {
            if data.is_null(row) {
                slots.push(None);
                continue;
            }
            match decoder.decode(data.value(row)) {
                Ok(_) => {
                    pending.push(row);
                    slots.push(Some(decoded));
                    decoded += 1;
                }
                Err(error) if permissive => {
                    slots.push(None);
                    let _ = error;
                    decoder = self::decoder(&schema, reader_schema.as_deref(), rows)?.0;
                    for &again in &pending {
                        decoder
                            .decode(data.value(again))
                            .map_err(|e| DataFusionError::Execution(format!("from_avro: {e}")))?;
                    }
                }
                Err(error) => {
                    return Err(DataFusionError::Execution(format!(
                        "Malformed records are detected in record parsing. Current parse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. ({error})"
                    )));
                }
            }
        }
        if let Some(batch) = decoder
            .flush()
            .map_err(|e| DataFusionError::Execution(format!("from_avro: {e}")))?
        {
            batches.push(batch);
        }
        let _ = pending;

        let output_type = args.return_field.data_type().clone();
        let values: ArrayRef = match batches.as_slice() {
            [] => return Ok(ColumnarValue::Array(new_null_array(&output_type, rows))),
            batches => {
                let columns: Vec<ArrayRef> = if is_record {
                    batches
                        .iter()
                        .map(|b| Arc::new(StructArray::from(b.clone())) as ArrayRef)
                        .collect()
                } else {
                    batches.iter().map(|b| b.column(0).clone()).collect()
                };
                let refs: Vec<&dyn Array> = columns.iter().map(|c| c.as_ref()).collect();
                let spark_values = to_spark(&concat(&refs)?)?;
                rebase_avro_array(&spark_values, datetime_rebase_mode, &session_timezone)?
            }
        };
        let indices: UInt32Array = slots.into_iter().collect();
        let result = take(values.as_ref(), &indices, None)?;
        let result = if stable_unions {
            make_array(retype(result.to_data(), &output_type)?)
        } else {
            result
        };
        if result.data_type() != &output_type {
            return Err(DataFusionError::Internal(format!(
                "from_avro produced {} instead of {output_type}",
                result.data_type()
            )));
        }
        Ok(ColumnarValue::Array(result))
    }
}

/// `stableIdentifierPrefixForUnionType` when
/// `enableStableIdentifiersForUnionType` is on.
fn union_prefix(options: &[(String, String)]) -> Option<String> {
    let get = |name: &str| {
        options
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    };
    get("enableStableIdentifiersForUnionType")
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
        .then(|| get("stableIdentifierPrefixForUnionType").unwrap_or_else(|| "member_".into()))
}

fn avro_json(text: &str) -> Result<serde_json::Value> {
    serde_json::from_str(text).map_err(|error| plan_error(format!("[INVALID_AVRO_SCHEMA] {error}")))
}

/// `data_type` with union members named `<prefix><avro type name>` as
/// Spark's `SchemaConverters` does with stable identifiers.
fn stable_union_names(data_type: &DataType, avro: &serde_json::Value, prefix: &str) -> Result<DataType> {
    use serde_json::Value;
    let branch_name = |branch: &Value| -> String {
        match branch {
            Value::String(name) => name.rsplit('.').next().unwrap_or(name).to_owned(),
            Value::Object(object) => object
                .get("name")
                .or_else(|| object.get("type"))
                .and_then(Value::as_str)
                .map(|name| name.rsplit('.').next().unwrap_or(name).to_owned())
                .unwrap_or_default(),
            _ => String::new(),
        }
        .to_lowercase()
    };
    Ok(match (data_type, avro) {
        (_, Value::Array(branches)) => {
            let members: Vec<&Value> = branches.iter().filter(|b| b.as_str() != Some("null")).collect();
            match data_type {
                DataType::Struct(fields) if members.len() > 1 && members.len() == fields.len() => {
                    let mut seen = std::collections::HashSet::new();
                    let renamed = fields
                        .iter()
                        .zip(&members)
                        .map(|(field, branch)| {
                            let name = format!("{prefix}{}", branch_name(branch));
                            if !seen.insert(name.clone()) {
                                return Err(plan_error(format!(
                                    "Duplicate stable identifier {name} in an Avro union"
                                )));
                            }
                            Ok(Field::new(
                                name,
                                stable_union_names(field.data_type(), branch, prefix)?,
                                field.is_nullable(),
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    DataType::Struct(renamed.into())
                }
                _ if members.len() == 1 => stable_union_names(data_type, members[0], prefix)?,
                _ => data_type.clone(),
            }
        }
        (DataType::Struct(fields), Value::Object(object)) if object.get("type").and_then(Value::as_str) == Some("record") => {
            let avro_fields = object.get("fields").and_then(Value::as_array).cloned().unwrap_or_default();
            let renamed = fields
                .iter()
                .map(|field| {
                    let avro_type = avro_fields
                        .iter()
                        .find(|f| f.get("name").and_then(Value::as_str) == Some(field.name()))
                        .and_then(|f| f.get("type"));
                    Ok(match avro_type {
                        Some(avro_type) => field
                            .as_ref()
                            .clone()
                            .with_data_type(stable_union_names(field.data_type(), avro_type, prefix)?),
                        None => field.as_ref().clone(),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            DataType::Struct(renamed.into())
        }
        (DataType::List(item), Value::Object(object)) if object.get("type").and_then(Value::as_str) == Some("array") => {
            match object.get("items") {
                Some(items) => DataType::List(Arc::new(
                    item.as_ref().clone().with_data_type(stable_union_names(item.data_type(), items, prefix)?),
                )),
                None => data_type.clone(),
            }
        }
        (DataType::Map(entries, sorted), Value::Object(object)) if object.get("type").and_then(Value::as_str) == Some("map") => {
            match (entries.data_type(), object.get("values")) {
                (DataType::Struct(kv), Some(values)) if kv.len() == 2 => {
                    let value = kv[1].as_ref().clone().with_data_type(stable_union_names(kv[1].data_type(), values, prefix)?);
                    let kv: Fields = vec![kv[0].as_ref().clone(), value].into();
                    DataType::Map(Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(kv))), *sorted)
                }
                _ => data_type.clone(),
            }
        }
        (_, Value::Object(object)) => match object.get("type") {
            Some(inner @ (Value::Array(_) | Value::Object(_))) => stable_union_names(data_type, inner, prefix)?,
            _ => data_type.clone(),
        },
        _ => data_type.clone(),
    })
}

/// `data` re-labelled as `target`, which differs only in field names.
pub(crate) fn retype(data: ArrayData, target: &DataType) -> Result<ArrayData> {
    let children: Vec<DataType> = match target {
        DataType::Struct(fields) => fields.iter().map(|f| f.data_type().clone()).collect(),
        DataType::List(item) | DataType::LargeList(item) => vec![item.data_type().clone()],
        DataType::Map(entries, _) => vec![entries.data_type().clone()],
        _ => Vec::new(),
    };
    let child_data = data
        .child_data()
        .iter()
        .zip(children.iter())
        .map(|(child, child_type)| retype(child.clone(), child_type))
        .collect::<Result<Vec<_>>>()?;
    let builder = data.into_builder().data_type(target.clone());
    let builder = if child_data.is_empty() { builder } else { builder.child_data(child_data) };
    Ok(builder.build()?)
}

/// Spark's default Avro schema for a value of `data_type`
/// Tightens Arrow nested field nullability for constant/literal scalar inputs
/// so `to_avro` without an explicit schema matches Spark 4.3.0 (where literals
/// and non-null `named_struct`/`array`/`map` literals omit redundant
/// `["T","null"]` union branches).
fn tighten_scalar_data_type(array: &dyn Array, data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            if let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() {
                let tightened: Vec<Arc<Field>> = fields
                    .iter()
                    .enumerate()
                    .map(|(idx, f)| {
                        let col = struct_arr.column(idx);
                        let nullable = col.null_count() > 0;
                        let child_dt = tighten_scalar_data_type(col.as_ref(), f.data_type());
                        Arc::new(Field::new(f.name(), child_dt, nullable))
                    })
                    .collect();
                return DataType::Struct(tightened.into());
            }
            data_type.clone()
        }
        DataType::List(item) => {
            if let Some(list_arr) = array.as_any().downcast_ref::<ListArray>() {
                let vals = list_arr.values();
                let nullable = vals.null_count() > 0;
                let child_dt = tighten_scalar_data_type(vals.as_ref(), item.data_type());
                return DataType::List(Arc::new(Field::new(item.name(), child_dt, nullable)));
            }
            data_type.clone()
        }
        DataType::LargeList(item) => {
            if let Some(list_arr) = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeListArray>()
            {
                let vals = list_arr.values();
                let nullable = vals.null_count() > 0;
                let child_dt = tighten_scalar_data_type(vals.as_ref(), item.data_type());
                return DataType::LargeList(Arc::new(Field::new(item.name(), child_dt, nullable)));
            }
            data_type.clone()
        }
        DataType::Map(entries, sorted) => {
            if let Some(map_arr) = array.as_any().downcast_ref::<MapArray>() {
                if let DataType::Struct(kv) = entries.data_type() {
                    if kv.len() == 2 {
                        let keys = map_arr.keys();
                        let vals = map_arr.values();
                        let key_dt = tighten_scalar_data_type(keys.as_ref(), kv[0].data_type());
                        let val_dt = tighten_scalar_data_type(vals.as_ref(), kv[1].data_type());
                        let val_nullable = vals.null_count() > 0;
                        let new_entries = Field::new(
                            entries.name(),
                            DataType::Struct(
                                vec![
                                    Arc::new(Field::new(kv[0].name(), key_dt, false)),
                                    Arc::new(Field::new(kv[1].name(), val_dt, val_nullable)),
                                ]
                                .into(),
                            ),
                            false,
                        );
                        return DataType::Map(Arc::new(new_entries), *sorted);
                    }
                }
            }
            data_type.clone()
        }
        _ => data_type.clone(),
    }
}

/// (`SchemaConverters.toAvroType`): nullable values are `[T, "null"]`.
fn avro_type(data_type: &DataType, nullable: bool, names: &mut usize) -> Result<serde_json::Value> {
    use serde_json::json;
    let base = match data_type {
        DataType::Null => return Ok(json!("null")),
        DataType::Boolean => json!("boolean"),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => json!("bytes"),
        DataType::Date32 => json!({"type": "int", "logicalType": "date"}),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            json!({"type": "long", "logicalType": "timestamp-micros"})
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            json!({"type": "long", "logicalType": "local-timestamp-micros"})
        }
        DataType::Decimal128(precision, scale) => {
            *names += 1;
            let mut size = 1u32;
            while 2u128.pow(8 * size - 1) < 10u128.pow(*precision as u32) {
                size += 1;
            }
            json!({"type": "fixed", "name": format!("fixed{names}"), "size": size,
                   "logicalType": "decimal", "precision": precision, "scale": scale})
        }
        DataType::List(item) | DataType::LargeList(item) => {
            json!({"type": "array", "items": avro_type(item.data_type(), item.is_nullable(), names)?})
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(plan_error("malformed map type"));
            };
            if !matches!(
                kv[0].data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                return Err(DataFusionError::Execution(
                    "[AVRO_INCOMPATIBLE_TYPE] Avro maps need STRING keys".into(),
                ));
            }
            json!({"type": "map", "values": avro_type(kv[1].data_type(), kv[1].is_nullable(), names)?})
        }
        DataType::Struct(fields) => {
            *names += 1;
            let name = format!("record{names}");
            let fields = fields
                .iter()
                .map(|f| Ok(json!({"name": f.name(), "type": avro_type(f.data_type(), f.is_nullable(), names)?})))
                .collect::<Result<Vec<_>>>()?;
            json!({"type": "record", "name": name, "fields": fields})
        }
        other => {
            return Err(DataFusionError::Execution(format!(
                "[AVRO_INCOMPATIBLE_TYPE] to_avro cannot convert {other} to Avro"
            )));
        }
    };
    Ok(if nullable {
        json!([base, "null"])
    } else {
        base
    })
}

/// `array` shaped for the Avro writer under the Avro type `avro`: enums
/// become dictionaries over exactly the enum symbols, the rest is cast to
/// the writer's Arrow types. `named` collects named types for references.
fn prepare(
    array: &ArrayRef,
    avro: &serde_json::Value,
    named: &mut std::collections::HashMap<String, serde_json::Value>,
) -> Result<ArrayRef> {
    use serde_json::Value;
    let avro = match avro {
        Value::String(name) if named.contains_key(name) => named[name].clone(),
        Value::Array(branches) => {
            let non_null: Vec<&Value> = branches
                .iter()
                .filter(|b| b.as_str() != Some("null"))
                .collect();
            return match non_null.as_slice() {
                [only] => prepare(array, only, named),
                _ => Err(DataFusionError::Execution(
                    "[AVRO_INCOMPATIBLE_TYPE] to_avro supports only unions of one type with null"
                        .into(),
                )),
            };
        }
        other => other.clone(),
    };
    if let Some(name) = avro.get("name").and_then(Value::as_str) {
        named.insert(name.to_string(), avro.clone());
    }
    let kind = avro.get("type").and_then(Value::as_str).unwrap_or_default();
    Ok(match (kind, array.data_type()) {
        ("record", DataType::Struct(_)) => {
            let input = array.as_struct();
            let empty = Vec::new();
            let fields = avro
                .get("fields")
                .and_then(Value::as_array)
                .unwrap_or(&empty);
            let mut out_fields = Vec::new();
            let mut columns = Vec::new();
            for field in fields {
                let name = field
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let column = input.column_by_name(name).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "[AVRO_INCOMPATIBLE_TYPE] Cannot find field {name:?} of the Avro schema in the SQL struct"
                    ))
                })?;
                let nullable = input
                    .fields()
                    .find(name)
                    .map(|(_, f)| f.is_nullable())
                    .unwrap_or(true);
                let converted = prepare(column, &field["type"], named)?;
                out_fields.push(Field::new(name, converted.data_type().clone(), nullable));
                columns.push(converted);
            }
            Arc::new(StructArray::try_new(
                out_fields.into(),
                columns,
                input.nulls().cloned(),
            )?)
        }
        ("array", DataType::List(item)) => {
            let list = array.as_list::<i32>();
            let values = prepare(list.values(), &avro["items"], named)?;
            Arc::new(ListArray::try_new(
                Arc::new(Field::new(
                    item.name(),
                    values.data_type().clone(),
                    item.is_nullable(),
                )),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?)
        }
        ("map", DataType::Map(entries, sorted)) => {
            let map = array.as_map();
            let keys = writer_array(map.keys())?;
            let values = prepare(map.values(), &avro["values"], named)?;
            let DataType::Struct(kv) = entries.data_type() else {
                unreachable!()
            };
            let fields: Fields = vec![
                Field::new(kv[0].name(), keys.data_type().clone(), false),
                Field::new(
                    kv[1].name(),
                    values.data_type().clone(),
                    kv[1].is_nullable(),
                ),
            ]
            .into();
            Arc::new(MapArray::try_new(
                Arc::new(Field::new(
                    entries.name(),
                    DataType::Struct(fields.clone()),
                    false,
                )),
                map.offsets().clone(),
                StructArray::try_new(fields, vec![keys, values], None)?,
                map.nulls().cloned(),
                *sorted,
            )?)
        }
        ("enum", _) => {
            let symbols: Vec<String> = avro
                .get("symbols")
                .and_then(Value::as_array)
                .map(|s| {
                    s.iter()
                        .filter_map(|x| x.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let strings = cast(array, &DataType::Utf8)?;
            let keys = strings
                .as_string::<i32>()
                .iter()
                .map(|value| match value {
                    None => Ok(None),
                    Some(value) => symbols.iter().position(|s| s == value).map(|i| Some(i as i32)).ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "[AVRO_INCOMPATIBLE_TYPE] Cannot write \"{value}\" since it's not defined in enum \"{}\"",
                            symbols.join("\", \"")
                        ))
                    }),
                })
                .collect::<Result<datafusion::arrow::array::Int32Array>>()?;
            Arc::new(datafusion::arrow::array::DictionaryArray::try_new(
                keys,
                Arc::new(datafusion::arrow::array::StringArray::from(symbols)),
            )?)
        }
        _ => writer_array(array)?,
    })
}

/// `array` with the Arrow types the Avro writer expects for Spark values.
fn writer_array(array: &ArrayRef) -> Result<ArrayRef> {
    let target = writer_type(array.data_type());
    Ok(if &target == array.data_type() {
        array.clone()
    } else {
        cast(array, &target)?
    })
}

fn writer_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Int8 | DataType::Int16 => DataType::Int32,
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::List(item) | DataType::LargeList(item) => DataType::List(Arc::new(Field::new(
            item.name(),
            writer_type(item.data_type()),
            item.is_nullable(),
        ))),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| Field::new(f.name(), writer_type(f.data_type()), f.is_nullable()))
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(Field::new(
                entries.name(),
                writer_type(entries.data_type()),
                false,
            )),
            *sorted,
        ),
        other => other.clone(),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToAvroFunction {
    signature: Signature,
}

impl ToAvroFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToAvroFunction {
    fn name(&self) -> &str {
        "to_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(1..=2).contains(&args.arg_fields.len()) {
            return Err(plan_error("to_avro expects (data[, jsonFormatSchema])"));
        }
        let nullable = args.arg_fields[0].is_nullable();
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Binary,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(1..=2).contains(&args.args.len()) {
            return Err(plan_error("to_avro expects (data[, jsonFormatSchema])"));
        }
        let rows = args.number_rows;
        let input = args.args[0].to_array(rows)?;
        let input_field = &args.arg_fields[0];
        let mut builder = BinaryBuilder::new();
        if input.data_type() == &DataType::Null {
            builder.append_nulls(rows);
            return Ok(ColumnarValue::Array(Arc::new(builder.finish())));
        }
        let is_non_null_scalar = matches!(&args.args[0], ColumnarValue::Scalar(s) if !s.is_null());
        let (inferred_type, top_nullable) = if is_non_null_scalar {
            (tighten_scalar_data_type(input.as_ref(), input.data_type()), false)
        } else {
            (input.data_type().clone(), input_field.is_nullable())
        };
        let avro = match args.args.get(1) {
            Some(ColumnarValue::Scalar(value)) => serde_json::from_str::<serde_json::Value>(
                &constant_string(Some(value), "to_avro jsonFormatSchema")?,
            )
            .map_err(|error| {
                DataFusionError::Execution(format!("[INVALID_AVRO_SCHEMA] {error}"))
            })?,
            Some(_) => return Err(plan_error("to_avro jsonFormatSchema must be a constant")),
            None => avro_type(&inferred_type, top_nullable, &mut 0)?,
        };
        let record = serde_json::json!({
            "type": "record",
            "name": "sparkRustAvroWrapper",
            "fields": [{"name": WRAPPER_FIELD, "type": avro}],
        });
        // Null rows give null output (Spark evaluates to_avro null-safely);
        // the others are encoded together.
        let present: UInt32Array = (0..rows as u32)
            .filter(|&row| input.is_valid(row as usize))
            .collect();
        let values = prepare(
            &take(input.as_ref(), &present, None)?,
            &avro,
            &mut Default::default(),
        )?;
        let schema = Schema::new(vec![Field::new(
            WRAPPER_FIELD,
            values.data_type().clone(),
            top_nullable,
        )])
        .with_metadata(
            [(SCHEMA_METADATA_KEY.to_string(), record.to_string())]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
        );
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![values])?;
        let mut encoder = WriterBuilder::new(schema)
            .build_encoder::<AvroBinaryFormat>()
            .map_err(|error| DataFusionError::Execution(format!("to_avro: {error}")))?;
        encoder.encode(&batch).map_err(|error| {
            DataFusionError::Execution(format!("[AVRO_INCOMPATIBLE_TYPE] to_avro: {error}"))
        })?;
        let encoded = encoder.flush();
        let mut next = encoded.iter();
        for row in 0..rows {
            if input.is_valid(row) {
                let bytes = next.next().ok_or_else(|| {
                    DataFusionError::Internal("to_avro encoded fewer rows than it was given".into())
                })?;
                builder.append_value(bytes);
            } else {
                builder.append_null();
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaOfAvroFunction {
    signature: Signature,
}

impl SchemaOfAvroFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SchemaOfAvroFunction {
    fn name(&self) -> &str {
        "schema_of_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let schema = constant_string(
            scalar_argument(&args, 0).as_ref(),
            "schema_of_avro jsonFormatSchema",
        )?;
        let field = output_field(&schema, None)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(sql_type(
            field.data_type(),
        )?))))
    }
}

/// Materialize literal option maps before schema-dependent `from_avro` inference.
#[derive(Debug)]
pub(crate) struct AvroOptionsPlanner;

impl datafusion::logical_expr::planner::ExprPlanner for AvroOptionsPlanner {
    fn plan_scalar(
        &self,
        mut raw: datafusion::logical_expr::planner::RawScalarExpr,
        _schema: &datafusion::common::DFSchema,
    ) -> Result<
        datafusion::logical_expr::planner::PlannerResult<
            datafusion::logical_expr::planner::RawScalarExpr,
        >,
    > {
        use datafusion::logical_expr::{Expr, planner::PlannerResult};
        if raw.func.name() != "from_avro" || raw.args.len() != 3 {
            return Ok(PlannerResult::Original(raw));
        }
        let Expr::ScalarFunction(map) = &raw.args[2] else {
            return Ok(PlannerResult::Original(raw));
        };
        if map.func.name() != "map" || map.args.len() % 2 != 0 {
            return Ok(PlannerResult::Original(raw));
        }
        let pairs = match map.args.as_slice() {
            [Expr::ScalarFunction(keys), Expr::ScalarFunction(values)]
                if keys.func.name() == "make_array"
                    && values.func.name() == "make_array"
                    && keys.args.len() == values.args.len() =>
            {
                keys.args.iter().zip(&values.args).collect::<Vec<_>>()
            }
            _ => map
                .args
                .chunks_exact(2)
                .map(|pair| (&pair[0], &pair[1]))
                .collect::<Vec<_>>(),
        };
        let mut builder = datafusion::arrow::array::MapBuilder::new(
            None,
            datafusion::arrow::array::StringBuilder::new(),
            datafusion::arrow::array::StringBuilder::new(),
        );
        let mut keys = std::collections::HashSet::new();
        for (key_expr, value_expr) in pairs {
            let string = |expr: &Expr| match expr.as_literal() {
                Some(
                    ScalarValue::Utf8(Some(v))
                    | ScalarValue::Utf8View(Some(v))
                    | ScalarValue::LargeUtf8(Some(v)),
                ) => Some(v.clone()),
                _ => None,
            };
            let (Some(key), Some(value)) = (string(key_expr), string(value_expr)) else {
                return Ok(PlannerResult::Original(raw));
            };
            if !keys.insert(key.clone()) {
                return Ok(PlannerResult::Original(raw));
            }
            builder.keys().append_value(key);
            builder.values().append_value(value);
        }
        builder.append(true)?;
        raw.args[2] = Expr::Literal(ScalarValue::Map(Arc::new(builder.finish())), None);
        Ok(PlannerResult::Planned(raw.func.call(raw.args)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[test]
    fn stable_union_identifiers_follow_avro_type_names() {
        let avro = avro_json(r#"["null","int",{"type":"record","name":"ns.Inner","fields":[]}]"#).unwrap();
        let union = DataType::Struct(
            vec![
                Field::new("member0", DataType::Int32, true),
                Field::new("member1", DataType::Struct(Fields::empty()), true),
            ]
            .into(),
        );
        let renamed = stable_union_names(&union, &avro, "member_").unwrap();
        let DataType::Struct(fields) = &renamed else { panic!() };
        assert_eq!(fields[0].name(), "member_int");
        assert_eq!(fields[1].name(), "member_inner");
        let data = new_null_array(&union, 2).to_data();
        assert_eq!(retype(data, &renamed).unwrap().data_type(), &renamed);
    }

    async fn run(sql: &str) -> Vec<String> {
        let context = SessionContext::new();
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            FromAvroFunction::new(),
        ));
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            ToAvroFunction::new(),
        ));
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            SchemaOfAvroFunction::new(),
        ));
        let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string();
        text.lines()
            .skip(3)
            .filter(|l| !l.starts_with('+'))
            .map(|l| l.trim_matches('|').trim().to_string())
            .collect()
    }

    const UNION: &str = r#"{"type": "record", "name": "struct", "fields": [{"name": "u", "type": ["int", "string"]}]}"#;

    #[test]
    fn julian_date_rebase_matches_spark_switches_and_bce_fallback() {
        assert_eq!(rebase_julian_day_to_gregorian(-141_704).unwrap(), -141_714);
        assert_eq!(rebase_julian_day_to_gregorian(-141_427).unwrap(), -141_427);
        assert_eq!(rebase_julian_day_to_gregorian(-719_164).unwrap(), -719_162);
        assert_eq!(rebase_julian_day_to_gregorian(-719_165).unwrap(), -719_163);
        assert_eq!(
            rebase_date(-141_427, DatetimeRebaseMode::Exception).unwrap(),
            -141_427
        );
        assert!(rebase_date(-141_428, DatetimeRebaseMode::Exception).is_err());
    }

    #[tokio::test]
    async fn schema_of_avro_matches_spark() {
        assert_eq!(
            run(&format!("SELECT schema_of_avro('{UNION}')")).await,
            ["STRUCT<u: STRUCT<member0: INT, member1: STRING> NOT NULL>"]
        );
        assert_eq!(
            run(r#"SELECT schema_of_avro('["null", "long"]')"#).await,
            ["BIGINT"]
        );
    }

    #[tokio::test]
    async fn spark_encodings_round_trip() {
        // Spark wraps nullable values as ["T","null"]: index 0, then the value.
        assert_eq!(
            run("SELECT encode(to_avro(CAST(1 AS INT)), 'hex')").await,
            ["02"]
        );
        assert_eq!(
            run("SELECT encode(to_avro('x'), 'hex')").await,
            ["0278"]
        );
        assert_eq!(
            run("SELECT encode(to_avro(named_struct('a', CAST(1 AS INT), 'b', 'x')), 'hex')").await,
            ["020278"]
        );
        assert_eq!(
            run("SELECT encode(to_avro(make_array(CAST(1 AS INT), CAST(2 AS INT))), 'hex')").await,
            ["04020400"]
        );
        assert_eq!(
            run("SELECT encode(to_avro(make_array(CAST(1 AS INT), NULL)), 'hex')").await,
            ["0400020200"]
        );
        assert_eq!(
            run("SELECT encode(to_avro(map(make_array('k'), make_array(CAST(1 AS INT)))), 'hex')").await,
            ["02026b0200"]
        );
        assert_eq!(
            run("SELECT encode(to_avro(a), 'hex') FROM (VALUES (CAST(1 AS INT)), (NULL)) t(a)")
                .await,
            ["0002", ""]
        );
        assert_eq!(
            run("SELECT to_avro(CAST(NULL AS INT)) IS NULL").await,
            ["true"]
        );
        // union branch 1 (string) "a": index 1 (zigzag 02), length 1 (02), 'a'
        assert_eq!(
            run(&format!("SELECT from_avro(X'020261', '{UNION}')")).await,
            ["{u: {member0: , member1: a}}"]
        );
        assert_eq!(
            run(r#"SELECT from_avro(to_avro(named_struct('a', CAST(1 AS INT), 'b', 'x'), '{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}'), '{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}')"#).await,
            ["{a: 1, b: x}"]
        );
    }

    #[tokio::test]
    async fn to_avro_output_nullability_tracks_input() {
        let context = SessionContext::new();
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            ToAvroFunction::new(),
        ));

        let non_nullable = context.sql("SELECT to_avro(CAST(1 AS INT))").await.unwrap();
        assert!(!non_nullable.schema().field(0).is_nullable());

        let nullable = context
            .sql("SELECT to_avro(value) FROM (VALUES (CAST(1 AS INT)), (NULL)) t(value)")
            .await
            .unwrap();
        assert!(nullable.schema().field(0).is_nullable());
    }

    #[tokio::test]
    async fn malformed_rows_fail_fast_or_become_null() {
        let context = SessionContext::new();
        context.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(
            FromAvroFunction::new(),
        ));
        let error = context
            .sql(r#"SELECT from_avro(X'02', '"string"')"#)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Malformed records are detected in record parsing"),
            "{error}"
        );
        assert_eq!(
            run(r#"SELECT from_avro(b, '"string"', map('mode', 'PERMISSIVE')) FROM (VALUES (X'0461'), (X'026162')) t(b)"#).await,
            ["", "a"]
        );
    }
}
