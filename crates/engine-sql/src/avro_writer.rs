//! Spark's Avro writer (`spark-avro`'s `AvroFileFormat`): the record schema
//! `SchemaConverters.toAvroType` derives (or the `avroSchema` option, matched
//! by `AvroSerializer`), and object container files with Spark's metadata
//! (`org.apache.spark.version`), codecs and 64000-byte sync interval.

use std::collections::{HashMap, HashSet};
use std::io::Write;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Decimal128Array, Float32Array,
    Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::datatypes::{
    DataType, Field, IntervalUnit, Schema, TimeUnit,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::DataFusionError;
use serde_json::{json, Map, Value};

/// `spark.sql.avro.compression.codec` default.
pub const DEFAULT_AVRO_CODEC: &str = "snappy";
/// `DataFileConstants.DEFAULT_SYNC_INTERVAL`.
const SYNC_INTERVAL: usize = 64_000;
const SPARK_VERSION: &str = "4.3.0";
const INTERVAL_TYPE: &str = crate::SPARK_INTERVAL_TYPE_METADATA;

fn jvm(class: &str, message: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!("[_JVM_EXCEPTION:{class}] {message}"))
}

fn analysis(message: impl std::fmt::Display) -> DataFusionError {
    jvm("org.apache.spark.sql.AnalysisException", message)
}

/// Write options (`AvroOptions` plus the `spark.sql.avro.*` session confs).
#[derive(Debug, Clone)]
pub struct AvroWriteOptions {
    /// Avro codec short name, as `avro_codec` accepted it.
    pub codec: String,
    pub deflate_level: i32,
    pub xz_level: u32,
    pub zstd_level: i32,
    pub record_name: String,
    pub record_namespace: String,
    pub avro_schema: Option<String>,
    pub positional: bool,
    pub case_sensitive: bool,
    /// `spark.sql.avro.datetimeRebaseModeInWrite`: CORRECTED, LEGACY or
    /// EXCEPTION.
    pub datetime_rebase_mode: String,
    /// `spark.sql.session.timeZone`, for LEGACY timestamp rebasing.
    pub session_time_zone: String,
}

impl Default for AvroWriteOptions {
    fn default() -> Self {
        Self {
            codec: DEFAULT_AVRO_CODEC.into(),
            deflate_level: -1,
            xz_level: 6,
            zstd_level: 3,
            record_name: "topLevelRecord".into(),
            record_namespace: String::new(),
            avro_schema: None,
            positional: false,
            case_sensitive: false,
            datetime_rebase_mode: "CORRECTED".into(),
            session_time_zone: "UTC".into(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rebase {
    Corrected,
    Legacy,
    Exception,
}

/// `DataSourceUtils.newRebaseExceptionInWrite("Avro")`, with its class as
/// the cause (the writer's errors otherwise default to the schema one).
fn write_ancient_datetime() -> String {
    "org.apache.spark.SparkUpgradeException: [INCONSISTENT_BEHAVIOR_CROSS_VERSION.WRITE_ANCIENT_DATETIME] You may get a different result due to the upgrading to Spark >= 3.0:\nwriting dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z into Avro files can be dangerous, as the files may be read by Spark 2.x or legacy versions of Hive later, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian calendar.\nSee more details in SPARK-31404.\nYou can set \"spark.sql.avro.datetimeRebaseModeInWrite\" to \"LEGACY\" to rebase the datetime values w.r.t. the calendar difference during writing, to get maximum interoperability.\nOr set the config to \"CORRECTED\" to write the datetime values as it is, if you are sure that the written files will only be read by Spark 3.0+ or other systems that use Proleptic Gregorian calendar. SQLSTATE: 42K0B".into()
}

/// `AvroCompressionCodec` short name: (codec in the file header, file
/// name extension).
pub fn avro_codec(name: &str) -> Result<(&'static str, &'static str), DataFusionError> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "uncompressed" => ("null", ""),
        "deflate" => ("deflate", ".deflate"),
        "snappy" => ("snappy", ".snappy"),
        "bzip2" => ("bzip2", ".bzip2"),
        "xz" => ("xz", ".xz"),
        "zstandard" => ("zstandard", ".zstandard"),
        _ => {
            return Err(jvm(
                "java.lang.IllegalArgumentException",
                format!("[CODEC_SHORT_NAME_NOT_FOUND] Cannot find a short name for the codec {name}. SQLSTATE: 42704"),
            ))
        }
    })
}

// ---------------------------------------------------------------- schema

/// Avro type as the serializer needs it.
#[derive(Debug, Clone)]
enum Avro {
    Null,
    Boolean,
    Int(Option<String>),
    Long(Option<String>),
    Float,
    Double,
    Bytes(Option<(u32, u32)>),
    String,
    Record(Vec<(String, Avro)>),
    Enum(Vec<String>),
    Fixed(usize, Option<(u32, u32)>),
    Array(Box<Avro>),
    Map(Box<Avro>),
    Union(Vec<Avro>),
}

impl Avro {
    fn type_name(&self) -> &'static str {
        match self {
            Avro::Null => "NULL",
            Avro::Boolean => "BOOLEAN",
            Avro::Int(_) => "INT",
            Avro::Long(_) => "LONG",
            Avro::Float => "FLOAT",
            Avro::Double => "DOUBLE",
            Avro::Bytes(_) => "BYTES",
            Avro::String => "STRING",
            Avro::Record(_) => "RECORD",
            Avro::Enum(_) => "ENUM",
            Avro::Fixed(..) => "FIXED",
            Avro::Array(_) => "ARRAY",
            Avro::Map(_) => "MAP",
            Avro::Union(_) => "UNION",
        }
    }
}

fn parse_error(message: impl std::fmt::Display) -> DataFusionError {
    jvm("org.apache.avro.SchemaParseException", message)
}

/// Avro's `Schema.validateName`.
fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_')
}

fn check_name(name: &str) -> Result<(), DataFusionError> {
    if name.is_empty() {
        return Err(parse_error("Empty name"));
    }
    if valid_name(name) {
        Ok(())
    } else {
        Err(parse_error(format!("Illegal character in: {name}")))
    }
}

/// Parses an Avro schema (`Schema.Parser`) into the serializer's model and
/// the JSON `Schema.toString` prints for it.
struct Parser {
    named: HashMap<String, Avro>,
}

const PRIMITIVES: [&str; 8] = ["null", "boolean", "int", "long", "float", "double", "bytes", "string"];

impl Parser {
    fn full_name(name: &str, space: Option<&str>) -> (String, Option<String>, String) {
        match name.rsplit_once('.') {
            Some((space, short)) => (name.to_string(), Some(space.to_string()), short.to_string()),
            None => match space {
                Some(space) if !space.is_empty() => {
                    (format!("{space}.{name}"), Some(space.to_string()), name.to_string())
                }
                _ => (name.to_string(), None, name.to_string()),
            },
        }
    }

    /// `name.getQualified(space)`: the short name inside its own namespace.
    fn qualified(full: &str, space: Option<&str>) -> String {
        match (full.rsplit_once('.'), space) {
            (Some((ns, short)), Some(space)) if ns == space => short.to_string(),
            _ => full.to_string(),
        }
    }

    fn primitive(name: &str) -> Avro {
        match name {
            "null" => Avro::Null,
            "boolean" => Avro::Boolean,
            "int" => Avro::Int(None),
            "long" => Avro::Long(None),
            "float" => Avro::Float,
            "double" => Avro::Double,
            "bytes" => Avro::Bytes(None),
            _ => Avro::String,
        }
    }

    fn props(object: &Map<String, Value>, reserved: &[&str]) -> Vec<(String, Value)> {
        object
            .iter()
            .filter(|(key, _)| !reserved.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    fn decimal(object: &Map<String, Value>) -> Option<(u32, u32)> {
        if object.get("logicalType").and_then(Value::as_str) != Some("decimal") {
            return None;
        }
        let precision = object.get("precision")?.as_u64()? as u32;
        let scale = object.get("scale").map_or(Some(0), Value::as_u64)? as u32;
        (precision > 0 && scale <= precision).then_some((precision, scale))
    }

    fn parse(&mut self, value: &Value, space: Option<&str>) -> Result<(Avro, Value), DataFusionError> {
        match value {
            Value::String(name) => {
                if PRIMITIVES.contains(&name.as_str()) {
                    return Ok((Self::primitive(name), value.clone()));
                }
                let (full, _, _) = Self::full_name(name, space);
                let found = self
                    .named
                    .get(&full)
                    .or_else(|| self.named.get(name))
                    .cloned()
                    .ok_or_else(|| parse_error(format!("Undefined name: \"{name}\"")))?;
                Ok((found, Value::String(Self::qualified(&full, space))))
            }
            Value::Array(types) => {
                let mut parsed = Vec::new();
                let mut json = Vec::new();
                for item in types {
                    let (avro, text) = self.parse(item, space)?;
                    parsed.push(avro);
                    json.push(text);
                }
                Ok((Avro::Union(parsed), Value::Array(json)))
            }
            Value::Object(object) => self.parse_object(object, space),
            other => Err(parse_error(format!("Schema not yet supported: {other}"))),
        }
    }

    fn parse_object(
        &mut self,
        object: &Map<String, Value>,
        space: Option<&str>,
    ) -> Result<(Avro, Value), DataFusionError> {
        let kind = match object.get("type") {
            Some(Value::String(kind)) => kind.as_str(),
            Some(other) => return self.parse(other, space),
            None => return Err(parse_error(format!("No type: {}", Value::Object(object.clone())))),
        };
        let mut out = Map::new();
        match kind {
            "record" | "error" | "enum" | "fixed" => {
                let name = object
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| parse_error(format!("No name in schema: {}", Value::Object(object.clone()))))?;
                let explicit_space = object.get("namespace").and_then(Value::as_str);
                let inherited = explicit_space.or(space);
                let (full, own_space, short) = Self::full_name(name, inherited);
                check_name(&short)?;
                out.insert("type".into(), json!(kind));
                out.insert("name".into(), json!(short));
                match (&own_space, space) {
                    (Some(own), Some(outer)) if own == outer => {}
                    (Some(own), _) => {
                        out.insert("namespace".into(), json!(own));
                    }
                    (None, Some(_)) => {
                        out.insert("namespace".into(), json!(""));
                    }
                    (None, None) => {}
                }
                if let Some(doc) = object.get("doc") {
                    out.insert("doc".into(), doc.clone());
                }
                let avro = match kind {
                    "enum" => {
                        let symbols = object
                            .get("symbols")
                            .and_then(Value::as_array)
                            .ok_or_else(|| parse_error("Enum has no symbols"))?
                            .iter()
                            .map(|s| s.as_str().map(str::to_string).ok_or_else(|| parse_error("Enum symbols must be strings")))
                            .collect::<Result<Vec<_>, _>>()?;
                        out.insert("symbols".into(), json!(symbols));
                        Avro::Enum(symbols)
                    }
                    "fixed" => {
                        let size = object
                            .get("size")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| parse_error("Invalid or no size"))? as usize;
                        out.insert("size".into(), json!(size));
                        Avro::Fixed(size, Self::decimal(object))
                    }
                    _ => {
                        // Placeholder so fields may refer to the record.
                        self.named.insert(full.clone(), Avro::Record(Vec::new()));
                        let fields = object
                            .get("fields")
                            .and_then(Value::as_array)
                            .ok_or_else(|| parse_error("Record has no fields"))?;
                        let mut parsed = Vec::new();
                        let mut json_fields = Vec::new();
                        let mut seen = HashSet::new();
                        for field in fields {
                            let field = field
                                .as_object()
                                .ok_or_else(|| parse_error("Field not an object"))?;
                            let field_name = field
                                .get("name")
                                .and_then(Value::as_str)
                                .ok_or_else(|| parse_error("No field name"))?;
                            check_name(field_name)?;
                            if !seen.insert(field_name.to_string()) {
                                return Err(parse_error(format!("Duplicate field {field_name} in record {short}")));
                            }
                            let field_type = field
                                .get("type")
                                .ok_or_else(|| parse_error(format!("No field type: {}", Value::Object(field.clone()))))?;
                            let (avro, text) = self.parse(field_type, own_space.as_deref())?;
                            let mut json_field = Map::new();
                            json_field.insert("name".into(), json!(field_name));
                            json_field.insert("type".into(), text);
                            for key in ["doc", "default"] {
                                if let Some(value) = field.get(key) {
                                    json_field.insert(key.into(), value.clone());
                                }
                            }
                            if let Some(order) = field.get("order").filter(|o| o.as_str() != Some("ascending")) {
                                json_field.insert("order".into(), order.clone());
                            }
                            if let Some(aliases) = field.get("aliases") {
                                json_field.insert("aliases".into(), aliases.clone());
                            }
                            for (key, value) in Self::props(field, &["name", "type", "doc", "default", "order", "aliases"]) {
                                json_field.insert(key, value);
                            }
                            parsed.push((field_name.to_string(), avro));
                            json_fields.push(Value::Object(json_field));
                        }
                        out.insert("fields".into(), Value::Array(json_fields));
                        Avro::Record(parsed)
                    }
                };
                for (key, value) in Self::props(
                    object,
                    &["type", "name", "namespace", "doc", "fields", "symbols", "size", "aliases", "default"],
                ) {
                    out.insert(key, value);
                }
                if let Some(aliases) = object.get("aliases") {
                    out.insert("aliases".into(), aliases.clone());
                }
                if kind == "enum" {
                    if let Some(default) = object.get("default") {
                        out.insert("default".into(), default.clone());
                    }
                }
                self.named.insert(full, avro.clone());
                Ok((avro, Value::Object(out)))
            }
            "array" | "map" => {
                let key = if kind == "array" { "items" } else { "values" };
                let inner = object
                    .get(key)
                    .ok_or_else(|| parse_error(format!("{kind} has no {key}")))?;
                let (avro, text) = self.parse(inner, space)?;
                out.insert("type".into(), json!(kind));
                out.insert(key.into(), text);
                for (k, v) in Self::props(object, &["type", key]) {
                    out.insert(k, v);
                }
                let avro = if kind == "array" {
                    Avro::Array(Box::new(avro))
                } else {
                    Avro::Map(Box::new(avro))
                };
                Ok((avro, Value::Object(out)))
            }
            primitive if PRIMITIVES.contains(&primitive) => {
                let props = Self::props(object, &["type"]);
                let logical = object.get("logicalType").and_then(Value::as_str).map(str::to_string);
                let avro = match primitive {
                    "int" => Avro::Int(logical),
                    "long" => Avro::Long(logical),
                    "bytes" => Avro::Bytes(Self::decimal(object)),
                    other => Self::primitive(other),
                };
                if props.is_empty() {
                    return Ok((avro, json!(primitive)));
                }
                out.insert("type".into(), json!(primitive));
                for (key, value) in props {
                    out.insert(key, value);
                }
                Ok((avro, Value::Object(out)))
            }
            other => {
                let (avro, text) = self.parse(&Value::String(other.to_string()), space)?;
                Ok((avro, text))
            }
        }
    }
}

/// Scala `DataType.toString` for `IncompatibleSchemaException`.
fn scala_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "NullType".into(),
        DataType::Boolean => "BooleanType".into(),
        DataType::Int8 => "ByteType".into(),
        DataType::Int16 => "ShortType".into(),
        DataType::Int32 => "IntegerType".into(),
        DataType::Int64 => "LongType".into(),
        DataType::Float32 => "FloatType".into(),
        DataType::Float64 => "DoubleType".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "StringType".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BinaryType".into(),
        DataType::Date32 => "DateType".into(),
        DataType::Timestamp(_, Some(_)) => "TimestampType".into(),
        DataType::Timestamp(_, None) => "TimestampNTZType".into(),
        DataType::Decimal128(p, s) => format!("DecimalType({p},{s})"),
        DataType::List(f) | DataType::LargeList(f) => {
            format!("ArrayType({},{})", scala_type(f.data_type()), f.is_nullable())
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "MapType({},{},{})",
                scala_type(kv[0].data_type()),
                scala_type(kv[1].data_type()),
                kv[1].is_nullable()
            ),
            other => format!("{other}"),
        },
        DataType::Struct(fields) => format!(
            "StructType({})",
            fields
                .iter()
                .map(|f| format!("StructField({},{},{},{{}})", f.name(), scala_type(f.data_type()), f.is_nullable()))
                .collect::<Vec<_>>()
                .join(",")
        ),
        other => format!("{other}"),
    }
}

fn incompatible(message: impl std::fmt::Display) -> DataFusionError {
    jvm("org.apache.spark.sql.avro.IncompatibleSchemaException", message)
}

/// The interval qualifier (`day to second`, `year`...) of an interval field.
fn interval_kind(field: &Field) -> Option<(bool, String)> {
    let qualifier = field.metadata().get(INTERVAL_TYPE).cloned();
    match field.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => {
            Some((true, qualifier.unwrap_or_else(|| "year to month".into())))
        }
        DataType::Duration(_) => Some((false, qualifier.unwrap_or_else(|| "day to second".into()))),
        DataType::Interval(IntervalUnit::MonthDayNano) => qualifier.map(|q| {
            (q.starts_with("year") || q == "month", q)
        }),
        _ => None,
    }
}

/// `CharVarcharUtils`/`DataSourceUtils.verifySchema` for Avro.
fn verify_field(field: &Field) -> Result<(), DataFusionError> {
    let data_type = field.data_type();
    if crate::is_variant_type(data_type) || crate::geo_type_info(data_type).is_some() {
        return Err(analysis(format!(
            "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Avro datasource doesn't support the column `{}` of the type \"{}\". SQLSTATE: 0A000",
            field.name(),
            if crate::is_variant_type(data_type) {
                "VARIANT".to_string()
            } else {
                crate::geo_type_name(data_type).unwrap_or_default().to_ascii_uppercase()
            }
        )));
    }
    match data_type {
        DataType::Time32(_) | DataType::Time64(_) => Err(analysis(
            "[UNSUPPORTED_TIME_TYPE] The data type TIME is not supported. SQLSTATE: 0A000",
        )),
        DataType::Interval(IntervalUnit::MonthDayNano | IntervalUnit::DayTime)
            if interval_kind(field).is_none() =>
        {
            Err(analysis(format!(
                "[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Avro datasource doesn't support the column `{}` of the type \"INTERVAL\". SQLSTATE: 0A000",
                field.name()
            )))
        }
        DataType::Struct(fields) => fields.iter().try_for_each(|f| verify_field(f)),
        DataType::List(f) | DataType::LargeList(f) => verify_field(f),
        DataType::Map(entries, _) => verify_field(entries),
        _ => Ok(()),
    }
}

/// `INVALID_COLUMN_NAME_AS_PATH`: Avro names of the columns, nested ones
/// included.
fn verify_names(fields: &datafusion::arrow::datatypes::Fields) -> Result<(), DataFusionError> {
    for field in fields {
        if !valid_name(field.name()) {
            return Err(analysis(format!(
                "[INVALID_COLUMN_NAME_AS_PATH] The datasource AvroFileFormat cannot save the column `{}` because its name contains some characters that are not allowed in file paths. Please, use an alias to rename it. SQLSTATE: 46121",
                field.name()
            )));
        }
        if let DataType::Struct(children) = field.data_type() {
            verify_names(children)?;
        }
    }
    Ok(())
}

/// Spark's `minBytesForPrecision`.
fn fixed_size(precision: u8) -> usize {
    (((10f64.powi(precision as i32) - 1.0).ln() / 2f64.ln() + 1.0) / 8.0).ceil() as usize
}

/// `SchemaConverters.toAvroType`.
fn to_avro_type(
    field: &Field,
    data_type: &DataType,
    nullable: bool,
    name: &str,
    space: &str,
) -> Result<Value, DataFusionError> {
    let child_space = if space.is_empty() {
        name.to_string()
    } else {
        format!("{space}.{name}")
    };
    let element = |f: &Field| -> Result<Value, DataFusionError> {
        to_avro_type(f, f.data_type(), f.is_nullable(), name, space)
    };
    let avro = match data_type {
        DataType::Null => return Ok(json!("null")),
        DataType::Boolean => json!("boolean"),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            json!("bytes")
        }
        DataType::Date32 => json!({"type": "int", "logicalType": "date"}),
        DataType::Timestamp(_, Some(_)) => json!({"type": "long", "logicalType": "timestamp-micros"}),
        DataType::Timestamp(_, None) => json!({"type": "long", "logicalType": "local-timestamp-micros"}),
        DataType::Decimal128(precision, scale) => {
            let mut fixed = Map::new();
            fixed.insert("type".into(), json!("fixed"));
            fixed.insert("name".into(), json!("fixed"));
            fixed.insert("namespace".into(), json!(child_space));
            fixed.insert("size".into(), json!(fixed_size(*precision)));
            fixed.insert("logicalType".into(), json!("decimal"));
            fixed.insert("precision".into(), json!(precision));
            fixed.insert("scale".into(), json!(scale));
            Value::Object(fixed)
        }
        DataType::Interval(_) | DataType::Duration(_) => match interval_kind(field) {
            Some((true, qualifier)) => {
                json!({"type": "int", "spark.sql.catalyst.type": format!("interval {qualifier}")})
            }
            Some((false, qualifier)) => {
                json!({"type": "long", "spark.sql.catalyst.type": format!("interval {qualifier}")})
            }
            None => return Err(incompatible(format!("Unexpected type {}.", scala_type(data_type)))),
        },
        DataType::List(f) | DataType::LargeList(f) => json!({"type": "array", "items": element(f)?}),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv)
                if kv.len() == 2
                    && matches!(kv[0].data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) =>
            {
                json!({"type": "map", "values": element(&kv[1])?})
            }
            _ => return Err(incompatible(format!("Unexpected type {}.", scala_type(data_type)))),
        },
        DataType::Struct(fields) => {
            check_name(name)?;
            let mut record = Map::new();
            record.insert("type".into(), json!("record"));
            record.insert("name".into(), json!(name));
            if !space.is_empty() {
                record.insert("namespace".into(), json!(space));
            }
            let fields = fields
                .iter()
                .map(|f| {
                    Ok(json!({
                        "name": f.name(),
                        "type": to_avro_type(f, f.data_type(), f.is_nullable(), f.name(), &child_space)?,
                    }))
                })
                .collect::<Result<Vec<_>, DataFusionError>>()?;
            record.insert("fields".into(), Value::Array(fields));
            Value::Object(record)
        }
        DataType::Dictionary(_, value) => return to_avro_type(field, value, nullable, name, space),
        other => return Err(incompatible(format!("Unexpected type {}.", scala_type(other)))),
    };
    Ok(if nullable { json!([avro, "null"]) } else { avro })
}

/// Resolved write schema: the model the serializer matches the rows to and
/// the JSON stored in `avro.schema`.
pub struct AvroWriter {
    avro: Avro,
    json: String,
    options: AvroWriteOptions,
    codec: &'static str,
}

impl AvroWriter {
    /// `AvroUtils.prepareWrite`: errors here fail the query before any task.
    pub fn new(schema: &Schema, options: AvroWriteOptions) -> Result<Self, DataFusionError> {
        let (codec, _) = avro_codec(&options.codec)?;
        verify_names(schema.fields())?;
        schema.fields().iter().try_for_each(|f| verify_field(f))?;
        let value = match &options.avro_schema {
            Some(text) => serde_json::from_str::<Value>(text).map_err(|error| {
                parse_error(format!("com.fasterxml.jackson.core.JsonParseException: {error}"))
            })?,
            None => {
                let top = Field::new("", DataType::Struct(schema.fields().clone()), false);
                to_avro_type(&top, top.data_type(), false, &options.record_name, &options.record_namespace)?
            }
        };
        let (avro, json) = Parser { named: HashMap::new() }.parse(&value, None)?;
        Ok(Self {
            avro,
            json: json.to_string(),
            options,
            codec,
        })
    }

    fn rebase(&self) -> Rebase {
        match self.options.datetime_rebase_mode.to_ascii_uppercase().as_str() {
            "LEGACY" => Rebase::Legacy,
            "EXCEPTION" => Rebase::Exception,
            _ => Rebase::Corrected,
        }
    }

    /// File name extension for the codec (`.snappy`, empty when uncompressed).
    pub fn extension(&self) -> &'static str {
        avro_codec(&self.options.codec).map(|(_, ext)| ext).unwrap_or("")
    }

    /// One object container file holding `batches` (rows in order). Errors
    /// are the serializer's, raised while a task writes rows.
    pub fn encode_file(&self, schema: &Schema, batches: &[RecordBatch]) -> Result<Vec<u8>, String> {
        let mut out = b"Obj\x01".to_vec();
        let mut meta: Vec<(&str, &[u8])> = vec![
            ("avro.schema", self.json.as_bytes()),
            ("avro.codec", self.codec.as_bytes()),
            ("org.apache.spark.version", SPARK_VERSION.as_bytes()),
        ];
        if self.rebase() == Rebase::Legacy {
            meta.push(("org.apache.spark.legacyDateTime", b""));
        }
        write_long(meta.len() as i64, &mut out);
        for (key, value) in meta {
            write_bytes(key.as_bytes(), &mut out);
            write_bytes(value, &mut out);
        }
        write_long(0, &mut out);
        let mut sync = [0u8; 16];
        getrandom::fill(&mut sync).map_err(|e| e.to_string())?;
        out.extend_from_slice(&sync);
        let Avro::Record(avro_fields) = &self.avro else {
            // AvroSerializer: the top-level type must be a record.
            return Err(format!(
                "Cannot convert SQL type {} to Avro type {}.",
                scala_type(&DataType::Struct(schema.fields().clone())),
                self.json
            ));
        };
        let empty = RecordBatch::new_empty(std::sync::Arc::new(schema.clone()));
        let mut block = Vec::new();
        let mut count = 0i64;
        for batch in std::iter::once(&empty).chain(batches) {
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(array, field)| (field.name().as_str(), field.as_ref(), array.clone()))
                .collect::<Vec<_>>();
            let record = self.record_encoder(&columns, avro_fields, "top-level record")?;
            for row in 0..batch.num_rows() {
                record.write(row, &mut block)?;
                count += 1;
                if block.len() >= SYNC_INTERVAL {
                    self.flush(&mut out, &mut block, &mut count, &sync)?;
                }
            }
        }
        if count > 0 {
            self.flush(&mut out, &mut block, &mut count, &sync)?;
        }
        Ok(out)
    }

    fn flush(&self, out: &mut Vec<u8>, block: &mut Vec<u8>, count: &mut i64, sync: &[u8; 16]) -> Result<(), String> {
        let data = compress(self.codec, block, &self.options).map_err(|e| e.to_string())?;
        write_long(*count, out);
        write_long(data.len() as i64, out);
        out.extend_from_slice(&data);
        out.extend_from_slice(sync);
        block.clear();
        *count = 0;
        Ok(())
    }

    /// `AvroSerializer.newStructConverter` with `AvroSchemaHelper` matching.
    fn record_encoder(
        &self,
        columns: &[(&str, &Field, ArrayRef)],
        avro_fields: &[(String, Avro)],
        what: &str,
    ) -> Result<Enc, String> {
        let mut matched: Vec<Option<usize>> = vec![None; avro_fields.len()];
        for (position, (name, _, _)) in columns.iter().enumerate() {
            let index = if self.options.positional {
                (position < avro_fields.len()).then_some(position)
            } else {
                let found = avro_fields
                    .iter()
                    .enumerate()
                    .filter(|(_, (avro_name, _))| {
                        if self.options.case_sensitive {
                            avro_name == name
                        } else {
                            avro_name.eq_ignore_ascii_case(name)
                        }
                    })
                    .map(|(index, _)| index)
                    .collect::<Vec<_>>();
                if found.len() > 1 {
                    return Err(format!(
                        "Searching for '{name}' in Avro schema at {what} gave {} matches. Candidates: [{}]",
                        found.len(),
                        found.iter().map(|i| avro_fields[*i].0.as_str()).collect::<Vec<_>>().join(", ")
                    ));
                }
                found.first().copied()
            };
            match index {
                Some(index) => matched[index] = Some(position),
                None => {
                    return Err(format!("Cannot find field '{name}' in Avro schema at {what}"));
                }
            }
        }
        let mut fields = Vec::new();
        for (index, (avro_name, avro)) in avro_fields.iter().enumerate() {
            fields.push(match matched[index] {
                Some(position) => {
                    let (_, field, array) = &columns[position];
                    self.encoder(field, array, avro, avro_name)?
                }
                None => match avro {
                    Avro::Union(types) if types.iter().any(|t| matches!(t, Avro::Null)) => {
                        Enc::Branch(types.iter().position(|t| matches!(t, Avro::Null)).unwrap_or(0) as i64)
                    }
                    Avro::Null => Enc::Nothing,
                    _ => {
                        return Err(format!(
                            "Found field '{avro_name}' in Avro schema but there is no match in the SQL schema"
                        ))
                    }
                },
            });
        }
        Ok(Enc::Record(fields))
    }

    /// One value converter, nullability (union branch) included.
    fn encoder(&self, field: &Field, array: &ArrayRef, avro: &Avro, path: &str) -> Result<Enc, String> {
        let nulls = array.logical_nulls().filter(|n| n.null_count() > 0);
        let (inner, null_branch, branch) = match avro {
            Avro::Union(types) => {
                let non_null = types
                    .iter()
                    .enumerate()
                    .filter(|(_, t)| !matches!(t, Avro::Null))
                    .collect::<Vec<_>>();
                let null_index = types.iter().position(|t| matches!(t, Avro::Null)).map(|i| i as i64);
                match non_null.as_slice() {
                    [(index, inner)] => (*inner, null_index, Some(*index as i64)),
                    [] => (&Avro::Null, null_index, null_index),
                    _ => {
                        return Err(format!(
                            "Unsupported Avro UNION type for field '{path}': only a type and null can be written"
                        ))
                    }
                }
            }
            other => (other, None, None),
        };
        // A NULL-typed value writes nothing, null or not.
        let nulls = if matches!(inner, Avro::Null) { None } else { nulls };
        let value = self.value_encoder(field, array, inner, path)?;
        Ok(Enc::Nullable {
            nulls,
            null_branch,
            branch,
            inner: Box::new(value),
            path: path.to_string(),
        })
    }

    fn value_encoder(&self, field: &Field, array: &ArrayRef, avro: &Avro, path: &str) -> Result<Enc, String> {
        let mismatch = || {
            format!(
                "Cannot convert SQL field '{path}' of type {} to Avro type {}",
                scala_type(array.data_type()),
                avro.type_name()
            )
        };
        let to = |data_type: &DataType| cast(array, data_type).map_err(|e| e.to_string());
        let data_type = array.data_type();
        if let DataType::Dictionary(_, value) = data_type {
            let plain = to(value)?;
            return self.value_encoder(field, &plain, avro, path);
        }
        let interval = interval_kind(field);
        Ok(match (data_type, avro) {
            (DataType::Null, Avro::Null) => Enc::Nothing,
            (DataType::Boolean, Avro::Boolean) => Enc::Bool(array.as_boolean().clone()),
            (DataType::Int8 | DataType::Int16 | DataType::Int32, Avro::Int(None)) => {
                Enc::Int(to(&DataType::Int32)?.as_primitive().clone())
            }
            (DataType::Date32, Avro::Int(logical)) if logical.as_deref().is_none_or(|l| l == "date") => {
                let days = to(&DataType::Int32)?;
                Enc::Int(match self.rebase() {
                    Rebase::Corrected => days.as_primitive().clone(),
                    Rebase::Exception => {
                        let days = days.as_primitive::<datafusion::arrow::datatypes::Int32Type>();
                        if days.iter().flatten().any(|d| d < crate::spark_rebase::LAST_SWITCH_GREGORIAN_DAY) {
                            return Err(write_ancient_datetime());
                        }
                        days.clone()
                    }
                    Rebase::Legacy => days
                        .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                        .try_unary(|d| crate::spark_rebase::gregorian_to_julian_days(d).map_err(|e| ArrowError::ComputeError(e.to_string())))
                        .map_err(|e| e.to_string())?,
                })
            }
            (DataType::Int64, Avro::Long(None)) => Enc::Long(array.as_primitive().clone(), 1),
            (DataType::Timestamp(_, tz), Avro::Long(logical)) => {
                let (millis, micros) = if tz.is_some() {
                    ("timestamp-millis", "timestamp-micros")
                } else {
                    ("local-timestamp-millis", "local-timestamp-micros")
                };
                // AvroSerializer: a plain long (no logical type) holds millis.
                let divisor = match logical.as_deref() {
                    None => 1000,
                    Some(l) if l == micros => 1,
                    Some(l) if l == millis => 1000,
                    Some(_) => return Err(mismatch()),
                };
                let micros = to(&DataType::Timestamp(TimeUnit::Microsecond, tz.clone()))?;
                let micros = cast(&micros, &DataType::Int64).map_err(|e| e.to_string())?;
                let micros = micros.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                // TIMESTAMP_NTZ is never rebased.
                Enc::Long(match (tz.is_some(), self.rebase()) {
                    (false, _) | (_, Rebase::Corrected) => micros.clone(),
                    (true, Rebase::Exception) => {
                        if micros.iter().flatten().any(|m| m < crate::spark_rebase::LAST_SWITCH_TS_MICROS) {
                            return Err(write_ancient_datetime());
                        }
                        micros.clone()
                    }
                    (true, Rebase::Legacy) => {
                        let zone = self.options.session_time_zone.as_str();
                        micros
                            .try_unary(|m| {
                                crate::spark_rebase::gregorian_to_julian_micros(zone, m)
                                    .map_err(|e| ArrowError::ComputeError(e.to_string()))
                            })
                            .map_err(|e| e.to_string())?
                    }
                }, divisor)
            }
            (DataType::Float32, Avro::Float) => Enc::Float(array.as_primitive().clone()),
            (DataType::Float64, Avro::Double) => Enc::Double(array.as_primitive().clone()),
            (DataType::Decimal128(p, s), Avro::Fixed(size, Some(decimal))) if *decimal == (*p as u32, *s as u32) => {
                Enc::DecimalFixed(array.as_primitive().clone(), *size)
            }
            (DataType::Decimal128(p, s), Avro::Bytes(Some(decimal))) if *decimal == (*p as u32, *s as u32) => {
                Enc::DecimalBytes(array.as_primitive().clone())
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, Avro::String) => {
                Enc::Str(to(&DataType::Utf8)?.as_string::<i32>().clone())
            }
            (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, Avro::Enum(symbols)) => Enc::Enum(
                to(&DataType::Utf8)?.as_string::<i32>().clone(),
                symbols.iter().enumerate().map(|(i, s)| (s.clone(), i as i64)).collect(),
                symbols.iter().map(|s| format!("\"{s}\"")).collect::<Vec<_>>().join(", "),
            ),
            (DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_), Avro::Bytes(None)) => {
                Enc::Bytes(to(&DataType::Binary)?.as_binary::<i32>().clone(), None)
            }
            (DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_), Avro::Fixed(size, None)) => {
                Enc::Bytes(to(&DataType::Binary)?.as_binary::<i32>().clone(), Some(*size))
            }
            (DataType::Interval(IntervalUnit::YearMonth), Avro::Int(None)) if interval.is_some() => {
                Enc::Int(Int32Array::new(array.as_primitive::<datafusion::arrow::datatypes::IntervalYearMonthType>().values().clone(), None))
            }
            (DataType::Interval(IntervalUnit::MonthDayNano), Avro::Int(None)) if interval.as_ref().is_some_and(|i| i.0) => {
                let values = array.as_primitive::<datafusion::arrow::datatypes::IntervalMonthDayNanoType>();
                Enc::Int(values.iter().map(|v| v.map(|v| v.months)).collect())
            }
            (DataType::Interval(IntervalUnit::MonthDayNano), Avro::Long(None)) if interval.as_ref().is_some_and(|i| !i.0) => {
                let values = array.as_primitive::<datafusion::arrow::datatypes::IntervalMonthDayNanoType>();
                Enc::Long(
                    values
                        .iter()
                        .map(|v| v.map(|v| v.days as i64 * 86_400_000_000 + v.nanoseconds.div_euclid(1000)))
                        .collect(),
                    1,
                )
            }
            (DataType::Duration(_), Avro::Long(None)) => {
                let micros = to(&DataType::Duration(TimeUnit::Microsecond))?;
                Enc::Long(cast(&micros, &DataType::Int64).map_err(|e| e.to_string())?.as_primitive().clone(), 1)
            }
            (DataType::List(f) | DataType::LargeList(f), Avro::Array(items)) => {
                let list = to(&DataType::List(f.clone()))?;
                let list = list.as_list::<i32>();
                let values = self.encoder(f, list.values(), items, &format!("{path}.element"))?;
                Enc::Array(list.offsets().clone(), Box::new(values))
            }
            (DataType::Map(entries, _), Avro::Map(values)) => {
                let map = array.as_map();
                let DataType::Struct(kv) = entries.data_type() else { return Err(mismatch()) };
                if !matches!(kv[0].data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
                    return Err(mismatch());
                }
                let keys = cast(map.keys(), &DataType::Utf8).map_err(|e| e.to_string())?;
                let value_encoder = self.encoder(&kv[1], map.values(), values, &format!("{path}.value"))?;
                Enc::Map(map.offsets().clone(), keys.as_string::<i32>().clone(), Box::new(value_encoder))
            }
            (DataType::Struct(fields), Avro::Record(avro_fields)) => {
                let structs = array.as_struct();
                let columns = fields
                    .iter()
                    .zip(structs.columns())
                    .map(|(f, c)| (f.name().as_str(), f.as_ref(), c.clone()))
                    .collect::<Vec<_>>();
                self.record_encoder(&columns, avro_fields, &format!("field '{path}'"))?
            }
            _ => return Err(mismatch()),
        })
    }
}

fn compress(codec: &str, data: &[u8], options: &AvroWriteOptions) -> std::io::Result<Vec<u8>> {
    Ok(match codec {
        "deflate" => {
            let level = if options.deflate_level < 0 { 6 } else { options.deflate_level.min(9) as u32 };
            let mut encoder = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::new(level));
            encoder.write_all(data)?;
            encoder.finish()?
        }
        "snappy" => {
            let mut out = snap::raw::Encoder::new()
                .compress_vec(data)
                .map_err(std::io::Error::other)?;
            out.extend_from_slice(&crc32fast::hash(data).to_be_bytes());
            out
        }
        "bzip2" => {
            let mut encoder = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::best());
            encoder.write_all(data)?;
            encoder.finish()?
        }
        "xz" => liblzma::encode_all(data, options.xz_level)?,
        "zstandard" => zstd::bulk::compress(data, options.zstd_level)?,
        _ => data.to_vec(),
    })
}

fn write_long(value: i64, out: &mut Vec<u8>) {
    let mut n = ((value << 1) ^ (value >> 63)) as u64;
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn write_bytes(value: &[u8], out: &mut Vec<u8>) {
    write_long(value.len() as i64, out);
    out.extend_from_slice(value);
}

/// Value encoders over one batch's arrays.
enum Enc {
    Nothing,
    /// Union branch index alone (an unmatched nullable Avro field).
    Branch(i64),
    Nullable {
        nulls: Option<NullBuffer>,
        null_branch: Option<i64>,
        branch: Option<i64>,
        inner: Box<Enc>,
        path: String,
    },
    Bool(BooleanArray),
    Int(Int32Array),
    /// Values divided (floor) by the second field: micros to millis.
    Long(Int64Array, i64),
    Float(Float32Array),
    Double(Float64Array),
    DecimalFixed(Decimal128Array, usize),
    DecimalBytes(Decimal128Array),
    Str(StringArray),
    Enum(StringArray, HashMap<String, i64>, String),
    Bytes(BinaryArray, Option<usize>),
    Array(OffsetBuffer<i32>, Box<Enc>),
    Map(OffsetBuffer<i32>, StringArray, Box<Enc>),
    Record(Vec<Enc>),
}

impl Enc {
    fn write(&self, row: usize, out: &mut Vec<u8>) -> Result<(), String> {
        match self {
            Enc::Nothing => {}
            Enc::Branch(index) => write_long(*index, out),
            Enc::Nullable { nulls, null_branch, branch, inner, path } => {
                if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                    match null_branch {
                        Some(index) => write_long(*index, out),
                        None => {
                            return Err(format!(
                                "Cannot write null value to non-nullable Avro field '{path}'"
                            ))
                        }
                    }
                } else {
                    if let Some(index) = branch {
                        write_long(*index, out);
                    }
                    inner.write(row, out)?;
                }
            }
            Enc::Bool(values) => out.push(values.value(row) as u8),
            Enc::Int(values) => write_long(values.value(row) as i64, out),
            Enc::Long(values, divisor) => write_long(values.value(row).div_euclid(*divisor), out),
            Enc::Float(values) => out.extend_from_slice(&values.value(row).to_le_bytes()),
            Enc::Double(values) => out.extend_from_slice(&values.value(row).to_le_bytes()),
            Enc::DecimalFixed(values, size) => {
                let bytes = values.value(row).to_be_bytes();
                let (high, low) = bytes.split_at(16 - (*size).min(16));
                let sign = if values.value(row) < 0 { 0xff } else { 0 };
                if high.iter().any(|b| *b != sign) || (low.first().is_some_and(|b| (b & 0x80 != 0) != (sign != 0))) {
                    return Err(format!("Cannot encode decimal into FIXED({size})"));
                }
                if *size > 16 {
                    out.extend(std::iter::repeat_n(sign, size - 16));
                }
                out.extend_from_slice(low);
            }
            Enc::DecimalBytes(values) => {
                let value = values.value(row);
                let bytes = value.to_be_bytes();
                // BigInteger.toByteArray: the shortest two's complement.
                let mut start = 0;
                while start < 15 {
                    let (b, next) = (bytes[start], bytes[start + 1]);
                    if (b == 0 && next & 0x80 == 0) || (b == 0xff && next & 0x80 != 0) {
                        start += 1;
                    } else {
                        break;
                    }
                }
                write_bytes(&bytes[start..], out);
            }
            Enc::Str(values) => write_bytes(values.value(row).as_bytes(), out),
            Enc::Enum(values, symbols, listed) => {
                let value = values.value(row);
                match symbols.get(value) {
                    Some(index) => write_long(*index, out),
                    None => {
                        return Err(format!(
                            "Cannot write \"{value}\" since it's not defined in enum {listed}"
                        ))
                    }
                }
            }
            Enc::Bytes(values, fixed) => {
                let value = values.value(row);
                match fixed {
                    None => write_bytes(value, out),
                    Some(size) if *size == value.len() => out.extend_from_slice(value),
                    Some(size) => {
                        return Err(format!(
                            "Cannot write {} bytes of binary data into FIXED Type with size of {size} bytes",
                            value.len()
                        ))
                    }
                }
            }
            Enc::Array(offsets, items) => {
                let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
                if end > start {
                    write_long((end - start) as i64, out);
                    for index in start..end {
                        items.write(index, out)?;
                    }
                }
                write_long(0, out);
            }
            Enc::Map(offsets, keys, values) => {
                let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
                if end > start {
                    write_long((end - start) as i64, out);
                    for index in start..end {
                        write_bytes(keys.value(index).as_bytes(), out);
                        values.write(index, out)?;
                    }
                }
                write_long(0, out);
            }
            Enc::Record(fields) => {
                for field in fields {
                    field.write(row, out)?;
                }
            }
        }
        Ok(())
    }
}

// ------------------------------------------------------------ reading

/// Top-level columns of an Avro file Spark wrote with
/// `spark.sql.catalyst.type` interval props: (column, qualifier such as
/// `day to second`). Reads the header of the first `.avro` file only.
pub fn catalyst_intervals(path: &str) -> Vec<(String, String)> {
    fn first_file(path: &std::path::Path, depth: usize) -> Option<std::path::PathBuf> {
        if path.is_file() {
            return Some(path.to_path_buf());
        }
        let mut entries = std::fs::read_dir(path).ok()?.flatten().map(|e| e.path()).collect::<Vec<_>>();
        entries.sort();
        entries.iter().filter(|p| p.is_file()).find(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name.ends_with(".avro") && !name.starts_with('.') && !name.starts_with('_')
        }).cloned().or_else(|| {
            (depth < 8).then(|| entries.iter().filter(|p| p.is_dir()).find_map(|p| first_file(p, depth + 1))).flatten()
        })
    }
    let local = path.strip_prefix("file://").unwrap_or(path);
    let Some(file) = first_file(std::path::Path::new(local), 0) else { return Vec::new() };
    let Ok(mut reader) = std::fs::File::open(file) else { return Vec::new() };
    let mut head = vec![0u8; 1 << 20];
    let mut len = 0;
    while len < head.len() {
        match std::io::Read::read(&mut reader, &mut head[len..]) {
            Ok(0) | Err(_) => break,
            Ok(n) => len += n,
        }
    }
    header_schema(&head[..len])
        .and_then(|json| serde_json::from_str::<Value>(&json).ok())
        .map(|schema| {
            schema
                .get("fields")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|field| {
                    let name = field.get("name")?.as_str()?;
                    let ty = match field.get("type")? {
                        Value::Array(types) => types.iter().find(|t| t.is_object())?,
                        other => other,
                    };
                    let kind = ty.get("spark.sql.catalyst.type")?.as_str()?;
                    Some((name.to_string(), kind.strip_prefix("interval ")?.to_string()))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn header_schema(bytes: &[u8]) -> Option<String> {
    header_metadata(bytes)?.remove("avro.schema").and_then(|schema| String::from_utf8(schema).ok())
}

/// The metadata map of an Avro object container file's header.
pub(crate) fn header_metadata(bytes: &[u8]) -> Option<HashMap<String, Vec<u8>>> {
    fn long(bytes: &[u8], pos: &mut usize) -> Option<i64> {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *bytes.get(*pos)?;
            *pos += 1;
            value |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
        Some((value >> 1) as i64 ^ -((value & 1) as i64))
    }
    if bytes.get(..4)? != b"Obj\x01" {
        return None;
    }
    let mut pos = 4;
    let mut meta = HashMap::new();
    loop {
        let mut count = long(bytes, &mut pos)?;
        if count == 0 {
            return Some(meta);
        }
        if count < 0 {
            long(bytes, &mut pos)?;
            count = count.checked_neg()?;
        }
        for _ in 0..count {
            let key_len = usize::try_from(long(bytes, &mut pos)?).ok()?;
            let key = bytes.get(pos..pos.checked_add(key_len)?)?.to_vec();
            pos += key_len;
            let value_len = usize::try_from(long(bytes, &mut pos)?).ok()?;
            let value = bytes.get(pos..pos.checked_add(value_len)?)?.to_vec();
            pos += value_len;
            meta.insert(String::from_utf8_lossy(&key).into_owned(), value);
        }
    }
}

/// `spark_avro_interval(column)`: an Avro int (months) or long
/// (microseconds) column Spark wrote for an ANSI interval, as the engine's
/// interval with its `spark.interval.type` qualifier.
pub fn interval_udf(qualifier: &str) -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::ScalarUDF::new_from_impl(AvroInterval {
        name: format!("spark_avro_interval_{}", qualifier.replace(' ', "_")),
        qualifier: qualifier.to_string(),
        signature: datafusion::logical_expr::Signature::any(1, datafusion::logical_expr::Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AvroInterval {
    name: String,
    qualifier: String,
    signature: datafusion::logical_expr::Signature,
}

impl datafusion::logical_expr::ScalarUDFImpl for AvroInterval {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Interval(IntervalUnit::MonthDayNano))
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::error::Result<std::sync::Arc<Field>> {
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(std::sync::Arc::new(
            Field::new(&self.name, DataType::Interval(IntervalUnit::MonthDayNano), nullable).with_metadata(
                [(INTERVAL_TYPE.to_owned(), self.qualifier.clone())].into_iter().collect::<HashMap<_, _>>(),
            ),
        ))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::datatypes::{IntervalMonthDayNano, IntervalMonthDayNanoType};
        let array = args.args[0].to_array(args.number_rows)?;
        let values = cast(&array, &DataType::Int64)?;
        let year_month = self.qualifier.starts_with("year") || self.qualifier == "month";
        let out: datafusion::arrow::array::PrimitiveArray<IntervalMonthDayNanoType> = values
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .iter()
            .map(|v| {
                v.map(|v| {
                    if year_month {
                        IntervalMonthDayNano::new(v as i32, 0, 0)
                    } else {
                        IntervalMonthDayNano::new(0, 0, v.saturating_mul(1000))
                    }
                })
            })
            .collect();
        Ok(datafusion::logical_expr::ColumnarValue::Array(std::sync::Arc::new(out)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use std::sync::Arc;

    #[test]
    fn spark_schema_and_rows() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("d", DataType::Decimal128(10, 2), true),
        ]);
        let writer = AvroWriter::new(&schema, AvroWriteOptions { codec: "uncompressed".into(), ..Default::default() }).unwrap();
        assert_eq!(
            writer.json,
            r#"{"type":"record","name":"topLevelRecord","fields":[{"name":"id","type":"long"},{"name":"d","type":[{"type":"fixed","name":"fixed","namespace":"topLevelRecord.d","size":5,"logicalType":"decimal","precision":10,"scale":2},"null"]}]}"#
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![1, -1])),
                Arc::new(Decimal128Array::from(vec![Some(-150), None]).with_precision_and_scale(10, 2).unwrap()),
            ],
        )
        .unwrap();
        let file = writer.encode_file(&schema, &[batch]).unwrap();
        // id=1 -> 02, d branch 0 + ff ff ff ff 6a; id=-1 -> 01, d null branch 1 -> 02.
        let tail = &file[file.len() - 16 - 9..file.len() - 16];
        assert_eq!(tail, &[0x02, 0x00, 0xff, 0xff, 0xff, 0xff, 0x6a, 0x01, 0x02][..]);
        assert!(AvroWriter::new(&schema, AvroWriteOptions { codec: "lz4".into(), ..Default::default() }).is_err());
    }

    #[test]
    fn user_schema_is_normalized() {
        let schema = Schema::new(vec![Field::new("st", DataType::Utf8, true)]);
        let options = AvroWriteOptions {
            avro_schema: Some(r#"{ "name": "U", "type": "record", "fields": [ {"type": ["null","string"], "name": "st", "default": null} ] }"#.into()),
            ..Default::default()
        };
        let writer = AvroWriter::new(&schema, options).unwrap();
        assert_eq!(writer.json, r#"{"type":"record","name":"U","fields":[{"name":"st","type":["null","string"],"default":null}]}"#);
    }
}
