//! Spark's JSON data source for local files: JSON Lines (or one document
//! per file with `multiLine`), Spark's schema inference (sorted fields,
//! bigint/decimal/double/string widening), corrupt records per `mode`, and
//! partition columns from `col=value` directories.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::Value;

use crate::file_selection::{self, SelectedFile};
use crate::xml_source::decode_rows;

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Permissive,
    DropMalformed,
    FailFast,
}

pub(crate) struct JsonOptions {
    mode: Mode,
    corrupt_column: String,
    multi_line: bool,
    primitives_as_string: bool,
    prefers_decimal: bool,
    drop_all_null: bool,
    /// `spark.sql.caseSensitive`: off, names differing only in case across
    /// records are one field.
    pub(crate) case_sensitive: bool,
}

fn flag(options: &HashMap<String, &str>, key: &str) -> Result<bool, String> {
    match options.get(key).map(|v| v.to_ascii_lowercase()) {
        None => Ok(false),
        Some(v) if v == "true" => Ok(true),
        Some(v) if v == "false" => Ok(false),
        Some(v) => Err(format!("{key} flag can be true or false, got {v:?}")),
    }
}

impl JsonOptions {
    /// Options with lowercase keys. Options this reader does not use are
    /// left to the caller to accept or refuse.
    pub(crate) const KEYS: &'static [&'static str] = &[
        "mode",
        "columnnameofcorruptrecord",
        "multiline",
        "primitivesasstring",
        "prefersdecimal",
        "dropfieldifallnull",
        "inferschema",
    ];

    pub(crate) fn parse(options: &HashMap<String, &str>) -> Result<Self, String> {
        let mode = match options
            .get("mode")
            .map(|v| v.to_ascii_uppercase())
            .as_deref()
        {
            None | Some("PERMISSIVE") => Mode::Permissive,
            Some("DROPMALFORMED") => Mode::DropMalformed,
            Some("FAILFAST") => Mode::FailFast,
            // Spark falls back to PERMISSIVE for unknown modes.
            Some(_) => Mode::Permissive,
        };
        Ok(Self {
            mode,
            corrupt_column: options
                .get("columnnameofcorruptrecord")
                .map_or("_corrupt_record".into(), |v| v.to_string()),
            multi_line: flag(options, "multiline")?,
            primitives_as_string: flag(options, "primitivesasstring")?,
            prefers_decimal: flag(options, "prefersdecimal")?,
            drop_all_null: flag(options, "dropfieldifallnull")?,
            case_sensitive: false,
        })
    }
}

/// One input record: its parsed object, or the raw text when malformed.
enum Record {
    Row(serde_json::Map<String, Value>),
    Corrupt(String),
}

fn records(text: &str, multi_line: bool) -> Vec<Record> {
    let mut out = Vec::new();
    let mut push = |raw: &str| match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(row)) => out.push(Record::Row(row)),
        Ok(Value::Array(items)) if items.iter().all(Value::is_object) => {
            for item in items {
                if let Value::Object(row) = item {
                    out.push(Record::Row(row));
                }
            }
        }
        _ => out.push(Record::Corrupt(raw.to_string())),
    };
    if multi_line {
        if !text.trim().is_empty() {
            push(text);
        }
    } else {
        for line in text.lines() {
            let line = line.trim_end_matches('\r');
            if !line.trim().is_empty() {
                push(line);
            }
        }
    }
    out
}

/// Inferred type before it becomes an Arrow type.
#[derive(Clone, PartialEq)]
enum T {
    Null,
    Bool,
    Long,
    Decimal(u8, i8),
    Double,
    Str,
    Arr(Box<T>),
    Obj(BTreeMap<String, T>),
}

fn infer_number(text: &str, options: &JsonOptions) -> T {
    let integral = !text.contains(['.', 'e', 'E']);
    if integral {
        if text.parse::<i64>().is_ok() {
            return T::Long;
        }
        let digits = text.trim_start_matches('-').len();
        return if digits <= 38 {
            T::Decimal(digits as u8, 0)
        } else {
            T::Double
        };
    }
    if options.prefers_decimal && !text.contains(['e', 'E']) {
        let unsigned = text.trim_start_matches('-');
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let significant = format!("{whole}{fraction}");
        let precision = significant.trim_start_matches('0').len().max(1);
        let scale = fraction.len();
        if precision.max(scale) <= 38 {
            return T::Decimal(precision.max(scale) as u8, scale as i8);
        }
    }
    T::Double
}

fn infer_object(fields: &serde_json::Map<String, Value>, options: &JsonOptions) -> T {
    T::Obj(
        fields
            .iter()
            .map(|(key, value)| (key.clone(), infer(value, options)))
            .collect(),
    )
}

fn infer(value: &Value, options: &JsonOptions) -> T {
    match value {
        Value::Null => T::Null,
        Value::Bool(_) if options.primitives_as_string => T::Str,
        Value::Bool(_) => T::Bool,
        Value::Number(_) if options.primitives_as_string => T::Str,
        Value::Number(number) => infer_number(&number.to_string(), options),
        Value::String(_) => T::Str,
        Value::Array(items) => T::Arr(Box::new(
            items
                .iter()
                .map(|item| infer(item, options))
                .fold(T::Null, merge),
        )),
        Value::Object(fields) => infer_object(fields, options),
    }
}

/// Types the fast arrow-json decode reads as Spark does.
fn plain(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null
        | DataType::Boolean
        | DataType::Int64
        | DataType::Float64
        | DataType::Utf8 => true,
        DataType::List(field) => plain(field.data_type()),
        DataType::Struct(fields) => fields.iter().all(|f| plain(f.data_type())),
        _ => false,
    }
}

/// [`infer`] straight from JSON text, without building a `Value`.
/// The second field receives a key repeated in one object (ignoring case),
/// which Spark's inference refuses.
struct InferSeed<'a>(&'a JsonOptions, &'a std::cell::Cell<Option<String>>);

impl<'de> serde::de::DeserializeSeed<'de> for InferSeed<'_> {
    type Value = T;
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<T, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for InferSeed<'_> {
    type Value = T;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("JSON")
    }
    fn visit_unit<E>(self) -> Result<T, E> {
        Ok(T::Null)
    }
    fn visit_bool<E>(self, _: bool) -> Result<T, E> {
        Ok(if self.0.primitives_as_string { T::Str } else { T::Bool })
    }
    fn visit_i64<E>(self, _: i64) -> Result<T, E> {
        Ok(if self.0.primitives_as_string { T::Str } else { T::Long })
    }
    fn visit_u64<E>(self, value: u64) -> Result<T, E> {
        Ok(match self.0.primitives_as_string {
            true => T::Str,
            false => infer_number(&value.to_string(), self.0),
        })
    }
    fn visit_f64<E>(self, value: f64) -> Result<T, E> {
        // As `Value::Number(n).to_string()` spells it.
        Ok(match (self.0.primitives_as_string, serde_json::Number::from_f64(value)) {
            (true, _) => T::Str,
            (false, Some(number)) => infer_number(&number.to_string(), self.0),
            (false, None) => T::Null,
        })
    }
    fn visit_str<E>(self, _: &str) -> Result<T, E> {
        Ok(T::Str)
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<T, A::Error> {
        let mut item = T::Null;
        while let Some(next) = seq.next_element_seed(InferSeed(self.0, self.1))? {
            item = merge(item, next);
        }
        Ok(T::Arr(Box::new(item)))
    }
    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<T, A::Error> {
        let mut fields = BTreeMap::new();
        let mut repeated = None;
        while let Some(key) = map.next_key::<String>()? {
            if fields.is_empty() && key == "$serde_json::private::Number" {
                let text: String = map.next_value()?;
                return Ok(match self.0.primitives_as_string {
                    true => T::Str,
                    false => infer_number(&text, self.0),
                });
            }
            // A repeated key keeps its last value, as `Value` does.
            if repeated.is_none() && fields.contains_key(&key) {
                repeated = Some(key.to_lowercase());
            }
            fields.insert(key, map.next_value_seed(InferSeed(self.0, self.1))?);
        }
        if repeated.is_none() && fields.keys().any(|k| k.chars().any(char::is_uppercase)) {
            let mut lowered: Vec<String> = fields.keys().map(|k| k.to_lowercase()).collect();
            lowered.sort();
            repeated = lowered.windows(2).find(|w| w[0] == w[1]).map(|w| w[0].clone());
        }
        if let Some(name) = repeated {
            // The first one found wins.
            let first = self.1.take().unwrap_or(name);
            self.1.set(Some(first));
        }
        Ok(T::Obj(fields))
    }
}

/// Inferred type of JSON Lines `text` and whether a line was corrupt (not
/// one object, or one array of objects).
fn infer_lines(text: &str, options: &JsonOptions) -> (T, bool, Option<String>) {
    use serde::de::DeserializeSeed;
    let mut inferred = T::Obj(BTreeMap::new());
    let mut corrupt = false;
    let repeated = std::cell::Cell::new(None);
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        let trimmed = line.trim_start();
        if trimmed.is_empty() {
            continue;
        }
        if !trimmed.starts_with('{') {
            // Arrays and the rest: the record path decides.
            for record in records(line, false) {
                match record {
                    Record::Row(row) => inferred = merge_records(inferred, infer_object(&row, options), options),
                    Record::Corrupt(_) => corrupt = true,
                }
            }
            continue;
        }
        let mut deserializer = serde_json::Deserializer::from_str(line);
        match InferSeed(options, &repeated)
            .deserialize(&mut deserializer)
            .and_then(|t| deserializer.end().map(|()| t))
        {
            Ok(t @ T::Obj(_)) => inferred = merge_records(inferred, t, options),
            _ => corrupt = true,
        }
    }
    (inferred, corrupt, repeated.take())
}

/// Whether arrow-json decodes values of inferred type `t` into `data_type`
/// as Spark converts them (else the record path applies Spark's rules).
fn fits(t: &T, data_type: &DataType) -> bool {
    match (t, data_type) {
        (T::Null, _) => true,
        (T::Str, DataType::Utf8) | (T::Bool, DataType::Boolean) | (T::Long, DataType::Int64) => {
            true
        }
        (T::Long | T::Double, DataType::Float64) => true,
        (T::Arr(item), DataType::List(field)) => fits(item, field.data_type()),
        (T::Obj(fields), DataType::Struct(targets)) => fields.iter().all(|(name, t)| {
            // Fields outside the schema are skipped by both.
            targets.iter().find(|f| f.name() == name).is_none_or(|f| fits(t, f.data_type()))
        }),
        _ => false,
    }
}

fn widen(a: (u8, i8), b: (u8, i8)) -> T {
    let scale = a.1.max(b.1);
    let integral = (a.0 as i16 - a.1 as i16).max(b.0 as i16 - b.1 as i16);
    let precision = (integral + scale as i16).min(38);
    T::Decimal(precision as u8, scale)
}

fn merge(a: T, b: T) -> T {
    match (a, b) {
        (a, b) if a == b => a,
        (T::Null, other) | (other, T::Null) => other,
        (T::Long, T::Double) | (T::Double, T::Long) => T::Double,
        (T::Decimal(..), T::Double) | (T::Double, T::Decimal(..)) => T::Double,
        (T::Long, T::Decimal(p, s)) | (T::Decimal(p, s), T::Long) => widen((20, 0), (p, s)),
        (T::Decimal(p1, s1), T::Decimal(p2, s2)) => widen((p1, s1), (p2, s2)),
        (T::Arr(a), T::Arr(b)) => T::Arr(Box::new(merge(*a, *b))),
        (T::Obj(mut a), T::Obj(b)) => {
            for (key, value) in b {
                let merged = match a.remove(&key) {
                    Some(existing) => merge(existing, value),
                    None => value,
                };
                a.insert(key, merged);
            }
            T::Obj(a)
        }
        _ => T::Str,
    }
}

/// The types of two records merged; case-insensitively (Spark's default)
/// a name spelled otherwise joins the field seen first when the types
/// combine without falling back to string, else both stay and
/// [`case_duplicate`] fails the read.
fn merge_records(a: T, b: T, options: &JsonOptions) -> T {
    if options.case_sensitive {
        return merge(a, b);
    }
    fn tight(a: &T, b: &T) -> Option<T> {
        Some(match (a, b) {
            (a, b) if a == b => a.clone(),
            (T::Null, other) | (other, T::Null) => other.clone(),
            (T::Long | T::Double | T::Decimal(..), T::Long | T::Double | T::Decimal(..)) => {
                merge(a.clone(), b.clone())
            }
            (T::Arr(a), T::Arr(b)) => T::Arr(Box::new(tight(a, b)?)),
            (T::Obj(a), T::Obj(b)) if a.len() == b.len() => {
                let mut merged = a.clone();
                for (key, value) in b {
                    let (name, existing) = a.iter().find(|(name, _)| name.eq_ignore_ascii_case(key))?;
                    merged.insert(name.clone(), tight(existing, value)?);
                }
                T::Obj(merged)
            }
            _ => return None,
        })
    }
    fn fold(a: T, b: T) -> T {
        match (a, b) {
            (T::Obj(mut a), T::Obj(b)) => {
                for (key, value) in b {
                    if let Some(existing) = a.remove(&key) {
                        a.insert(key, fold(existing, value));
                        continue;
                    }
                    let other = a.keys().find(|name| name.eq_ignore_ascii_case(&key)).cloned();
                    match other.and_then(|name| tight(&a[&name], &value).map(|t| (name, t))) {
                        Some((name, t)) => {
                            a.insert(name, t);
                        }
                        None => {
                            a.insert(key, value);
                        }
                    }
                }
                T::Obj(a)
            }
            (T::Arr(a), T::Arr(b)) => T::Arr(Box::new(fold(*a, *b))),
            (a, b) => merge(a, b),
        }
    }
    fold(a, b)
}

/// A field name (lower-case) kept twice in `t` only by its case.
fn case_duplicate(t: &T) -> Option<String> {
    match t {
        T::Obj(fields) => {
            let mut seen = std::collections::HashSet::new();
            fields
                .keys()
                .find_map(|name| (!seen.insert(name.to_lowercase())).then(|| name.to_lowercase()))
                .or_else(|| fields.values().find_map(case_duplicate))
        }
        T::Arr(item) => case_duplicate(item),
        _ => None,
    }
}

/// `None` when `dropFieldIfAllNull` removes the field.
fn arrow_type(t: &T, drop_all_null: bool) -> Option<DataType> {
    Some(match t {
        T::Null if drop_all_null => return None,
        T::Null | T::Str => DataType::Utf8,
        T::Bool => DataType::Boolean,
        T::Long => DataType::Int64,
        T::Decimal(p, s) => DataType::Decimal128(*p, *s),
        T::Double => DataType::Float64,
        T::Arr(item) => DataType::List(Arc::new(Field::new(
            "element",
            arrow_type(item, drop_all_null)?,
            true,
        ))),
        T::Obj(fields) => {
            let fields = fields
                .iter()
                .filter_map(|(name, t)| {
                    arrow_type(t, drop_all_null).map(|dt| Field::new(name, dt, true))
                })
                .collect::<Vec<_>>();
            if fields.is_empty() && drop_all_null {
                return None;
            }
            DataType::Struct(fields.into())
        }
    })
}

/// `value` shaped for `data_type`, or `Err` when Spark fails the field.
fn conform(value: &Value, data_type: &DataType) -> Result<Value, ()> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(match value {
            Value::String(text) => Value::String(text.clone()),
            other => Value::String(other.to_string()),
        }),
        DataType::Boolean => value.is_boolean().then(|| value.clone()).ok_or(()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            let number = value.as_i64().ok_or(())?;
            let (min, max) = match data_type {
                DataType::Int8 => (i8::MIN as i64, i8::MAX as i64),
                DataType::Int16 => (i16::MIN as i64, i16::MAX as i64),
                DataType::Int32 => (i32::MIN as i64, i32::MAX as i64),
                _ => (i64::MIN, i64::MAX),
            };
            (min..=max)
                .contains(&number)
                .then(|| value.clone())
                .ok_or(())
        }
        DataType::Float32 | DataType::Float64 | DataType::Decimal128(..) => {
            value.is_number().then(|| value.clone()).ok_or(())
        }
        DataType::Date32 | DataType::Timestamp(..) => {
            value.is_string().then(|| value.clone()).ok_or(())
        }
        DataType::List(field) | DataType::LargeList(field) => match value {
            Value::Array(items) => items
                .iter()
                .map(|item| conform(item, field.data_type()))
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            _ => Err(()),
        },
        DataType::Struct(fields) => match value {
            Value::Object(object) => conform_object(object, fields).0.map(Value::Object),
            _ => Err(()),
        },
        DataType::Map(entries, _) => match (value, entries.data_type()) {
            (Value::Object(object), DataType::Struct(kv)) => object
                .iter()
                .map(|(k, v)| Ok((k.clone(), conform(v, kv[1].data_type())?)))
                .collect::<Result<serde_json::Map<_, _>, _>>()
                .map(Value::Object),
            _ => Err(()),
        },
        _ => Ok(value.clone()),
    }
}

/// The struct for `fields`: fields that fail become null (Spark's partial
/// results); the flag says whether any failed.
fn conform_object(
    object: &serde_json::Map<String, Value>,
    fields: &datafusion::arrow::datatypes::Fields,
) -> (Result<serde_json::Map<String, Value>, ()>, bool) {
    let mut out = serde_json::Map::new();
    let mut failed = false;
    for field in fields {
        let value = object.get(field.name()).unwrap_or(&Value::Null);
        let value = conform(value, field.data_type()).unwrap_or_else(|()| {
            failed = true;
            Value::Null
        });
        out.insert(field.name().clone(), value);
    }
    (Ok(out), failed)
}

fn malformed_inference_error() -> String {
    "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: _corrupt_record.\nParse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.  SQLSTATE: 22023".into()
}

/// Read `files` into one batch. `time_zone` reads zone-less timestamps.
pub(crate) fn read_json(
    files: &[SelectedFile],
    options: &JsonOptions,
    schema: Option<SchemaRef>,
    time_zone: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    if files.is_empty() {
        if let Some(schema) = schema {
            return Ok((schema, Vec::new()));
        }
        return Err(
            "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for JSON. It must be specified manually. SQLSTATE: 42KD9"
                .into(),
        );
    }
    let mut partition_columns: Vec<String> = Vec::new();
    for file in files {
        for (key, _) in &file.partitions {
            if !partition_columns.contains(key) {
                partition_columns.push(key.clone());
            }
        }
    }
    // Files are read, parsed and (without a schema) inferred in parallel;
    // rows keep file order.
    let infer_types = schema.is_none()
        || (!options.multi_line
            && schema.as_ref().is_some_and(|schema| {
                schema.fields().iter().all(|f| plain(f.data_type()))
                    && !schema.fields().iter().any(|f| f.name() == &options.corrupt_column)
            }));
    // Per task: its text, inferred type and whether it held corrupt records
    // (records are parsed again only when the fast decode below refuses).
    let read_file = |&(file_index, (start, end)): &(usize, (u64, u64))| -> Result<(String, T, bool, Option<String>), String> {
        use std::io::{Read, Seek, SeekFrom};
        let path = &files[file_index].path;
        let mut file = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
        file.seek(SeekFrom::Start(start)).map_err(|e| format!("{path}: {e}"))?;
        let mut text = String::with_capacity((end - start) as usize);
        file.take(end - start)
            .read_to_string(&mut text)
            .map_err(|e| format!("{path}: {e}"))?;
        if !infer_types {
            return Ok((text, T::Obj(BTreeMap::new()), false, None));
        }
        if !options.multi_line {
            let (inferred, any_corrupt, repeated) = infer_lines(&text, options);
            return Ok((text, inferred, any_corrupt, repeated));
        }
        let records = records(&text, options.multi_line);
        let any_corrupt = records.iter().any(|r| matches!(r, Record::Corrupt(_)));
        let inferred = records
            .iter()
            .filter_map(|r| match r {
                Record::Row(row) => Some(infer_object(row, options)),
                Record::Corrupt(_) => None,
            })
            .fold(T::Obj(BTreeMap::new()), merge);
        Ok((text, inferred, any_corrupt, None))
    };
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    // Text per (file, range) task, in order.
    let mut rows: Vec<(usize, String)> = Vec::new();
    let mut any_corrupt = false;
    let mut first_repeated = None;
    let mut file_types = T::Obj(BTreeMap::new());
    let mut tasks: Vec<(usize, (u64, u64))> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        for range in crate::csv_source::line_ranges(&file.path, !options.multi_line)? {
            tasks.push((index, range));
        }
    }
    for chunk in tasks.chunks(threads) {
        let results = std::thread::scope(|scope| {
            let handles = chunk
                .iter()
                .map(|task| scope.spawn(move || read_file(task)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| Err("JSON reader thread panicked".into())))
                .collect::<Vec<_>>()
        });
        for (result, &(index, _)) in results.into_iter().zip(chunk) {
            let (text, inferred, corrupt, repeated) = result?;
            first_repeated = first_repeated.or(repeated);
            rows.push((index, text));
            any_corrupt |= corrupt;
            file_types = merge_records(file_types, inferred, options);
        }
    }
    let user_schema = schema.is_some();
    let data_schema: SchemaRef = match schema.as_ref() {
        Some(schema) => Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .filter(|f| !partition_columns.contains(f.name()))
                .cloned()
                .collect::<Vec<_>>(),
        )),
        None => {
            if any_corrupt && options.mode == Mode::FailFast {
                return Err(malformed_inference_error());
            }
            // A key repeated in one object (ignoring case), or across
            // records with types that do not combine.
            let first_repeated = first_repeated
                .or_else(|| (!options.case_sensitive).then(|| case_duplicate(&file_types)).flatten());
            if let Some(name) = first_repeated {
                return Err(format!(
                    "[COLUMN_ALREADY_EXISTS] The column `{name}` already exists. Choose another name or rename the existing column. SQLSTATE: 42711"
                ));
            }
            let mut inferred = file_types.clone();
            if any_corrupt && options.mode == Mode::Permissive {
                if let T::Obj(fields) = &mut inferred {
                    fields.insert(options.corrupt_column.clone(), T::Str);
                }
            }
            let fields = match arrow_type(&inferred, options.drop_all_null) {
                Some(DataType::Struct(fields)) => fields,
                _ => Default::default(),
            };
            Arc::new(Schema::new(fields))
        }
    };
    let corrupt_index = data_schema
        .fields()
        .iter()
        .position(|f| f.name() == &options.corrupt_column);
    let value_fields: datafusion::arrow::datatypes::Fields = data_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(i, _)| Some(*i) != corrupt_index)
        .map(|(_, f)| f.clone())
        .collect();
    // Fast path: arrow-json decodes the text straight into an inferred
    // schema of plain types. Inference makes every value fit its field (a
    // mix widens or becomes a string, which arrow-json refuses), so any
    // refusal (corrupt line, number in a string field) falls back to the
    // record-by-record path with Spark's conversion rules.
    // A user schema takes it too when every value inferred fits its field.
    let fast = !options.multi_line
        && corrupt_index.is_none()
        && data_schema.fields().iter().all(|f| plain(f.data_type()))
        && (!user_schema
            || (infer_types
                && !any_corrupt
                && fits(&file_types, &DataType::Struct(data_schema.fields().clone()))));
    // Conform and decode each task's records in parallel, keeping order.
    let convert = |file: usize, text: &str| -> Result<Option<RecordBatch>, String> {
        if fast {
            let rows = text.bytes().filter(|&b| b == b'\n').count() + 1;
            if let Ok(data) = crate::xml_source::decode_lines(text.as_bytes(), rows, &data_schema, time_zone) {
                if data.num_rows() == 0 {
                    return Ok(None);
                }
                let row_files = vec![file; data.num_rows()];
                return Ok(Some(append_partitions(files, schema.as_ref(), data, &row_files)?.1));
            }
        }
        let records = records(text, options.multi_line);
        let records = records.as_slice();
        let mut json_rows = Vec::with_capacity(records.len());
        for record in records {
            let (mut object, raw) = match record {
                Record::Row(row) => {
                    let (object, failed) = conform_object(row, &value_fields);
                    let object = object.unwrap_or_default();
                    let raw = failed.then(|| Value::Object(row.clone()).to_string());
                    (object, raw)
                }
                Record::Corrupt(raw) => (serde_json::Map::new(), Some(raw.clone())),
            };
            if let Some(raw) = raw {
                match options.mode {
                    Mode::DropMalformed => continue,
                    Mode::FailFast if user_schema => {
                        return Err(format!(
                            "[FAILED_READ_FILE.NO_HINT] Encountered error while reading file file://{}.  SQLSTATE: KD001",
                            files[file].path
                        ));
                    }
                    Mode::FailFast => return Err(malformed_inference_error()),
                    Mode::Permissive => {
                        if corrupt_index.is_some() {
                            object.insert(options.corrupt_column.clone(), Value::String(raw));
                        }
                    }
                }
            }
            json_rows.push(Value::Object(object));
        }
        if json_rows.is_empty() {
            return Ok(None);
        }
        let data = decode_rows(&json_rows, &data_schema, time_zone)?;
        let row_files = vec![file; json_rows.len()];
        Ok(Some(append_partitions(files, schema.as_ref(), data, &row_files)?.1))
    };
    let mut batches = Vec::new();
    for chunk in rows.chunks(threads) {
        let results = std::thread::scope(|scope| {
            let handles = chunk
                .iter()
                .map(|(file, text)| scope.spawn(move || convert(*file, text)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| Err("JSON reader thread panicked".into())))
                .collect::<Vec<_>>()
        });
        for result in results {
            batches.extend(result?);
        }
    }
    let empty = decode_rows(&[], &data_schema, time_zone)?;
    let (output_schema, empty) = append_partitions(files, schema.as_ref(), empty, &[])?;
    if batches.is_empty() {
        batches.push(empty);
    }
    Ok((output_schema, batches))
}

/// `data` plus the partition columns of each row's file (`row_files`),
/// typed by the user schema or Spark's partition inference.
pub(crate) fn append_partitions(
    files: &[SelectedFile],
    schema: Option<&SchemaRef>,
    data: RecordBatch,
    row_files: &[usize],
) -> Result<(SchemaRef, RecordBatch), String> {
    let mut partition_columns: Vec<String> = Vec::new();
    for file in files {
        for (key, _) in &file.partitions {
            if !partition_columns.contains(key) {
                partition_columns.push(key.clone());
            }
        }
    }
    if partition_columns.is_empty() {
        return Ok((data.schema(), data));
    }
    let mut fields = data.schema().fields().iter().cloned().collect::<Vec<_>>();
    let mut columns = data.columns().to_vec();
    for column in &partition_columns {
        let data_type = schema
            .and_then(|s| s.field_with_name(column).ok())
            .map(|f| f.data_type().clone())
            .unwrap_or_else(|| file_selection::partition_type(files, column));
        let text: StringArray = row_files
            .iter()
            .map(|&file| {
                files[file]
                    .partitions
                    .iter()
                    .find(|(key, _)| key == column)
                    .and_then(|(_, value)| value.clone())
            })
            .collect();
        let array: ArrayRef =
            datafusion::arrow::compute::cast(&text, &data_type).map_err(|e| e.to_string())?;
        fields.push(Arc::new(Field::new(column, data_type, true)));
        columns.push(array);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).map_err(|e| e.to_string())?;
    Ok((schema, batch))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_lines_like_the_value_path() {
        let text = "{\"a\":1,\"b\":1.50,\"c\":[1,2.5],\"d\":{\"e\":null}}\n\n[{\"a\":2}]\nnope\n{\"x\":1,\"X\":2}\n";
        let options = options(&[]);
        let (inferred, corrupt, repeated) = infer_lines(text, &options);
        let by_value = records(text, false)
            .iter()
            .filter_map(|r| match r {
                Record::Row(row) => Some(infer_object(row, &options)),
                Record::Corrupt(_) => None,
            })
            .fold(T::Obj(BTreeMap::new()), |a, b| merge_records(a, b, &options));
        assert!(inferred == by_value);
        assert!(corrupt);
        assert_eq!(repeated.as_deref(), Some("x"));
        assert!(fits(&inferred, &arrow_type(&inferred, false).unwrap()));
    }

    #[test]
    fn merges_names_differing_in_case_like_spark() {
        let options = options(&[]);
        let infer = |text: &str| infer_lines(text, &options).0;
        // The name seen first wins when the types combine tightly.
        let T::Obj(fields) = infer("{\"Ab\":1}\n{\"aB\":2.5}\n") else { panic!() };
        assert_eq!(fields.keys().collect::<Vec<_>>(), ["Ab"]);
        assert!(fields["Ab"] == T::Double);
        // A string or a different struct keeps both: the read fails.
        assert_eq!(case_duplicate(&infer("{\"a\":1}\n{\"A\":\"s\"}\n")).as_deref(), Some("a"));
        assert_eq!(case_duplicate(&infer("{\"b\":{\"x\":1}}\n{\"B\":{\"y\":1}}\n")).as_deref(), Some("b"));
    }

    fn options(pairs: &[(&str, &'static str)]) -> JsonOptions {
        let map = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), *v))
            .collect::<HashMap<_, _>>();
        JsonOptions::parse(&map).unwrap()
    }

    #[test]
    fn infers_like_spark() {
        let o = options(&[]);
        let rows = records(
            "{\"a\":1,\"big\":123456789012345678901,\"m\":1}\n{\"a\":\"s\",\"m\":2.5}\n\n[{\"a\":3}]\n5\n",
            false,
        );
        assert_eq!(rows.len(), 4);
        let t = rows
            .iter()
            .filter_map(|r| match r {
                Record::Row(row) => Some(infer(&Value::Object(row.clone()), &o)),
                _ => None,
            })
            .fold(T::Obj(BTreeMap::new()), merge);
        let DataType::Struct(fields) = arrow_type(&t, false).unwrap() else {
            panic!()
        };
        let types = fields
            .iter()
            .map(|f| format!("{}:{}", f.name(), f.data_type()))
            .collect::<Vec<_>>();
        assert_eq!(types, ["a:Utf8", "big:Decimal128(21, 0)", "m:Float64"]);
        let d = options(&[("prefersdecimal", "true")]);
        assert!(merge(T::Long, infer_number("1.5", &d)) == T::Decimal(21, 1));
    }
}
