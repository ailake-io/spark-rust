//! Spark's `from_csv`, `schema_of_csv` and `to_csv` for one CSV record.
//! Schemas use the same DDL parser as `from_json`; fields must be atomic.
//! Supported options: `sep`/`delimiter`, `dateFormat`, `timestampFormat`,
//! `preferDate`; other Spark CSV options that change results fail, and keys
//! Spark does not know (or that do not apply here) are ignored, as in Spark.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, MapArray, StringBuilder, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::from_json_schema::{
    JsonSchema, arrow_data_type, parse_json_date, parse_json_timestamp_ltz,
    parse_json_timestamp_ntz, parse_spark_json_schema,
};
use crate::to_json::ToJsonFunction;

#[derive(Debug, Default)]
pub(crate) struct CsvOptions {
    separator: Option<char>,
    pub(crate) date_format: Option<String>,
    pub(crate) timestamp_format: Option<String>,
    pub(crate) session_timezone: Option<String>,
    prefer_date: Option<bool>,
}

impl CsvOptions {
    fn separator(&self) -> char {
        self.separator.unwrap_or(',')
    }

    fn from_map(value: Option<&ColumnarValue>, function: &str) -> Result<Self> {
        let mut options = Self::default();
        let Some(value) = value else {
            return Ok(options);
        };
        let array = value.to_array(1)?;
        let Some(map) = array.as_any().downcast_ref::<MapArray>() else {
            return plan_err!("{function} options must be a MAP<STRING, STRING>");
        };
        if map.is_empty() || map.is_null(0) {
            return Ok(options);
        }
        let entries = map.value(0);
        let keys = datafusion::arrow::compute::cast(entries.column(0), &DataType::Utf8)?;
        let values = datafusion::arrow::compute::cast(entries.column(1), &DataType::Utf8)?;
        let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
        for index in 0..keys.len() {
            let (key, value) = (keys.value(index), values.value(index));
            match key.to_ascii_lowercase().as_str() {
                "sep" | "delimiter" => options.separator = value.chars().next(),
                "dateformat" => {
                    options.date_format = Some(ToJsonFunction::date_format_to_chrono(value)?)
                }
                "timestampformat" => {
                    options.timestamp_format =
                        Some(ToJsonFunction::timestamp_format_to_chrono(value)?)
                }
                "preferdate" => options.prefer_date = Some(value.eq_ignore_ascii_case("true")),
                "quote" | "escape" | "chartoescapequoteescaping" | "comment"
                | "ignoreleadingwhitespace" | "ignoretrailingwhitespace" | "nullvalue"
                | "nanvalue" | "positiveinf" | "negativeinf" | "timestampntzformat"
                | "enabledatetimeparsingfallback" | "locale" | "emptyvalue"
                | "unescapedquotehandling" => {
                    return exec_err!("{function} option '{key}' is not supported");
                }
                _ => {}
            }
        }
        Ok(options)
    }
}

/// Splits one CSV record, honoring `"` quoting with `""` escapes.
fn split_record(line: &str, separator: char) -> Vec<String> {
    let mut fields = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut characters = line.chars().peekable();
    while let Some(character) = characters.next() {
        if quoted {
            if character == '"' {
                if characters.peek() == Some(&'"') {
                    field.push('"');
                    characters.next();
                } else {
                    quoted = false;
                }
            } else {
                field.push(character);
            }
        } else if character == '"' && field.is_empty() {
            quoted = true;
        } else if character == separator {
            fields.push(std::mem::take(&mut field));
        } else {
            field.push(character);
        }
    }
    fields.push(field);
    fields
}

fn constant_string(value: Option<&ScalarValue>) -> Option<String> {
    match value? {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Some(text.clone()),
        _ => None,
    }
}

fn csv_schema(value: Option<&ScalarValue>) -> Result<Vec<(String, JsonSchema)>> {
    let Some(text) = constant_string(value) else {
        return plan_err!("from_csv schema must be a constant STRING");
    };
    let schema = parse_spark_json_schema(&text)
        .map_err(|error| datafusion::common::DataFusionError::Plan(format!("from_csv: {error}")))?;
    let JsonSchema::Struct(fields) = schema else {
        return plan_err!("from_csv schema must be a struct or field list");
    };
    fields
        .into_iter()
        .map(|field| match field.schema {
            JsonSchema::Array(_) | JsonSchema::Map(_) | JsonSchema::Struct(_) => {
                plan_err!("from_csv field {} must be an atomic type", field.name)
            }
            schema => Ok((field.name, schema)),
        })
        .collect()
}

fn struct_type(fields: &[(String, JsonSchema)]) -> DataType {
    DataType::Struct(Fields::from(
        fields
            .iter()
            .map(|(name, schema)| Field::new(name, arrow_data_type(schema), true))
            .collect::<Vec<_>>(),
    ))
}

pub(crate) fn parse_field(
    text: &str,
    schema: &JsonSchema,
    options: &CsvOptions,
) -> Result<ScalarValue> {
    let data_type = arrow_data_type(schema);
    let trimmed = text.trim();
    if text.is_empty() {
        return ScalarValue::try_from(&data_type);
    }
    Ok(match schema {
        JsonSchema::String => ScalarValue::Utf8(Some(text.to_owned())),
        JsonSchema::Date => {
            ScalarValue::Date32(parse_json_date(trimmed, options.date_format.as_deref()))
        }
        JsonSchema::TimestampNtz => ScalarValue::TimestampMicrosecond(
            parse_json_timestamp_ntz(trimmed, options.timestamp_format.as_deref()),
            None,
        ),
        JsonSchema::TimestampLtz => ScalarValue::TimestampMicrosecond(
            parse_json_timestamp_ltz(
                trimmed,
                options.timestamp_format.as_deref(),
                options.session_timezone.as_deref(),
            ),
            Some(Arc::<str>::from("UTC")),
        ),
        _ => ScalarValue::Utf8(Some(trimmed.to_owned()))
            .cast_to(&data_type)
            .or_else(|_| ScalarValue::try_from(&data_type))?,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FromCsv {
    signature: Signature,
}

impl FromCsv {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for FromCsv {
    fn name(&self) -> &str {
        "from_csv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            2 => Ok(vec![DataType::Utf8, DataType::Utf8]),
            3 => Ok(vec![DataType::Utf8, DataType::Utf8, arg_types[2].clone()]),
            count => plan_err!("from_csv expects 2 or 3 arguments, got {count}"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        plan_err!("from_csv derives its type from the schema argument")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let fields = csv_schema(args.scalar_arguments.get(1).copied().flatten())?;
        // NULL only for NULL input: bad records give NULL fields instead.
        Ok(Arc::new(Field::new(
            self.name(),
            struct_type(&fields),
            args.arg_fields
                .first()
                .is_none_or(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let schema = match &args.args[1] {
            ColumnarValue::Scalar(value) => csv_schema(Some(value))?,
            _ => return exec_err!("from_csv schema must be a constant STRING"),
        };
        let mut options = CsvOptions::from_map(args.args.get(2), "from_csv")?;
        options.session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.to_string())
            .or_else(|| Some("UTC".to_owned()));
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let input = datafusion::arrow::compute::cast(&input, &DataType::Utf8)?;
        let input = input.as_string::<i32>();
        let mut columns = vec![Vec::with_capacity(input.len()); schema.len()];
        for row in 0..input.len() {
            let values = if input.is_null(row) {
                Vec::new()
            } else {
                split_record(input.value(row), options.separator())
            };
            for (index, (_, field_schema)) in schema.iter().enumerate() {
                columns[index].push(match values.get(index) {
                    Some(text) => parse_field(text, field_schema, &options)?,
                    None => ScalarValue::try_from(&arrow_data_type(field_schema))?,
                });
            }
        }
        let DataType::Struct(fields) = struct_type(&schema) else {
            unreachable!()
        };
        let arrays = columns
            .into_iter()
            .zip(fields.iter())
            .map(|(values, field)| {
                if values.is_empty() {
                    Ok(datafusion::arrow::array::new_empty_array(field.data_type()))
                } else {
                    ScalarValue::iter_to_array(values)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let array: ArrayRef = Arc::new(StructArray::try_new(
            fields,
            arrays,
            input.nulls().cloned(),
        )?);
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaOfCsv {
    signature: Signature,
}

impl SchemaOfCsv {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// Spark's `CSVInferSchema.inferField` for one field: INT, BIGINT, a
/// DECIMAL(p, 0) past BIGINT, DOUBLE, DATE (`preferDate`), TIMESTAMP,
/// BOOLEAN, else STRING; Java's number parsing (no trimming for integers).
fn infer_field(text: &str, options: &CsvOptions) -> String {
    if text.is_empty() {
        return "STRING".into();
    }
    if text.parse::<i32>().is_ok() {
        return "INT".into();
    }
    if text.parse::<i64>().is_ok() {
        return "BIGINT".into();
    }
    // Java `new BigDecimal` (commas dropped): a whole number of at most 38
    // digits is a DECIMAL; a fraction or exponent falls through to DOUBLE.
    if let Some((precision, 0)) = java_big_decimal(&text.replace(',', "")) {
        if precision <= 38 {
            return format!("DECIMAL({precision},0)");
        }
    }
    // Spark's default nanValue/positiveInf/negativeInf also count.
    if java_parses_double(text) || matches!(text, "NaN" | "Inf" | "-Inf") {
        return "DOUBLE".into();
    }
    let is_date = match &options.date_format {
        Some(format) => chrono::NaiveDate::parse_from_str(text, format).is_ok(),
        None => strict_iso_date(text),
    };
    if options.prefer_date.unwrap_or(true) && is_date {
        return "DATE".into();
    }
    let is_timestamp = match &options.timestamp_format {
        Some(format) => chrono::NaiveDateTime::parse_from_str(text, format).is_ok(),
        None => spark_timestamp_string(text),
    };
    if is_timestamp {
        return "TIMESTAMP".into();
    }
    if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
        "BOOLEAN".into()
    } else {
        "STRING".into()
    }
}

/// Java `new BigDecimal(text)`'s (precision, scale), `None` when invalid.
fn java_big_decimal(text: &str) -> Option<(usize, i64)> {
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], unsigned[at + 1..].parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && fraction.is_empty()) || !digits(whole) || !digits(fraction) {
        return None;
    }
    let significant = format!("{whole}{fraction}");
    let precision = significant.trim_start_matches('0').len().max(1);
    Some((precision, i64::try_from(fraction.len()).ok()? - exponent))
}

/// Java's `Double.parseDouble` accepts `text` (decimal forms only).
fn java_parses_double(text: &str) -> bool {
    let text = text.trim_matches(|c: char| c <= ' ');
    let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
    if matches!(unsigned, "NaN" | "Infinity") {
        return true;
    }
    let unsigned = unsigned
        .strip_suffix(['d', 'D', 'f', 'F'])
        .unwrap_or(unsigned);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    let exponent_ok = exponent.is_none_or(|exponent| {
        let exponent = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
        !exponent.is_empty() && digits(exponent)
    });
    !(whole.is_empty() && fraction.is_empty()) && digits(whole) && digits(fraction) && exponent_ok
}

/// Spark's default `yyyy-MM-dd` date parsing: exactly that shape, a real date.
fn strict_iso_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && [0, 1, 2, 3, 5, 6, 8, 9].iter().all(|&i| bytes[i].is_ascii_digit())
        && chrono::NaiveDate::from_ymd_opt(
            text[..4].parse().unwrap_or(0),
            text[5..7].parse().unwrap_or(0),
            text[8..].parse().unwrap_or(0),
        )
        .is_some()
}

/// Whether Spark's `stringToTimestamp` (`DateTimeUtils.parseTimestampString`)
/// accepts `text`: `[+-]yyyy[-[m]m[-[d]d]][( |T)[h]h:[m]m:[s]s[.f]][zone]`,
/// a bare `[h]h:[m]m[:[s]s]` or `T`-prefixed time, with valid fields.
fn spark_timestamp_string(text: &str) -> bool {
    let bytes = text.as_bytes();
    let trimmed = |b: &u8| *b <= b' ';
    let start = bytes.iter().position(|b| !trimmed(b)).unwrap_or(bytes.len());
    let end = bytes.iter().rposition(|b| !trimmed(b)).map_or(start, |at| at + 1);
    let valid_digits = |segment: usize, digits: usize| {
        segment == 6
            || (segment == 0 && (4..=6).contains(&digits))
            || (segment == 7 && digits <= 2)
            || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
    };
    let mut segments = [1_i64, 1, 1, 0, 0, 0, 0, 0, 0];
    let (mut i, mut value, mut digits) = (0_usize, 0_i64, 0_usize);
    let mut zone: Option<&str> = None;
    let mut just_time = false;
    let mut j = start;
    let signed = j < end && matches!(bytes[j], b'-' | b'+');
    if signed {
        j += 1;
    }
    macro_rules! close {
        ($segment:expr) => {{
            if !valid_digits($segment, digits) {
                return false;
            }
            segments[$segment] = value;
            value = 0;
            digits = 0;
        }};
    }
    while j < end {
        let b = bytes[j];
        if b.is_ascii_digit() {
            if i != 6 || digits < 6 {
                value = value * 10 + i64::from(b - b'0');
            }
            digits += 1;
        } else if j == 0 && b == b'T' {
            just_time = true;
            i += 3;
        } else if i < 2 {
            if b == b'-' {
                close!(i);
                i += 1;
            } else if i == 0 && b == b':' && !signed {
                just_time = true;
                close!(3);
                i = 4;
            } else {
                return false;
            }
        } else if i == 2 {
            if b != b' ' && b != b'T' {
                return false;
            }
            close!(i);
            i += 1;
        } else if i == 3 || i == 4 {
            if b != b':' {
                return false;
            }
            close!(i);
            i += 1;
        } else if i == 5 || i == 6 {
            close!(i);
            i += 1;
            if !(b == b'.' && i == 6) {
                // The rest is the zone.
                zone = std::str::from_utf8(&bytes[j..end]).ok();
                j = end - 1;
                if i == 6 {
                    i += 1;
                }
            }
        } else if i < segments.len() && (b == b':' || b == b' ') {
            close!(i);
            i += 1;
        } else {
            return false;
        }
        j += 1;
    }
    if i >= segments.len() {
        return false;
    }
    close!(i);
    let _ = (value, digits);
    let time_ok = segments[3] < 24 && segments[4] < 60 && segments[5] < 60;
    let date_ok = just_time
        || chrono::NaiveDate::from_ymd_opt(
            i32::try_from(segments[0]).unwrap_or(i32::MAX),
            u32::try_from(segments[1]).unwrap_or(0),
            u32::try_from(segments[2]).unwrap_or(0),
        )
        .is_some();
    time_ok && date_ok && zone.is_none_or(|zone| valid_zone(zone.trim()))
}

/// Java's `ZoneId.of` (as Spark's `getZoneId` calls it), approximately: `Z`,
/// offsets such as `+01`, `+0100`, `+01:00` (optionally after UTC/GMT/UT),
/// or a region name.
fn valid_zone(zone: &str) -> bool {
    let offset = |text: &str| {
        let Some(unsigned) = text.strip_prefix(['+', '-']) else {
            return text.is_empty();
        };
        let parts: Vec<&str> = unsigned.split(':').collect();
        let numbers = |part: &&str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        match parts.as_slice() {
            [hours] if numbers(hours) && hours.len() <= 2 => true,
            [compact] if numbers(compact) && (compact.len() == 4 || compact.len() == 6) => true,
            [_, ..] if parts.len() <= 3 => parts.iter().all(|part| numbers(part) && part.len() == 2),
            _ => false,
        }
    };
    zone == "Z"
        || offset(zone) && !zone.is_empty()
        || ["UTC", "GMT", "UT"]
            .iter()
            .any(|prefix| zone.strip_prefix(prefix).is_some_and(offset))
        || zone.parse::<chrono_tz::Tz>().is_ok()
}

impl ScalarUDFImpl for SchemaOfCsv {
    fn name(&self) -> &str {
        "schema_of_csv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            1 => Ok(vec![DataType::Utf8]),
            2 => Ok(vec![DataType::Utf8, arg_types[1].clone()]),
            count => plan_err!("schema_of_csv expects 1 or 2 arguments, got {count}"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(value) = &args.args[0] else {
            return exec_err!("schema_of_csv input must be a constant STRING");
        };
        let Some(text) = constant_string(Some(value)) else {
            return exec_err!("schema_of_csv input must be a non-null STRING");
        };
        let options = CsvOptions::from_map(args.args.get(1), "schema_of_csv")?;
        let fields = split_record(&text, options.separator())
            .iter()
            .enumerate()
            .map(|(index, field)| format!("_c{index}: {}", infer_field(field, &options)))
            .collect::<Vec<_>>();
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(format!(
            "STRUCT<{}>",
            fields.join(", ")
        )))))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToCsv {
    signature: Signature,
}

impl ToCsv {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// chrono's `Display` panics on an invalid user pattern; report it instead.
fn checked_format(value: impl std::fmt::Display) -> Result<String> {
    use std::fmt::Write;
    let mut text = String::new();
    write!(text, "{value}").map_err(|_| {
        datafusion::common::DataFusionError::Execution(
            "to_csv: invalid dateFormat or timestampFormat pattern".into(),
        )
    })?;
    Ok(text)
}

/// Spark's text for one non-null atomic value, honoring date/timestamp
/// formats. Timestamps must already be microseconds.
pub(crate) fn format_atomic(array: &ArrayRef, row: usize, options: &CsvOptions) -> Result<String> {
    Ok(match array.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let micros = array
                .as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>()
                .value(row);
            let timestamp = chrono::DateTime::from_timestamp_micros(micros)
                .map(|value| value.naive_utc())
                .unwrap_or_default();
            match &options.timestamp_format {
                Some(format) => checked_format(timestamp.format(format))?,
                None => timestamp.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
            }
        }
        DataType::Date32 => {
            let days = array
                .as_primitive::<datafusion::arrow::datatypes::Date32Type>()
                .value(row);
            let date =
                chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163).unwrap_or_default();
            match &options.date_format {
                Some(format) => checked_format(date.format(format))?,
                None => date.format("%Y-%m-%d").to_string(),
            }
        }
        _ => array_value_to_string(array, row)?,
    })
}

fn format_value(array: &ArrayRef, row: usize, options: &CsvOptions) -> Result<String> {
    if array.is_null(row) {
        return Ok(String::new());
    }
    let text = format_atomic(array, row, options)?;
    let separator = options.separator();
    Ok(if text.contains([separator, '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text
    })
}

impl ScalarUDFImpl for ToCsv {
    fn name(&self) -> &str {
        "to_csv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.first() {
            Some(DataType::Struct(_)) if arg_types.len() <= 2 => Ok(arg_types.to_vec()),
            // Spark returns NULL for an untyped NULL input.
            Some(DataType::Null) if arg_types.len() <= 2 => {
                let mut types = arg_types.to_vec();
                types[0] = DataType::Struct(Default::default());
                Ok(types)
            }
            _ => plan_err!("to_csv expects a STRUCT and optional options MAP"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let options = CsvOptions::from_map(args.args.get(1), "to_csv")?;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let input = input.as_struct();
        // Timestamps are cast to microseconds so one formatter covers all units.
        let columns = input
            .columns()
            .iter()
            .map(|column| match column.data_type() {
                DataType::Timestamp(unit, tz) if *unit != TimeUnit::Microsecond => {
                    datafusion::arrow::compute::cast(
                        column,
                        &DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    )
                }
                _ => Ok(column.clone()),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let separator = options.separator().to_string();
        let mut output = StringBuilder::new();
        for row in 0..input.len() {
            if input.is_null(row) {
                output.append_null();
                continue;
            }
            let fields = columns
                .iter()
                .map(|column| format_value(column, row, &options))
                .collect::<Result<Vec<_>>>()?;
            output.append_value(fields.join(&separator));
        }
        let array: ArrayRef = Arc::new(output.finish());
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

#[cfg(test)]
mod inference_tests {
    #[test]
    fn csv_field_types_follow_spark() {
        let options = super::CsvOptions::default();
        // Spark 4.3 results.
        let cases = [
            ("2020", "INT"),
            (" 1", "DOUBLE"),
            ("1d", "DOUBLE"),
            ("1L", "STRING"),
            ("1.", "DECIMAL(1,0)"),
            ("100e0", "DECIMAL(3,0)"),
            ("1e10", "DOUBLE"),
            ("9223372036854775808", "DECIMAL(19,0)"),
            ("999999999999999999999999999999999999999", "DOUBLE"),
            ("Inf", "DOUBLE"),
            ("INF", "STRING"),
            ("2020-01-01", "DATE"),
            ("2020-02-30", "STRING"),
            ("2020-1-1", "TIMESTAMP"),
            ("2020-01", "TIMESTAMP"),
            ("12:00", "TIMESTAMP"),
            ("T12:00:00", "TIMESTAMP"),
            ("+2020-01-01", "TIMESTAMP"),
            ("2020-01-01T00:00:00Z", "TIMESTAMP"),
            ("2020-01-01 00:00:00+01:00", "TIMESTAMP"),
            ("2020-01-01 00:00:00.123456789", "TIMESTAMP"),
            ("2020-01-01T", "STRING"),
            ("12:61:00", "STRING"),
            ("2020-01-01 25:00:00", "STRING"),
            ("01/01/2020", "STRING"),
            ("False", "BOOLEAN"),
            ("null", "STRING"),
        ];
        for (text, expected) in cases {
            assert_eq!(super::infer_field(text, &options), expected, "{text}");
        }
    }
}
