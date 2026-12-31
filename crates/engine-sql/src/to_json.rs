//! Native Spark SQL `to_json` for nested Arrow values.
//!
//! Spark Connect's DataFrame `toJSON()` builds `to_json(struct(*))`; the same
//! provider is usable from local SQL and the Connect expression resolver.

use datafusion::arrow::array::{Array, ArrayRef, MapArray, StringArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{FieldRef, Float32Type, Float64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::writer::{
    Encoder, EncoderFactory, EncoderOptions, NullableEncoder, make_encoder,
};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const MAX_ROWS_PER_BATCH: usize = 1_000_000;
const MAX_INPUT_BYTES_PER_BATCH: usize = 128 * 1024 * 1024;
const MAX_OUTPUT_BYTES_PER_VALUE: usize = 16 * 1024 * 1024;
const MAX_OUTPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ToJsonFunction {
    signature: Signature,
}

impl ToJsonFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }

    fn check_json_type(data_type: &DataType, path: &str, depth: usize) -> Result<()> {
        if depth > 64 {
            return Err(DataFusionError::Plan(format!(
                "to_json nested type at {path} exceeds local depth limit of 64"
            )));
        }
        match data_type {
            DataType::Struct(fields) => {
                for field in fields {
                    Self::check_json_type(
                        field.data_type(),
                        &format!("{path}.{}", field.name()),
                        depth + 1,
                    )?;
                }
                Ok(())
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => {
                Self::check_json_type(field.data_type(), &format!("{path}[]"), depth + 1)
            }
            DataType::Map(entries, _) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(DataFusionError::Plan(format!(
                        "to_json map at {path} has no entries struct"
                    )));
                };
                // Map keys at any nesting depth are stringified before encoding.
                if fields.len() != 2 {
                    return Err(DataFusionError::Plan(format!(
                        "to_json map at {path} requires key and value fields"
                    )));
                }
                Self::check_json_type(fields[1].data_type(), &format!("{path}[]"), depth + 1)
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Dictionary(_, _) => Ok(()),
            other => Err(DataFusionError::Plan(format!(
                "to_json field {path} has unsupported local JSON type {other}"
            ))),
        }
    }

    fn check_arguments(types: &[DataType]) -> Result<()> {
        if types.len() != 1 && types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "to_json expects 1 or 2 arguments, got {}",
                types.len()
            )));
        }
        if !matches!(
            types[0],
            DataType::Struct(_)
                | DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Map(_, _)
        ) {
            return Err(DataFusionError::Plan(format!(
                "to_json expects STRUCT, ARRAY, or MAP input, got {}",
                types[0]
            )));
        }
        if crate::spark_variant::is_variant_type(&types[0]) {
            return Ok(());
        }
        Self::check_json_type(&types[0], "$", 0)?;
        if types.len() == 2 {
            match &types[1] {
                DataType::Map(entries, _) => match entries.data_type() {
                    DataType::Struct(fields)
                        if fields.len() == 2
                            && matches!(
                                fields[0].data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            )
                            && matches!(
                                fields[1].data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            ) => {}
                    _ => {
                        return Err(DataFusionError::Plan(
                            "to_json options must be a MAP<STRING, STRING>".into(),
                        ));
                    }
                },
                DataType::Null => {}
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "to_json options must be a MAP<STRING, STRING>, got {other}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn string_at(array: &dyn Array, index: usize) -> Option<&str> {
        if array.is_null(index) {
            return None;
        }
        match array.data_type() {
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|array| array.value(index)),
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
                .map(|array| array.value(index)),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .map(|array| array.value(index)),
            _ => None,
        }
    }

    pub(crate) fn format_to_chrono(pattern: &str, option: &str) -> Result<String> {
        let timestamp_format = option.eq_ignore_ascii_case("timestampFormat");
        let time_format = option.eq_ignore_ascii_case("timeFormat");
        let clock_format = timestamp_format || time_format;
        let characters = pattern.chars().collect::<Vec<_>>();
        let mut chrono = String::new();
        let mut index = 0;
        while index < characters.len() {
            let character = characters[index];
            if character == '\'' {
                if characters.get(index + 1) == Some(&'\'') {
                    chrono.push('\'');
                    index += 2;
                    continue;
                }
                index += 1;
                let mut closed = false;
                while index < characters.len() {
                    if characters[index] == '\'' {
                        if characters.get(index + 1) == Some(&'\'') {
                            chrono.push('\'');
                            index += 2;
                        } else {
                            index += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        Self::push_chrono_literal(&mut chrono, characters[index]);
                        index += 1;
                    }
                }
                if !closed {
                    return Err(DataFusionError::Execution(format!(
                        "to_json option {option} has an unterminated quoted literal: {pattern}"
                    )));
                }
                continue;
            }
            if character.is_ascii_alphabetic() {
                let start = index;
                while characters.get(index) == Some(&character) {
                    index += 1;
                }
                let width = index - start;
                let directive = match (character, width) {
                    ('y', 1) if !time_format => "%-Y",
                    ('y', 2) if !time_format => "%y",
                    ('y', 4) if !time_format => "%Y",
                    ('M' | 'L', 1) if !time_format => "%-m",
                    ('M' | 'L', 2) if !time_format => "%m",
                    ('M' | 'L', 3) if !time_format => "%b",
                    ('M' | 'L', 4) if !time_format => "%B",
                    ('d', 1) if !time_format => "%-d",
                    ('d', 2) if !time_format => "%d",
                    ('E', 3) if !time_format => "%a",
                    ('E', 4) if !time_format => "%A",
                    ('H', 1) if clock_format => "%-H",
                    ('H', 2) if clock_format => "%H",
                    ('h', 1) if clock_format => "%-I",
                    ('h', 2) if clock_format => "%I",
                    ('m', 1) if clock_format => "%-M",
                    ('m', 2) if clock_format => "%M",
                    ('s', 1) if clock_format => "%-S",
                    ('s', 2) if clock_format => "%S",
                    // chrono only has 3, 6 and 9 fraction digits; any other width
                    // would make formatting panic, so it is rejected here.
                    ('S', 3 | 6 | 9) if clock_format => {
                        chrono.push_str(&format!("%{width}f"));
                        continue;
                    }
                    ('a', 1) if clock_format => "%p",
                    _ => {
                        return Err(DataFusionError::Execution(format!(
                            "to_json option {option} uses unsupported Spark pattern field {character} repeated {width} times"
                        )));
                    }
                };
                chrono.push_str(directive);
                continue;
            }
            Self::push_chrono_literal(&mut chrono, character);
            index += 1;
        }
        if chrono.is_empty() {
            return Err(DataFusionError::Execution(format!(
                "to_json option {option} must not be empty"
            )));
        }
        Ok(chrono)
    }

    pub(crate) fn date_format_to_chrono(pattern: &str) -> Result<String> {
        Self::format_to_chrono(pattern, "dateFormat")
    }

    pub(crate) fn time_format_to_chrono(pattern: &str) -> Result<String> {
        Self::format_to_chrono(pattern, "timeFormat")
    }

    pub(crate) fn timestamp_format_to_chrono(pattern: &str) -> Result<String> {
        Self::format_to_chrono(pattern, "timestampFormat")
    }

    fn push_chrono_literal(output: &mut String, character: char) {
        if character == '%' {
            output.push_str("%%");
        } else {
            output.push(character);
        }
    }

    fn option_boolean(options: &MapArray, key: &str, row: usize, default: bool) -> Result<bool> {
        let offsets = options.value_offsets();
        let keys = options.keys();
        let values = options.values();
        for index in offsets[row] as usize..offsets[row + 1] as usize {
            if Self::string_at(keys.as_ref(), index)
                .is_some_and(|found| found.eq_ignore_ascii_case(key))
            {
                let Some(value) = Self::string_at(values.as_ref(), index) else {
                    return Ok(default);
                };
                return match value.trim().to_ascii_lowercase().as_str() {
                    "true" => Ok(true),
                    "false" => Ok(false),
                    _ => Err(DataFusionError::Execution(format!(
                        "to_json option {key} expects true or false, got {value}"
                    ))),
                };
            }
        }
        Ok(default)
    }

    fn sort_json_object_keys(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(object) => {
                let mut fields = object.into_iter().collect::<Vec<_>>();
                fields.sort_by(|left, right| left.0.encode_utf16().cmp(right.0.encode_utf16()));
                let mut sorted = serde_json::Map::new();
                for (key, value) in fields {
                    sorted.insert(key, Self::sort_json_object_keys(value));
                }
                serde_json::Value::Object(sorted)
            }
            serde_json::Value::Array(values) => serde_json::Value::Array(
                values
                    .into_iter()
                    .map(Self::sort_json_object_keys)
                    .collect(),
            ),
            other => other,
        }
    }

    fn write_pretty_json(
        value: &serde_json::Value,
        depth: usize,
        output: &mut String,
    ) -> Result<()> {
        match value {
            serde_json::Value::Object(object) if object.is_empty() => output.push_str("{ }"),
            serde_json::Value::Object(object) => {
                output.push_str("{\n");
                for (index, (key, value)) in object.iter().enumerate() {
                    output.push_str(&"  ".repeat(depth + 1));
                    output.push_str(&serde_json::to_string(key).map_err(|error| {
                        DataFusionError::Execution(format!(
                            "to_json could not format pretty JSON key: {error}"
                        ))
                    })?);
                    output.push_str(" : ");
                    Self::write_pretty_json(value, depth + 1, output)?;
                    if index + 1 != object.len() {
                        output.push(',');
                    }
                    output.push('\n');
                }
                output.push_str(&"  ".repeat(depth));
                output.push('}');
            }
            serde_json::Value::Array(array) if array.is_empty() => output.push_str("[ ]"),
            serde_json::Value::Array(array) => {
                output.push_str("[ ");
                for (index, value) in array.iter().enumerate() {
                    if index > 0 {
                        output.push_str(", ");
                    }
                    Self::write_pretty_json(value, depth, output)?;
                }
                output.push_str(" ]");
            }
            scalar => output.push_str(&serde_json::to_string(scalar).map_err(|error| {
                DataFusionError::Execution(format!(
                    "to_json could not format pretty JSON value: {error}"
                ))
            })?),
        }
        Ok(())
    }

    fn escape_non_ascii_json(input: &str) -> String {
        let mut output = String::with_capacity(input.len());
        let mut in_string = false;
        let mut escaped = false;
        for character in input.chars() {
            if in_string && !escaped && character as u32 > 0x7f {
                let mut utf16 = [0u16; 2];
                for unit in character.encode_utf16(&mut utf16).iter() {
                    output.push_str(&format!("\\u{unit:04X}"));
                }
                continue;
            }
            output.push(character);
            if in_string {
                if escaped {
                    escaped = false;
                } else if character == '\\' {
                    escaped = true;
                } else if character == '"' {
                    in_string = false;
                }
            } else if character == '"' {
                in_string = true;
            }
        }
        output
    }

    fn row_options(
        options: Option<&MapArray>,
        row: usize,
    ) -> Result<(bool, Option<String>, Option<String>, bool, bool, bool)> {
        let Some(options) = options else {
            return Ok((true, None, None, false, false, false));
        };
        if options.is_null(row) {
            return Ok((true, None, None, false, false, false));
        }
        let offsets = options.value_offsets();
        let keys = options.keys();
        let values = options.values();
        let mut ignore_nulls = true;
        let mut date_format = None;
        let mut timestamp_format = None;
        for index in offsets[row] as usize..offsets[row + 1] as usize {
            let Some(key) = Self::string_at(keys.as_ref(), index) else {
                continue;
            };
            if key.eq_ignore_ascii_case("ignoreNullFields") {
                let Some(value) = Self::string_at(values.as_ref(), index) else {
                    ignore_nulls = true;
                    continue;
                };
                ignore_nulls = match value.trim().to_ascii_lowercase().as_str() {
                    "true" => true,
                    "false" => false,
                    _ => Err(DataFusionError::Execution(format!(
                        "to_json option ignoreNullFields expects true or false, got {value}"
                    )))?,
                };
            } else if key.eq_ignore_ascii_case("dateFormat") {
                if let Some(value) = Self::string_at(values.as_ref(), index) {
                    date_format = Some(Self::date_format_to_chrono(value)?);
                }
            } else if key.eq_ignore_ascii_case("timestampFormat") {
                if let Some(value) = Self::string_at(values.as_ref(), index) {
                    timestamp_format = Some(Self::timestamp_format_to_chrono(value)?);
                }
            }
        }
        let sort_keys = Self::option_boolean(options, "sortKeys", row, false)?;
        let escape_non_ascii =
            Self::option_boolean(options, "writeNonAsciiCharacterAsCodePoint", row, false)?;
        let pretty = Self::option_boolean(options, "pretty", row, false)?;
        Ok((
            ignore_nulls,
            date_format,
            timestamp_format,
            sort_keys,
            escape_non_ascii,
            pretty,
        ))
    }
}

impl ScalarUDFImpl for ToJsonFunction {
    fn name(&self) -> &str {
        "to_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Self::check_arguments(argument_types)?;
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Self::check_arguments(&types)?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Utf8,
            args.arg_fields
                .first()
                .is_none_or(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "to_json expects 1 or 2 arguments, got {}",
                args.args.len()
            )));
        }
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        Self::check_arguments(&input_types)?;

        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        if rows > MAX_ROWS_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "to_json input exceeds local batch limit of {MAX_ROWS_PER_BATCH} rows"
            )));
        }
        if rows == 0 {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_empty_array(&DataType::Utf8),
            ));
        }

        let input = stringify_map_keys(args.args[0].clone().into_array(rows)?)?;
        if input.get_array_memory_size() > MAX_INPUT_BYTES_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "to_json input exceeds local Arrow batch limit of {MAX_INPUT_BYTES_PER_BATCH} bytes"
            )));
        }
        if crate::spark_variant::is_variant_type(&input_types[0]) {
            let json = crate::spark_variant::json_strings(&input)?;
            let mut output_bytes = 0_usize;
            for value in json.iter().flatten() {
                if value.len() > MAX_OUTPUT_BYTES_PER_VALUE {
                    return Err(DataFusionError::Execution(format!(
                        "to_json output exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} bytes"
                    )));
                }
                output_bytes += value.len();
                if output_bytes > MAX_OUTPUT_BYTES_PER_BATCH {
                    return Err(DataFusionError::Execution(format!(
                        "to_json output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
                    )));
                }
            }
            let json = Arc::new(StringArray::from(json)) as ArrayRef;
            return Ok(if scalar {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&json, 0)?)
            } else {
                ColumnarValue::Array(json)
            });
        }
        let input_field = match args.arg_fields.first() {
            Some(field) if field.data_type() == input.data_type() => field.clone(),
            _ => Arc::new(Field::new(self.name(), input.data_type().clone(), true)),
        };
        let options = if args.args.len() == 2 {
            Some(args.args[1].clone().into_array(rows)?)
        } else {
            None
        };
        let options_map = options
            .as_ref()
            .map(|array| {
                array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                    DataFusionError::Internal("to_json options cast was not MAP".into())
                })
            })
            .transpose()?;

        let fixed_options =
            args.args.len() != 2 || matches!(args.args[1], ColumnarValue::Scalar(_));
        let fixed_row_options = if fixed_options {
            Some(Self::row_options(options_map, 0)?)
        } else {
            None
        };
        let fixed_encoder_options = fixed_row_options.as_ref().map(
            |(
                ignore_nulls,
                date_format,
                timestamp_format,
                _sort_keys,
                _escape_non_ascii,
                _pretty,
            )| {
                let mut options = spark_timestamp_defaults(
                    EncoderOptions::default().with_explicit_nulls(!ignore_nulls),
                    input_field.data_type(),
                );
                if let Some(format) = date_format {
                    options = options.with_date_format(format.clone());
                }
                if let Some(format) = timestamp_format {
                    options = options
                        .with_timestamp_format(format.clone())
                        .with_timestamp_tz_format(format.clone());
                }
                options
            },
        );
        let mut fixed_encoder = fixed_encoder_options
            .as_ref()
            .map(|options| make_encoder(&input_field, input.as_ref(), options))
            .transpose()?;

        let mut builder = StringBuilder::with_capacity(rows, 1024);
        let mut output_bytes = 0usize;
        let mut buffer = Vec::with_capacity(256);
        for row in 0..rows {
            if input.is_null(row) {
                builder.append_null();
                continue;
            }
            let (ignore_nulls, date_format, timestamp_format, sort_keys, escape_non_ascii, pretty) =
                match &fixed_row_options {
                    Some(options) => options.clone(),
                    None => Self::row_options(options_map, row)?,
                };
            buffer.clear();
            if let Some(encoder) = fixed_encoder.as_mut() {
                encoder.encode(row, &mut buffer);
            } else {
                let mut options = spark_timestamp_defaults(
                    EncoderOptions::default().with_explicit_nulls(!ignore_nulls),
                    input_field.data_type(),
                );
                if let Some(format) = date_format {
                    options = options.with_date_format(format);
                }
                if let Some(format) = timestamp_format {
                    options = options
                        .with_timestamp_format(format.clone())
                        .with_timestamp_tz_format(format);
                }
                let mut encoder = make_encoder(&input_field, input.as_ref(), &options)?;
                encoder.encode(row, &mut buffer);
            }
            let json = std::str::from_utf8(&buffer).map_err(|error| {
                DataFusionError::Execution(format!("to_json produced invalid UTF-8: {error}"))
            })?;
            let reformatted_json = if sort_keys || pretty {
                let parsed: serde_json::Value = serde_json::from_str(json).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "to_json could not format generated JSON: {error}"
                    ))
                })?;
                let parsed = if sort_keys {
                    Self::sort_json_object_keys(parsed)
                } else {
                    parsed
                };
                if pretty {
                    let mut pretty_json = String::with_capacity(json.len());
                    Self::write_pretty_json(&parsed, 0, &mut pretty_json)?;
                    Some(pretty_json)
                } else {
                    Some(serde_json::to_string(&parsed).map_err(|error| {
                        DataFusionError::Execution(format!(
                            "to_json could not encode sorted JSON: {error}"
                        ))
                    })?)
                }
            } else {
                None
            };
            let escaped_json = if escape_non_ascii {
                Some(Self::escape_non_ascii_json(
                    reformatted_json.as_deref().unwrap_or(json),
                ))
            } else {
                None
            };
            let json = escaped_json
                .as_deref()
                .or(reformatted_json.as_deref())
                .unwrap_or(json);
            if json.len() > MAX_OUTPUT_BYTES_PER_VALUE {
                return Err(DataFusionError::Execution(format!(
                    "to_json output exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} bytes"
                )));
            }
            output_bytes = output_bytes.checked_add(json.len()).ok_or_else(|| {
                DataFusionError::Execution("to_json output size overflowed".into())
            })?;
            if output_bytes > MAX_OUTPUT_BYTES_PER_BATCH {
                return Err(DataFusionError::Execution(format!(
                    "to_json output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
                )));
            }
            builder.append_value(json);
        }
        let output = Arc::new(builder.finish()) as ArrayRef;
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

/// Spark writes a non-string map key with its `toString`: a struct key
/// `{1, 2}` becomes `"[1,2]"`, other keys their plain text. Applied
/// recursively across structs, lists, and nested maps.
fn stringify_map_keys(input: ArrayRef) -> Result<ArrayRef> {
    use datafusion::arrow::array::{
        FixedSizeListArray, LargeListArray, ListArray, StructArray,
    };
    use datafusion::arrow::util::display::array_value_to_string;

    match input.data_type() {
        DataType::Map(entries, sorted) => {
            let map = input
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("MapArray");
            let keys = map.keys();
            let values = stringify_map_keys(map.values().clone())?;
            let keys_already_utf8 = matches!(
                keys.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            );
            if keys_already_utf8 && Arc::ptr_eq(&values, map.values()) {
                return Ok(input);
            }
            let new_keys: ArrayRef = if keys_already_utf8 {
                keys.clone()
            } else {
                let text = |array: &ArrayRef, index: usize| -> Result<String> {
                    if array.is_null(index) {
                        return Ok("null".to_string());
                    }
                    Ok(array_value_to_string(array, index)?)
                };
                let mut strings = StringBuilder::with_capacity(keys.len(), keys.len() * 8);
                for index in 0..keys.len() {
                    let key = match keys.as_any().downcast_ref::<StructArray>() {
                        Some(row) => {
                            let parts = row
                                .columns()
                                .iter()
                                .map(|column| text(column, index))
                                .collect::<Result<Vec<_>>>()?;
                            format!("[{}]", parts.join(","))
                        }
                        None => text(keys, index)?,
                    };
                    strings.append_value(key);
                }
                Arc::new(strings.finish())
            };
            let DataType::Struct(fields) = entries.data_type() else {
                unreachable!()
            };
            let key_field = if keys_already_utf8 {
                fields[0].clone()
            } else {
                Arc::new(Field::new(fields[0].name(), DataType::Utf8, false))
            };
            let val_field = Arc::new(
                fields[1]
                    .as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            let entry_fields = datafusion::arrow::datatypes::Fields::from(vec![key_field, val_field]);
            let entries_array =
                StructArray::try_new(entry_fields.clone(), vec![new_keys, values], None)?;
            let entries_field = Arc::new(Field::new(
                entries.name(),
                DataType::Struct(entry_fields),
                false,
            ));
            Ok(Arc::new(MapArray::try_new(
                entries_field,
                map.offsets().clone(),
                entries_array,
                map.nulls().cloned(),
                *sorted,
            )?))
        }
        DataType::Struct(fields) => {
            let s = input
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("StructArray");
            let mut changed = false;
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut new_cols = Vec::with_capacity(fields.len());
            for (field, col) in fields.iter().zip(s.columns()) {
                let updated = stringify_map_keys(col.clone())?;
                if !Arc::ptr_eq(&updated, col) {
                    changed = true;
                }
                new_fields.push(Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(updated.data_type().clone()),
                ));
                new_cols.push(updated);
            }
            if !changed {
                return Ok(input);
            }
            Ok(Arc::new(StructArray::try_new(
                datafusion::arrow::datatypes::Fields::from(new_fields),
                new_cols,
                s.nulls().cloned(),
            )?))
        }
        DataType::List(field) => {
            let list = input
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("ListArray");
            let values = stringify_map_keys(list.values().clone())?;
            if Arc::ptr_eq(&values, list.values()) {
                return Ok(input);
            }
            let new_field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            Ok(Arc::new(ListArray::try_new(
                new_field,
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::LargeList(field) => {
            let list = input
                .as_any()
                .downcast_ref::<LargeListArray>()
                .expect("LargeListArray");
            let values = stringify_map_keys(list.values().clone())?;
            if Arc::ptr_eq(&values, list.values()) {
                return Ok(input);
            }
            let new_field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            Ok(Arc::new(LargeListArray::try_new(
                new_field,
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let list = input
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("FixedSizeListArray");
            let values = stringify_map_keys(list.values().clone())?;
            if Arc::ptr_eq(&values, list.values()) {
                return Ok(input);
            }
            let new_field = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(values.data_type().clone()),
            );
            Ok(Arc::new(FixedSizeListArray::try_new(
                new_field,
                *size,
                values,
                list.nulls().cloned(),
            )?))
        }
        _ => Ok(input),
    }
}

/// Spark's default JSON timestamp formats: millisecond precision always
/// (`yyyy-MM-dd'T'HH:mm:ss.SSSXXX`, `Z` for a zero offset; NTZ without
/// offset). The offset form follows the first zoned timestamp in `data_type`.
fn spark_timestamp_defaults(options: EncoderOptions, data_type: &DataType) -> EncoderOptions {
    fn zone(data_type: &DataType) -> Option<Option<String>> {
        match data_type {
            DataType::Timestamp(_, Some(tz)) => Some(Some(tz.to_string())),
            DataType::Struct(fields) => fields.iter().find_map(|f| zone(f.data_type())),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                zone(f.data_type())
            }
            DataType::Map(f, _) => zone(f.data_type()),
            _ => None,
        }
    }
    let utc = match zone(data_type).flatten() {
        Some(tz) => matches!(tz.as_str(), "UTC" | "Z" | "+00:00" | "Etc/UTC" | "GMT"),
        None => true,
    };
    let zoned = if utc {
        "%Y-%m-%dT%H:%M:%S%.3fZ"
    } else {
        "%Y-%m-%dT%H:%M:%S%.3f%:z"
    };
    options
        .with_timestamp_format("%Y-%m-%dT%H:%M:%S%.3f".to_string())
        .with_timestamp_tz_format(zoned.to_string())
        .with_encoder_factory(Arc::new(JacksonLeaves))
}

/// Jackson's spelling of the leaves arrow-json writes otherwise: doubles and
/// floats as Java's `toString` (`1.0E30`; NaN and infinities quoted), binary
/// as a base64 string.
#[derive(Debug)]
struct JacksonLeaves;

impl EncoderFactory for JacksonLeaves {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        Ok(matches!(
            array.data_type(),
            DataType::Float64 | DataType::Float32 | DataType::Binary | DataType::LargeBinary
        )
        .then(|| NullableEncoder::new(Box::new(JacksonLeaf(array)), array.nulls().cloned())))
    }
}

struct JacksonLeaf<'a>(&'a dyn Array);

impl Encoder for JacksonLeaf<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        use base64::Engine as _;
        let encode64 = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
        let array = self.0;
        let (text, quoted) = match array.data_type() {
            DataType::Float64 => {
                let value = array.as_primitive::<Float64Type>().value(idx);
                (crate::spark_complex_string::java_double_string(value), !value.is_finite())
            }
            DataType::Float32 => {
                let value = array.as_primitive::<Float32Type>().value(idx);
                (crate::spark_complex_string::java_float_string(value), !value.is_finite())
            }
            DataType::Binary => (encode64(array.as_binary::<i32>().value(idx)), true),
            _ => (encode64(array.as_binary::<i64>().value(idx)), true),
        };
        if quoted {
            out.push(b'"');
        }
        out.extend_from_slice(text.as_bytes());
        if quoted {
            out.push(b'"');
        }
    }
}
