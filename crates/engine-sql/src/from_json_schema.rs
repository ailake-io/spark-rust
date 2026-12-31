//! Small, explicit JSON schema and value normalizer for a native `from_json`
//! implementation. This module intentionally does not infer schemas; callers
//! must supply a constant Spark DDL schema.

use base64::Engine as _;
use bigdecimal::{BigDecimal, RoundingMode};
use chrono::{LocalResult, NaiveDate, NaiveDateTime, TimeZone};
use datafusion::arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, ListArray,
    MapArray, StringArray, StringBuilder, StringViewArray, StructArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use serde_json::{Map, Number, Value};
use std::fmt;
use std::sync::Arc;

const MAX_INPUT_ROWS: usize = 1_000_000;
const MAX_INPUT_BYTES: usize = 128 * 1024 * 1024;
const JSON_NAN_SENTINEL: &str = "\0spark-rust-json-nan";
const JSON_POS_INF_SENTINEL: &str = "\0spark-rust-json-pos-inf";
const JSON_NEG_INF_SENTINEL: &str = "\0spark-rust-json-neg-inf";

#[derive(Clone)]
struct JsonParseOptions {
    failfast: bool,
    allow_single_quotes: bool,
    allow_numeric_leading_zeros: bool,
    allow_comments: bool,
    allow_unquoted_field_names: bool,
    allow_backslash_escaping_any_character: bool,
    allow_non_numeric_numbers: bool,
    allow_unquoted_control_chars: bool,
    corrupt_record_column: String,
    date_format: Option<String>,
    time_format: Option<String>,
    timestamp_format: Option<String>,
    timestamp_ntz_format: Option<String>,
    session_timezone: Option<String>,
}

impl Default for JsonParseOptions {
    fn default() -> Self {
        Self {
            failfast: false,
            allow_single_quotes: true,
            allow_numeric_leading_zeros: false,
            allow_comments: false,
            allow_unquoted_field_names: false,
            allow_backslash_escaping_any_character: false,
            allow_non_numeric_numbers: true,
            allow_unquoted_control_chars: false,
            corrupt_record_column: "_corrupt_record".to_owned(),
            date_format: None,
            time_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            session_timezone: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonSchema {
    Boolean,
    Byte,
    Short,
    Int,
    Long,
    Float,
    Double,
    Date,
    Binary,
    TimestampLtz,
    TimestampNtz,
    Time { precision: u8 },
    Decimal { precision: u8, scale: u8 },
    String,
    Array(Box<JsonSchema>),
    Map(Box<JsonSchema>),
    Struct(Vec<JsonField>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonField {
    pub name: String,
    pub schema: JsonSchema,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaError(String);

impl fmt::Display for SchemaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SchemaError {}

/// Parses the constant-schema subset used by the initial native JSON reader.
///
/// Accepted forms include Spark scalar aliases, `array<T>`, `map<string, T>`,
/// and `struct<field: T, ...>`. Map keys are restricted to strings, matching
/// JSON object keys. Unsupported Spark types are rejected instead of silently
/// being treated as strings.
/// A Spark JSON schema (`StructType.json()`, sent by DataFrame clients) as
/// DDL text; `None` when `value` is not one.
pub fn spark_json_schema_to_ddl(value: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    Some(match value {
        Value::String(name) => match name.as_str() {
            "integer" => "int".into(),
            "long" => "bigint".into(),
            "short" => "smallint".into(),
            "byte" => "tinyint".into(),
            other => other.into(),
        },
        Value::Object(object) => match object.get("type")?.as_str()? {
            "struct" => {
                let fields = object
                    .get("fields")?
                    .as_array()?
                    .iter()
                    .map(|field| {
                        let name = field.get("name")?.as_str()?.replace('`', "``");
                        // from_json results are nullable regardless.
                        let data_type = spark_json_schema_to_ddl(field.get("type")?)?;
                        Some(format!("`{name}`: {data_type}"))
                    })
                    .collect::<Option<Vec<_>>>()?;
                format!("struct<{}>", fields.join(", "))
            }
            "array" => format!(
                "array<{}>",
                spark_json_schema_to_ddl(object.get("elementType")?)?
            ),
            "map" => format!(
                "map<{}, {}>",
                spark_json_schema_to_ddl(object.get("keyType")?)?,
                spark_json_schema_to_ddl(object.get("valueType")?)?
            ),
            _ => return None,
        },
        _ => return None,
    })
}

pub fn parse_spark_json_schema(ddl: &str) -> Result<JsonSchema, SchemaError> {
    if ddl.trim_start().starts_with('{') {
        if let Some(converted) = serde_json::from_str(ddl)
            .ok()
            .and_then(|value| spark_json_schema_to_ddl(&value))
        {
            return parse_spark_json_schema(&converted);
        }
    }
    parse_single_spark_json_schema(ddl).or_else(|error| {
        // Spark also takes a DDL field list (`a INT, b DOUBLE`) as a struct.
        parse_single_spark_json_schema(&format!("struct<{ddl}>")).map_err(|_| error)
    })
}

fn parse_single_spark_json_schema(ddl: &str) -> Result<JsonSchema, SchemaError> {
    let mut parser = DdlParser::new(ddl);
    let schema = parser.parse_type()?;
    parser.skip_whitespace();
    if !parser.is_eof() {
        return Err(parser.error("unexpected trailing schema text"));
    }
    Ok(schema)
}

/// Parses one JSON value against a constant schema.
///
/// The result is a normalized JSON value with unsupported/mismatched fields
/// replaced by JSON null. Malformed input in PERMISSIVE mode yields a struct
/// with all schema fields set to null; malformed top-level arrays/maps yield
/// `None`. This deliberately omits corrupt-record columns and FAILFAST mode.
#[cfg(test)]
pub fn parse_json_value(input: Option<&str>, schema: &JsonSchema) -> Option<Value> {
    let input = input?;
    let value = match serde_json::from_str::<Value>(input) {
        Ok(value) => value,
        Err(_) => return permissive_corrupt_value(schema),
    };
    if value.is_null() {
        return None;
    }
    normalize_value(&value, schema, &JsonParseOptions::default())
        .or_else(|| permissive_corrupt_value(schema))
}

fn parse_json_array_failfast(
    input: Option<&str>,
    schema: &JsonSchema,
    options: &JsonParseOptions,
) -> Result<ArrayRef, String> {
    let Some(input) = input else {
        return Ok(new_null_array(&arrow_data_type(schema), 1));
    };
    let value = serde_json::from_str::<Value>(input).map_err(|_| malformed_record(schema))?;
    if value.is_null() {
        return Ok(new_null_array(&arrow_data_type(schema), 1));
    }
    if !value_matches_schema(&value, schema, options) {
        return Err(malformed_record(schema));
    }
    let normalized =
        normalize_value(&value, schema, options).ok_or_else(|| malformed_record(schema))?;
    make_arrow_array(&arrow_data_type(schema), &[normalized])
}

/// Spark's FAILFAST error. The record shown is the partial row, one value
/// per STRUCT field.
// ponytail: always nulls; Spark shows the fields parsed before a type
// mismatch (`[1,null]`), exact only for malformed JSON.
fn malformed_record(schema: &JsonSchema) -> String {
    let fields = match schema {
        JsonSchema::Struct(fields) => fields.len(),
        _ => 1,
    };
    format!(
        "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: [{}].\nParse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.  SQLSTATE: 22023",
        vec!["null"; fields].join(",")
    )
}

/// Applies Spark's lenient JSON parser options to `input` so serde_json can
/// read it. `enabled` reports a flag set by the user, else its Spark default.
pub(crate) fn normalize_lenient_json(
    input: &str,
    enabled: &dyn Fn(&str) -> Option<bool>,
) -> String {
    let flag = |name: &str, default: bool| enabled(name).unwrap_or(default);
    let mut text = input.to_owned();
    if flag("allowComments", false) {
        text = strip_json_comments(&text);
    }
    if flag("allowUnquotedFieldNames", false) {
        text = quote_unquoted_json_field_names(&text);
    }
    if flag("allowSingleQuotes", true) {
        text = normalize_single_quoted_json(&text);
    }
    text = normalize_backslash_escapes(&text, flag("allowBackslashEscapingAnyCharacter", false));
    text = normalize_unquoted_control_chars(&text, flag("allowUnquotedControlChars", false));
    normalize_numeric_leading_zeros(&text, flag("allowNumericLeadingZeros", false))
}

/// Option names understood by [`normalize_lenient_json`].
pub(crate) const LENIENT_JSON_OPTIONS: [&str; 6] = [
    "allowComments",
    "allowUnquotedFieldNames",
    "allowSingleQuotes",
    "allowBackslashEscapingAnyCharacter",
    "allowUnquotedControlChars",
    "allowNumericLeadingZeros",
];

fn parse_json_array_with_options(
    input: Option<&str>,
    schema: &JsonSchema,
    options: JsonParseOptions,
) -> Result<ArrayRef, String> {
    let Some(input) = input else {
        return Ok(new_null_array(&arrow_data_type(schema), 1));
    };
    let normalized_input = if options.allow_comments {
        strip_json_comments(input)
    } else {
        input.to_owned()
    };
    let normalized_input = if options.allow_unquoted_field_names {
        quote_unquoted_json_field_names(&normalized_input)
    } else {
        normalized_input
    };
    let normalized_input = if options.allow_single_quotes {
        normalize_single_quoted_json(&normalized_input)
    } else {
        normalized_input
    };
    let normalized_input = normalize_backslash_escapes(
        &normalized_input,
        options.allow_backslash_escaping_any_character,
    );
    let normalized_input =
        normalize_unquoted_control_chars(&normalized_input, options.allow_unquoted_control_chars);
    let normalized_input =
        normalize_non_numeric_numbers(&normalized_input, options.allow_non_numeric_numbers);
    let normalized_input =
        normalize_numeric_leading_zeros(&normalized_input, options.allow_numeric_leading_zeros);
    if options.failfast {
        parse_json_array_failfast(Some(&normalized_input), schema, &options)
    } else {
        match serde_json::from_str::<Value>(&normalized_input) {
            Ok(value) if value.is_null() => Ok(new_null_array(&arrow_data_type(schema), 1)),
            Ok(value) => {
                let has_type_error = !value_matches_schema(&value, schema, &options);
                let Some(mut normalized) = normalize_value(&value, schema, &options) else {
                    let corrupt = permissive_corrupt_value_with_record(
                        schema,
                        &options.corrupt_record_column,
                        input,
                    );
                    return match corrupt {
                        Some(value) => make_arrow_array(&arrow_data_type(schema), &[value]),
                        None => Ok(new_null_array(&arrow_data_type(schema), 1)),
                    };
                };
                if has_type_error {
                    add_corrupt_record(
                        &mut normalized,
                        schema,
                        &options.corrupt_record_column,
                        input,
                    );
                }
                make_arrow_array(&arrow_data_type(schema), &[normalized])
            }
            Err(_) => {
                let value = permissive_corrupt_value_with_record(
                    schema,
                    &options.corrupt_record_column,
                    input,
                );
                match value {
                    Some(value) => make_arrow_array(&arrow_data_type(schema), &[value]),
                    None => Ok(new_null_array(&arrow_data_type(schema), 1)),
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub fn parse_json_array(input: Option<&str>, schema: &JsonSchema) -> Result<ArrayRef, String> {
    parse_json_array_with_options(input, schema, JsonParseOptions::default())
}

fn normalize_single_quoted_json(input: &str) -> String {
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if in_single_quote {
            match current {
                '\\' if index + 1 < characters.len() => {
                    let escaped = characters[index + 1];
                    if escaped == '\'' {
                        output.push('\'');
                    } else if escaped == '"' {
                        output.push_str("\\\"");
                    } else {
                        output.push('\\');
                        output.push(escaped);
                    }
                    index += 2;
                }
                '"' => {
                    output.push_str("\\\"");
                    index += 1;
                }
                '\'' => {
                    output.push('"');
                    in_single_quote = false;
                    index += 1;
                }
                other => {
                    output.push(other);
                    index += 1;
                }
            }
            continue;
        }
        if in_double_quote {
            output.push(current);
            if current == '\\' && index + 1 < characters.len() {
                index += 1;
                output.push(characters[index]);
            } else if current == '"' {
                in_double_quote = false;
            }
            index += 1;
            continue;
        }
        match current {
            '"' => {
                output.push(current);
                in_double_quote = true;
            }
            '\'' => {
                output.push('"');
                in_single_quote = true;
            }
            other => output.push(other),
        }
        index += 1;
    }
    output
}

fn normalize_numeric_leading_zeros(input: &str, enabled: bool) -> String {
    if !enabled {
        return input.to_owned();
    }
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if in_string {
            output.push(current);
            if escaped {
                escaped = false;
            } else if current == '\\' {
                escaped = true;
            } else if current == '"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if current == '"' {
            in_string = true;
            output.push(current);
            index += 1;
            continue;
        }

        let number_start = current.is_ascii_digit()
            || (current == '-' && characters.get(index + 1).is_some_and(char::is_ascii_digit));
        if !number_start {
            output.push(current);
            index += 1;
            continue;
        }

        let token_start = index;
        if characters[index] == '-' {
            index += 1;
        }
        let integer_start = index;
        while characters.get(index).is_some_and(char::is_ascii_digit) {
            index += 1;
        }
        let integer_end = index;
        if characters.get(index) == Some(&'.') {
            index += 1;
            while characters.get(index).is_some_and(char::is_ascii_digit) {
                index += 1;
            }
        }
        if matches!(characters.get(index), Some('e' | 'E')) {
            index += 1;
            if matches!(characters.get(index), Some('+' | '-')) {
                index += 1;
            }
            while characters.get(index).is_some_and(char::is_ascii_digit) {
                index += 1;
            }
        }

        if integer_end - integer_start > 1 && characters[integer_start] == '0' {
            if characters[token_start] == '-' {
                output.push('-');
            }
            let significant_start = (integer_start..integer_end)
                .find(|position| characters[*position] != '0')
                .unwrap_or(integer_end - 1);
            output.extend(characters[significant_start..integer_end].iter());
            output.extend(characters[integer_end..index].iter());
        } else {
            output.extend(characters[token_start..index].iter());
        }
    }
    output
}

fn strip_json_comments(input: &str) -> String {
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut escaped = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if in_single_quote || in_double_quote {
            output.push(current);
            if escaped {
                escaped = false;
            } else if current == '\\' {
                escaped = true;
            } else if in_single_quote && current == '\'' {
                in_single_quote = false;
            } else if in_double_quote && current == '"' {
                in_double_quote = false;
            }
            index += 1;
            continue;
        }
        if current == '"' {
            in_double_quote = true;
            output.push(current);
            index += 1;
            continue;
        }
        if current == '\'' {
            in_single_quote = true;
            output.push(current);
            index += 1;
            continue;
        }
        if current == '/' && characters.get(index + 1) == Some(&'/') {
            index += 2;
            while index < characters.len() && characters[index] != '\n' {
                index += 1;
            }
            if index < characters.len() {
                output.push('\n');
                index += 1;
            }
            continue;
        }
        if current == '/' && characters.get(index + 1) == Some(&'*') {
            output.push(' ');
            index += 2;
            let mut closed = false;
            while index + 1 < characters.len() {
                if characters[index] == '*' && characters[index + 1] == '/' {
                    index += 2;
                    closed = true;
                    break;
                }
                if characters[index] == '\n' {
                    output.push('\n');
                }
                index += 1;
            }
            if !closed {
                output.push_str("/*");
                break;
            }
            continue;
        }
        output.push(current);
        index += 1;
    }
    output
}

fn quote_unquoted_json_field_names(input: &str) -> String {
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut object_stack = Vec::new();
    let mut expect_key_stack = Vec::new();
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut escaped = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if in_single_quote || in_double_quote {
            output.push(current);
            if escaped {
                escaped = false;
            } else if current == '\\' {
                escaped = true;
            } else if in_single_quote && current == '\'' {
                in_single_quote = false;
            } else if in_double_quote && current == '"' {
                in_double_quote = false;
            }
            index += 1;
            continue;
        }

        if object_stack.last() == Some(&true)
            && expect_key_stack.last() == Some(&true)
            && is_unquoted_field_name_start(current)
        {
            let start = index;
            while characters
                .get(index)
                .is_some_and(|character| is_unquoted_field_name_part(*character))
            {
                index += 1;
            }
            let mut colon = index;
            while characters
                .get(colon)
                .is_some_and(|character| character.is_ascii_whitespace())
            {
                colon += 1;
            }
            if characters.get(colon) == Some(&':') {
                output.push('"');
                output.extend(characters[start..index].iter());
                output.push('"');
            } else {
                output.extend(characters[start..index].iter());
            }
            continue;
        }

        match current {
            '"' => in_double_quote = true,
            '\'' => in_single_quote = true,
            '{' => {
                object_stack.push(true);
                expect_key_stack.push(true);
            }
            '[' => {
                object_stack.push(false);
                expect_key_stack.push(false);
            }
            '}' | ']' => {
                object_stack.pop();
                expect_key_stack.pop();
            }
            ',' if object_stack.last() == Some(&true) => {
                if let Some(expect_key) = expect_key_stack.last_mut() {
                    *expect_key = true;
                }
            }
            ':' if object_stack.last() == Some(&true) => {
                if let Some(expect_key) = expect_key_stack.last_mut() {
                    *expect_key = false;
                }
            }
            _ => {}
        }
        output.push(current);
        index += 1;
    }
    output
}

fn is_unquoted_field_name_start(character: char) -> bool {
    use unicode_general_category::GeneralCategory::{
        ConnectorPunctuation, CurrencySymbol, LetterNumber, LowercaseLetter, ModifierLetter,
        OtherLetter, TitlecaseLetter, UppercaseLetter,
    };

    matches!(
        unicode_general_category::get_general_category(character),
        UppercaseLetter
            | LowercaseLetter
            | TitlecaseLetter
            | ModifierLetter
            | OtherLetter
            | LetterNumber
            | CurrencySymbol
            | ConnectorPunctuation
    ) || matches!(character, '$' | '_')
}

fn is_unquoted_field_name_part(character: char) -> bool {
    use unicode_general_category::GeneralCategory::{
        DecimalNumber, EnclosingMark, Format, NonspacingMark, SpacingMark,
    };

    is_unquoted_field_name_start(character)
        || matches!(
            unicode_general_category::get_general_category(character),
            DecimalNumber | NonspacingMark | SpacingMark | EnclosingMark | Format
        )
}

/// Whether `text` is the string [`normalize_non_numeric_numbers`] put in
/// place of a `NaN`/`Infinity` token.
pub(crate) fn is_non_numeric_sentinel(text: &str) -> bool {
    [JSON_NAN_SENTINEL, JSON_POS_INF_SENTINEL, JSON_NEG_INF_SENTINEL].contains(&text)
}

/// The token a sentinel stands for, for error messages.
pub(crate) fn non_numeric_token(sentinel: &str) -> &'static str {
    match sentinel {
        JSON_NAN_SENTINEL => "NaN",
        JSON_NEG_INF_SENTINEL => "-Infinity",
        _ => "Infinity",
    }
}

pub(crate) fn normalize_non_numeric_numbers(input: &str, enabled: bool) -> String {
    if !enabled {
        return input.to_owned();
    }
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if in_string {
            output.push(current);
            if escaped {
                escaped = false;
            } else if current == '\\' {
                escaped = true;
            } else if current == '"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if current == '"' {
            in_string = true;
            output.push(current);
            index += 1;
            continue;
        }

        let previous_is_boundary = index == 0
            || characters[index - 1].is_ascii_whitespace()
            || matches!(characters[index - 1], '[' | '{' | ',' | ':');
        if previous_is_boundary {
            let candidates = [
                ("-Infinity", JSON_NEG_INF_SENTINEL),
                ("-INF", JSON_NEG_INF_SENTINEL),
                ("+Infinity", JSON_POS_INF_SENTINEL),
                ("+INF", JSON_POS_INF_SENTINEL),
                ("Infinity", JSON_POS_INF_SENTINEL),
                ("NaN", JSON_NAN_SENTINEL),
            ];
            let matched = candidates.iter().find(|(token, _)| {
                characters[index..].starts_with(&token.chars().collect::<Vec<_>>())
                    && characters
                        .get(index + token.chars().count())
                        .is_none_or(|next| {
                            next.is_ascii_whitespace() || matches!(next, ',' | ']' | '}')
                        })
            });
            if let Some((token, sentinel)) = matched {
                output.push_str(
                    &serde_json::to_string(sentinel).expect("string sentinel serializes"),
                );
                index += token.chars().count();
                continue;
            }
        }
        output.push(current);
        index += 1;
    }
    output
}

fn json_number_as_f64(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| match value.as_str()? {
        JSON_NAN_SENTINEL => Some(f64::NAN),
        JSON_POS_INF_SENTINEL => Some(f64::INFINITY),
        JSON_NEG_INF_SENTINEL => Some(f64::NEG_INFINITY),
        _ => None,
    })
}

pub(crate) fn parse_json_date(value: &str, format: Option<&str>) -> Option<i32> {
    let date = NaiveDate::parse_from_str(value, format.unwrap_or("%Y-%m-%d")).ok()?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from(date.signed_duration_since(epoch).num_days()).ok()
}

pub(crate) fn parse_json_timestamp_ntz(value: &str, format: Option<&str>) -> Option<i64> {
    let timestamp = if let Some(format) = format {
        // A date-only pattern such as dd/MM/yyyy means midnight.
        chrono::NaiveDateTime::parse_from_str(value, format)
            .ok()
            .or_else(|| {
                chrono::NaiveDate::parse_from_str(value, format)
                    .ok()
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
            })
    } else {
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
            .iter()
            .find_map(|format| chrono::NaiveDateTime::parse_from_str(value, format).ok())
    };
    timestamp.map(|timestamp| timestamp.and_utc().timestamp_micros())
}

pub(crate) fn parse_json_timestamp_ltz(
    value: &str,
    format: Option<&str>,
    session_timezone: Option<&str>,
) -> Option<i64> {
    if let Some(format) = format {
        if let Ok(timestamp) = chrono::DateTime::parse_from_str(value, format) {
            return Some(timestamp.timestamp_micros());
        }
    } else if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(timestamp.timestamp_micros());
    }

    let timestamp = if let Some(format) = format {
        NaiveDateTime::parse_from_str(value, format)
            .ok()
            .or_else(|| {
                NaiveDate::parse_from_str(value, format)
                    .ok()
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
            })
    } else {
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
            .iter()
            .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
    }?;
    local_timestamp_micros(timestamp, session_timezone.unwrap_or("UTC"))
}

fn local_timestamp_micros(timestamp: NaiveDateTime, timezone: &str) -> Option<i64> {
    if let Ok(timezone) = timezone.parse::<chrono_tz::Tz>() {
        return match timezone.from_local_datetime(&timestamp) {
            LocalResult::Single(value) => Some(value.timestamp_micros()),
            LocalResult::Ambiguous(first, second) => {
                Some(first.timestamp_micros().min(second.timestamp_micros()))
            }
            LocalResult::None => None,
        };
    }
    let offset = parse_json_fixed_offset(timezone)?;
    timestamp
        .and_local_timezone(offset)
        .single()
        .map(|value| value.timestamp_micros())
}

fn parse_json_fixed_offset(timezone: &str) -> Option<chrono::FixedOffset> {
    if matches!(timezone, "UTC" | "Etc/UTC" | "Z") {
        return chrono::FixedOffset::east_opt(0);
    }
    let bytes = timezone.as_bytes();
    if bytes.len() != 6 || !matches!(bytes[0], b'+' | b'-') || bytes[3] != b':' {
        return None;
    }
    let hours = timezone[1..3].parse::<i32>().ok()?;
    let minutes = timezone[4..6].parse::<i32>().ok()?;
    if hours > 23 || minutes > 59 {
        return None;
    }
    let magnitude = hours
        .checked_mul(3_600)?
        .checked_add(minutes.checked_mul(60)?)?;
    chrono::FixedOffset::east_opt(if bytes[0] == b'-' {
        -magnitude
    } else {
        magnitude
    })
}

fn parse_json_time(value: &str, precision: u8, format: Option<&str>) -> Option<i64> {
    use chrono::Timelike;

    let time = chrono::NaiveTime::parse_from_str(value, format.unwrap_or("%H:%M:%S%.f")).ok()?;
    let nanoseconds =
        i64::from(time.num_seconds_from_midnight()) * 1_000_000_000 + i64::from(time.nanosecond());
    if precision > 6 {
        let factor = 10_i64.pow(u32::from(9 - precision));
        Some(nanoseconds / factor * factor)
    } else {
        let micros = nanoseconds / 1_000;
        let factor = 10_i64.pow(u32::from(6 - precision));
        Some(micros / factor * factor)
    }
}

fn json_decimal_unscaled(value: &Value, precision: u8, scale: u8) -> Option<i128> {
    let number = value.as_number()?;
    let decimal = number
        .to_string()
        .parse::<BigDecimal>()
        .ok()?
        .with_scale_round(i64::from(scale), RoundingMode::HalfUp);
    let (coefficient, exponent) = decimal.as_bigint_and_exponent();
    if exponent != i64::from(scale) {
        return None;
    }
    let coefficient_text = coefficient.to_string();
    let digits = coefficient_text.trim_start_matches('-').len();
    if digits > usize::from(precision) {
        return None;
    }
    coefficient_text.parse::<i128>().ok()
}

fn normalize_backslash_escapes(input: &str, enabled: bool) -> String {
    if !enabled {
        return input.to_owned();
    }
    let characters = input.chars().collect::<Vec<_>>();
    let mut output = String::with_capacity(input.len());
    let mut in_string = false;
    let mut index = 0;
    while index < characters.len() {
        let current = characters[index];
        if !in_string {
            output.push(current);
            if current == '"' {
                in_string = true;
            }
            index += 1;
            continue;
        }
        if current == '\\' && index + 1 < characters.len() {
            let escaped = characters[index + 1];
            if matches!(
                escaped,
                '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' | 'u'
            ) {
                output.push(current);
            }
            output.push(escaped);
            index += 2;
            continue;
        }
        output.push(current);
        if current == '"' {
            in_string = false;
        }
        index += 1;
    }
    output
}

fn normalize_unquoted_control_chars(input: &str, enabled: bool) -> String {
    if !enabled {
        return input.to_owned();
    }
    let mut output = String::with_capacity(input.len());
    let mut in_string = false;
    let mut escaped = false;
    for current in input.chars() {
        if in_string && !escaped && current <= '\u{001f}' {
            output.push_str(&format!("\\u{:04x}", current as u32));
            continue;
        }
        output.push(current);
        if in_string {
            if escaped {
                escaped = false;
            } else if current == '\\' {
                escaped = true;
            } else if current == '"' {
                in_string = false;
            }
        } else if current == '"' {
            in_string = true;
        }
    }
    output
}

fn value_matches_schema(value: &Value, schema: &JsonSchema, options: &JsonParseOptions) -> bool {
    if value.is_null() {
        return true;
    }
    match schema {
        JsonSchema::Boolean => value.is_boolean(),
        JsonSchema::Byte => value
            .as_i64()
            .is_some_and(|number| i8::try_from(number).is_ok()),
        JsonSchema::Short => value
            .as_i64()
            .is_some_and(|number| i16::try_from(number).is_ok()),
        JsonSchema::Int => value
            .as_i64()
            .is_some_and(|number| i32::try_from(number).is_ok()),
        JsonSchema::Long => value.as_i64().is_some(),
        JsonSchema::Float | JsonSchema::Double => json_number_as_f64(value).is_some(),
        JsonSchema::Date => value
            .as_str()
            .and_then(|value| parse_json_date(value, options.date_format.as_deref()))
            .is_some(),
        JsonSchema::Binary => value.as_str().is_some_and(|value| {
            base64::engine::general_purpose::STANDARD
                .decode(value.as_bytes())
                .is_ok()
        }),
        JsonSchema::TimestampLtz => value
            .as_str()
            .and_then(|value| {
                parse_json_timestamp_ltz(
                    value,
                    options.timestamp_format.as_deref(),
                    options.session_timezone.as_deref(),
                )
            })
            .is_some(),
        JsonSchema::TimestampNtz => value
            .as_str()
            .and_then(|value| {
                parse_json_timestamp_ntz(value, options.timestamp_ntz_format.as_deref())
            })
            .is_some(),
        JsonSchema::Time { precision } => value
            .as_str()
            .and_then(|value| parse_json_time(value, *precision, options.time_format.as_deref()))
            .is_some(),
        JsonSchema::Decimal { precision, scale } => {
            json_decimal_unscaled(value, *precision, *scale).is_some()
        }
        JsonSchema::String => value.is_string(),
        JsonSchema::Array(element) => value.as_array().is_some_and(|items| {
            items
                .iter()
                .all(|item| value_matches_schema(item, element, options))
        }),
        JsonSchema::Map(value_schema) => value.as_object().is_some_and(|items| {
            items
                .values()
                .all(|item| value_matches_schema(item, value_schema, options))
        }),
        JsonSchema::Struct(fields) => value.as_object().is_some_and(|object| {
            fields.iter().all(|field| {
                object
                    .get(&field.name)
                    .is_none_or(|item| value_matches_schema(item, &field.schema, options))
            })
        }),
    }
}

pub fn arrow_data_type(schema: &JsonSchema) -> DataType {
    match schema {
        JsonSchema::Boolean => DataType::Boolean,
        JsonSchema::Byte => DataType::Int8,
        JsonSchema::Short => DataType::Int16,
        JsonSchema::Int => DataType::Int32,
        JsonSchema::Long => DataType::Int64,
        JsonSchema::Float => DataType::Float32,
        JsonSchema::Double => DataType::Float64,
        JsonSchema::Date => DataType::Date32,
        JsonSchema::Binary => DataType::Binary,
        JsonSchema::TimestampLtz => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::<str>::from("UTC")))
        }
        JsonSchema::TimestampNtz => DataType::Timestamp(TimeUnit::Microsecond, None),
        JsonSchema::Time { precision } => DataType::Time64(if *precision > 6 {
            TimeUnit::Nanosecond
        } else {
            TimeUnit::Microsecond
        }),
        JsonSchema::Decimal { precision, scale } => {
            DataType::Decimal128(*precision, i8::try_from(*scale).unwrap_or(i8::MAX))
        }
        JsonSchema::String => DataType::Utf8,
        JsonSchema::Array(element) => DataType::List(Arc::new(Field::new(
            "element",
            arrow_data_type(element),
            true,
        ))),
        JsonSchema::Map(value) => {
            let entries = DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", arrow_data_type(value), true)),
            ]));
            DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
        }
        JsonSchema::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|field| {
                    Arc::new(Field::new(
                        field.name.as_str(),
                        arrow_data_type(&field.schema),
                        true,
                    ))
                })
                .collect::<Vec<_>>(),
        )),
    }
}

fn make_arrow_array(data_type: &DataType, values: &[Value]) -> Result<ArrayRef, String> {
    let error = |message: &str| format!("from_json local materializer: {message}");
    match data_type {
        DataType::Boolean => Ok(Arc::new(BooleanArray::from(
            values.iter().map(Value::as_bool).collect::<Vec<_>>(),
        ))),
        DataType::Int8 => Ok(Arc::new(Int8Array::from(
            values
                .iter()
                .map(|value| value.as_i64().and_then(|number| i8::try_from(number).ok()))
                .collect::<Vec<_>>(),
        ))),
        DataType::Int16 => Ok(Arc::new(Int16Array::from(
            values
                .iter()
                .map(|value| value.as_i64().and_then(|number| i16::try_from(number).ok()))
                .collect::<Vec<_>>(),
        ))),
        DataType::Int32 => Ok(Arc::new(Int32Array::from(
            values
                .iter()
                .map(|value| value.as_i64().and_then(|number| i32::try_from(number).ok()))
                .collect::<Vec<_>>(),
        ))),
        DataType::Int64 => Ok(Arc::new(Int64Array::from(
            values.iter().map(Value::as_i64).collect::<Vec<_>>(),
        ))),
        DataType::Float32 => Ok(Arc::new(Float32Array::from(
            values
                .iter()
                .map(|value| json_number_as_f64(value).map(|number| number as f32))
                .collect::<Vec<_>>(),
        ))),
        DataType::Float64 => Ok(Arc::new(Float64Array::from(
            values.iter().map(json_number_as_f64).collect::<Vec<_>>(),
        ))),
        DataType::Date32 => Ok(Arc::new(Date32Array::from(
            values
                .iter()
                .map(|value| value.as_i64().and_then(|days| i32::try_from(days).ok()))
                .collect::<Vec<_>>(),
        ))),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok(Arc::new(
            TimestampMicrosecondArray::from(values.iter().map(Value::as_i64).collect::<Vec<_>>()),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)) => Ok(Arc::new(
            TimestampMicrosecondArray::from(values.iter().map(Value::as_i64).collect::<Vec<_>>())
                .with_timezone_opt(Some(Arc::clone(timezone))),
        )),
        DataType::Time64(TimeUnit::Microsecond) => Ok(Arc::new(Time64MicrosecondArray::from(
            values.iter().map(Value::as_i64).collect::<Vec<_>>(),
        ))),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(Arc::new(Time64NanosecondArray::from(
            values.iter().map(Value::as_i64).collect::<Vec<_>>(),
        ))),
        DataType::Decimal128(precision, scale) => {
            let decimal_scale = u8::try_from(*scale).map_err(|_| {
                error("negative decimal scale is not supported by this JSON schema slice")
            })?;
            let decimal_precision = *precision;
            let values = values
                .iter()
                .map(|value| json_decimal_unscaled(value, decimal_precision, decimal_scale))
                .collect::<Vec<_>>();
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(decimal_precision, *scale)
                .map_err(|error| error.to_string())?;
            Ok(Arc::new(array))
        }
        DataType::Utf8 => {
            let mut builder = StringBuilder::new();
            for value in values {
                if let Some(value) = value.as_str() {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Binary => {
            let mut builder = BinaryBuilder::new();
            for value in values {
                match value.as_str().and_then(|value| {
                    base64::engine::general_purpose::STANDARD
                        .decode(value.as_bytes())
                        .ok()
                }) {
                    Some(value) => builder.append_value(value),
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Struct(fields) => {
            let columns = fields
                .iter()
                .map(|field| {
                    let children = values
                        .iter()
                        .map(|value| {
                            value
                                .as_object()
                                .and_then(|object| object.get(field.name()))
                                .cloned()
                                .unwrap_or(Value::Null)
                        })
                        .collect::<Vec<_>>();
                    make_arrow_array(field.data_type(), &children)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let nulls = values
                .iter()
                .map(|value| !value.is_null())
                .collect::<Vec<_>>();
            Ok(Arc::new(
                StructArray::try_new_with_length(
                    fields.clone(),
                    columns,
                    Some(NullBuffer::from(nulls)),
                    values.len(),
                )
                .map_err(|error| error.to_string())?,
            ))
        }
        DataType::List(field) => {
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut child_values = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            offsets.push(0_i32);
            for value in values {
                if let Some(elements) = value.as_array() {
                    child_values.extend(elements.iter().cloned());
                    valid.push(true);
                } else {
                    valid.push(false);
                }
                offsets.push(
                    i32::try_from(child_values.len())
                        .map_err(|_| error("list value exceeds Arrow i32 offset limit"))?,
                );
            }
            let children = make_arrow_array(field.data_type(), &child_values)?;
            Ok(Arc::new(
                ListArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    children,
                    Some(NullBuffer::from(valid)),
                )
                .map_err(|error| error.to_string())?,
            ))
        }
        DataType::Map(field, ordered) => {
            let DataType::Struct(entry_fields) = field.data_type() else {
                return Err(error("map schema must have an entries struct"));
            };
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut keys = Vec::new();
            let mut map_values = Vec::new();
            let mut valid = Vec::with_capacity(values.len());
            offsets.push(0_i32);
            for value in values {
                if let Some(entries) = value.as_object() {
                    for (key, value) in entries {
                        keys.push(Value::String(key.clone()));
                        map_values.push(value.clone());
                    }
                    valid.push(true);
                } else {
                    valid.push(false);
                }
                offsets.push(
                    i32::try_from(keys.len())
                        .map_err(|_| error("map value exceeds Arrow i32 offset limit"))?,
                );
            }
            let key_array = make_arrow_array(entry_fields[0].data_type(), &keys)?;
            let value_array = make_arrow_array(entry_fields[1].data_type(), &map_values)?;
            let entries =
                StructArray::try_new(entry_fields.clone(), vec![key_array, value_array], None)
                    .map_err(|error| error.to_string())?;
            Ok(Arc::new(
                MapArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    entries,
                    Some(NullBuffer::from(valid)),
                    *ordered,
                )
                .map_err(|error| error.to_string())?,
            ))
        }
        other => Err(error(&format!("unsupported Arrow output type {other}"))),
    }
}

/// Native `from_json` scalar UDF for a constant DDL schema.
///
/// The native slice supports struct/array/map schemas and primitive bool,
/// signed integer, float/double and string fields. Its option map supports
/// Spark's PERMISSIVE and FAILFAST modes and its default single-quote
/// handling; other JSON parser options are rejected until implemented.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromJsonFunction {
    signature: Signature,
}

impl FromJsonFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }

    fn string_type(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    }

    fn scalar_string(value: &ScalarValue) -> Option<&str> {
        match value {
            ScalarValue::Utf8(Some(value))
            | ScalarValue::LargeUtf8(Some(value))
            | ScalarValue::Utf8View(Some(value)) => Some(value),
            _ => None,
        }
    }

    fn schema_from_scalar(value: Option<&ScalarValue>) -> Result<JsonSchema> {
        let schema = value.and_then(Self::scalar_string).ok_or_else(|| {
            DataFusionError::Plan(
                "from_json schema must be a non-null constant Spark DDL string".into(),
            )
        })?;
        parse_spark_json_schema(schema)
            .map_err(|error| DataFusionError::Plan(format!("from_json schema: {error}")))
    }

    fn check_argument_fields(fields: &[Arc<Field>]) -> Result<()> {
        if fields.len() != 2 && fields.len() != 3 {
            return Err(DataFusionError::Plan(format!(
                "from_json expects 2 or 3 arguments, got {}",
                fields.len()
            )));
        }
        if fields[0].data_type() != &DataType::Null && !Self::string_type(fields[0].data_type()) {
            return Err(DataFusionError::Plan(format!(
                "from_json JSON input must be STRING, got {}",
                fields[0].data_type()
            )));
        }
        if !Self::string_type(fields[1].data_type()) {
            return Err(DataFusionError::Plan(format!(
                "from_json schema must be STRING, got {}",
                fields[1].data_type()
            )));
        }
        if fields.len() == 3 {
            match fields[2].data_type() {
                DataType::Map(entries, _) => match entries.data_type() {
                    DataType::Struct(map_fields)
                        if map_fields.len() == 2
                            && Self::string_type(map_fields[0].data_type())
                            && Self::string_type(map_fields[1].data_type()) => {}
                    _ => {
                        return Err(DataFusionError::Plan(
                            "from_json options must be MAP<STRING, STRING>".into(),
                        ));
                    }
                },
                DataType::Null => {}
                other => {
                    return Err(DataFusionError::Plan(format!(
                        "from_json options must be MAP<STRING, STRING> or NULL, got {other}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn string_at(array: &dyn datafusion::arrow::array::Array, row: usize) -> Option<&str> {
        if array.is_null(row) {
            return None;
        }
        match array.data_type() {
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|array| array.value(row)),
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .map(|array| array.value(row)),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .map(|array| array.value(row)),
            _ => None,
        }
    }

    fn parse_options(options: &ColumnarValue, rows: usize) -> Result<Vec<JsonParseOptions>> {
        let mut modes = vec![JsonParseOptions::default(); rows];
        if options.data_type() == DataType::Null {
            return Ok(modes);
        }
        let array = options.clone().into_array(rows)?;
        let options = array
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| DataFusionError::Internal("from_json options must be a map".into()))?;
        for (row, parse_options) in modes.iter_mut().enumerate() {
            if options.is_null(row) || options.value_length(row) == 0 {
                continue;
            }
            let entries = options.value(row);
            let keys = entries.column(0);
            let values = entries.column(1);
            for index in 0..entries.len() {
                let key = Self::string_at(keys.as_ref(), index).ok_or_else(|| {
                    DataFusionError::Execution(
                        "from_json option names must be non-null strings".into(),
                    )
                })?;
                let value = Self::string_at(values.as_ref(), index).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "from_json option {key:?} must have a non-null string value"
                    ))
                })?;
                if key.eq_ignore_ascii_case("mode") {
                    if value.eq_ignore_ascii_case("PERMISSIVE") {
                        parse_options.failfast = false;
                    } else if value.eq_ignore_ascii_case("FAILFAST") {
                        parse_options.failfast = true;
                    } else if value.eq_ignore_ascii_case("DROPMALFORMED") {
                        return Err(DataFusionError::Execution(
                            "from_json does not support DROPMALFORMED mode".into(),
                        ));
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json mode must be PERMISSIVE or FAILFAST, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowSingleQuotes") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_single_quotes = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_single_quotes = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowSingleQuotes must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("columnNameOfCorruptRecord") {
                    parse_options.corrupt_record_column = value.to_owned();
                } else if key.eq_ignore_ascii_case("dateFormat") {
                    parse_options.date_format = Some(
                        crate::to_json::ToJsonFunction::date_format_to_chrono(value).map_err(
                            |error| {
                                DataFusionError::Execution(format!(
                                    "from_json option dateFormat is invalid: {error}"
                                ))
                            },
                        )?,
                    );
                } else if key.eq_ignore_ascii_case("timeFormat") {
                    parse_options.time_format = Some(
                        crate::to_json::ToJsonFunction::time_format_to_chrono(value).map_err(
                            |error| {
                                DataFusionError::Execution(format!(
                                    "from_json option timeFormat is invalid: {error}"
                                ))
                            },
                        )?,
                    );
                } else if key.eq_ignore_ascii_case("timestampFormat") {
                    parse_options.timestamp_format = Some(
                        crate::to_json::ToJsonFunction::timestamp_format_to_chrono(value).map_err(
                            |error| {
                                DataFusionError::Execution(format!(
                                    "from_json option timestampFormat is invalid: {error}"
                                ))
                            },
                        )?,
                    );
                } else if key.eq_ignore_ascii_case("timestampNTZFormat") {
                    parse_options.timestamp_ntz_format = Some(
                        crate::to_json::ToJsonFunction::timestamp_format_to_chrono(value).map_err(
                            |error| {
                                DataFusionError::Execution(format!(
                                    "from_json option timestampNTZFormat is invalid: {error}"
                                ))
                            },
                        )?,
                    );
                } else if key.eq_ignore_ascii_case("allowNumericLeadingZeros") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_numeric_leading_zeros = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_numeric_leading_zeros = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowNumericLeadingZeros must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowComments") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_comments = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_comments = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowComments must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowUnquotedFieldNames") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_unquoted_field_names = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_unquoted_field_names = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowUnquotedFieldNames must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowBackslashEscapingAnyCharacter") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_backslash_escaping_any_character = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_backslash_escaping_any_character = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowBackslashEscapingAnyCharacter must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowNonNumericNumbers") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_non_numeric_numbers = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_non_numeric_numbers = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowNonNumericNumbers must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("allowUnquotedControlChars") {
                    if value.eq_ignore_ascii_case("true") {
                        parse_options.allow_unquoted_control_chars = true;
                    } else if value.eq_ignore_ascii_case("false") {
                        parse_options.allow_unquoted_control_chars = false;
                    } else {
                        return Err(DataFusionError::Execution(format!(
                            "from_json option allowUnquotedControlChars must be true or false, got {value:?}"
                        )));
                    }
                } else if key.eq_ignore_ascii_case("multiLine")
                    || key.eq_ignore_ascii_case("encoding")
                    || key.eq_ignore_ascii_case("lineSep")
                {
                    // Spark documents these options as ignored by JSON built-in
                    // functions, even though the file reader consumes them.
                } else {
                    return Err(DataFusionError::Execution(format!(
                        "from_json option {key:?} is not supported by this native slice"
                    )));
                }
            }
        }
        Ok(modes)
    }
}

impl ScalarUDFImpl for FromJsonFunction {
    fn name(&self) -> &str {
        "from_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Plan(
            "from_json requires a constant schema string; return type is derived from the schema argument".into(),
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        Self::check_argument_fields(args.arg_fields)?;
        let schema_scalar = args.scalar_arguments.get(1).copied().flatten();
        let schema = Self::schema_from_scalar(schema_scalar)?;
        Ok(Arc::new(Field::new(
            self.name(),
            arrow_data_type(&schema),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "from_json expects 2 or 3 arguments, got {}",
                args.args.len()
            )));
        }
        let schema_value = match &args.args[1] {
            ColumnarValue::Scalar(value) => value,
            ColumnarValue::Array(_) => {
                return Err(DataFusionError::Execution(
                    "from_json schema must be a constant Spark DDL string".into(),
                ));
            }
        };
        let schema_text = Self::scalar_string(schema_value).ok_or_else(|| {
            DataFusionError::Execution("from_json schema must be a non-null constant STRING".into())
        })?;
        let schema = parse_spark_json_schema(schema_text)
            .map_err(|error| DataFusionError::Plan(format!("from_json schema: {error}")))?;
        let output_type = arrow_data_type(&schema);
        if args.return_type() != &output_type {
            return Err(DataFusionError::Internal(format!(
                "from_json return type {} does not match schema type {output_type}",
                args.return_type()
            )));
        }

        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result { 1 } else { args.number_rows };
        if rows > MAX_INPUT_ROWS {
            return Err(DataFusionError::Execution(format!(
                "from_json input exceeds local row limit of {MAX_INPUT_ROWS}"
            )));
        }
        if rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&output_type)));
        }

        let mut parse_options = if args.args.len() == 3 {
            Self::parse_options(&args.args[2], rows)?
        } else {
            vec![JsonParseOptions::default(); rows]
        };
        let session_timezone = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|timezone| timezone.to_string())
            .unwrap_or_else(|| "UTC".to_owned());
        for options in &mut parse_options {
            options.session_timezone = Some(session_timezone.clone());
        }
        let input = args.args[0].clone().into_array(rows)?;
        if input.get_array_memory_size() > MAX_INPUT_BYTES {
            return Err(DataFusionError::Execution(format!(
                "from_json input exceeds local batch limit of {MAX_INPUT_BYTES} bytes"
            )));
        }

        let mut rows_out = Vec::with_capacity(rows);
        let mut output_bytes = 0_usize;
        for (row, parse_options) in parse_options.into_iter().enumerate() {
            let value = Self::string_at(input.as_ref(), row);
            let parsed = parse_json_array_with_options(value, &schema, parse_options)
                .map_err(DataFusionError::Execution)?;
            output_bytes = output_bytes.saturating_add(parsed.get_array_memory_size());
            if output_bytes > MAX_INPUT_BYTES {
                return Err(DataFusionError::Execution(format!(
                    "from_json output exceeds local batch limit of {MAX_INPUT_BYTES} bytes"
                )));
            }
            rows_out.push(parsed);
        }
        let output = if rows_out.len() == 1 {
            rows_out.pop().unwrap()
        } else {
            let refs = rows_out
                .iter()
                .map(|array| array.as_ref() as &dyn datafusion::arrow::array::Array)
                .collect::<Vec<_>>();
            datafusion::arrow::compute::concat(&refs)?
        };
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn permissive_corrupt_value(schema: &JsonSchema) -> Option<Value> {
    let JsonSchema::Struct(fields) = schema else {
        return None;
    };
    let mut object = Map::new();
    for field in fields {
        object.insert(field.name.clone(), Value::Null);
    }
    Some(Value::Object(object))
}

fn permissive_corrupt_value_with_record(
    schema: &JsonSchema,
    corrupt_record_column: &str,
    input: &str,
) -> Option<Value> {
    let mut value = permissive_corrupt_value(schema)?;
    add_corrupt_record(&mut value, schema, corrupt_record_column, input);
    Some(value)
}

fn add_corrupt_record(
    value: &mut Value,
    schema: &JsonSchema,
    corrupt_record_column: &str,
    input: &str,
) {
    let JsonSchema::Struct(fields) = schema else {
        return;
    };
    if fields
        .iter()
        .any(|field| field.name == corrupt_record_column && field.schema == JsonSchema::String)
    {
        if let Some(object) = value.as_object_mut() {
            object.insert(
                corrupt_record_column.to_owned(),
                Value::String(input.to_owned()),
            );
        }
    }
}

fn normalize_value(
    value: &Value,
    schema: &JsonSchema,
    options: &JsonParseOptions,
) -> Option<Value> {
    if value.is_null() {
        return Some(Value::Null);
    }
    match schema {
        JsonSchema::Boolean => value.as_bool().map(Value::Bool),
        JsonSchema::Byte => value
            .as_i64()
            .filter(|number| i8::try_from(*number).is_ok())
            .map(|number| Value::Number(Number::from(number))),
        JsonSchema::Short => value
            .as_i64()
            .filter(|number| i16::try_from(*number).is_ok())
            .map(|number| Value::Number(Number::from(number))),
        JsonSchema::Int => value
            .as_i64()
            .filter(|number| i32::try_from(*number).is_ok())
            .map(|number| Value::Number(Number::from(number))),
        JsonSchema::Long => value
            .as_i64()
            .map(|number| Value::Number(Number::from(number))),
        JsonSchema::Float | JsonSchema::Double => {
            if matches!(
                value.as_str(),
                Some(JSON_NAN_SENTINEL | JSON_POS_INF_SENTINEL | JSON_NEG_INF_SENTINEL)
            ) {
                Some(value.clone())
            } else {
                value.as_f64().and_then(Number::from_f64).map(Value::Number)
            }
        }
        JsonSchema::Date => value
            .as_str()
            .and_then(|text| parse_json_date(text, options.date_format.as_deref()))
            .map(|days| Value::Number(Number::from(days))),
        JsonSchema::Binary => value.as_str().map(|text| Value::String(text.to_owned())),
        JsonSchema::TimestampLtz => value
            .as_str()
            .and_then(|text| {
                parse_json_timestamp_ltz(
                    text,
                    options.timestamp_format.as_deref(),
                    options.session_timezone.as_deref(),
                )
            })
            .map(|micros| Value::Number(Number::from(micros))),
        JsonSchema::TimestampNtz => value
            .as_str()
            .and_then(|text| {
                parse_json_timestamp_ntz(text, options.timestamp_ntz_format.as_deref())
            })
            .map(|micros| Value::Number(Number::from(micros))),
        JsonSchema::Time { precision } => value
            .as_str()
            .and_then(|value| parse_json_time(value, *precision, options.time_format.as_deref()))
            .map(|value| Value::Number(Number::from(value))),
        JsonSchema::Decimal { precision, scale } => {
            json_decimal_unscaled(value, *precision, *scale).map(|_| value.clone())
        }
        JsonSchema::String => Some(match value {
            Value::String(text) => Value::String(text.clone()),
            other => Value::String(other.to_string()),
        }),
        JsonSchema::Array(element_schema) => {
            let elements = value.as_array()?;
            let mut normalized = Vec::with_capacity(elements.len());
            for element in elements {
                normalized.push(normalize_value(element, element_schema, options)?);
            }
            Some(Value::Array(normalized))
        }
        JsonSchema::Map(value_schema) => {
            let entries = value.as_object()?;
            let mut normalized = Map::new();
            for (key, entry_value) in entries {
                normalized.insert(
                    key.clone(),
                    normalize_value(entry_value, value_schema, options)?,
                );
            }
            Some(Value::Object(normalized))
        }
        JsonSchema::Struct(fields) => {
            let object = value.as_object()?;
            let mut normalized = Map::new();
            for field in fields {
                let field_value = object
                    .get(&field.name)
                    .and_then(|value| normalize_value(value, &field.schema, options))
                    .unwrap_or(Value::Null);
                normalized.insert(field.name.clone(), field_value);
            }
            Some(Value::Object(normalized))
        }
    }
}

struct DdlParser<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> DdlParser<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, offset: 0 }
    }

    fn parse_type(&mut self) -> Result<JsonSchema, SchemaError> {
        let name = self.read_identifier()?.to_ascii_lowercase();
        match name.as_str() {
            "boolean" | "bool" => Ok(JsonSchema::Boolean),
            "byte" | "tinyint" => Ok(JsonSchema::Byte),
            "short" | "smallint" => Ok(JsonSchema::Short),
            "int" | "integer" => Ok(JsonSchema::Int),
            "long" | "bigint" => Ok(JsonSchema::Long),
            "float" => Ok(JsonSchema::Float),
            "double" => Ok(JsonSchema::Double),
            "date" => Ok(JsonSchema::Date),
            "binary" => Ok(JsonSchema::Binary),
            // The engine stores TIMESTAMP as session-local wall time (UTC session),
            // the same Arrow type as TIMESTAMP_NTZ.
            "timestamp_ntz" => Ok(JsonSchema::TimestampNtz),
            "timestamp" | "timestamp_ltz" => Ok(JsonSchema::TimestampLtz),
            "time" => {
                self.skip_whitespace();
                let precision = if self.peek_char() == Some('(') {
                    self.expect_char('(')?;
                    let precision = self.read_decimal_parameter()?;
                    self.expect_char(')')?;
                    precision
                } else {
                    6
                };
                if precision > 9 {
                    return Err(self.error("TIME precision must be in the range 0..9"));
                }
                Ok(JsonSchema::Time { precision })
            }
            "decimal" | "numeric" => {
                self.skip_whitespace();
                let (precision, scale) = if self.peek_char() == Some('(') {
                    self.expect_char('(')?;
                    let precision = self.read_decimal_parameter()?;
                    self.skip_whitespace();
                    let scale = if self.peek_char() == Some(',') {
                        self.expect_char(',')?;
                        self.read_decimal_parameter()?
                    } else {
                        0
                    };
                    self.expect_char(')')?;
                    (precision, scale)
                } else {
                    (10, 0)
                };
                if precision == 0 || precision > 38 || scale > precision {
                    return Err(
                        self.error("DECIMAL precision must be 1..38 and scale 0..precision")
                    );
                }
                Ok(JsonSchema::Decimal { precision, scale })
            }
            "string" | "varchar" | "char" => {
                if matches!(name.as_str(), "varchar" | "char") {
                    self.skip_whitespace();
                    if self.peek_char() == Some('(') {
                        self.skip_balanced_parentheses()?;
                    }
                }
                Ok(JsonSchema::String)
            }
            "array" => {
                self.expect_char('<')?;
                let element = self.parse_type()?;
                self.expect_char('>')?;
                Ok(JsonSchema::Array(Box::new(element)))
            }
            "map" => {
                self.expect_char('<')?;
                let key = self.read_identifier()?.to_ascii_lowercase();
                self.skip_whitespace();
                if !matches!(key.as_str(), "string" | "varchar" | "char") {
                    return Err(self.error("JSON map keys must use STRING schema"));
                }
                if matches!(key.as_str(), "varchar" | "char") && self.peek_char() == Some('(') {
                    self.skip_balanced_parentheses()?;
                }
                self.expect_char(',')?;
                let value = self.parse_type()?;
                self.expect_char('>')?;
                Ok(JsonSchema::Map(Box::new(value)))
            }
            "struct" => {
                self.expect_char('<')?;
                let mut fields = Vec::new();
                if self.peek_char() != Some('>') {
                    loop {
                        let field_name = self.read_identifier()?;
                        // Spark DDL accepts both `name: TYPE` and `name TYPE`.
                        self.skip_whitespace();
                        if self.peek_char() == Some(':') {
                            self.expect_char(':')?;
                        }
                        fields.push(JsonField {
                            name: field_name,
                            schema: self.parse_type()?,
                        });
                        self.skip_whitespace();
                        if self.peek_char() != Some(',') {
                            break;
                        }
                        self.expect_char(',')?;
                    }
                }
                self.expect_char('>')?;
                Ok(JsonSchema::Struct(fields))
            }
            unsupported => {
                Err(self.error(&format!("unsupported Spark JSON schema type {unsupported}")))
            }
        }
    }

    fn read_identifier(&mut self) -> Result<String, SchemaError> {
        self.skip_whitespace();
        if self.peek_char() == Some('`') {
            self.offset += 1;
            let mut identifier = String::new();
            while let Some(character) = self.next_char() {
                if character == '`' {
                    if self.peek_char() == Some('`') {
                        self.offset += 1;
                        identifier.push('`');
                    } else {
                        return if identifier.is_empty() {
                            Err(self.error("schema identifiers must not be empty"))
                        } else {
                            Ok(identifier)
                        };
                    }
                } else {
                    identifier.push(character);
                }
            }
            return Err(self.error("unterminated quoted schema identifier"));
        }

        let start = self.offset;
        while self
            .peek_char()
            .is_some_and(|character| character.is_ascii_alphanumeric() || character == '_')
        {
            self.offset += self.peek_char().unwrap().len_utf8();
        }
        if start == self.offset {
            return Err(self.error("expected a schema type or identifier"));
        }
        Ok(self.input[start..self.offset].to_owned())
    }

    fn read_decimal_parameter(&mut self) -> Result<u8, SchemaError> {
        self.skip_whitespace();
        let start = self.offset;
        while self
            .peek_char()
            .is_some_and(|character| character.is_ascii_digit())
        {
            self.offset += 1;
        }
        if self.offset == start {
            return Err(self.error("DECIMAL precision and scale must be integers"));
        }
        self.input[start..self.offset]
            .parse::<u8>()
            .map_err(|_| self.error("DECIMAL precision and scale exceed supported bounds"))
    }

    fn expect_char(&mut self, expected: char) -> Result<(), SchemaError> {
        self.skip_whitespace();
        if self.peek_char() == Some(expected) {
            self.offset += expected.len_utf8();
            Ok(())
        } else {
            Err(self.error(&format!("expected '{expected}'")))
        }
    }

    fn skip_balanced_parentheses(&mut self) -> Result<(), SchemaError> {
        self.expect_char('(')?;
        let mut depth = 1;
        while let Some(character) = self.next_char() {
            match character {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
        Err(self.error("unterminated type parameters"))
    }

    fn skip_whitespace(&mut self) {
        while self.peek_char().is_some_and(char::is_whitespace) {
            self.offset += self.peek_char().unwrap().len_utf8();
        }
    }

    fn peek_char(&self) -> Option<char> {
        self.input[self.offset..].chars().next()
    }

    fn next_char(&mut self) -> Option<char> {
        let character = self.peek_char()?;
        self.offset += character.len_utf8();
        Some(character)
    }

    fn is_eof(&self) -> bool {
        self.offset == self.input.len()
    }

    fn error(&self, message: &str) -> SchemaError {
        SchemaError(format!("{message} at schema byte {}", self.offset))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JsonSchema, normalize_unquoted_control_chars, parse_json_value, parse_spark_json_schema,
    };
    use serde_json::json;

    #[test]
    fn parses_nested_spark_ddl_types_and_quoted_names() {
        let schema = parse_spark_json_schema(
            "struct<`user id`:bigint, active:boolean, tags:array<string>, attrs:map<string,int>>",
        )
        .unwrap();
        assert_eq!(
            schema,
            JsonSchema::Struct(vec![
                super::JsonField {
                    name: "user id".into(),
                    schema: JsonSchema::Long,
                },
                super::JsonField {
                    name: "active".into(),
                    schema: JsonSchema::Boolean,
                },
                super::JsonField {
                    name: "tags".into(),
                    schema: JsonSchema::Array(Box::new(JsonSchema::String)),
                },
                super::JsonField {
                    name: "attrs".into(),
                    schema: JsonSchema::Map(Box::new(JsonSchema::Int)),
                },
            ])
        );
    }

    #[test]
    fn normalizes_nested_values_missing_fields_and_type_mismatches() {
        let schema = parse_spark_json_schema(
            "struct<id:int, name:string, tags:array<string>, attrs:map<string,int>>",
        )
        .unwrap();
        let parsed = parse_json_value(
            Some(
                r#"{"id":7,"name":"Ada","ignored":true,"tags":["x",4],"attrs":{"n":2,"bad":"z"}}"#,
            ),
            &schema,
        )
        .unwrap();
        assert_eq!(
            parsed,
            json!({
                "id": 7,
                "name": "Ada",
                "tags": ["x", "4"],
                "attrs": null
            })
        );
    }

    #[test]
    fn permissive_invalid_struct_yields_null_fields_but_invalid_array_is_null() {
        let struct_schema = parse_spark_json_schema("struct<a:int,b:string>").unwrap();
        assert_eq!(
            parse_json_value(Some(r#"{"a": "broken"}"#), &struct_schema),
            Some(json!({"a": null, "b": null}))
        );
        assert_eq!(
            parse_json_value(Some("{"), &struct_schema),
            Some(json!({"a": null, "b": null}))
        );
        let array_schema = parse_spark_json_schema("array<int>").unwrap();
        assert_eq!(parse_json_value(Some("{"), &array_schema), None);
        assert_eq!(parse_json_value(None, &struct_schema), None);
    }

    #[test]
    fn rejects_unsupported_types_non_string_map_keys_and_trailing_text() {
        assert!(parse_spark_json_schema("struct<a:interval>").is_err());
        assert!(parse_spark_json_schema("map<int,string>").is_err());
        assert!(parse_spark_json_schema("array<string> extra").is_err());
    }

    #[test]
    fn allow_unquoted_control_chars_accepts_all_ascii_controls_inside_strings() {
        let controls = (0_u8..=31).map(char::from).collect::<String>();
        let input = format!(r#"{{"text":"a{controls}b"}}"#);
        let normalized = normalize_unquoted_control_chars(&input, true);
        let parsed: serde_json::Value = serde_json::from_str(&normalized)
            .expect("all raw ASCII controls should be escaped inside JSON strings");
        assert_eq!(parsed["text"], format!("a{controls}b"));
        assert_eq!(normalize_unquoted_control_chars(&input, false), input);
    }
}
