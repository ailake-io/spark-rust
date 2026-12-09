//! Local Rust implementation of Spark SQL `get_json_object`.
//!
//! The supported JSONPath subset is `$`, dot and quoted object keys, nonnegative
//! array indices, and object/array wildcards. Invalid JSON, invalid paths, and
//! missing matches return NULL. The Spark path grammar has additional edge cases
//! which remain under differential audit.

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use serde_json::Value;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct GetJsonObjectFunction {
    signature: Signature,
}

impl GetJsonObjectFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::String(2)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for GetJsonObjectFunction {
    fn name(&self) -> &str {
        "get_json_object"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "get_json_object expects exactly 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "get_json_object expects exactly 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(
            "get_json_object",
            DataType::Utf8,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "get_json_object expects exactly 2 arguments, got {}",
                args.args.len()
            )));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let json = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let path = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let json = json.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            DataFusionError::Internal("get_json_object JSON cast was not UTF8".into())
        })?;
        let path = path.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            DataFusionError::Internal("get_json_object path cast was not UTF8".into())
        })?;

        let mut output = StringBuilder::new();
        for row in 0..rows {
            if json.is_null(row) || path.is_null(row) {
                output.append_null();
                continue;
            }
            let value = match serde_json::from_str::<Value>(json.value(row)) {
                Ok(value) => value,
                Err(_) => {
                    output.append_null();
                    continue;
                }
            };
            match extract(&value, path.value(row)) {
                Some(value) => output.append_value(value),
                None => output.append_null(),
            }
        }

        let result: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

#[derive(Debug)]
enum PathSegment {
    Key(String),
    Index(usize),
    Wildcard,
}

fn extract(json: &Value, path: &str) -> Option<String> {
    let segments = parse_path(path)?;
    let has_wildcard = segments
        .iter()
        .any(|segment| matches!(segment, PathSegment::Wildcard));
    let mut current = vec![json];

    for segment in segments {
        let mut next = Vec::new();
        for value in current {
            match &segment {
                PathSegment::Key(key) => {
                    if let Some(value) = value.as_object().and_then(|object| object.get(key)) {
                        next.push(value);
                    }
                }
                PathSegment::Index(index) => {
                    if let Some(value) = value.as_array().and_then(|array| array.get(*index)) {
                        next.push(value);
                    }
                }
                PathSegment::Wildcard => match value {
                    Value::Array(array) => next.extend(array.iter()),
                    Value::Object(object) => next.extend(object.values()),
                    _ => {}
                },
            }
        }
        if next.is_empty() {
            return None;
        }
        current = next;
    }

    if has_wildcard {
        let values = current.into_iter().cloned().collect::<Vec<_>>();
        serde_json::to_string(&Value::Array(values)).ok()
    } else {
        let value = current.first()?;
        match value {
            Value::String(string) => Some(string.clone()),
            value => serde_json::to_string(value).ok(),
        }
    }
}

fn parse_path(path: &str) -> Option<Vec<PathSegment>> {
    if !path.starts_with('$') {
        return None;
    }
    let mut segments = Vec::new();
    let mut offset = 1;
    while offset < path.len() {
        let rest = path.get(offset..)?;
        if rest.starts_with('.') {
            offset += 1;
            if path.get(offset..)?.starts_with('*') {
                segments.push(PathSegment::Wildcard);
                offset += 1;
                continue;
            }
            let start = offset;
            while offset < path.len() {
                let ch = path.get(offset..)?.chars().next()?;
                if ch == '.' || ch == '[' {
                    break;
                }
                if ch == ']' {
                    return None;
                }
                offset += ch.len_utf8();
            }
            if start == offset {
                return None;
            }
            segments.push(PathSegment::Key(path.get(start..offset)?.to_owned()));
            continue;
        }
        if rest.starts_with('[') {
            offset += 1;
            let rest = path.get(offset..)?;
            if rest.starts_with('*') {
                offset += 1;
                if !path.get(offset..)?.starts_with(']') {
                    return None;
                }
                offset += 1;
                segments.push(PathSegment::Wildcard);
                continue;
            }
            if let Some(quote) = rest.chars().next().filter(|ch| *ch == '\'' || *ch == '"') {
                let (key, consumed) = parse_quoted_key(rest, quote)?;
                offset += consumed;
                if !path.get(offset..)?.starts_with(']') {
                    return None;
                }
                offset += 1;
                segments.push(PathSegment::Key(key));
                continue;
            }
            let start = offset;
            while path
                .get(offset..)?
                .chars()
                .next()
                .is_some_and(|ch| ch.is_ascii_digit())
            {
                offset += 1;
            }
            if start == offset || !path.get(offset..)?.starts_with(']') {
                return None;
            }
            let index = path.get(start..offset)?.parse::<usize>().ok()?;
            offset += 1;
            segments.push(PathSegment::Index(index));
            continue;
        }
        return None;
    }
    Some(segments)
}

fn parse_quoted_key(input: &str, quote: char) -> Option<(String, usize)> {
    let mut escaped = false;
    for (offset, ch) in input.char_indices().skip(1) {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == quote {
            let raw = input.get(..=offset)?;
            let json_string = if quote == '"' {
                raw.to_owned()
            } else {
                // Convert the single-quoted Spark path spelling into JSON string
                // syntax while preserving JSON escapes.
                let body = raw.get(1..raw.len() - 1)?;
                format!("\"{}\"", body.replace('"', "\\\""))
            };
            let key = serde_json::from_str::<String>(&json_string).ok()?;
            return Some((key, offset + ch.len_utf8()));
        }
    }
    None
}
