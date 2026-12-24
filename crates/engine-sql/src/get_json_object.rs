//! Local Rust implementation of Spark SQL `get_json_object`.
//!
//! A port of Spark's `JsonPathParser` and `GetJsonObjectEvaluator.evaluatePath`
//! (Hive's JSONPath subset) over a parsed value that keeps what Jackson's
//! streaming copy sees: duplicate keys in order, single-quoted strings, raw
//! control characters, and Jackson's number spelling on output.

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use crate::spark_complex_string::java_double_string;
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
            match extract(json.value(row), path.value(row)) {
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

/// Spark's path instructions, flattened as `JsonPathParser` emits them:
/// `.name` is `Key, Named`, `[n]` is `Subscript, Index`, `[*]` is
/// `Subscript, Wildcard`, and `.*` / `['*']` a bare `Wildcard`.
#[derive(Debug, PartialEq)]
enum Step {
    Key,
    Subscript,
    Wildcard,
    Index(u64),
    Named(String),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Style {
    Raw,
    Quoted,
    Flatten,
}

/// A JSON value as Jackson's parser reports it.
#[derive(Debug)]
enum Json {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

fn extract(json: &str, path: &str) -> Option<String> {
    let steps = parse_path(path)?;
    let value = parse_json(json)?;
    let mut out = Vec::new();
    evaluate(&value, &steps, Style::Raw, &mut out).then(|| out.join(" "))
}

/// `GetJsonObjectEvaluator.evaluatePath`; `out` collects the values written
/// to the current generator context.
fn evaluate(value: &Json, path: &[Step], style: Style, out: &mut Vec<String>) -> bool {
    use Step::*;
    match (value, path) {
        (Json::String(text), []) if style == Style::Raw => {
            out.push(text.clone());
            true
        }
        (Json::Array(items), []) if style == Style::Flatten => {
            let mut dirty = false;
            for item in items {
                dirty |= evaluate(item, &[], style, out);
            }
            dirty
        }
        (_, []) => {
            out.push(jackson(value));
            true
        }
        (Json::Object(fields), [Key, Named(name), rest @ ..]) => fields
            .iter()
            // The first match wins; a null field value does not match.
            .any(|(key, value)| {
                key == name
                    && !matches!(value, Json::Null)
                    && evaluate(value, rest, style, out)
            }),
        (Json::Array(items), [Subscript, Wildcard, Subscript, Wildcard, rest @ ..]) => {
            // Hive's non-structure-preserving double wildcard.
            let mut inner = Vec::new();
            let mut dirty = false;
            for item in items {
                dirty |= evaluate(item, rest, Style::Flatten, &mut inner);
            }
            out.push(format!("[{}]", inner.join(",")));
            dirty
        }
        (Json::Array(items), [Subscript, Wildcard, rest @ ..]) if style != Style::Quoted => {
            let next = if style == Style::Raw {
                Style::Quoted
            } else {
                style
            };
            let mut inner = Vec::new();
            let mut matches = 0;
            for item in items {
                matches += usize::from(evaluate(item, rest, next, &mut inner));
            }
            // A single match is emitted without the enclosing array.
            match matches {
                0 => {}
                1 => out.push(inner.join(",")),
                _ => out.push(format!("[{}]", inner.join(","))),
            }
            matches > 0
        }
        (Json::Array(items), [Subscript, Wildcard, rest @ ..]) => {
            let mut inner = Vec::new();
            let mut dirty = false;
            for item in items {
                dirty |= evaluate(item, rest, Style::Quoted, &mut inner);
            }
            out.push(format!("[{}]", inner.join(",")));
            dirty
        }
        (Json::Array(items), [Subscript, Index(index), rest @ ..]) => {
            let style = if matches!(rest, [Subscript, Wildcard, ..]) {
                Style::Quoted
            } else {
                style
            };
            usize::try_from(*index)
                .ok()
                .and_then(|index| items.get(index))
                .is_some_and(|item| evaluate(item, rest, style, out))
        }
        _ => false,
    }
}

/// Spark's `JsonPathParser` (Scala `RegexParsers`): string literals and
/// regexes skip leading whitespace, single characters do not.
fn parse_path(path: &str) -> Option<Vec<Step>> {
    let skip = |text: &str| -> usize {
        text.len()
            - text
                .trim_start_matches([' ', '\t', '\n', '\u{b}', '\u{c}', '\r'])
                .len()
    };
    let mut rest = path.strip_prefix('$')?;
    let mut steps = Vec::new();
    loop {
        let spaced = &rest[skip(rest)..];
        if spaced.is_empty() {
            return Some(steps);
        }
        if let Some(after) = spaced
            .strip_prefix(".*")
            .or_else(|| spaced.strip_prefix("['*']"))
        {
            steps.push(Step::Wildcard);
            rest = after;
        } else if let Some(after) = rest.strip_prefix('.') {
            let name = &after[skip(after)..];
            let end = name.find(['.', '[']).unwrap_or(name.len());
            if end == 0 {
                return None;
            }
            steps.extend([Step::Key, Step::Named(name[..end].to_owned())]);
            rest = &name[end..];
        } else if let Some(after) = spaced.strip_prefix("['") {
            let name = &after[skip(after)..];
            let end = name.find('\'').filter(|end| *end > 0)?;
            steps.extend([Step::Key, Step::Named(name[..end].to_owned())]);
            rest = name[end..].strip_prefix("']")?;
        } else if let Some(after) = rest.strip_prefix('[') {
            if let Some(after) = after.strip_prefix('*') {
                steps.extend([Step::Subscript, Step::Wildcard]);
                rest = after.strip_prefix(']')?;
            } else {
                let digits = &after[skip(after)..];
                let end = digits
                    .find(|c: char| !c.is_ascii_digit())
                    .unwrap_or(digits.len());
                let index = digits[..end].parse::<u64>().ok()?;
                steps.extend([Step::Subscript, Step::Index(index)]);
                rest = digits[end..].strip_prefix(']')?;
            }
        } else {
            return None;
        }
    }
}

/// Parses the first JSON value with Spark's Jackson features (single quotes
/// and unescaped control characters allowed); trailing text is not read.
fn parse_json(text: &str) -> Option<Json> {
    let mut reader = JsonReader {
        bytes: text.as_bytes(),
        at: 0,
    };
    reader.value(0)
}

struct JsonReader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl JsonReader<'_> {
    fn peek(&mut self) -> Option<u8> {
        while matches!(self.bytes.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
        self.bytes.get(self.at).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.at += usize::from(found);
        found
    }

    fn value(&mut self, depth: usize) -> Option<Json> {
        // Jackson's default maximum nesting depth.
        if depth > 1000 {
            return None;
        }
        match self.peek()? {
            b'{' => {
                self.at += 1;
                let mut fields = Vec::new();
                if self.eat(b'}') {
                    return Some(Json::Object(fields));
                }
                loop {
                    let key = self.string()?;
                    if !self.eat(b':') {
                        return None;
                    }
                    fields.push((key, self.value(depth + 1)?));
                    if self.eat(b'}') {
                        return Some(Json::Object(fields));
                    }
                    if !self.eat(b',') {
                        return None;
                    }
                }
            }
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                if self.eat(b']') {
                    return Some(Json::Array(items));
                }
                loop {
                    items.push(self.value(depth + 1)?);
                    if self.eat(b']') {
                        return Some(Json::Array(items));
                    }
                    if !self.eat(b',') {
                        return None;
                    }
                }
            }
            b'"' | b'\'' => self.string().map(Json::String),
            b't' => self.word("true", Json::Bool(true)),
            b'f' => self.word("false", Json::Bool(false)),
            b'n' => self.word("null", Json::Null),
            _ => self.number(depth),
        }
    }

    fn word(&mut self, word: &str, value: Json) -> Option<Json> {
        let rest = &self.bytes[self.at..];
        if !rest.starts_with(word.as_bytes())
            || rest
                .get(word.len())
                .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
        {
            return None;
        }
        self.at += word.len();
        Some(value)
    }

    fn number(&mut self, depth: usize) -> Option<Json> {
        let start = self.at;
        let digits = |reader: &mut Self| {
            let from = reader.at;
            while reader.bytes.get(reader.at).is_some_and(u8::is_ascii_digit) {
                reader.at += 1;
            }
            reader.at > from
        };
        if self.bytes.get(self.at) == Some(&b'-') {
            self.at += 1;
        }
        match self.bytes.get(self.at).copied() {
            Some(b'0') => self.at += 1,
            Some(b'1'..=b'9') => {
                digits(self);
            }
            _ => return None,
        }
        if self.bytes.get(self.at) == Some(&b'.') {
            self.at += 1;
            if !digits(self) {
                return None;
            }
        }
        if matches!(self.bytes.get(self.at), Some(b'e' | b'E')) {
            self.at += 1;
            if matches!(self.bytes.get(self.at), Some(b'+' | b'-')) {
                self.at += 1;
            }
            if !digits(self) {
                return None;
            }
        }
        // A root-level number must be followed by whitespace or the end.
        if depth == 0
            && self
                .bytes
                .get(self.at)
                .is_some_and(|byte| !matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
        {
            return None;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).ok()?;
        Some(Json::Number(text.to_owned()))
    }

    fn string(&mut self) -> Option<String> {
        let quote = self.peek().filter(|byte| matches!(byte, b'"' | b'\''))?;
        self.at += 1;
        let mut text = Vec::new();
        loop {
            let byte = *self.bytes.get(self.at)?;
            self.at += 1;
            if byte == quote {
                return String::from_utf8(text).ok();
            }
            if byte != b'\\' {
                text.push(byte);
                continue;
            }
            let escaped = *self.bytes.get(self.at)?;
            self.at += 1;
            let decoded = match escaped {
                b'"' | b'\\' | b'/' | b'\'' => char::from(escaped),
                b'b' => '\u{8}',
                b'f' => '\u{c}',
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'u' => {
                    let high = self.hex4()?;
                    let code = if (0xD800..0xDC00).contains(&high)
                        && self.bytes[self.at..].starts_with(b"\\u")
                    {
                        let saved = self.at;
                        self.at += 2;
                        match self.hex4()? {
                            low @ 0xDC00..=0xDFFF => {
                                0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00)
                            }
                            _ => {
                                self.at = saved;
                                high
                            }
                        }
                    } else {
                        high
                    };
                    char::from_u32(code).unwrap_or('\u{fffd}')
                }
                _ => return None,
            };
            let mut buffer = [0; 4];
            text.extend_from_slice(decoded.encode_utf8(&mut buffer).as_bytes());
        }
    }

    fn hex4(&mut self) -> Option<u32> {
        let digits = self.bytes.get(self.at..self.at + 4)?;
        if !digits.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        let digits = std::str::from_utf8(digits).ok()?;
        let code = u32::from_str_radix(digits, 16).ok()?;
        self.at += 4;
        Some(code)
    }
}

/// Jackson's compact output of a copied value: doubles in Java's
/// `Double.toString` spelling (non-finite ones quoted), integers as parsed.
fn jackson(value: &Json) -> String {
    match value {
        Json::Null => "null".into(),
        Json::Bool(value) => value.to_string(),
        Json::Number(text) if !text.contains(['.', 'e', 'E']) => {
            if text == "-0" {
                "0".to_owned()
            } else {
                text.clone()
            }
        }
        Json::Number(text) => match text.parse::<f64>() {
            Ok(value) if value.is_infinite() => {
                if value > 0.0 { "\"Infinity\"" } else { "\"-Infinity\"" }.into()
            }
            Ok(value) => java_double_string(value),
            Err(_) => text.clone(),
        },
        Json::String(text) => jackson_string(text),
        Json::Array(items) => {
            let items = items.iter().map(jackson).collect::<Vec<_>>();
            format!("[{}]", items.join(","))
        }
        Json::Object(fields) => {
            let fields = fields
                .iter()
                .map(|(key, value)| format!("{}:{}", jackson_string(key), jackson(value)))
                .collect::<Vec<_>>();
            format!("{{{}}}", fields.join(","))
        }
    }
}

fn jackson_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            ch if (ch as u32) < 0x20 => out.push_str(&format!("\\u{:04X}", ch as u32)),
            ch => out.push(ch),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::extract;

    #[test]
    fn follows_spark_evaluate_path() {
        let cases = [
            (r#"{"a":[1e2,1.50,-0.0,1E400]}"#, "$.a", Some(r#"[100.0,1.5,-0.0,"Infinity"]"#)),
            (r#"{"a":null}"#, "$.a", None),
            (r#"{"a":[null,1]}"#, "$.a[0]", Some("null")),
            (r#"[{"a":null},{"a":1}]"#, "$[*].a", Some("1")),
            (r#"{"a":[{"b":"x"}]}"#, "$.a[*].b", Some(r#""x""#)),
            ("[1]", "$[*]", Some("1")),
            ("[[1,2],3]", "$[*][*]", Some("[1,2,3]")),
            ("[[]]", "$[*][*]", None),
            (r#"{"a":{"b":1}}"#, "$.*", None),
            (r#"{"a":2,"a":1}"#, "$.a", Some("2")),
            (r#"{"a":1}trailing"#, "$.a", Some("1")),
            ("{'a':'b\"c'}", "$", Some(r#"{"a":"b\"c"}"#)),
            ("{\"a\":\"x\ty\"}", "$.a", Some("x\ty")),
            (r#"{"a":1, "b":}"#, "$.a", None),
            (r#"{"a":1}"#, "$. a", Some("1")),
            (r#"{"a":1}"#, "$.a ", None),
            ("[1,2]", "$[ 1 ]", None),
            ("[1,2]", "$[ 1]", Some("2")),
        ];
        for (json, path, expected) in cases {
            assert_eq!(extract(json, path).as_deref(), expected, "{json} {path}");
        }
    }
}
