//! Spark VARIANT support.
//!
//! A VARIANT column is an Arrow `Struct<metadata: Binary, value: Binary>` holding
//! the Variant binary encoding shared by Spark and Parquet (encoded/decoded with
//! the `parquet-variant` crate). Functions decode each row into a small owned
//! [`Node`] tree, work on it, and re-encode. JSON parsing follows Spark's
//! `VariantBuilder`: integers take the narrowest integer width, plain decimals
//! become DECIMAL when they fit 38 digits, everything else DOUBLE.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, BooleanArray, StringArray, StructArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilder, VariantBuilderExt, VariantDecimal4,
    VariantDecimal8, VariantDecimal16,
};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Arrow representation
// ---------------------------------------------------------------------------

pub fn variant_type() -> DataType {
    DataType::Struct(variant_fields())
}

fn variant_fields() -> Fields {
    Fields::from(vec![
        // PySpark recognises a VARIANT Arrow struct by this field metadata.
        Field::new("metadata", DataType::Binary, false).with_metadata(
            std::collections::HashMap::from([("variant".to_owned(), "true".to_owned())]),
        ),
        Field::new("value", DataType::Binary, false),
    ])
}

pub fn is_variant_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Struct(fields)
        if fields.len() == 2
            && fields[0].name() == "metadata"
            && fields[0].metadata().get("variant").map(String::as_str) == Some("true")
            && fields[1].name() == "value"
            && fields.iter().all(|field| field.data_type() == &DataType::Binary))
}

/// Encoded rows (`None` = SQL NULL) as a VARIANT array.
fn variant_array(rows: Vec<Option<(Vec<u8>, Vec<u8>)>>) -> ArrayRef {
    let mut metadata = BinaryBuilder::new();
    let mut value = BinaryBuilder::new();
    let nulls = NullBuffer::from(rows.iter().map(Option::is_some).collect::<Vec<_>>());
    for row in &rows {
        let (m, v) = row.as_ref().map_or((&[][..], &[][..]), |(m, v)| (m, v));
        // Spark never sets the sorted-dictionary flag (header bit 4).
        match m.split_first() {
            Some((header, rest)) => {
                metadata.append_value([&[header & !0x10][..], rest].concat());
            }
            None => metadata.append_value(m),
        }
        value.append_value(v);
    }
    Arc::new(StructArray::new(
        variant_fields(),
        vec![Arc::new(metadata.finish()), Arc::new(value.finish())],
        Some(nulls),
    ))
}

/// Decodes every row of a VARIANT array into a [`Node`] tree.
fn variant_rows(array: &ArrayRef) -> Result<Vec<Option<Node>>> {
    if !is_variant_type(array.data_type()) {
        return exec_err!("expected a VARIANT value, got {}", array.data_type());
    }
    let array = array.as_struct();
    let metadata = array.column(0).as_binary::<i32>();
    let value = array.column(1).as_binary::<i32>();
    (0..array.len())
        .map(|row| {
            if array.is_null(row) {
                return Ok(None);
            }
            let variant = Variant::try_new(metadata.value(row), value.value(row))
                .map_err(|error| DataFusionError::Execution(format!("invalid VARIANT: {error}")))?;
            Node::from_variant(&variant, 0).map(Some)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Owned tree
// ---------------------------------------------------------------------------

/// A decoded VARIANT value. Leaves keep their primitive Variant encoding (which
/// never references the metadata dictionary).
#[derive(Clone, Debug, PartialEq)]
enum Node {
    Leaf(Vec<u8>),
    List(Vec<Node>),
    /// Fields in Variant order (sorted by key).
    Object(Vec<(String, Node)>),
}

/// Nesting bound for decoded variants (serde_json already caps JSON input at 128).
const MAX_DEPTH: usize = 1_000;

/// Spark's 16 MiB VARIANT size limit; also bounds array padding from
/// `variant_set`/`variant_insert` indexes (each NULL pad is one byte).
const MAX_PADDED_INDEX: usize = 16 * 1024 * 1024;

fn padded_index(index: i64) -> Result<Option<usize>> {
    let Ok(index) = usize::try_from(index) else {
        return Ok(None);
    };
    if index > MAX_PADDED_INDEX {
        return exec_err!(
            "[VARIANT_SIZE_LIMIT] array index {index} exceeds the 16 MiB VARIANT limit"
        );
    }
    Ok(Some(index))
}

/// Metadata for a dictionary-free variant: version 1, no keys.
const EMPTY_METADATA: [u8; 3] = [0x01, 0x00, 0x00];

impl Node {
    fn null() -> Self {
        Self::leaf(Variant::Null)
    }

    fn leaf<'m, 'v>(value: impl Into<Variant<'m, 'v>>) -> Self {
        let mut builder = VariantBuilder::new();
        builder.append_value(value);
        Self::Leaf(builder.finish().1)
    }

    fn primitive(&self) -> Option<Variant<'_, '_>> {
        match self {
            Self::Leaf(bytes) => Some(Variant::new(&EMPTY_METADATA, bytes)),
            _ => None,
        }
    }

    fn is_null(&self) -> bool {
        matches!(self.primitive(), Some(Variant::Null))
    }

    fn from_variant(variant: &Variant, depth: usize) -> Result<Self> {
        if depth > MAX_DEPTH {
            return exec_err!("VARIANT nesting exceeds {MAX_DEPTH} levels");
        }
        Ok(match variant {
            Variant::List(list) => Self::List(
                list.iter_try()
                    .map(|item| Self::from_variant(&item.map_err(arrow_error)?, depth + 1))
                    .collect::<Result<_>>()?,
            ),
            Variant::Object(object) => Self::Object(
                object
                    .iter_try()
                    .map(|item| {
                        let (key, value) = item.map_err(arrow_error)?;
                        Ok((key.to_owned(), Self::from_variant(&value, depth + 1)?))
                    })
                    .collect::<Result<_>>()?,
            ),
            primitive => Self::leaf(primitive.clone()),
        })
    }

    fn append(&self, builder: &mut impl VariantBuilderExt) -> Result<()> {
        match self {
            Self::Leaf(_) => builder.append_value(self.primitive().unwrap_or(Variant::Null)),
            Self::List(items) => {
                let mut list = builder.try_new_list().map_err(arrow_error)?;
                for item in items {
                    item.append(&mut list)?;
                }
                list.finish();
            }
            Self::Object(fields) => {
                let mut object = builder.try_new_object().map_err(arrow_error)?;
                for (key, value) in fields {
                    value.append(&mut ObjectFieldBuilder::new(key, &mut object))?;
                }
                object.finish();
            }
        }
        Ok(())
    }

    fn encode(&self) -> Result<(Vec<u8>, Vec<u8>)> {
        let mut builder = VariantBuilder::new();
        self.append(&mut builder)?;
        builder.try_finish().map_err(arrow_error)
    }

    /// Spark's `to_json` rendering.
    fn to_json(&self, out: &mut String) {
        match self {
            Self::List(items) => {
                out.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    item.to_json(out);
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (index, (key, value)) in fields.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    out.push_str(&json_string(key));
                    out.push(':');
                    value.to_json(out);
                }
                out.push('}');
            }
            Self::Leaf(_) => {
                let variant = self.primitive().unwrap_or(Variant::Null);
                match leaf_text(&variant) {
                    LeafText::Raw(text) => out.push_str(&text),
                    LeafText::Quoted(text) => out.push_str(&json_string(&text)),
                }
            }
        }
    }

    fn json(&self) -> String {
        let mut out = String::new();
        self.to_json(&mut out);
        out
    }

    /// Spark's `CAST(variant AS STRING)`: top-level strings print unquoted.
    fn cast_string(&self) -> String {
        match self.primitive().map(|variant| leaf_text(&variant)) {
            Some(LeafText::Quoted(text)) => text,
            _ => self.json(),
        }
    }
}

fn arrow_error(error: datafusion::arrow::error::ArrowError) -> DataFusionError {
    DataFusionError::Execution(format!("invalid VARIANT: {error}"))
}

fn json_string(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_default()
}

enum LeafText {
    Raw(String),
    Quoted(String),
}

fn leaf_text(variant: &Variant) -> LeafText {
    use LeafText::{Quoted, Raw};
    match variant {
        Variant::Null => Raw("null".into()),
        Variant::BooleanTrue => Raw("true".into()),
        Variant::BooleanFalse => Raw("false".into()),
        Variant::Int8(value) => Raw(value.to_string()),
        Variant::Int16(value) => Raw(value.to_string()),
        Variant::Int32(value) => Raw(value.to_string()),
        Variant::Int64(value) => Raw(value.to_string()),
        Variant::Decimal4(value) => Raw(decimal_text(value.integer().into(), value.scale())),
        Variant::Decimal8(value) => Raw(decimal_text(value.integer().into(), value.scale())),
        Variant::Decimal16(value) => Raw(decimal_text(value.integer(), value.scale())),
        Variant::Float(value) => Raw(java_double_text(f64::from(*value))),
        Variant::Double(value) => Raw(java_double_text(*value)),
        Variant::String(value) => Quoted((*value).to_owned()),
        Variant::ShortString(value) => Quoted(value.as_str().to_owned()),
        Variant::Date(value) => Quoted(value.format("%Y-%m-%d").to_string()),
        Variant::TimestampMicros(value) | Variant::TimestampNanos(value) => {
            Quoted(value.format("%Y-%m-%d %H:%M:%S%.f%:z").to_string())
        }
        Variant::TimestampNtzMicros(value) | Variant::TimestampNtzNanos(value) => {
            Quoted(value.format("%Y-%m-%d %H:%M:%S%.f").to_string())
        }
        Variant::Time(value) => Quoted(value.format("%H:%M:%S%.f").to_string()),
        Variant::Uuid(value) => Quoted(value.to_string()),
        Variant::Binary(value) => {
            use base64::Engine;
            Quoted(base64::engine::general_purpose::STANDARD.encode(value))
        }
        Variant::Object(_) | Variant::List(_) => Raw(String::new()),
    }
}

fn decimal_text(unscaled: i128, scale: u8) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale = usize::from(scale);
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

/// Java `Double.toString`, which Spark uses for variant doubles.
fn java_double_text(value: f64) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    let magnitude = value.abs();
    if magnitude == 0.0 || (1e-3..1e7).contains(&magnitude) {
        let text = value.to_string();
        return if text.contains('.') {
            text
        } else {
            format!("{text}.0")
        };
    }
    // `{:e}` prints `1e10` / `1.5e-5`; Java prints `1.0E10` / `1.5E-5`.
    let text = format!("{value:e}");
    let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let mantissa = if mantissa.contains('.') {
        mantissa.to_owned()
    } else {
        format!("{mantissa}.0")
    };
    format!("{mantissa}E{exponent}")
}

// ---------------------------------------------------------------------------
// JSON -> Variant (Spark VariantBuilder rules)
// ---------------------------------------------------------------------------

fn parse_json_node(text: &str) -> std::result::Result<Node, String> {
    let value = serde_json::from_str::<Value>(text).map_err(|error| error.to_string())?;
    check_no_duplicate_json_keys(text)?;
    json_node(value)
}

/// Validates that no JSON object in `text` (already known to be valid JSON)
/// contains duplicate keys, matching Spark 4.3.0's `parse_json` behavior.
fn check_no_duplicate_json_keys(text: &str) -> std::result::Result<(), String> {
    use std::collections::HashSet;

    let bytes = text.as_bytes();
    let mut i = 0;

    fn skip_ws(bytes: &[u8], i: &mut usize) {
        while *i < bytes.len() && matches!(bytes[*i], b' ' | b'\t' | b'\r' | b'\n') {
            *i += 1;
        }
    }

    fn read_string(text: &str, bytes: &[u8], i: &mut usize) -> std::result::Result<String, String> {
        let start = *i;
        *i += 1; // opening '"'
        while *i < bytes.len() {
            match bytes[*i] {
                b'\\' => *i += 2,
                b'"' => {
                    *i += 1;
                    return serde_json::from_str::<String>(&text[start..*i])
                        .map_err(|e| e.to_string());
                }
                _ => *i += 1,
            }
        }
        Err("unterminated JSON string".to_owned())
    }

    fn walk(text: &str, bytes: &[u8], i: &mut usize) -> std::result::Result<(), String> {
        skip_ws(bytes, i);
        if *i >= bytes.len() {
            return Ok(());
        }
        match bytes[*i] {
            b'{' => {
                *i += 1;
                let mut seen: HashSet<String> = HashSet::new();
                skip_ws(bytes, i);
                if *i < bytes.len() && bytes[*i] == b'}' {
                    *i += 1;
                    return Ok(());
                }
                while *i < bytes.len() {
                    skip_ws(bytes, i);
                    let key = read_string(text, bytes, i)?;
                    if !seen.insert(key.clone()) {
                        return Err(format!("Duplicate key '{key}' in JSON object"));
                    }
                    skip_ws(bytes, i);
                    if *i < bytes.len() && bytes[*i] == b':' {
                        *i += 1;
                    }
                    walk(text, bytes, i)?;
                    skip_ws(bytes, i);
                    if *i < bytes.len() && bytes[*i] == b',' {
                        *i += 1;
                        continue;
                    }
                    if *i < bytes.len() && bytes[*i] == b'}' {
                        *i += 1;
                    }
                    break;
                }
                Ok(())
            }
            b'[' => {
                *i += 1;
                skip_ws(bytes, i);
                if *i < bytes.len() && bytes[*i] == b']' {
                    *i += 1;
                    return Ok(());
                }
                while *i < bytes.len() {
                    walk(text, bytes, i)?;
                    skip_ws(bytes, i);
                    if *i < bytes.len() && bytes[*i] == b',' {
                        *i += 1;
                        continue;
                    }
                    if *i < bytes.len() && bytes[*i] == b']' {
                        *i += 1;
                    }
                    break;
                }
                Ok(())
            }
            b'"' => {
                let _ = read_string(text, bytes, i)?;
                Ok(())
            }
            _ => {
                while *i < bytes.len()
                    && !matches!(bytes[*i], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n')
                {
                    *i += 1;
                }
                Ok(())
            }
        }
    }

    walk(text, bytes, &mut i)
}

fn json_node(value: Value) -> std::result::Result<Node, String> {
    Ok(match value {
        Value::Null => Node::null(),
        Value::Bool(value) => Node::leaf(value),
        Value::String(value) => Node::leaf(value.as_str()),
        Value::Number(number) => number_node(&number.to_string())?,
        Value::Array(items) => Node::List(
            items
                .into_iter()
                .map(json_node)
                .collect::<std::result::Result<_, _>>()?,
        ),
        Value::Object(map) => {
            let mut fields = map
                .into_iter()
                .map(|(key, value)| Ok((key, json_node(value)?)))
                .collect::<std::result::Result<Vec<_>, String>>()?;
            fields.sort_by(|left, right| left.0.cmp(&right.0));
            Node::Object(fields)
        }
    })
}

fn number_node(text: &str) -> std::result::Result<Node, String> {
    if let Ok(value) = text.parse::<i64>() {
        return Ok(integer_node(value));
    }
    if !text.contains(['e', 'E']) {
        if let Some(node) = decimal_node(text) {
            return Ok(node);
        }
    }
    text.parse::<f64>()
        .map(Node::leaf)
        .map_err(|error| format!("invalid number {text}: {error}"))
}

fn integer_node(value: i64) -> Node {
    if let Ok(value) = i8::try_from(value) {
        Node::leaf(value)
    } else if let Ok(value) = i16::try_from(value) {
        Node::leaf(value)
    } else if let Ok(value) = i32::try_from(value) {
        Node::leaf(value)
    } else {
        Node::leaf(value)
    }
}

/// Plain decimal text as the narrowest Variant decimal, if it fits 38 digits.
fn decimal_node(text: &str) -> Option<Node> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let scale = u8::try_from(fraction.len()).ok()?;
    let combined = format!("{whole}{fraction}");
    let significant = combined.trim_start_matches('0');
    let precision = significant.len().max(usize::from(scale)).max(1);
    if precision > 38 || scale > 38 {
        return None;
    }
    let mut unscaled = if significant.is_empty() {
        0
    } else {
        significant.parse::<i128>().ok()?
    };
    if negative {
        unscaled = -unscaled;
    }
    decimal_leaf(unscaled, scale, precision)
}

fn decimal_leaf(unscaled: i128, scale: u8, precision: usize) -> Option<Node> {
    Some(if precision <= 9 {
        Node::leaf(VariantDecimal4::try_new(i32::try_from(unscaled).ok()?, scale).ok()?)
    } else if precision <= 18 {
        Node::leaf(VariantDecimal8::try_new(i64::try_from(unscaled).ok()?, scale).ok()?)
    } else {
        Node::leaf(VariantDecimal16::try_new(unscaled, scale).ok()?)
    })
}

// ---------------------------------------------------------------------------
// Arrow scalar -> Variant (CAST(x AS VARIANT) / to_variant_object)
// ---------------------------------------------------------------------------

/// Row `row` of `array` as a variant; `None` for SQL NULL. Structs become
/// objects only when `structs_as_objects` (Spark's `to_variant_object`).
fn arrow_node(array: &ArrayRef, row: usize, structs_as_objects: bool) -> Result<Option<Node>> {
    if array.data_type() == &DataType::Null || array.is_null(row) {
        return Ok(None);
    }
    if is_variant_type(array.data_type()) {
        return Ok(variant_rows(&array.slice(row, 1))?.pop().flatten());
    }
    let node = match array.data_type() {
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
            let values = match array.data_type() {
                DataType::List(_) => array.as_list::<i32>().value(row),
                DataType::LargeList(_) => array.as_list::<i64>().value(row),
                _ => array.as_fixed_size_list().value(row),
            };
            Node::List(
                (0..values.len())
                    .map(|index| {
                        Ok(arrow_node(&values, index, structs_as_objects)?
                            .unwrap_or_else(Node::null))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        DataType::Struct(fields) => {
            if !structs_as_objects {
                return plan_err!("cannot cast STRUCT to VARIANT; use to_variant_object");
            }
            let columns = array.as_struct().columns();
            let mut entries = fields
                .iter()
                .zip(columns)
                .map(|(field, column)| {
                    Ok((
                        field.name().clone(),
                        arrow_node(column, row, true)?.unwrap_or_else(Node::null),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Node::Object(entries)
        }
        DataType::Map(..) => {
            if !structs_as_objects {
                return plan_err!("cannot cast MAP to VARIANT; use to_variant_object");
            }
            let entries = array.as_map().value(row);
            let keys = datafusion::arrow::compute::cast(entries.column(0), &DataType::Utf8)?;
            let keys = keys.as_string::<i32>();
            let mut fields = (0..entries.len())
                .map(|index| {
                    Ok((
                        keys.value(index).to_owned(),
                        arrow_node(entries.column(1), index, true)?.unwrap_or_else(Node::null),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            fields.sort_by(|left, right| left.0.cmp(&right.0));
            fields.dedup_by(|right, left| left.0 == right.0);
            Node::Object(fields)
        }
        _ => scalar_node(&ScalarValue::try_from_array(array, row)?)?,
    };
    Ok(Some(node))
}

fn int_leaf(value: i64) -> Node {
    if let Ok(value) = i8::try_from(value) {
        Node::leaf(value)
    } else if let Ok(value) = i16::try_from(value) {
        Node::leaf(value)
    } else if let Ok(value) = i32::try_from(value) {
        Node::leaf(value)
    } else {
        Node::leaf(value)
    }
}

fn scalar_node(value: &ScalarValue) -> Result<Node> {
    Ok(match value {
        ScalarValue::Null => Node::null(),
        ScalarValue::Boolean(Some(value)) => Node::leaf(*value),
        // Spark's appendLong: the narrowest integer width that fits.
        ScalarValue::Int8(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => int_leaf(*value),
        ScalarValue::UInt8(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::UInt16(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::UInt32(Some(value)) => int_leaf(i64::from(*value)),
        ScalarValue::Float32(Some(value)) => Node::leaf(*value),
        ScalarValue::Float64(Some(value)) => Node::leaf(*value),
        ScalarValue::Decimal128(Some(value), precision, scale) => {
            decimal_leaf(*value, *scale as u8, usize::from(*precision))
                .ok_or_else(|| DataFusionError::Execution("decimal does not fit VARIANT".into()))?
        }
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => Node::leaf(value.as_str()),
        ScalarValue::Binary(Some(value)) | ScalarValue::LargeBinary(Some(value)) => {
            Node::leaf(value.as_slice())
        }
        ScalarValue::Date32(Some(days)) => Node::leaf(
            chrono::NaiveDate::from_num_days_from_ce_opt(days + 719_163)
                .ok_or_else(|| DataFusionError::Execution("date out of range".into()))?,
        ),
        other if other.is_null() => Node::null(),
        other => {
            return exec_err!("cannot convert {} to VARIANT", other.data_type());
        }
    })
}

// ---------------------------------------------------------------------------
// Paths
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Segment {
    Key(String),
    Index(i64),
}

/// Spark variant path: `$`, then `.key`, `['key']`, `["key"]` or `[index]`.
fn parse_path(path: &str) -> Result<Vec<Segment>> {
    let invalid =
        || DataFusionError::Execution(format!("[INVALID_VARIANT_GET_PATH] invalid path {path:?}"));
    let rest = path.strip_prefix('$').ok_or_else(invalid)?;
    let chars = rest.chars().collect::<Vec<_>>();
    let mut segments = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        match chars[index] {
            '.' => {
                let start = index + 1;
                let mut end = start;
                while end < chars.len() && chars[end] != '.' && chars[end] != '[' {
                    end += 1;
                }
                if end == start {
                    return Err(invalid());
                }
                segments.push(Segment::Key(chars[start..end].iter().collect()));
                index = end;
            }
            '[' => {
                let close = chars[index..]
                    .iter()
                    .position(|c| *c == ']')
                    .map(|offset| index + offset)
                    .ok_or_else(invalid)?;
                let inner = chars[index + 1..close].iter().collect::<String>();
                let quoted = ['\'', '"']
                    .iter()
                    .find_map(|quote| inner.strip_prefix(*quote)?.strip_suffix(*quote));
                segments.push(match quoted {
                    Some(key) => Segment::Key(key.to_owned()),
                    None => Segment::Index(inner.trim().parse().map_err(|_| invalid())?),
                });
                index = close + 1;
            }
            _ => return Err(invalid()),
        }
    }
    Ok(segments)
}

fn get_path<'a>(node: &'a Node, path: &[Segment]) -> Option<&'a Node> {
    path.iter()
        .try_fold(node, |node, segment| match (node, segment) {
            (Node::Object(fields), Segment::Key(key)) => fields
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value),
            (Node::List(items), Segment::Index(index)) => usize::try_from(*index)
                .ok()
                .and_then(|index| items.get(index)),
            _ => None,
        })
}

fn insert_sorted(fields: &mut Vec<(String, Node)>, key: &str, value: Node) {
    match fields.binary_search_by(|(name, _)| name.as_str().cmp(key)) {
        Ok(position) => fields[position].1 = value,
        Err(position) => fields.insert(position, (key.to_owned(), value)),
    }
}

/// Builds the missing tail of a path around `value` (objects for keys, padded
/// arrays for indexes).
fn create_path(path: &[Segment], value: Node) -> Result<Option<Node>> {
    let mut value = value;
    for segment in path.iter().rev() {
        value = match segment {
            Segment::Key(key) => Node::Object(vec![(key.clone(), value)]),
            Segment::Index(index) => {
                let Some(index) = padded_index(*index)? else {
                    return Ok(None);
                };
                let mut items = vec![Node::null(); index];
                items.push(value);
                Node::List(items)
            }
        };
    }
    Ok(Some(value))
}

#[derive(Clone, Copy, PartialEq)]
enum Edit {
    Set { create: bool },
    Insert,
    Append,
    Delete,
}

/// Applies `edit` at `path`; returns whether the document changed. Errors
/// mirror Spark's ANSI failures (the `try_` forms turn them into NULL).
fn edit_path(node: &mut Node, path: &[Segment], edit: Edit, value: &Node) -> Result<bool> {
    let Some((segment, rest)) = path.split_first() else {
        return match edit {
            Edit::Set { .. } => {
                *node = value.clone();
                Ok(true)
            }
            Edit::Append => match node {
                Node::List(items) => {
                    items.push(value.clone());
                    Ok(true)
                }
                _ => exec_err!(
                    "[VARIANT_PATH_NOT_ARRAY] variant_array_append target is not an array"
                ),
            },
            Edit::Insert => exec_err!("[INVALID_VARIANT_PATH] cannot insert at the root"),
            Edit::Delete => exec_err!("[INVALID_VARIANT_PATH] cannot delete the root"),
        };
    };
    let last = rest.is_empty();
    match (node, segment) {
        (Node::Object(fields), Segment::Key(key)) => {
            let position = fields.iter().position(|(name, _)| name == key);
            match (position, edit, last) {
                (Some(position), Edit::Delete, true) => {
                    fields.remove(position);
                    Ok(true)
                }
                (Some(_), Edit::Insert, true) => {
                    exec_err!("[VARIANT_KEY_ALREADY_EXISTS] key {key:?} already exists")
                }
                (Some(position), _, _) => edit_path(&mut fields[position].1, rest, edit, value),
                (None, Edit::Set { create: true } | Edit::Insert, _) => {
                    let Some(created) = create_path(rest, value.clone())? else {
                        return Ok(false);
                    };
                    insert_sorted(fields, key, created);
                    Ok(true)
                }
                (None, _, _) => Ok(false),
            }
        }
        (Node::List(items), Segment::Index(index)) => {
            let Some(index) = padded_index(*index)? else {
                return Ok(false);
            };
            if last && edit == Edit::Insert {
                if index > items.len() {
                    items.resize(index, Node::null());
                }
                items.insert(index, value.clone());
                return Ok(true);
            }
            if last && edit == Edit::Delete {
                if index < items.len() {
                    items.remove(index);
                    return Ok(true);
                }
                return Ok(false);
            }
            if index < items.len() {
                return edit_path(&mut items[index], rest, edit, value);
            }
            match edit {
                Edit::Set { create: true } | Edit::Insert => {
                    let Some(created) = create_path(rest, value.clone())? else {
                        return Ok(false);
                    };
                    items.resize(index, Node::null());
                    items.push(created);
                    Ok(true)
                }
                _ => Ok(false),
            }
        }
        // Descending into a scalar (or the wrong container) is an error for
        // set/insert; Spark's `try_` forms turn it into NULL.
        _ if matches!(edit, Edit::Set { .. } | Edit::Insert) => {
            exec_err!("[INVALID_VARIANT_PATH] path does not match the variant structure")
        }
        _ => Ok(false),
    }
}

fn strip_nulls(node: Node, recursive: bool, top: bool) -> Option<Node> {
    match node {
        Node::Object(fields) if recursive || top => Some(Node::Object(
            fields
                .into_iter()
                .filter_map(|(key, value)| {
                    if value.is_null() {
                        return None;
                    }
                    Some((
                        key,
                        if recursive {
                            strip_nulls(value, true, false)?
                        } else {
                            value
                        },
                    ))
                })
                .collect(),
        )),
        Node::List(items) if recursive || top => Some(Node::List(
            items
                .into_iter()
                .filter(|item| !item.is_null())
                .filter_map(|item| {
                    if recursive {
                        strip_nulls(item, true, false)
                    } else {
                        Some(item)
                    }
                })
                .collect(),
        )),
        // Spark keeps a top-level variant null.
        node => Some(node),
    }
}

// ---------------------------------------------------------------------------
// variant_get target casts
// ---------------------------------------------------------------------------

/// Casts a variant to `target`. `Ok(None)` = NULL; `Err` = invalid cast.
fn cast_node(node: &Node, target: &DataType) -> std::result::Result<ScalarValue, String> {
    if node.is_null() {
        return ScalarValue::try_from(target).map_err(|error| error.to_string());
    }
    let invalid = || {
        format!(
            "[INVALID_VARIANT_CAST] cannot cast {} to {target}",
            node.json()
        )
    };
    if matches!(target, DataType::Utf8) {
        return Ok(ScalarValue::Utf8(Some(node.cast_string())));
    }
    match (node, target) {
        (Node::List(items), DataType::List(field)) => {
            let values = items
                .iter()
                .map(|item| cast_node(item, field.data_type()))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let array = if values.is_empty() {
                datafusion::arrow::array::new_empty_array(field.data_type())
            } else {
                ScalarValue::iter_to_array(values).map_err(|error| error.to_string())?
            };
            // Keep the planned element field (name, nullability).
            let list = datafusion::arrow::array::ListArray::try_new(
                field.clone(),
                datafusion::arrow::buffer::OffsetBuffer::from_lengths([array.len()]),
                array,
                None,
            )
            .map_err(|error| error.to_string())?;
            return Ok(ScalarValue::List(Arc::new(list)));
        }
        (Node::Object(entries), DataType::Struct(fields)) => {
            let mut builder = datafusion::common::scalar::ScalarStructBuilder::new();
            for field in fields {
                let value = match entries.iter().find(|(key, _)| key == field.name()) {
                    Some((_, value)) => cast_node(value, field.data_type())?,
                    None => ScalarValue::try_from(field.data_type()).map_err(|e| e.to_string())?,
                };
                builder = builder.with_scalar(field.as_ref().clone(), value);
            }
            return builder.build().map_err(|error| error.to_string());
        }
        (Node::List(_) | Node::Object(_), _) => return Err(invalid()),
        _ => {}
    }
    let Some(variant) = node.primitive() else {
        return Err(invalid());
    };
    let source = match variant {
        Variant::BooleanTrue => ScalarValue::Boolean(Some(true)),
        Variant::BooleanFalse => ScalarValue::Boolean(Some(false)),
        Variant::Int8(value) => ScalarValue::Int8(Some(value)),
        Variant::Int16(value) => ScalarValue::Int16(Some(value)),
        Variant::Int32(value) => ScalarValue::Int32(Some(value)),
        Variant::Int64(value) => ScalarValue::Int64(Some(value)),
        Variant::Float(value) => ScalarValue::Float32(Some(value)),
        Variant::Double(value) => ScalarValue::Float64(Some(value)),
        Variant::Decimal4(value) => {
            ScalarValue::Decimal128(Some(value.integer().into()), 38, value.scale() as i8)
        }
        Variant::Decimal8(value) => {
            ScalarValue::Decimal128(Some(value.integer().into()), 38, value.scale() as i8)
        }
        Variant::Decimal16(value) => {
            ScalarValue::Decimal128(Some(value.integer()), 38, value.scale() as i8)
        }
        Variant::String(value) => ScalarValue::Utf8(Some(value.trim().to_owned())),
        Variant::ShortString(value) => ScalarValue::Utf8(Some(value.as_str().trim().to_owned())),
        Variant::Date(value) => ScalarValue::Date32(Some(
            value
                .signed_duration_since(chrono::NaiveDate::default())
                .num_days() as i32,
        )),
        _ => return Err(invalid()),
    };
    let options = datafusion::arrow::compute::CastOptions {
        safe: false,
        ..Default::default()
    };
    source
        .cast_to_with_options(target, &options)
        .ok()
        .filter(|value| !value.is_null())
        .ok_or_else(invalid)
}

fn parse_target_type(text: &str) -> Result<DataType> {
    let normalized = text.trim().to_ascii_lowercase();
    if normalized == "variant" {
        return Ok(variant_type());
    }
    let schema = crate::from_json_schema::parse_spark_json_schema(text).map_err(|error| {
        DataFusionError::Plan(format!("invalid variant_get type {text:?}: {error:?}"))
    })?;
    Ok(crate::from_json_schema::arrow_data_type(&schema))
}

// ---------------------------------------------------------------------------
// Schema inference
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Schema {
    Void,
    Boolean,
    Bigint,
    Decimal(u8, u8),
    Float,
    Double,
    String,
    Date,
    Timestamp,
    TimestampNtz,
    Binary,
    Variant,
    Array(Box<Schema>),
    Object(Vec<(String, Schema)>),
    Other(&'static str),
}

impl Schema {
    fn of(node: &Node) -> Self {
        match node {
            Node::List(items) => Self::Array(Box::new(
                items
                    .iter()
                    .map(Self::of)
                    .reduce(Self::merge)
                    .unwrap_or(Self::Void),
            )),
            Node::Object(fields) => Self::Object(
                fields
                    .iter()
                    .map(|(key, value)| (key.clone(), Self::of(value)))
                    .collect(),
            ),
            Node::Leaf(_) => match node.primitive().unwrap_or(Variant::Null) {
                Variant::Null => Self::Void,
                Variant::BooleanTrue | Variant::BooleanFalse => Self::Boolean,
                Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
                    Self::Bigint
                }
                Variant::Decimal4(value) => decimal_schema(value.integer().into(), value.scale()),
                Variant::Decimal8(value) => decimal_schema(value.integer().into(), value.scale()),
                Variant::Decimal16(value) => decimal_schema(value.integer(), value.scale()),
                Variant::Float(_) => Self::Float,
                Variant::Double(_) => Self::Double,
                Variant::String(_) | Variant::ShortString(_) => Self::String,
                Variant::Date(_) => Self::Date,
                Variant::TimestampMicros(_) | Variant::TimestampNanos(_) => Self::Timestamp,
                Variant::TimestampNtzMicros(_) | Variant::TimestampNtzNanos(_) => {
                    Self::TimestampNtz
                }
                Variant::Binary(_) => Self::Binary,
                Variant::Time(_) => Self::Other("TIME(6)"),
                Variant::Uuid(_) => Self::Other("UUID"),
                Variant::Object(_) | Variant::List(_) => Self::Variant,
            },
        }
    }

    /// Spark `SchemaOfVariant.mergeSchema`.
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (left, right) if left == right => left,
            (Self::Void, other) | (other, Self::Void) => other,
            (Self::Bigint, Self::Decimal(p, s)) | (Self::Decimal(p, s), Self::Bigint) => {
                widen_decimal((20, 0), (p, s))
            }
            (Self::Decimal(lp, ls), Self::Decimal(rp, rs)) => widen_decimal((lp, ls), (rp, rs)),
            (
                Self::Double | Self::Float | Self::Bigint | Self::Decimal(..),
                Self::Double | Self::Float | Self::Bigint | Self::Decimal(..),
            ) => Self::Double,
            (Self::Timestamp, Self::TimestampNtz) | (Self::TimestampNtz, Self::Timestamp) => {
                Self::Timestamp
            }
            (Self::Array(left), Self::Array(right)) => Self::Array(Box::new(left.merge(*right))),
            (Self::Object(left), Self::Object(right)) => {
                let mut merged = left;
                for (key, value) in right {
                    match merged.iter().position(|(name, _)| *name == key) {
                        Some(position) => {
                            let existing = std::mem::replace(&mut merged[position].1, Self::Void);
                            merged[position].1 = existing.merge(value);
                        }
                        None => merged.push((key, value)),
                    }
                }
                merged.sort_by(|left, right| left.0.cmp(&right.0));
                Self::Object(merged)
            }
            _ => Self::Variant,
        }
    }

    fn render(&self) -> String {
        match self {
            Self::Void => "VOID".into(),
            Self::Boolean => "BOOLEAN".into(),
            Self::Bigint => "BIGINT".into(),
            Self::Decimal(p, s) => format!("DECIMAL({p},{s})"),
            Self::Float => "FLOAT".into(),
            Self::Double => "DOUBLE".into(),
            Self::String => "STRING".into(),
            Self::Date => "DATE".into(),
            Self::Timestamp => "TIMESTAMP".into(),
            Self::TimestampNtz => "TIMESTAMP_NTZ".into(),
            Self::Binary => "BINARY".into(),
            Self::Variant => "VARIANT".into(),
            Self::Other(name) => (*name).into(),
            Self::Array(element) => format!("ARRAY<{}>", element.render()),
            Self::Object(fields) => format!(
                "OBJECT<{}>",
                fields
                    .iter()
                    .map(|(key, value)| format!("{key}: {}", value.render()))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }
}

fn decimal_schema(unscaled: i128, scale: u8) -> Schema {
    let digits = unscaled.unsigned_abs().to_string().len() as u8;
    Schema::Decimal(digits.max(scale).max(1), scale)
}

fn widen_decimal((lp, ls): (u8, u8), (rp, rs): (u8, u8)) -> Schema {
    let scale = ls.max(rs);
    let range = (lp - ls).max(rp - rs);
    if u16::from(range) + u16::from(scale) > 38 {
        Schema::Double
    } else {
        Schema::Decimal(range + scale, scale)
    }
}

// ---------------------------------------------------------------------------
// Scalar functions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum VariantOp {
    ParseJson,
    TryParseJson,
    IsVariantNull,
    IsValidVariant,
    SchemaOfVariant,
    ToVariantObject,
    CastToVariant,
    StripNulls,
    Delete,
    Set,
    TrySet,
    Insert,
    TryInsert,
    ArrayAppend,
    TryArrayAppend,
    Get,
    TryGet,
    Raw,
}

impl VariantOp {
    pub(crate) const ALL: [Self; 18] = [
        Self::ParseJson,
        Self::TryParseJson,
        Self::IsVariantNull,
        Self::IsValidVariant,
        Self::SchemaOfVariant,
        Self::ToVariantObject,
        Self::CastToVariant,
        Self::StripNulls,
        Self::Delete,
        Self::Set,
        Self::TrySet,
        Self::Insert,
        Self::TryInsert,
        Self::ArrayAppend,
        Self::TryArrayAppend,
        Self::Get,
        Self::TryGet,
        Self::Raw,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::ParseJson => "parse_json",
            Self::TryParseJson => "try_parse_json",
            Self::IsVariantNull => "is_variant_null",
            Self::IsValidVariant => "is_valid_variant",
            Self::SchemaOfVariant => "schema_of_variant",
            Self::ToVariantObject => "to_variant_object",
            // Target of the `CAST(x AS VARIANT)` SQL rewrite.
            Self::CastToVariant => "spark_cast_to_variant",
            Self::StripNulls => "variant_strip_nulls",
            Self::Delete => "variant_delete",
            Self::Set => "variant_set",
            Self::TrySet => "try_variant_set",
            Self::Insert => "variant_insert",
            Self::TryInsert => "try_variant_insert",
            Self::ArrayAppend => "variant_array_append",
            Self::TryArrayAppend => "try_variant_array_append",
            Self::Get => "variant_get",
            Self::TryGet => "try_variant_get",
            // Internal constructor used when binding VARIANT values in LATERAL table functions.
            Self::Raw => "spark_variant_raw",
        }
    }

    fn is_try(self) -> bool {
        matches!(
            self,
            Self::TryParseJson
                | Self::TrySet
                | Self::TryInsert
                | Self::TryArrayAppend
                | Self::TryGet
        )
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct VariantFunction {
    op: VariantOp,
    signature: Signature,
}

impl VariantFunction {
    pub(crate) fn new(op: VariantOp) -> Self {
        Self {
            op,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

fn literal_string(args: &ReturnFieldArgs, index: usize) -> Option<String> {
    match args.scalar_arguments.get(index).copied().flatten() {
        Some(
            ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) | ScalarValue::Utf8View(value),
        ) => value.clone(),
        _ => None,
    }
}

impl ScalarUDFImpl for VariantFunction {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        // Planning uses `return_field_from_args`; this is the type without a
        // `variant_get` target-type literal.
        Ok(match self.op {
            VariantOp::IsVariantNull | VariantOp::IsValidVariant => DataType::Boolean,
            VariantOp::SchemaOfVariant => DataType::Utf8,
            _ => variant_type(),
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        use VariantOp::*;
        let arity = args.arg_fields.len();
        let (min, max) = match self.op {
            ParseJson | TryParseJson | IsVariantNull | IsValidVariant | SchemaOfVariant
            | ToVariantObject | CastToVariant => (1, 1),
            StripNulls => (1, 2),
            Delete => (1, usize::MAX),
            Set | TrySet => (3, 4),
            Insert | TryInsert | ArrayAppend | TryArrayAppend => (3, 3),
            Get | TryGet => (2, 3),
            Raw => (2, 2),
        };
        if arity < min || arity > max {
            return plan_err!("{} does not accept {arity} arguments", self.name());
        }
        let input = args.arg_fields[0].data_type();
        let string_input = matches!(
            input,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        );
        if matches!(self.op, ParseJson | TryParseJson) && !string_input {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {} requires STRING input, got {input}",
                self.name()
            );
        }
        if self.op == ToVariantObject
            && !matches!(
                input,
                DataType::Struct(_)
                    | DataType::Map(..)
                    | DataType::List(_)
                    | DataType::LargeList(_)
                    | DataType::FixedSizeList(..)
            )
        {
            return plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] to_variant_object requires a \
                 STRUCT, MAP or ARRAY input, got {input}"
            );
        }
        if self.op == CastToVariant {
            // Spark casts scalars and arrays of them; structs and maps need
            // to_variant_object.
            fn castable(data_type: &DataType) -> bool {
                match data_type {
                    t if is_variant_type(t) => true,
                    DataType::Struct(_) | DataType::Map(..) => false,
                    DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                        castable(f.data_type())
                    }
                    _ => true,
                }
            }
            let input = args.arg_fields[0].data_type();
            if !castable(input) {
                return plan_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] cannot cast {input} to VARIANT"
                );
            }
        }
        let data_type = match self.op {
            IsVariantNull | IsValidVariant => DataType::Boolean,
            SchemaOfVariant => DataType::Utf8,
            Get | TryGet => match args.arg_fields.get(2) {
                None => variant_type(),
                Some(_) => {
                    let text = literal_string(&args, 2).ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "{} type must be a string literal",
                            self.name()
                        ))
                    })?;
                    parse_target_type(&text)?
                }
            },
            _ => variant_type(),
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let return_type = args.return_field.data_type().clone();
        let result = self.evaluate(&arrays, rows, &return_type)?;
        let all_scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        Ok(if all_scalar && result.len() == 1 {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        })
    }
}

fn string_rows(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    let strings = datafusion::arrow::compute::cast(array, &DataType::Utf8)?;
    let strings = strings.as_string::<i32>();
    Ok((0..strings.len())
        .map(|row| strings.is_valid(row).then(|| strings.value(row).to_owned()))
        .collect())
}

fn variant_input(array: &ArrayRef) -> Result<Vec<Option<Node>>> {
    if array.data_type() == &DataType::Null {
        return Ok(vec![None; array.len()]);
    }
    variant_rows(array)
}

impl VariantFunction {
    fn evaluate(
        &self,
        arrays: &[ArrayRef],
        rows: usize,
        return_type: &DataType,
    ) -> Result<ArrayRef> {
        use VariantOp::*;
        let try_mode = self.op.is_try();
        // Runs `f` per row; errors become NULL in `try_` functions.
        let guard = |value: Result<Option<Node>>| -> Result<Option<(Vec<u8>, Vec<u8>)>> {
            match value.and_then(|node| node.map(|node| node.encode()).transpose()) {
                Ok(value) => Ok(value),
                Err(_) if try_mode => Ok(None),
                Err(error) => Err(error),
            }
        };
        match self.op {
            ParseJson | TryParseJson => {
                let input = string_rows(&arrays[0])?;
                let encoded = input
                    .into_iter()
                    .map(|text| {
                        guard(text.map(|text| {
                            parse_json_node(&text).map_err(|_| {
                                DataFusionError::Execution(format!(
                                    "[_JVM_EXCEPTION:org.apache.spark.SparkException] [MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: {text}.\nParse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.  SQLSTATE: 22023"
                                ))
                            })
                        })
                        .transpose())
                    })
                    .collect::<Result<_>>()?;
                Ok(variant_array(encoded))
            }
            Raw => {
                let meta_arr = datafusion::arrow::compute::cast(&arrays[0], &DataType::Binary)?;
                let val_arr = datafusion::arrow::compute::cast(&arrays[1], &DataType::Binary)?;
                let meta = meta_arr.as_binary::<i32>();
                let val = val_arr.as_binary::<i32>();
                let mut metadata = BinaryBuilder::with_capacity(rows, rows * 8);
                let mut value = BinaryBuilder::with_capacity(rows, rows * 16);
                let mut nulls = datafusion::arrow::array::NullBufferBuilder::new(rows);
                for row in 0..rows {
                    if meta.is_null(row) || val.is_null(row) {
                        metadata.append_value([]);
                        value.append_value([]);
                        nulls.append_null();
                    } else {
                        metadata.append_value(meta.value(row));
                        value.append_value(val.value(row));
                        nulls.append_non_null();
                    }
                }
                Ok(Arc::new(StructArray::try_new(
                    variant_fields(),
                    vec![Arc::new(metadata.finish()), Arc::new(value.finish())],
                    nulls.finish(),
                )?))
            }
            IsVariantNull => Ok(Arc::new(
                variant_input(&arrays[0])?
                    .into_iter()
                    .map(|node| Some(node.is_some_and(|node| node.is_null())))
                    .collect::<BooleanArray>(),
            )),
            IsValidVariant => {
                if arrays[0].data_type() == &DataType::Null {
                    return Ok(Arc::new(BooleanArray::new_null(rows)));
                }
                if !is_variant_type(arrays[0].data_type()) {
                    return exec_err!("is_valid_variant expects a VARIANT");
                }
                let array = arrays[0].as_struct();
                let metadata = array.column(0).as_binary::<i32>();
                let value = array.column(1).as_binary::<i32>();
                Ok(Arc::new(
                    (0..array.len())
                        .map(|row| {
                            array.is_valid(row).then(|| {
                                Variant::try_new(metadata.value(row), value.value(row))
                                    .and_then(Variant::with_full_validation)
                                    .is_ok()
                            })
                        })
                        .collect::<BooleanArray>(),
                ))
            }
            SchemaOfVariant => Ok(Arc::new(
                variant_input(&arrays[0])?
                    .into_iter()
                    .map(|node| node.map(|node| Schema::of(&node).render()))
                    .collect::<StringArray>(),
            )),
            ToVariantObject | CastToVariant => {
                let objects = self.op == ToVariantObject;
                let encoded = (0..rows)
                    .map(|row| guard(arrow_node(&arrays[0], row, objects)))
                    .collect::<Result<_>>()?;
                Ok(variant_array(encoded))
            }
            StripNulls => {
                let recursive = match arrays.get(1) {
                    Some(array) => datafusion::arrow::compute::cast(array, &DataType::Boolean)?
                        .as_boolean()
                        .iter()
                        .collect::<Vec<_>>(),
                    None => vec![Some(true); rows],
                };
                let encoded = variant_input(&arrays[0])?
                    .into_iter()
                    .zip(recursive)
                    .map(|(node, recursive)| {
                        guard(Ok(node.zip(recursive).and_then(|(node, recursive)| {
                            strip_nulls(node, recursive, true)
                        })))
                    })
                    .collect::<Result<_>>()?;
                Ok(variant_array(encoded))
            }
            Delete => {
                let nodes = variant_input(&arrays[0])?;
                let paths = arrays[1..]
                    .iter()
                    .map(string_rows)
                    .collect::<Result<Vec<_>>>()?;
                let encoded = nodes
                    .into_iter()
                    .enumerate()
                    .map(|(row, node)| {
                        guard(
                            node.map(|mut node| {
                                for path in paths.iter().filter_map(|paths| paths[row].as_deref()) {
                                    edit_path(
                                        &mut node,
                                        &parse_path(path)?,
                                        Edit::Delete,
                                        &Node::null(),
                                    )?;
                                }
                                Ok(node)
                            })
                            .transpose(),
                        )
                    })
                    .collect::<Result<_>>()?;
                Ok(variant_array(encoded))
            }
            Set | TrySet | Insert | TryInsert | ArrayAppend | TryArrayAppend => {
                let nodes = variant_input(&arrays[0])?;
                let paths = string_rows(&arrays[1])?;
                let create = match arrays.get(3) {
                    Some(array) => datafusion::arrow::compute::cast(array, &DataType::Boolean)?
                        .as_boolean()
                        .iter()
                        .collect::<Vec<_>>(),
                    None => vec![Some(true); rows],
                };
                let edit = |row: usize| match self.op {
                    Set | TrySet => Edit::Set {
                        create: create[row].unwrap_or(true),
                    },
                    Insert | TryInsert => Edit::Insert,
                    _ => Edit::Append,
                };
                let encoded = nodes
                    .into_iter()
                    .enumerate()
                    .map(|(row, node)| {
                        let value = arrow_node(&arrays[2], row, false);
                        guard((|| {
                            let (Some(mut node), Some(path), Some(value)) =
                                (node, paths[row].as_deref(), value?)
                            else {
                                return Ok(None);
                            };
                            edit_path(&mut node, &parse_path(path)?, edit(row), &value)?;
                            Ok(Some(node))
                        })())
                    })
                    .collect::<Result<_>>()?;
                Ok(variant_array(encoded))
            }
            Get | TryGet => {
                let nodes = variant_input(&arrays[0])?;
                let paths = string_rows(&arrays[1])?;
                let selected = nodes
                    .iter()
                    .zip(&paths)
                    .map(|(node, path)| {
                        let (Some(node), Some(path)) = (node, path) else {
                            return Ok(None);
                        };
                        Ok(get_path(node, &parse_path(path)?).cloned())
                    })
                    .collect::<Result<Vec<_>>>()?;
                if is_variant_type(return_type) {
                    let encoded = selected
                        .into_iter()
                        .map(|node| guard(Ok(node)))
                        .collect::<Result<_>>()?;
                    return Ok(variant_array(encoded));
                }
                let values = selected
                    .iter()
                    .map(|node| match node {
                        None => ScalarValue::try_from(return_type),
                        Some(node) => match cast_node(node, return_type) {
                            Ok(value) => Ok(value),
                            Err(_) if try_mode => ScalarValue::try_from(return_type),
                            Err(error) => Err(DataFusionError::Execution(error)),
                        },
                    })
                    .collect::<Result<Vec<_>>>()?;
                if values.is_empty() {
                    return Ok(datafusion::arrow::array::new_empty_array(return_type));
                }
                ScalarValue::iter_to_array(values)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Formatting hooks for CAST(variant AS STRING) and to_json
// ---------------------------------------------------------------------------

/// Spark's `CAST(variant AS STRING)` for every row.
pub(crate) fn cast_strings(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    Ok(variant_rows(array)?
        .into_iter()
        // A variant null casts to a SQL NULL, as in Spark.
        .map(|node| node.filter(|node| !node.is_null()).map(|node| node.cast_string()))
        .collect())
}

/// Spark's `to_json(variant)` for every row.
pub(crate) fn json_strings(array: &ArrayRef) -> Result<Vec<Option<String>>> {
    Ok(variant_rows(array)?
        .into_iter()
        .map(|node| node.map(|node| node.json()))
        .collect())
}

// ---------------------------------------------------------------------------
// schema_of_variant_agg
// ---------------------------------------------------------------------------

impl Schema {
    /// Compact JSON form used as aggregate state.
    fn to_state(&self) -> Value {
        match self {
            Self::Decimal(p, s) => serde_json::json!(["decimal", p, s]),
            Self::Array(element) => serde_json::json!(["array", element.to_state()]),
            Self::Object(fields) => Value::Array(
                std::iter::once(Value::from("object"))
                    .chain(
                        fields
                            .iter()
                            .map(|(key, value)| serde_json::json!([key, value.to_state()])),
                    )
                    .collect(),
            ),
            other => Value::from(other.render()),
        }
    }

    fn from_state(value: &Value) -> Option<Self> {
        Some(match value {
            Value::String(name) => match name.as_str() {
                "VOID" => Self::Void,
                "BOOLEAN" => Self::Boolean,
                "BIGINT" => Self::Bigint,
                "FLOAT" => Self::Float,
                "DOUBLE" => Self::Double,
                "STRING" => Self::String,
                "DATE" => Self::Date,
                "TIMESTAMP" => Self::Timestamp,
                "TIMESTAMP_NTZ" => Self::TimestampNtz,
                "BINARY" => Self::Binary,
                "TIME(6)" => Self::Other("TIME(6)"),
                "UUID" => Self::Other("UUID"),
                _ => Self::Variant,
            },
            Value::Array(items) => match items.first()?.as_str()? {
                "decimal" => {
                    Self::Decimal(items.get(1)?.as_u64()? as u8, items.get(2)?.as_u64()? as u8)
                }
                "array" => Self::Array(Box::new(Self::from_state(items.get(1)?)?)),
                "object" => Self::Object(
                    items[1..]
                        .iter()
                        .map(|pair| {
                            Some((
                                pair.get(0)?.as_str()?.to_owned(),
                                Self::from_state(pair.get(1)?)?,
                            ))
                        })
                        .collect::<Option<_>>()?,
                ),
                _ => return None,
            },
            _ => return None,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SchemaOfVariantAggFunction {
    signature: Signature,
}

impl SchemaOfVariantAggFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for SchemaOfVariantAggFunction {
    fn name(&self) -> &str {
        "schema_of_variant_agg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> Result<Vec<Arc<Field>>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}_schema", args.name),
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(
        &self,
        _args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        Ok(Box::new(SchemaAccumulator(None)))
    }
}

#[derive(Debug)]
struct SchemaAccumulator(Option<Schema>);

impl SchemaAccumulator {
    fn add(&mut self, schema: Schema) {
        self.0 = Some(match self.0.take() {
            Some(current) => current.merge(schema),
            None => schema,
        });
    }
}

impl datafusion::logical_expr::Accumulator for SchemaAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for node in variant_input(&values[0])?.into_iter().flatten() {
            self.add(Schema::of(&node));
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for state in string_rows(&states[0])?.into_iter().flatten() {
            let schema = serde_json::from_str(&state)
                .ok()
                .and_then(|value| Schema::from_state(&value))
                .ok_or_else(|| DataFusionError::Internal(format!("bad schema state {state}")))?;
            self.add(schema);
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Utf8(
            self.0.as_ref().map(|schema| schema.to_state().to_string()),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // Spark reports VOID when every input is NULL.
        Ok(ScalarValue::Utf8(Some(
            self.0
                .as_ref()
                .map_or_else(|| Schema::Void.render(), Schema::render),
        )))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

// ---------------------------------------------------------------------------
// variant_explode / variant_explode_outer table functions
// ---------------------------------------------------------------------------

/// `variant_explode[_outer](v)`: one `(pos INT, key STRING, value VARIANT)` row
/// per array element or object field.
// ponytail: argument must be constant (evaluated at planning); LATERAL use
// over table columns needs a real generator.
#[derive(Debug)]
pub(crate) struct VariantExplodeFunction {
    pub(crate) outer: bool,
}

impl datafusion::catalog::TableFunctionImpl for VariantExplodeFunction {
    fn call_with_args(
        &self,
        args: datafusion::catalog::TableFunctionArgs,
    ) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
        use datafusion::arrow::array::{Int32Array, RecordBatch, RecordBatchOptions};
        use datafusion::arrow::datatypes::Schema as ArrowSchema;
        use datafusion::common::DFSchema;

        let [expr] = args.exprs() else {
            return plan_err!("variant_explode expects one argument");
        };
        let physical = args
            .session()
            .create_physical_expr(expr.clone(), &DFSchema::empty())?;
        let input = RecordBatch::try_new_with_options(
            Arc::new(ArrowSchema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )?;
        let value = physical.evaluate(&input)?.into_array(1)?;
        let node = variant_input(&value)?.pop().flatten();
        // Spark keeps the input's metadata on exploded primitive values.
        let parent_metadata = (is_variant_type(value.data_type()) && !value.is_null(0))
            .then(|| value.as_struct().column(0).as_binary::<i32>().value(0).to_vec());
        let entries: Vec<(Option<String>, Node)> = match node {
            Some(Node::List(items)) => items.into_iter().map(|item| (None, item)).collect(),
            Some(Node::Object(fields)) => fields
                .into_iter()
                .map(|(key, value)| (Some(key), value))
                .collect(),
            _ => Vec::new(),
        };
        let (positions, keys, values) = if entries.is_empty() && self.outer {
            (vec![None], vec![None], vec![None])
        } else {
            let mut positions = Vec::new();
            let mut keys = Vec::new();
            let mut values = Vec::new();
            for (index, (key, value)) in entries.into_iter().enumerate() {
                positions.push(Some(index as i32));
                keys.push(key);
                values.push(Some(match (&value, &parent_metadata) {
                    (Node::Leaf(bytes), Some(metadata)) => (metadata.clone(), bytes.clone()),
                    _ => value.encode()?,
                }));
            }
            (positions, keys, values)
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("pos", DataType::Int32, self.outer),
            Field::new("key", DataType::Utf8, true),
            Field::new("value", variant_type(), self.outer),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(positions)),
                Arc::new(StringArray::from(keys)),
                variant_array(values),
            ],
        )?;
        Ok(Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![vec![batch]],
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Node {
        parse_json_node(text).unwrap()
    }

    #[test]
    fn json_round_trips_with_sorted_keys_and_spark_numbers() {
        let node = parse(r#"{"b":0.8,"a":[1,1e2,12345678901,"x",null,true]}"#);
        let (metadata, value) = node.encode().unwrap();
        let decoded = Node::from_variant(&Variant::try_new(&metadata, &value).unwrap(), 0).unwrap();
        assert_eq!(
            decoded.json(),
            r#"{"a":[1,100.0,12345678901,"x",null,true],"b":0.8}"#
        );
        assert_eq!(
            Schema::of(&decoded).render(),
            "OBJECT<a: ARRAY<VARIANT>, b: DECIMAL(1,1)>"
        );
        assert_eq!(
            Schema::of(&parse("[1, 1.23]")).render(),
            "ARRAY<DECIMAL(22,2)>"
        );
    }

    #[test]
    fn edits_follow_spark_examples() {
        let mut node = parse(r#"["a","b"]"#);
        edit_path(
            &mut node,
            &parse_path("$[5]").unwrap(),
            Edit::Insert,
            &Node::leaf("z"),
        )
        .unwrap();
        assert_eq!(node.json(), r#"["a","b",null,null,null,"z"]"#);
        let mut node = parse(r#"{"a": {"b": 1}}"#);
        edit_path(
            &mut node,
            &parse_path("$.a.c.d").unwrap(),
            Edit::Set { create: true },
            &Node::leaf(2i8),
        )
        .unwrap();
        assert_eq!(node.json(), r#"{"a":{"b":1,"c":{"d":2}}}"#);
        let node = strip_nulls(parse(r#"{"a": [1, null], "b": null}"#), false, true).unwrap();
        assert_eq!(node.json(), r#"{"a":[1,null]}"#);
        assert_eq!(java_double_text(1e10), "1.0E10");
        let mut node = parse("[]");
        assert!(
            edit_path(
                &mut node,
                &parse_path("$[999999999]").unwrap(),
                Edit::Insert,
                &Node::null()
            )
            .is_err()
        );
        let schema = Schema::of(&parse(r#"[{"a": 1.5, "b": [true]}]"#));
        assert_eq!(Schema::from_state(&schema.to_state()), Some(schema));
        assert_eq!(java_double_text(2.5), "2.5");
        assert_eq!(
            parse_path("$['k'][0].x").unwrap(),
            vec![
                Segment::Key("k".into()),
                Segment::Index(0),
                Segment::Key("x".into())
            ]
        );
    }
}
