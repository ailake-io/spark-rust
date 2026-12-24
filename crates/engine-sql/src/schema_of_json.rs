//! Native Spark SQL `schema_of_json` inference for a constant JSON value.
//!
//! This slice infers JSON primitive, array, and struct DDL with Spark's
//! `primitivesAsString`, `prefersDecimal`, `dropFieldIfAllNull`,
//! `allowNonNumericNumbers` and lenient-parser options; `inferTimestamp`
//! fails explicitly and other keys are ignored, as Spark ignores unknown
//! ones. JSON objects infer as STRUCT (Spark's default), not MAP.

use datafusion::arrow::array::{
    Array, LargeStringArray, StringArray, StringViewArray, StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use serde_json::{Number, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
enum InferredType {
    Null,
    Boolean,
    BigInt,
    Double,
    /// DECIMAL(precision, scale).
    Decimal(i64, i64),
    String,
    Array(Box<InferredType>),
    Struct(Vec<(String, InferredType)>),
}

/// Infer Spark DDL from one JSON document, returning `None` for SQL NULL or
/// malformed input. The registered UDF uses the strict path below, which
/// raises an error for those inputs like Spark 4.3.0.
#[cfg(test)]
fn infer_schema_of_json(input: Option<&str>) -> Option<String> {
    infer_schema_of_json_with_options(input?, &InferenceOptions::default()).ok()
}

fn infer_schema_of_json_with_options(
    input: &str,
    options: &InferenceOptions,
) -> Result<String, String> {
    let flag = |name: &str| {
        options
            .lenient
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    };
    let input = crate::from_json_schema::normalize_lenient_json(input, &flag);
    let input = crate::from_json_schema::normalize_non_numeric_numbers(
        &input,
        options.allow_non_numeric_numbers,
    );
    let document = serde_json::from_str::<Value>(&input)
        .map_err(|error| format!("schema_of_json received invalid JSON: {error}"))?;
    let inferred = infer_type(&document, options)?;
    let drop = options.drop_field_if_all_null;
    // Spark's SchemaOfJson: an all-empty struct (or array of one) stays.
    let canonical = match inferred {
        InferredType::Struct(fields) => {
            canonicalize(InferredType::Struct(fields), drop).unwrap_or(InferredType::Struct(Vec::new()))
        }
        InferredType::Array(element) if matches!(*element, InferredType::Struct(_)) => {
            canonicalize(*element, drop)
                .map(|element| InferredType::Array(Box::new(element)))
                .unwrap_or(InferredType::Array(Box::new(InferredType::Struct(Vec::new()))))
        }
        other => canonicalize(other, drop).unwrap_or(InferredType::String),
    };
    Ok(format_type(&canonical))
}

#[derive(Debug)]
struct InferenceOptions {
    primitives_as_string: bool,
    prefers_decimal: bool,
    drop_field_if_all_null: bool,
    allow_non_numeric_numbers: bool,
    /// Spark's lenient-parser `allow*` options.
    lenient: Vec<(String, bool)>,
}

impl Default for InferenceOptions {
    fn default() -> Self {
        Self {
            primitives_as_string: false,
            prefers_decimal: false,
            drop_field_if_all_null: false,
            allow_non_numeric_numbers: true,
            lenient: Vec::new(),
        }
    }
}

impl InferenceOptions {
    fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Result<Self, String> {
        let mut parsed = Self::default();
        for (key, value) in pairs {
            let enabled = value.eq_ignore_ascii_case("true");
            if key.eq_ignore_ascii_case("primitivesAsString") {
                parsed.primitives_as_string = enabled;
            } else if key.eq_ignore_ascii_case("prefersDecimal") {
                parsed.prefers_decimal = enabled;
            } else if key.eq_ignore_ascii_case("dropFieldIfAllNull") {
                parsed.drop_field_if_all_null = enabled;
            } else if key.eq_ignore_ascii_case("allowNonNumericNumbers") {
                parsed.allow_non_numeric_numbers = enabled;
            } else if crate::from_json_schema::LENIENT_JSON_OPTIONS
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&key))
            {
                parsed
                    .lenient
                    .push((key, value.eq_ignore_ascii_case("true")));
            } else if key.eq_ignore_ascii_case("inferTimestamp") && enabled {
                return Err(format!(
                    "schema_of_json option '{key}' is not supported in this native slice"
                ));
            }
            // Spark ignores other keys.
        }
        Ok(parsed)
    }
}

fn infer_type(value: &Value, options: &InferenceOptions) -> Result<InferredType, String> {
    Ok(match value {
        Value::Null => InferredType::Null,
        // Spark infers an empty string as NULL.
        Value::String(text) if text.is_empty() => InferredType::Null,
        Value::String(text) if crate::from_json_schema::is_non_numeric_sentinel(text) => {
            if options.primitives_as_string {
                InferredType::String
            } else if options.prefers_decimal {
                return Err(format!(
                    "Value \"{}\" can not be deserialized as `java.math.BigDecimal`",
                    crate::from_json_schema::non_numeric_token(text)
                ));
            } else {
                InferredType::Double
            }
        }
        // `prefersDecimal`: a string BigDecimal reads (commas dropped) as
        // DECIMAL(precision, scale) when that type is valid.
        Value::String(text) if options.prefers_decimal => big_decimal(&text.replace(',', ""))
            .filter(|(precision, scale)| (0..=*precision).contains(scale) && *precision <= 38)
            .map_or(InferredType::String, |(precision, scale)| {
                InferredType::Decimal(precision, scale)
            }),
        Value::Bool(_) if options.primitives_as_string => InferredType::String,
        Value::Bool(_) => InferredType::Boolean,
        Value::Number(_) if options.primitives_as_string => InferredType::String,
        Value::Number(number) => number_type(number, options.prefers_decimal)?,
        Value::String(_) => InferredType::String,
        Value::Array(values) => {
            let mut element = InferredType::Null;
            for value in values {
                element = merge_types(element, infer_type(value, options)?);
            }
            InferredType::Array(Box::new(element))
        }
        Value::Object(fields) => {
            let mut fields = fields
                .iter()
                .map(|(name, value)| Ok((name.clone(), infer_type(value, options)?)))
                .collect::<Result<Vec<_>, String>>()?;
            // Spark's JsonInferSchema sorts fields before merging and printing DDL.
            fields.sort_by(|(left, _), (right, _)| left.cmp(right));
            InferredType::Struct(fields)
        }
    })
}

/// Jackson's number types as Spark reads them: a LONG is BIGINT, a larger
/// integer DECIMAL(digits, 0) (DOUBLE past 38 digits), a fraction DOUBLE (or,
/// with `prefersDecimal`, DECIMAL(max(precision, scale), scale)).
fn number_type(number: &Number, prefers_decimal: bool) -> Result<InferredType, String> {
    let text = number.to_string();
    let integral = !text.contains(['.', 'e', 'E']);
    if integral && number.is_i64() {
        return Ok(InferredType::BigInt);
    }
    if !integral && !prefers_decimal {
        return Ok(InferredType::Double);
    }
    let Some((precision, scale)) = big_decimal(&text) else {
        return Ok(InferredType::Double);
    };
    if scale < 0 {
        return Err(format!(
            "[NEGATIVE_SCALE_DISALLOWED] Negative scale is not allowed: '{scale}'. Set the config \"spark.sql.legacy.allowNegativeScaleOfDecimal\" to \"true\" to allow it. SQLSTATE: 0A000"
        ));
    }
    let precision = precision.max(scale);
    Ok(if precision <= 38 {
        InferredType::Decimal(precision, scale)
    } else {
        InferredType::Double
    })
}

/// Java `new BigDecimal(text)`'s (precision, scale), `None` when invalid.
fn big_decimal(text: &str) -> Option<(i64, i64)> {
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
    let precision = significant.trim_start_matches('0').len().max(1) as i64;
    Some((precision, fraction.len() as i64 - exponent))
}

/// Spark's `compatibleType` for two decimals.
fn merge_decimals(left: (i64, i64), right: (i64, i64)) -> InferredType {
    let scale = left.1.max(right.1);
    let range = (left.0 - left.1).max(right.0 - right.1);
    if range + scale > 38 {
        InferredType::Double
    } else {
        InferredType::Decimal(range + scale, scale)
    }
}

fn merge_types(left: InferredType, right: InferredType) -> InferredType {
    use InferredType::*;
    match (left, right) {
        (Null, value) | (value, Null) => value,
        (Boolean, Boolean) => Boolean,
        (BigInt, BigInt) => BigInt,
        (BigInt, Double) | (Double, BigInt) | (Double, Double) => Double,
        (Decimal(..), Double) | (Double, Decimal(..)) => Double,
        // A DECIMAL that holds every BIGINT (20 integral digits) wins.
        (BigInt, Decimal(p, s)) | (Decimal(p, s), BigInt) if p - s >= 20 => Decimal(p, s),
        (BigInt, Decimal(p, s)) | (Decimal(p, s), BigInt) => merge_decimals((20, 0), (p, s)),
        (Decimal(p1, s1), Decimal(p2, s2)) => merge_decimals((p1, s1), (p2, s2)),
        (String, String) => String,
        (Array(left), Array(right)) => Array(Box::new(merge_types(*left, *right))),
        (Struct(left), Struct(right)) => Struct(merge_struct_fields(left, right)),
        // Spark's permissive JSON inference widens incompatible primitive or
        // container observations to STRING rather than losing the value.
        _ => String,
    }
}

fn merge_struct_fields(
    left: Vec<(String, InferredType)>,
    right: Vec<(String, InferredType)>,
) -> Vec<(String, InferredType)> {
    let mut merged = left.into_iter().collect::<BTreeMap<_, _>>();
    for (name, right_type) in right {
        if let Some(left_type) = merged.remove(&name) {
            merged.insert(name, merge_types(left_type, right_type));
        } else {
            merged.insert(name, right_type);
        }
    }
    merged.into_iter().collect()
}

/// Spark's `canonicalizeType`: NULL is STRING (dropped with
/// `dropFieldIfAllNull`); unnamed fields and empty structs are dropped.
fn canonicalize(inferred: InferredType, drop_null: bool) -> Option<InferredType> {
    match inferred {
        InferredType::Null if drop_null => None,
        InferredType::Null => Some(InferredType::String),
        InferredType::Array(element) => {
            canonicalize(*element, drop_null).map(|element| InferredType::Array(Box::new(element)))
        }
        InferredType::Struct(fields) => {
            let fields = fields
                .into_iter()
                .filter(|(name, _)| !name.is_empty())
                .filter_map(|(name, data_type)| {
                    canonicalize(data_type, drop_null).map(|data_type| (name, data_type))
                })
                .collect::<Vec<_>>();
            (!fields.is_empty()).then_some(InferredType::Struct(fields))
        }
        other => Some(other),
    }
}

fn format_type(inferred: &InferredType) -> String {
    match inferred {
        InferredType::Null => "STRING".to_owned(),
        InferredType::Boolean => "BOOLEAN".to_owned(),
        InferredType::BigInt => "BIGINT".to_owned(),
        InferredType::Double => "DOUBLE".to_owned(),
        InferredType::Decimal(precision, scale) => format!("DECIMAL({precision},{scale})"),
        InferredType::String => "STRING".to_owned(),
        InferredType::Array(element) => format!("ARRAY<{}>", format_type(element)),
        InferredType::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|(name, data_type)| {
                    format!("{}: {}", format_identifier(name), format_type(data_type))
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("STRUCT<{fields}>")
        }
    }
}

fn format_identifier(identifier: &str) -> String {
    let mut chars = identifier.chars();
    let simple = chars
        .next()
        .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
        && chars.all(|character| character == '_' || character.is_ascii_alphanumeric());
    if simple {
        identifier.to_owned()
    } else {
        format!("`{}`", identifier.replace('`', "``"))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfJsonFunction {
    signature: Signature,
}

impl SchemaOfJsonFunction {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }

    fn is_string(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    }

    fn string_scalar(value: &ScalarValue) -> Option<Option<&str>> {
        match value {
            ScalarValue::Null => Some(None),
            ScalarValue::Utf8(value) => Some(value.as_deref()),
            ScalarValue::LargeUtf8(value) => Some(value.as_deref()),
            ScalarValue::Utf8View(value) => Some(value.as_deref()),
            _ => None,
        }
    }

    fn scalar_is_null(value: &ScalarValue) -> bool {
        match value {
            ScalarValue::Null
            | ScalarValue::Utf8(None)
            | ScalarValue::LargeUtf8(None)
            | ScalarValue::Utf8View(None) => true,
            _ => false,
        }
    }

    fn validate_options_type(fields: &[FieldRef]) -> Result<()> {
        if fields.len() == 1 {
            return Ok(());
        }
        match fields[1].data_type() {
            DataType::Null => Ok(()),
            DataType::Map(entries, _) => match entries.data_type() {
                DataType::Struct(map_fields)
                    if map_fields.len() == 2
                        && Self::is_string(map_fields[0].data_type())
                        && Self::is_string(map_fields[1].data_type()) =>
                {
                    Ok(())
                }
                _ => Err(DataFusionError::Plan(
                    "schema_of_json options must be MAP<STRING, STRING> or NULL".into(),
                )),
            },
            other => Err(DataFusionError::Plan(format!(
                "schema_of_json options must be MAP<STRING, STRING> or NULL, got {other}"
            ))),
        }
    }

    fn string_at(array: &dyn Array, index: usize) -> Option<&str> {
        if array.is_null(index) {
            return None;
        }
        match array.data_type() {
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|values| values.value(index)),
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .map(|values| values.value(index)),
            DataType::Utf8View => array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .map(|values| values.value(index)),
            _ => None,
        }
    }

    fn parse_options(options: &ColumnarValue) -> Result<InferenceOptions> {
        if options.data_type() == DataType::Null {
            return Ok(InferenceOptions::default());
        }
        let ColumnarValue::Scalar(ScalarValue::Map(array)) = options else {
            return Err(DataFusionError::Execution(
                "schema_of_json options must be a constant NULL or MAP<STRING, STRING> in this native slice".into(),
            ));
        };
        if array.is_empty() || array.is_null(0) {
            return Ok(InferenceOptions::default());
        }
        let entries: StructArray = array.value(0);
        let keys = entries.column(0);
        let values = entries.column(1);
        let mut pairs = Vec::with_capacity(entries.len());
        for index in 0..entries.len() {
            let key = Self::string_at(keys.as_ref(), index).ok_or_else(|| {
                DataFusionError::Execution(
                    "schema_of_json option keys and values must be non-NULL strings".into(),
                )
            })?;
            let value = Self::string_at(values.as_ref(), index).ok_or_else(|| {
                DataFusionError::Execution(
                    "schema_of_json option keys and values must be non-NULL strings".into(),
                )
            })?;
            pairs.push((key.to_owned(), value.to_owned()));
        }
        InferenceOptions::from_pairs(pairs).map_err(DataFusionError::Execution)
    }
}

impl ScalarUDFImpl for SchemaOfJsonFunction {
    fn name(&self) -> &str {
        "schema_of_json"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [input] if *input == DataType::Null || Self::is_string(input) => Ok(DataType::Utf8),
            [input, _] if *input == DataType::Null || Self::is_string(input) => Ok(DataType::Utf8),
            [input, ..] => Err(DataFusionError::Plan(format!(
                "schema_of_json JSON input must be STRING, got {input}"
            ))),
            _ => Err(DataFusionError::Plan(
                "schema_of_json expects one or two arguments".into(),
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.is_empty() || args.arg_fields.len() > 2 {
            return Err(DataFusionError::Plan(format!(
                "schema_of_json expects one or two arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let Some(Some(json_scalar)) = args.scalar_arguments.first().copied() else {
            return Err(DataFusionError::Plan(
                "schema_of_json requires a constant JSON string in this native slice".into(),
            ));
        };
        if Self::scalar_is_null(json_scalar) {
            return Err(DataFusionError::Plan(
                "schema_of_json JSON input must not be NULL".into(),
            ));
        }
        if !Self::is_string(args.arg_fields[0].data_type()) {
            return Err(DataFusionError::Plan(format!(
                "schema_of_json JSON input must be STRING, got {}",
                args.arg_fields[0].data_type()
            )));
        }
        Self::validate_options_type(args.arg_fields)?;
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() || args.args.len() > 2 {
            return Err(DataFusionError::Execution(format!(
                "schema_of_json expects one or two arguments, got {}",
                args.args.len()
            )));
        }
        let input = match &args.args[0] {
            ColumnarValue::Scalar(value) => Self::string_scalar(value),
            ColumnarValue::Array(_) => None,
        }
        .ok_or_else(|| {
            DataFusionError::Execution(
                "schema_of_json requires a constant JSON STRING in this native slice".into(),
            )
        })?;
        let Some(input) = input else {
            return Err(DataFusionError::Execution(
                "schema_of_json JSON input must not be NULL".into(),
            ));
        };
        let options = if args.args.len() == 2 {
            Self::parse_options(&args.args[1])?
        } else {
            InferenceOptions::default()
        };
        let schema = infer_schema_of_json_with_options(input, &options)
            .map_err(DataFusionError::Execution)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(schema))))
    }
}

#[cfg(test)]
mod tests {
    use super::infer_schema_of_json;
    use datafusion::arrow::array::{MapBuilder, StringBuilder};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{ColumnarValue, ScalarUDFImpl};
    use std::sync::Arc;

    #[test]
    fn infers_spark_ddl_for_primitive_and_nested_documents() {
        assert_eq!(infer_schema_of_json(Some("true")), Some("BOOLEAN".into()));
        assert_eq!(infer_schema_of_json(Some("10")), Some("BIGINT".into()));
        assert_eq!(infer_schema_of_json(Some("1.25")), Some("DOUBLE".into()));
        assert_eq!(
            infer_schema_of_json(Some(r#"[{"col":0}]"#)),
            Some("ARRAY<STRUCT<col: BIGINT>>".into())
        );
        // Spark sorts object members lexicographically before emitting DDL.
        assert_eq!(
            infer_schema_of_json(Some(r#"{"z":1,"a":2}"#)),
            Some("STRUCT<a: BIGINT, z: BIGINT>".into())
        );
    }

    #[test]
    fn merges_struct_fields_array_elements_and_numeric_types() {
        assert_eq!(
            infer_schema_of_json(Some(r#"[{"a":1},{"b":true,"a":2.5}]"#)),
            Some("ARRAY<STRUCT<a: DOUBLE, b: BOOLEAN>>".into())
        );
        assert_eq!(
            infer_schema_of_json(Some(r#"{"nested":{"x":1},"items":[1,2.5]}"#)),
            Some("STRUCT<items: ARRAY<DOUBLE>, nested: STRUCT<x: BIGINT>>".into())
        );
        assert_eq!(
            infer_schema_of_json(Some(r#"[{"x":true},{"x":{"y":1}}]"#)),
            Some("ARRAY<STRUCT<x: STRING>>".into())
        );
        assert_eq!(
            infer_schema_of_json(Some(r#"[{"z":1,"y":1},{"b":2,"a":2}]"#)),
            Some("ARRAY<STRUCT<a: BIGINT, b: BIGINT, y: BIGINT, z: BIGINT>>".into())
        );
    }

    #[test]
    fn canonicalizes_nulls_and_quotes_non_identifier_field_names() {
        assert_eq!(infer_schema_of_json(Some("null")), Some("STRING".into()));
        assert_eq!(
            infer_schema_of_json(Some(r#"{"a.b":null,"1x":"v"}"#)),
            Some("STRUCT<`1x`: STRING, `a.b`: STRING>".into())
        );
        assert_eq!(
            infer_schema_of_json(Some(r#"[null,{"x":1}]"#)),
            Some("ARRAY<STRUCT<x: BIGINT>>".into())
        );
    }

    #[test]
    fn invalid_and_null_inputs_produce_null_result() {
        assert_eq!(infer_schema_of_json(None), None);
        assert_eq!(infer_schema_of_json(Some("{invalid")), None);
        assert_eq!(infer_schema_of_json(Some("")), None);
    }

    #[test]
    fn rejects_unsupported_options_types_with_actionable_error() {
        let options = [
            Arc::new(Field::new("json", DataType::Utf8, true)),
            Arc::new(Field::new("options", DataType::Utf8, true)),
        ];
        let error = super::SchemaOfJsonFunction::validate_options_type(&options).unwrap_err();
        assert!(error.to_string().contains("MAP<STRING, STRING> or NULL"));
    }

    #[test]
    fn supports_primitives_as_string_and_rejects_other_nonempty_options() {
        let options = super::InferenceOptions::from_pairs([(
            "PRIMITIVESasSTRING".to_owned(),
            "true".to_owned(),
        )])
        .unwrap();
        assert_eq!(
            super::infer_schema_of_json_with_options(r#"{"n":1,"b":false,"s":"x"}"#, &options),
            Ok("STRUCT<b: STRING, n: STRING, s: STRING>".into())
        );
        let error =
            super::InferenceOptions::from_pairs([("inferTimestamp".to_owned(), "true".to_owned())])
                .unwrap_err();
        assert!(error.contains("inferTimestamp"));
    }

    #[test]
    fn decimals_and_options_follow_spark() {
        let infer = |json: &str, pairs: &[(&str, &str)]| {
            let options = super::InferenceOptions::from_pairs(
                pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())),
            )
            .unwrap();
            super::infer_schema_of_json_with_options(json, &options)
        };
        let decimal = [("prefersDecimal", "true")];
        // Spark 4.3 results.
        let cases: &[(&str, &[(&str, &str)], &str)] = &[
            (r#"{"a":12345678901234567890}"#, &[], "STRUCT<a: DECIMAL(20,0)>"),
            (r#"{"a":-9223372036854775809}"#, &[], "STRUCT<a: DECIMAL(19,0)>"),
            (r#"{"a":[12345678901234567890, 1]}"#, &[], "STRUCT<a: ARRAY<DECIMAL(20,0)>>"),
            (r#"{"a":[12345678901234567890, 1.5]}"#, &[], "STRUCT<a: ARRAY<DOUBLE>>"),
            (r#"{"a":1.5}"#, &decimal, "STRUCT<a: DECIMAL(2,1)>"),
            (r#"{"a":0.001}"#, &decimal, "STRUCT<a: DECIMAL(3,3)>"),
            (r#"{"a":[1, 1.5]}"#, &decimal, "STRUCT<a: ARRAY<DECIMAL(21,1)>>"),
            (r#"{"a":"1,000.5"}"#, &decimal, "STRUCT<a: DECIMAL(5,1)>"),
            (r#"{"a":"0.001"}"#, &decimal, "STRUCT<a: STRING>"),
            (r#"{"a":1}"#, &decimal, "STRUCT<a: BIGINT>"),
            (r#"{"a":NaN, "b":-Infinity}"#, &[], "STRUCT<a: DOUBLE, b: DOUBLE>"),
            (r#"{"a":["", 1]}"#, &[], "STRUCT<a: ARRAY<BIGINT>>"),
            (r#"{"a":[{}], "":1}"#, &[], "STRUCT<>"),
            (r#"[{}]"#, &[], "ARRAY<STRUCT<>>"),
            (r#"{"a":null,"b":1}"#, &[("dropFieldIfAllNull", "true")], "STRUCT<b: BIGINT>"),
            (r#"[null]"#, &[("dropFieldIfAllNull", "true")], "STRING"),
            (r#"{"a":1}"#, &[("bogus", "x")], "STRUCT<a: BIGINT>"),
        ];
        for &(json, pairs, expected) in cases {
            assert_eq!(infer(json, pairs).as_deref(), Ok(expected), "{json}");
        }
        assert!(infer(r#"{"a":1e10}"#, &decimal).unwrap_err().contains("NEGATIVE_SCALE"));
        assert!(infer(r#"{"a":NaN}"#, &[("allowNonNumericNumbers", "false")]).is_err());
    }

    #[test]
    fn parses_constant_options_map_and_rejects_unimplemented_json_options() {
        let mut supported = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        supported.keys().append_value("primitivesAsString");
        supported.values().append_value("true");
        supported.append(true).unwrap();
        let supported = ColumnarValue::Scalar(ScalarValue::Map(Arc::new(supported.finish())));
        let parsed = super::SchemaOfJsonFunction::parse_options(&supported).unwrap();
        assert!(parsed.primitives_as_string);

        let mut unsupported = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        unsupported.keys().append_value("inferTimestamp");
        unsupported.values().append_value("true");
        unsupported.append(true).unwrap();
        let unsupported = ColumnarValue::Scalar(ScalarValue::Map(Arc::new(unsupported.finish())));
        let error = super::SchemaOfJsonFunction::parse_options(&unsupported).unwrap_err();
        assert!(error.to_string().contains("inferTimestamp"));
    }

    #[test]
    fn strict_udf_path_rejects_invalid_json_and_sql_null() {
        assert!(
            super::infer_schema_of_json_with_options(
                "{invalid",
                &super::InferenceOptions::default()
            )
            .is_err()
        );
        assert!(super::SchemaOfJsonFunction::scalar_is_null(
            &datafusion::common::ScalarValue::Utf8(None)
        ));
        assert!(super::SchemaOfJsonFunction::scalar_is_null(
            &datafusion::common::ScalarValue::Null
        ));

        use datafusion::logical_expr::ReturnFieldArgs;
        let null_json = ScalarValue::Utf8(None);
        let fields = [Arc::new(Field::new("json", DataType::Utf8, true))];
        let constants = [Some(&null_json)];
        let error = super::SchemaOfJsonFunction::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &constants,
            })
            .unwrap_err();
        assert!(error.to_string().contains("must not be NULL"));
    }

    #[test]
    fn output_field_is_non_nullable_like_spark() {
        use datafusion::logical_expr::ReturnFieldArgs;

        let json = datafusion::common::ScalarValue::Utf8(Some("{}".to_owned()));
        let fields = [Arc::new(Field::new("json", DataType::Utf8, true))];
        let constants = [Some(&json)];
        let field = super::SchemaOfJsonFunction::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &constants,
            })
            .unwrap();
        assert!(!field.is_nullable());
    }
}
