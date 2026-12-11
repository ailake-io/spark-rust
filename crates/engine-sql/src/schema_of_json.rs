//! Native Spark SQL `schema_of_json` inference for a constant JSON value.
//!
//! This slice infers JSON primitive, array, and struct DDL. It implements the
//! `primitivesAsString` option; unsupported nonempty options fail explicitly.
//! JSON objects infer as STRUCT (Spark's default), not MAP.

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
    let document = serde_json::from_str::<Value>(&input)
        .map_err(|error| format!("schema_of_json received invalid JSON: {error}"))?;
    let inferred = infer_type(&document, options);
    Ok(format_type(&canonicalize(inferred)))
}

#[derive(Debug, Default)]
struct InferenceOptions {
    primitives_as_string: bool,
    /// Spark's lenient-parser `allow*` options.
    lenient: Vec<(String, bool)>,
}

impl InferenceOptions {
    fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Result<Self, String> {
        let mut parsed = Self::default();
        for (key, value) in pairs {
            if key.eq_ignore_ascii_case("primitivesAsString") {
                parsed.primitives_as_string = value.eq_ignore_ascii_case("true");
            } else if crate::from_json_schema::LENIENT_JSON_OPTIONS
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&key))
            {
                parsed
                    .lenient
                    .push((key, value.eq_ignore_ascii_case("true")));
            } else {
                return Err(format!(
                    "schema_of_json option '{key}' is not supported in this native slice"
                ));
            }
        }
        Ok(parsed)
    }
}

fn infer_type(value: &Value, options: &InferenceOptions) -> InferredType {
    match value {
        Value::Null => InferredType::Null,
        Value::Bool(_) if options.primitives_as_string => InferredType::String,
        Value::Bool(_) => InferredType::Boolean,
        Value::Number(_) if options.primitives_as_string => InferredType::String,
        Value::Number(number) => {
            if number_is_integral(number) {
                InferredType::BigInt
            } else {
                InferredType::Double
            }
        }
        Value::String(_) => InferredType::String,
        Value::Array(values) => {
            let element = values
                .iter()
                .map(|value| infer_type(value, options))
                .reduce(merge_types)
                .unwrap_or(InferredType::Null);
            InferredType::Array(Box::new(element))
        }
        Value::Object(fields) => {
            let mut fields = fields
                .iter()
                .map(|(name, value)| (name.clone(), infer_type(value, options)))
                .collect::<Vec<_>>();
            // Spark's JsonInferSchema sorts fields before merging and printing DDL.
            fields.sort_by(|(left, _), (right, _)| left.cmp(right));
            InferredType::Struct(fields)
        }
    }
}

fn number_is_integral(number: &Number) -> bool {
    number.is_i64() || number.is_u64()
}

fn merge_types(left: InferredType, right: InferredType) -> InferredType {
    use InferredType::*;
    match (left, right) {
        (Null, value) | (value, Null) => value,
        (Boolean, Boolean) => Boolean,
        (BigInt, BigInt) => BigInt,
        (BigInt, Double) | (Double, BigInt) | (Double, Double) => Double,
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

fn canonicalize(inferred: InferredType) -> InferredType {
    match inferred {
        InferredType::Null => InferredType::String,
        InferredType::Array(element) => InferredType::Array(Box::new(canonicalize(*element))),
        InferredType::Struct(fields) => InferredType::Struct(
            fields
                .into_iter()
                .map(|(name, data_type)| (name, canonicalize(data_type)))
                .collect(),
        ),
        other => other,
    }
}

fn format_type(inferred: &InferredType) -> String {
    match inferred {
        InferredType::Null => "STRING".to_owned(),
        InferredType::Boolean => "BOOLEAN".to_owned(),
        InferredType::BigInt => "BIGINT".to_owned(),
        InferredType::Double => "DOUBLE".to_owned(),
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
        let error = super::InferenceOptions::from_pairs([(
            "prefersDecimal".to_owned(),
            "true".to_owned(),
        )])
        .unwrap_err();
        assert!(error.contains("prefersDecimal"));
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
        unsupported.keys().append_value("prefersDecimal");
        unsupported.values().append_value("true");
        unsupported.append(true).unwrap();
        let unsupported = ColumnarValue::Scalar(ScalarValue::Map(Arc::new(unsupported.finish())));
        let error = super::SchemaOfJsonFunction::parse_options(&unsupported).unwrap_err();
        assert!(error.to_string().contains("prefersDecimal"));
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
