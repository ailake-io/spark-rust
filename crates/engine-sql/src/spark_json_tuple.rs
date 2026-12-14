//! Spark `json_tuple`: top-level fields of a JSON object as text, with
//! non-string values re-serialized the way Jackson does (floating numbers
//! use Java's `Double.toString`: `1.50` -> `1.5`, `1e2` -> `100.0`).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, NullBufferBuilder, StringBuilder, StructArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::cast::as_string_array;
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use serde_json::Value;

use crate::spark_complex_string::java_double_string;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonTuple {
    signature: Signature,
}

impl JsonTuple {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for JsonTuple {
    fn name(&self) -> &str {
        "json_tuple"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() < 2 {
            return plan_err!("json_tuple requires at least 2 arguments");
        }
        for (index, field) in args.arg_fields.iter().enumerate() {
            if !matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) && !(index > 0 && field.data_type() == &DataType::Null)
            {
                return plan_err!(
                    "[DATATYPE_MISMATCH.NON_STRING_TYPE] Cannot resolve \"json_tuple\": \
                     all arguments of the function json_tuple must be string type"
                );
            }
        }
        let fields: Fields = (0..args.arg_fields.len() - 1)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect();
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Struct(fields),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|arg| cast(&arg.to_array(rows)?, &DataType::Utf8).map_err(Into::into))
            .collect::<Result<Vec<ArrayRef>>>()?;
        let json = as_string_array(&arrays[0])?;
        let names = arrays[1..]
            .iter()
            .map(|array| as_string_array(array))
            .collect::<Result<Vec<_>>>()?;
        let mut builders: Vec<StringBuilder> = names.iter().map(|_| StringBuilder::new()).collect();
        let mut nulls = NullBufferBuilder::new(rows);
        for row in 0..rows {
            let object = (!json.is_null(row))
                .then(|| serde_json::from_str::<Value>(json.value(row)).ok())
                .flatten();
            let Some(Value::Object(map)) = object else {
                builders.iter_mut().for_each(StringBuilder::append_null);
                nulls.append_null();
                continue;
            };
            nulls.append_non_null();
            for (builder, names) in builders.iter_mut().zip(&names) {
                let value = (!names.is_null(row))
                    .then(|| map.get(names.value(row)))
                    .flatten();
                match value {
                    None | Some(Value::Null) => builder.append_null(),
                    Some(Value::String(text)) => builder.append_value(text),
                    Some(other) => builder.append_value(jackson_text(other)),
                }
            }
        }
        let DataType::Struct(fields) = args.return_field.data_type() else {
            return plan_err!("json_tuple must return a STRUCT");
        };
        let columns = builders
            .into_iter()
            .map(|mut builder| Arc::new(builder.finish()) as ArrayRef)
            .collect();
        Ok(ColumnarValue::Array(Arc::new(StructArray::try_new(
            fields.clone(),
            columns,
            nulls.finish(),
        )?)))
    }
}

/// Compact JSON with Jackson's number spelling.
fn jackson_text(value: &Value) -> String {
    match value {
        Value::Number(number) => {
            let text = number.to_string();
            if text.contains(['.', 'e', 'E']) {
                number
                    .as_f64()
                    .or_else(|| text.parse().ok())
                    .map_or(text, java_double_string)
            } else {
                text
            }
        }
        Value::Array(items) => {
            let items = items.iter().map(jackson_text).collect::<Vec<_>>();
            format!("[{}]", items.join(","))
        }
        Value::Object(map) => {
            let entries = map
                .iter()
                .map(|(key, value)| {
                    format!("{}:{}", Value::String(key.clone()), jackson_text(value))
                })
                .collect::<Vec<_>>();
            format!("{{{}}}", entries.join(","))
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_follow_jackson() {
        let value: Value =
            serde_json::from_str(r#"{"x":1.50,"y":1e2,"z":100000000000000000000,"c":[1.0,2]}"#)
                .unwrap();
        assert_eq!(
            jackson_text(&value),
            r#"{"x":1.5,"y":100.0,"z":100000000000000000000,"c":[1.0,2]}"#
        );
    }
}
