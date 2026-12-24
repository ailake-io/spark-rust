//! Native Spark SQL `json_array_length` and `json_object_keys` functions.
//!
//! Both functions inspect only the top-level JSON value. Invalid JSON and
//! valid values of the wrong container type return SQL NULL. The serde_json
//! `preserve_order` feature is required to retain object-key order.

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Builder, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum JsonContainerFunctionKind {
    ArrayLength,
    ObjectKeys,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonContainerFunction {
    kind: JsonContainerFunctionKind,
    signature: Signature,
}

impl JsonContainerFunction {
    pub(crate) fn array_length() -> Self {
        Self::new(JsonContainerFunctionKind::ArrayLength)
    }

    pub(crate) fn object_keys() -> Self {
        Self::new(JsonContainerFunctionKind::ObjectKeys)
    }

    fn new(kind: JsonContainerFunctionKind) -> Self {
        Self {
            kind,
            signature: Signature::one_of(vec![TypeSignature::String(1)], Volatility::Immutable),
        }
    }

    fn name(&self) -> &'static str {
        match self.kind {
            JsonContainerFunctionKind::ArrayLength => "json_array_length",
            JsonContainerFunctionKind::ObjectKeys => "json_object_keys",
        }
    }

    fn result_type(&self) -> DataType {
        match self.kind {
            JsonContainerFunctionKind::ArrayLength => DataType::Int32,
            JsonContainerFunctionKind::ObjectKeys => {
                // Spark's `ArrayType(StringType)`: containsNull = true.
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
            }
        }
    }
}

impl ScalarUDFImpl for JsonContainerFunction {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                argument_types.len()
            )));
        }
        Ok(self.result_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), self.result_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let scalar_result = matches!(args.args[0], ColumnarValue::Scalar(_));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let input = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("JSON input cast did not produce UTF8".into())
            })?;

        let output: ArrayRef = match self.kind {
            JsonContainerFunctionKind::ArrayLength => {
                let mut output = Int32Builder::with_capacity(rows);
                for row in 0..rows {
                    if input.is_null(row) {
                        output.append_null();
                        continue;
                    }
                    let length = serde_json::from_str::<serde_json::Value>(input.value(row))
                        .ok()
                        .and_then(|value| match value {
                            serde_json::Value::Array(items) => i32::try_from(items.len()).ok(),
                            _ => None,
                        });
                    if let Some(length) = length {
                        output.append_value(length);
                    } else {
                        output.append_null();
                    }
                }
                Arc::new(output.finish())
            }
            JsonContainerFunctionKind::ObjectKeys => {
                let field = Arc::new(Field::new("item", DataType::Utf8, true));
                let mut output = ListBuilder::new(StringBuilder::new()).with_field(field);
                for row in 0..rows {
                    if input.is_null(row) {
                        output.append(false);
                        continue;
                    }
                    match serde_json::from_str::<serde_json::Value>(input.value(row)) {
                        Ok(serde_json::Value::Object(object)) => {
                            for key in object.keys() {
                                output.values().append_value(key);
                            }
                            output.append(true);
                        }
                        _ => output.append(false),
                    }
                }
                Arc::new(output.finish())
            }
        };

        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
