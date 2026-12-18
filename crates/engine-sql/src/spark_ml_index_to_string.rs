//! Worker scalar expression for Spark ML `IndexToString`.

use datafusion::arrow::array::{Array, Float64Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::IndexToString;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IndexToStringFunction {
    signature: Signature,
}

impl IndexToStringFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for IndexToStringFunction {
    fn name(&self) -> &str {
        "spark_ml_index_to_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_index_to_string expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_index_to_string expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Utf8,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_index_to_string expects 2 arguments, got {}",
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
        if rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(StringArray::from(Vec::<
                Option<String>,
            >::new(
            )))));
        }

        let input = cast(&args.args[0].to_array(rows)?, &DataType::Float64)?;
        let labels_json = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("IndexToString input was not Float64".into())
            })?;
        let labels_json = labels_json
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("IndexToString labels were not UTF8".into())
            })?;
        let encoded_labels = (0..rows)
            .find(|row| !labels_json.is_null(*row))
            .map(|row| labels_json.value(row))
            .ok_or_else(|| DataFusionError::Execution("IndexToString labels are null".into()))?;
        let labels: Vec<String> = serde_json::from_str(encoded_labels).map_err(|error| {
            DataFusionError::Execution(format!("IndexToString labels are invalid JSON: {error}"))
        })?;
        let model = IndexToString::new("__input", "__output", labels)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let output = (0..rows)
            .map(|row| {
                model
                    .transform_value((!input.is_null(row)).then(|| input.value(row)))
                    .map(str::to_owned)
            })
            .collect::<Vec<_>>();
        let output = StringArray::from(output);
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}
