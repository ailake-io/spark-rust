//! Worker-registered native expression for Spark ML StringIndexerModel.

use datafusion::arrow::array::{Array, Float64Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StringIndexerFunction {
    signature: Signature,
}

impl StringIndexerFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(3), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StringIndexerFunction {
    fn name(&self) -> &str {
        "spark_ml_string_indexer"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 3 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_string_indexer expects 3 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::Float64)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        if args.arg_fields.len() != 3 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_string_indexer expects 3 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Float64,
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_string_indexer expects 3 arguments, got {}",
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
            return Ok(ColumnarValue::Array(Arc::new(Float64Array::from(Vec::<
                Option<f64>,
            >::new(
            )))));
        }
        let input = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let labels = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let handle_invalid = cast(&args.args[2].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("StringIndexer input was not UTF8".into()))?;
        let labels = labels
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("StringIndexer labels were not UTF8".into())
            })?;
        let handle_invalid = handle_invalid
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("StringIndexer handleInvalid was not UTF8".into())
            })?;

        let labels_json = (0..rows)
            .find(|row| !labels.is_null(*row))
            .map(|row| labels.value(row))
            .ok_or_else(|| DataFusionError::Execution("StringIndexer labels are null".into()))?;
        let labels: Vec<String> = serde_json::from_str(labels_json).map_err(|error| {
            DataFusionError::Execution(format!("StringIndexer labels are invalid JSON: {error}"))
        })?;
        let indices = labels
            .iter()
            .enumerate()
            .map(|(index, label)| (label.as_str(), index as f64))
            .collect::<HashMap<_, _>>();
        let mode = (0..rows)
            .find(|row| !handle_invalid.is_null(*row))
            .map(|row| handle_invalid.value(row))
            .ok_or_else(|| {
                DataFusionError::Execution("StringIndexer handleInvalid is null".into())
            })?;
        if !matches!(mode, "error" | "skip" | "keep") {
            return Err(DataFusionError::Execution(format!(
                "StringIndexer handleInvalid {mode:?} is not supported (error/skip/keep only)"
            )));
        }
        let keep = mode == "keep";
        let unknown_index = labels.len() as f64;
        let output = (0..rows)
            .map(|row| {
                if input.is_null(row) {
                    return keep.then_some(unknown_index);
                }
                indices
                    .get(input.value(row))
                    .copied()
                    .or_else(|| keep.then_some(unknown_index))
            })
            .collect::<Vec<_>>();
        let output = Float64Array::from(output);
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}
