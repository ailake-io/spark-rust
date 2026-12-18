//! Worker scalar expression for Spark ML `MinMaxScalerModel`.

use crate::spark_ml_max_abs_scaler::{
    decode_vector, vector_array, vector_udt_fields, vector_udt_type,
};
use datafusion::arrow::array::Array;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::MinMaxScaler;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MinMaxScalerFunction {
    signature: Signature,
}

impl MinMaxScalerFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MinMaxScalerFunction {
    fn name(&self) -> &str {
        "spark_ml_min_max_scaler"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_min_max_scaler expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_min_max_scaler expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_min_max_scaler expects 2 arguments, got {}",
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
        let fields = vector_udt_fields();
        if rows == 0 {
            return Ok(ColumnarValue::Array(vector_array(&[], fields)?));
        }

        let vectors = args.args[0].to_array(rows)?;
        let params_json = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let params_json = params_json
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("MinMaxScaler parameters were not UTF8".into())
            })?;
        let parameter_row = (0..rows)
            .find(|row| !params_json.is_null(*row))
            .ok_or_else(|| DataFusionError::Execution("MinMaxScaler parameters are null".into()))?;
        let params: serde_json::Value = serde_json::from_str(params_json.value(parameter_row))
            .map_err(|error| {
                DataFusionError::Execution(format!("invalid MinMaxScaler parameters: {error}"))
            })?;
        let read_array = |key: &str| -> Result<Vec<f64>> {
            let values = params
                .get(key)
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "MinMaxScaler parameter {key} must be an array"
                    ))
                })?;
            values
                .iter()
                .map(|value| {
                    value.as_f64().ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "MinMaxScaler parameter {key} has a non-numeric value"
                        ))
                    })
                })
                .collect()
        };
        let read_number = |key: &str| -> Result<f64> {
            params
                .get(key)
                .and_then(serde_json::Value::as_f64)
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "MinMaxScaler parameter {key} must be numeric"
                    ))
                })
        };
        let minima = read_array("minima")?;
        let maxima = read_array("maxima")?;
        let output_min = read_number("output_min")?;
        let output_max = read_number("output_max")?;
        let scaler = MinMaxScaler::new(output_min, output_max)
            .and_then(|scaler| scaler.fit_from_min_max(minima, maxima))
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;

        let mut scaled = Vec::with_capacity(rows);
        for row in 0..rows {
            let Some(vector) = decode_vector(&vectors, row)? else {
                return Err(DataFusionError::Execution(
                    "MinMaxScaler input vector is null".into(),
                ));
            };
            scaled.push(Some(
                scaler
                    .transform(&vector)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?,
            ));
        }
        let output = vector_array(&scaled, fields)?;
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
