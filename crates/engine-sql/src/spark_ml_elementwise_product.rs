//! Worker scalar expression for Spark ML `ElementwiseProduct`.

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
use engine_ml::{ElementwiseProduct, MlVector, SparseVector};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ElementwiseProductFunction {
    signature: Signature,
}

impl ElementwiseProductFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ElementwiseProductFunction {
    fn name(&self) -> &str {
        "spark_ml_elementwise_product"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_elementwise_product expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_elementwise_product expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_elementwise_product expects 2 arguments, got {}",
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
                DataFusionError::Internal("ElementwiseProduct parameters were not UTF8".into())
            })?;
        let parameter_row = (0..rows)
            .find(|row| !params_json.is_null(*row))
            .ok_or_else(|| {
                DataFusionError::Execution("ElementwiseProduct parameters are null".into())
            })?;
        let params: serde_json::Value = serde_json::from_str(params_json.value(parameter_row))
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "invalid ElementwiseProduct parameters: {error}"
                ))
            })?;
        let bits: Vec<u64> = serde_json::from_value(params["values_bits"].clone())
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let values = bits.into_iter().map(f64::from_bits).collect();
        let weights = if params["indices"].is_null() {
            MlVector::Dense(values)
        } else {
            let indices: Vec<usize> = serde_json::from_value(params["indices"].clone())
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            let size = params["size"]
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| DataFusionError::Execution("invalid scaling vector size".into()))?;
            MlVector::Sparse(
                SparseVector::new(size, indices, values)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?,
            )
        };
        let transformer = ElementwiseProduct::new().with_scaling_vec(weights);

        let mut scaled = Vec::with_capacity(rows);
        for row in 0..rows {
            let Some(vector) = decode_vector(&vectors, row)? else {
                return Err(DataFusionError::Execution(
                    "ElementwiseProduct input vector is null".into(),
                ));
            };
            scaled.push(Some(
                transformer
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
