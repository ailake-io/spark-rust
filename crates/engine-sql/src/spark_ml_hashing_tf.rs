//! Worker scalar expression for Spark ML `HashingTF`.

use crate::spark_ml_max_abs_scaler::{vector_array, vector_udt_fields, vector_udt_type};
use datafusion::arrow::array::Array;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::{HashingTF, HashingTerm};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct HashingTFFunction {
    signature: Signature,
}

impl HashingTFFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for HashingTFFunction {
    fn name(&self) -> &str {
        "spark_ml_hashing_tf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_hashing_tf expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_hashing_tf expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_hashing_tf expects 2 arguments, got {}",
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

        let array = args.args[0].to_array(rows)?;
        let element = match array.data_type() {
            DataType::List(field) | DataType::LargeList(field) => field.clone(),
            _ => {
                return Err(DataFusionError::Execution(
                    "HashingTF input must be an array".into(),
                ));
            }
        };
        let input = cast(&array, &DataType::List(element))?;
        let input = input
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .ok_or_else(|| DataFusionError::Execution("HashingTF input must be an array".into()))?;
        let params_json = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let params_json = params_json
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("HashingTF parameters were not UTF8".into())
            })?;
        let parameter_row = (0..rows)
            .find(|row| !params_json.is_null(*row))
            .ok_or_else(|| DataFusionError::Execution("HashingTF parameters are null".into()))?;
        let params: serde_json::Value = serde_json::from_str(params_json.value(parameter_row))
            .map_err(|error| {
                DataFusionError::Execution(format!("invalid HashingTF parameters: {error}"))
            })?;
        let features = params["num_features"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| DataFusionError::Execution("invalid HashingTF numFeatures".into()))?;
        let binary = params["binary"]
            .as_bool()
            .ok_or_else(|| DataFusionError::Execution("invalid HashingTF binary".into()))?;
        let model = HashingTF::new()
            .with_num_features(features)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?
            .with_binary(binary);
        let mut scaled = Vec::with_capacity(rows);
        for row in 0..rows {
            if input.is_null(row) {
                return Err(DataFusionError::Execution(
                    "HashingTF input array is null".into(),
                ));
            }
            let values = input.value(row);
            let terms = (0..values.len())
                .map(|index| term_at(values.as_ref(), index))
                .collect::<Result<Vec<_>>>()?;
            scaled.push(Some(
                model
                    .transform(&terms)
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

fn term_at(array: &dyn Array, index: usize) -> Result<HashingTerm<'_>> {
    use datafusion::arrow::array::*;
    if array.is_null(index) {
        return Ok(HashingTerm::Null);
    }
    macro_rules! term {
        ($array:ty, $variant:ident) => {
            Ok(HashingTerm::$variant(
                array
                    .as_any()
                    .downcast_ref::<$array>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("HashingTF Arrow type mismatch".into())
                    })?
                    .value(index),
            ))
        };
    }
    match array.data_type() {
        DataType::Null => Ok(HashingTerm::Null),
        DataType::Boolean => term!(BooleanArray, Boolean),
        DataType::Int8 => term!(Int8Array, Byte),
        DataType::Int16 => term!(Int16Array, Short),
        DataType::Int32 => term!(Int32Array, Int),
        DataType::Int64 => term!(Int64Array, Long),
        DataType::Float32 => term!(Float32Array, Float),
        DataType::Float64 => term!(Float64Array, Double),
        DataType::Utf8 => term!(StringArray, String),
        DataType::LargeUtf8 => term!(LargeStringArray, String),
        DataType::Utf8View => term!(StringViewArray, String),
        other => Err(DataFusionError::Execution(format!(
            "HashingTF term type {other} is not supported"
        ))),
    }
}
