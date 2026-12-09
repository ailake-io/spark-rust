//! Native Spark SQL `space` string constructor.

use datafusion::arrow::array::{Array, Int64Array, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_SPACE_ROW_BYTES: usize = 16 * 1024 * 1024;
const MAX_SPACE_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SpaceFunction {
    signature: Signature,
}

impl SpaceFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SpaceFunction {
    fn name(&self) -> &str {
        "space"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [input] if is_integral(input) || *input == DataType::Null => Ok(DataType::Utf8),
            [input] => Err(DataFusionError::Plan(format!(
                "space expects an integral argument, got {input}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "space expects one argument, got {}",
                argument_types.len()
            ))),
        }
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan("space expects one argument".into()));
        };
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Utf8,
            input.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "space expects one argument".into(),
            ));
        };
        let scalar = matches!(input, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let input = input
            .clone()
            .cast_to(&DataType::Int64, None)?
            .into_array(rows)?;
        let input = input
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Internal("space input is not Int64".into()))?;
        let mut output = StringBuilder::new();
        let mut total_bytes = 0_usize;
        for row in 0..rows {
            if input.is_null(row) {
                output.append_null();
                continue;
            }
            let count = input.value(row).max(0) as usize;
            if count > MAX_SPACE_ROW_BYTES {
                return Err(DataFusionError::Execution(format!(
                    "space output exceeds local per-row limit of {MAX_SPACE_ROW_BYTES} bytes"
                )));
            }
            total_bytes = total_bytes.checked_add(count).ok_or_else(|| {
                DataFusionError::Execution("space output exceeds local batch limit".into())
            })?;
            if total_bytes > MAX_SPACE_BATCH_BYTES {
                return Err(DataFusionError::Execution(format!(
                    "space output exceeds local batch limit of {MAX_SPACE_BATCH_BYTES} bytes"
                )));
            }
            output.append_value(" ".repeat(count));
        }
        let output = output.finish();
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}

fn is_integral(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}
