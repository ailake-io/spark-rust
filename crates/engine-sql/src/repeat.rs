//! Native Rust implementation of Spark SQL/PySpark `repeat(str, n)`.
//!
//! It propagates NULL, returns an empty string for non-positive counts, and
//! bounds allocations per result and batch for local notebook workloads.

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_RESULT_BYTES: usize = 16 * 1024 * 1024;
const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct RepeatFunction {
    signature: Signature,
}

impl RepeatFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RepeatFunction {
    fn name(&self) -> &str {
        "repeat"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() != 2
            || !string_castable(&args[0])
            || !matches!(
                args[1],
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Null
            )
        {
            return Err(DataFusionError::Plan(
                "repeat expects a string and an integral count".into(),
            ));
        }
        Ok(DataType::Utf8)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            "repeat",
            self.return_type(&types)?,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(
                "repeat expects two arguments".into(),
            ));
        }
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let strings = cast(&args.args[0].clone().into_array(rows)?, &DataType::Utf8)?;
        let counts = cast(&args.args[1].clone().into_array(rows)?, &DataType::Int32)?;
        let strings = strings
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("repeat string cast failed".into()))?;
        let counts = counts
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("repeat count cast failed".into()))?;
        let mut output = StringBuilder::new();
        let mut output_bytes = 0usize;
        for row in 0..rows {
            if strings.is_null(row) || counts.is_null(row) {
                output.append_null();
                continue;
            }
            let text = strings.value(row);
            let count = counts.value(row).max(0) as usize;
            let result_bytes = text
                .len()
                .checked_mul(count)
                .ok_or_else(|| DataFusionError::Execution("repeat output size overflow".into()))?;
            if result_bytes > MAX_RESULT_BYTES {
                return Err(DataFusionError::Execution(format!(
                    "repeat result exceeds local limit of {MAX_RESULT_BYTES} bytes"
                )));
            }
            output_bytes = output_bytes.checked_add(result_bytes).ok_or_else(|| {
                DataFusionError::Execution("repeat batch output size overflow".into())
            })?;
            if output_bytes > MAX_BATCH_BYTES {
                return Err(DataFusionError::Execution(format!(
                    "repeat batch output exceeds local limit of {MAX_BATCH_BYTES} bytes"
                )));
            }
            output.append_value(text.repeat(count));
        }
        let array: ArrayRef = Arc::new(output.finish());
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&array, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn string_castable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Null
            | DataType::Boolean
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    ) || data_type.is_numeric()
}
