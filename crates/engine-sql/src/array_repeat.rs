//! Native Spark SQL `array_repeat` implementation.

use datafusion::arrow::array::{Array, ArrayRef, Int32Array, ListArray, UInt64Array};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

// Keep a single evaluation bounded for notebook and local-session use.
const MAX_OUTPUT_ELEMENTS: usize = 8_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayRepeatFunction {
    signature: Signature,
}

impl ArrayRepeatFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayRepeatFunction {
    fn name(&self) -> &str {
        "array_repeat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [element, _count] = arg_types else {
            return Err(DataFusionError::Plan(format!(
                "array_repeat requires exactly two arguments, got {}",
                arg_types.len()
            )));
        };
        // Catalyst declares the count input as IntegerType and inserts the
        // normal implicit cast during analysis.
        Ok(vec![element.clone(), DataType::Int32])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [element, DataType::Int32] => Ok(DataType::List(Arc::new(Field::new(
                "item",
                element.clone(),
                true,
            )))),
            [_, count] => Err(DataFusionError::Plan(format!(
                "array_repeat count must be INT after coercion, got {count}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "array_repeat requires exactly two arguments, got {}",
                arg_types.len()
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [element, count] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "array_repeat requires exactly two arguments".into(),
            ));
        };
        let output_type = self.return_type(&[element.data_type().clone(), DataType::Int32])?;
        let DataType::List(item) = output_type else {
            unreachable!()
        };
        let item = Arc::new(
            item.as_ref()
                .clone()
                .with_nullable(element.is_nullable() || element.data_type() == &DataType::Null),
        );
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(item),
            count.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [element, count] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "array_repeat requires exactly two arguments".into(),
            ));
        };
        let scalar = matches!(element, ColumnarValue::Scalar(_))
            && matches!(count, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let element_array = element.clone().into_array(rows)?;
        // DataFusion's logical coercion can leave a scalar literal at its
        // original integer width in `ScalarFunctionArgs`. Spark analyzes the
        // count as INT, so enforce the analyzed type at the UDF boundary too.
        let count = count.cast_to(&DataType::Int32, None)?;
        let count_array = count.into_array(rows)?;
        let count_array = count_array
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("array_repeat count was not coerced to INT".into())
            })?;

        // The planned element nullability: the physical argument field may
        // report a different one, and the batch must match the plan.
        let element_nullable = match args.return_field.data_type() {
            DataType::List(item) => item.is_nullable(),
            _ => {
                args.arg_fields[0].is_nullable()
                    || args.arg_fields[0].data_type() == &DataType::Null
            }
        };
        let item_field = Arc::new(Field::new(
            "item",
            element_array.data_type().clone(),
            element_nullable,
        ));
        let mut offsets = Vec::with_capacity(rows + 1);
        let mut indices = Vec::new();
        let mut validity = Vec::with_capacity(rows);
        offsets.push(0_i32);
        let mut has_null_count = false;

        for row in 0..rows {
            if count_array.is_null(row) {
                has_null_count = true;
                validity.push(false);
            } else {
                validity.push(true);
                let repetitions = count_array.value(row);
                if repetitions > 0 {
                    let repetitions = repetitions as usize;
                    let new_len = indices.len().checked_add(repetitions).ok_or_else(|| {
                        DataFusionError::Execution(
                            "array_repeat result exceeds local output limit".into(),
                        )
                    })?;
                    if new_len > MAX_OUTPUT_ELEMENTS {
                        return Err(DataFusionError::Execution(format!(
                            "array_repeat output exceeds local limit of {MAX_OUTPUT_ELEMENTS} elements"
                        )));
                    }
                    indices.extend(std::iter::repeat(row as u64).take(repetitions));
                }
            }
            offsets.push(i32::try_from(indices.len()).map_err(|_| {
                DataFusionError::Execution("array_repeat result exceeds Arrow offset limit".into())
            })?);
        }

        let values = take(element_array.as_ref(), &UInt64Array::from(indices), None)?;
        let output = ListArray::try_new(
            item_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            has_null_count.then(|| NullBuffer::from(validity)),
        )?;
        let output: ArrayRef = Arc::new(output);
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
