//! Native Spark SQL `array_compact` implementation.

use datafusion::arrow::array::{Array, ArrayRef, LargeListArray, ListArray, UInt64Array};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_OUTPUT_ELEMENTS: usize = 8_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayCompactFunction {
    signature: Signature,
}

impl ArrayCompactFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayCompactFunction {
    fn name(&self) -> &str {
        "array_compact"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::List(field)] => Ok(DataType::List(Arc::new(
                field.as_ref().clone().with_nullable(false),
            ))),
            [DataType::LargeList(field)] => Ok(DataType::LargeList(Arc::new(
                field.as_ref().clone().with_nullable(false),
            ))),
            [DataType::Null] => Ok(DataType::List(Arc::new(Field::new(
                "item",
                DataType::Null,
                false,
            )))),
            [other] => Err(DataFusionError::Plan(format!(
                "array_compact expects ARRAY, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(
                "array_compact requires exactly one argument".into(),
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "array_compact requires exactly one argument".into(),
            ));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&[input.data_type().clone()])?,
            input.is_nullable() || input.data_type() == &DataType::Null,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "array_compact requires exactly one argument".into(),
            ));
        };
        let input_type = argument.data_type();
        let output_type = self.return_type(&[input_type.clone()])?;
        let scalar = matches!(argument, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        if rows > MAX_OUTPUT_ELEMENTS {
            return Err(DataFusionError::Execution(format!(
                "array_compact batch exceeds local row limit of {MAX_OUTPUT_ELEMENTS}"
            )));
        }
        let input = argument.clone().into_array(rows)?;
        if input_type == DataType::Null {
            return output_value(
                datafusion::arrow::array::new_null_array(&output_type, rows),
                scalar,
            );
        }
        if let Some(list) = input.as_any().downcast_ref::<ListArray>() {
            let mut offsets = Vec::with_capacity(list.len() + 1);
            let mut indices = Vec::new();
            offsets.push(0_i32);
            for row in 0..list.len() {
                if list.is_valid(row) {
                    let start = list.value_offsets()[row] as usize;
                    let end = list.value_offsets()[row + 1] as usize;
                    append_non_null_indices(list.values(), start, end, &mut indices)?;
                }
                offsets.push(i32::try_from(indices.len()).map_err(|_| {
                    DataFusionError::Execution(
                        "array_compact result exceeds Arrow offset limit".into(),
                    )
                })?);
            }
            let values = take(list.values().as_ref(), &UInt64Array::from(indices), None)?;
            let DataType::List(field) = output_type else {
                unreachable!()
            };
            let output = ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                values,
                list.nulls().cloned(),
            )?;
            return output_value(Arc::new(output), scalar);
        }
        let list = input
            .as_any()
            .downcast_ref::<LargeListArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("array_compact received an unexpected array type".into())
            })?;
        let mut offsets = Vec::with_capacity(list.len() + 1);
        let mut indices = Vec::new();
        offsets.push(0_i64);
        for row in 0..list.len() {
            if list.is_valid(row) {
                let start = usize::try_from(list.value_offsets()[row]).map_err(|_| {
                    DataFusionError::Execution("array_compact received a negative offset".into())
                })?;
                let end = usize::try_from(list.value_offsets()[row + 1]).map_err(|_| {
                    DataFusionError::Execution("array_compact received a negative offset".into())
                })?;
                append_non_null_indices(list.values(), start, end, &mut indices)?;
            }
            offsets.push(i64::try_from(indices.len()).map_err(|_| {
                DataFusionError::Execution("array_compact result exceeds Arrow offset limit".into())
            })?);
        }
        let values = take(list.values().as_ref(), &UInt64Array::from(indices), None)?;
        let DataType::LargeList(field) = output_type else {
            unreachable!()
        };
        let output = LargeListArray::try_new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            list.nulls().cloned(),
        )?;
        output_value(Arc::new(output), scalar)
    }
}

fn append_non_null_indices(
    values: &dyn Array,
    start: usize,
    end: usize,
    indices: &mut Vec<u64>,
) -> Result<()> {
    for index in start..end {
        if !values.is_null(index) {
            if indices.len() >= MAX_OUTPUT_ELEMENTS {
                return Err(DataFusionError::Execution(format!(
                    "array_compact batch exceeds local output limit of {MAX_OUTPUT_ELEMENTS} elements"
                )));
            }
            indices.push(u64::try_from(index).map_err(|_| {
                DataFusionError::Execution("array_compact index exceeds UINT64 range".into())
            })?);
        }
    }
    Ok(())
}

fn output_value(array: ArrayRef, scalar: bool) -> Result<ColumnarValue> {
    if scalar {
        Ok(ColumnarValue::Scalar(
            datafusion::common::ScalarValue::try_from_array(&array, 0)?,
        ))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}
