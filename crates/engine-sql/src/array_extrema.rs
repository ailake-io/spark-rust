//! Native Spark-compatible extrema over array values.

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, UInt64Array,
};
use datafusion::arrow::compute::{SortOptions, sort_to_indices, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayExtremaFunction {
    name: &'static str,
    maximum: bool,
    signature: Signature,
}

impl ArrayExtremaFunction {
    pub(crate) fn new(name: &'static str, maximum: bool) -> Self {
        Self {
            name,
            maximum,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayExtremaFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::List(field)] | [DataType::LargeList(field)] => Ok(field.data_type().clone()),
            [DataType::FixedSizeList(field, _)] => Ok(field.data_type().clone()),
            [DataType::Null] => Ok(DataType::Null),
            [other] => Err(DataFusionError::Plan(format!(
                "{} expects an array, got {other}",
                self.name
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} expects one argument, got {}",
                self.name,
                argument_types.len()
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument, got {}",
                self.name,
                args.args.len()
            )));
        };
        if argument.data_type() == DataType::Null {
            return Ok(ColumnarValue::Array(Arc::new(
                datafusion::arrow::array::NullArray::new(args.number_rows),
            )));
        }

        let input = argument.clone().into_array(args.number_rows)?;
        let (values, ranges, is_valid): (ArrayRef, Vec<(usize, usize)>, Vec<bool>) = match input
            .data_type()
        {
            DataType::List(_) => {
                let lists = input
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid ListArray input".into()))?;
                let offsets = lists.value_offsets();
                (
                    Arc::clone(lists.values()),
                    (0..lists.len())
                        .map(|row| (offsets[row] as usize, offsets[row + 1] as usize))
                        .collect(),
                    (0..lists.len()).map(|row| lists.is_valid(row)).collect(),
                )
            }
            DataType::LargeList(_) => {
                let lists = input
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid LargeListArray input".into())
                    })?;
                let offsets = lists.value_offsets();
                (
                    Arc::clone(lists.values()),
                    (0..lists.len())
                        .map(|row| (offsets[row] as usize, offsets[row + 1] as usize))
                        .collect(),
                    (0..lists.len()).map(|row| lists.is_valid(row)).collect(),
                )
            }
            DataType::FixedSizeList(_, width) => {
                let lists = input
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid FixedSizeListArray input".into())
                    })?;
                let width = usize::try_from(*width)
                    .map_err(|_| DataFusionError::Execution("negative fixed array width".into()))?;
                (
                    Arc::clone(lists.values()),
                    (0..lists.len())
                        .map(|row| {
                            let start = (lists.offset() + row) * width;
                            (start, start + width)
                        })
                        .collect(),
                    (0..lists.len()).map(|row| lists.is_valid(row)).collect(),
                )
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "{} expects an array, got {other}",
                    self.name
                )));
            }
        };

        // Spark skips NULL elements. Arrow's total sort puts NaN after finite values;
        // reversing the order therefore gives Spark's NaN-aware min/max ordering.
        let mut selected = Vec::with_capacity(ranges.len());
        for ((start, end), row_valid) in ranges.into_iter().zip(is_valid) {
            let index = if !row_valid || start == end {
                None
            } else {
                let slice = values.slice(start, end - start);
                let indices = sort_to_indices(
                    &slice,
                    Some(SortOptions {
                        descending: self.maximum,
                        nulls_first: true,
                    }),
                    None,
                )?;
                (0..indices.len()).find_map(|position| {
                    let local = indices.value(position) as usize;
                    slice.is_valid(local).then_some(start + local)
                })
            };
            selected.push(index.map(|value| value as u64));
        }
        let indices = UInt64Array::from(selected);
        Ok(ColumnarValue::Array(take(values.as_ref(), &indices, None)?))
    }
}
