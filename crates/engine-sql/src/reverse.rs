//! Native implementation of Spark SQL `reverse` for arrays, strings, and binary data.

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BinaryViewArray, BinaryViewBuilder,
    FixedSizeListArray, LargeBinaryArray, LargeBinaryBuilder, LargeListArray, LargeStringArray,
    LargeStringBuilder, ListArray, StringArray, StringBuilder, StringViewArray, StringViewBuilder,
    UInt64Array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReverseFunction {
    signature: Signature,
}

impl ReverseFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ReverseFunction {
    fn name(&self) -> &str {
        "reverse"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [input] = argument_types else {
            return Err(DataFusionError::Plan(
                "reverse requires exactly one argument".into(),
            ));
        };
        if supported_type(input) || *input == DataType::Null {
            Ok(input.clone())
        } else {
            Err(DataFusionError::Plan(format!(
                "reverse expects STRING, BINARY, or ARRAY, got {input}"
            )))
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "reverse requires exactly one argument".into(),
            ));
        };
        let data_type = self.return_type(&[input.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            data_type,
            input.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "reverse requires exactly one argument".into(),
            ));
        };
        let data_type = argument.data_type();
        self.return_type(&[data_type.clone()])?;
        let input = argument.clone().into_array(args.number_rows)?;
        if data_type == DataType::Null {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&DataType::Null, args.number_rows),
            ));
        }
        let output = match data_type {
            DataType::Utf8 => reverse_strings(
                input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid Utf8 array".into()))?,
            ),
            DataType::LargeUtf8 => reverse_large_strings(
                input
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid LargeUtf8 array".into()))?,
            ),
            DataType::Utf8View => reverse_string_views(
                input
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid Utf8View array".into()))?,
            ),
            DataType::Binary => reverse_binary(
                input
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid Binary array".into()))?,
            ),
            DataType::LargeBinary => reverse_large_binary(
                input
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid LargeBinary array".into()))?,
            ),
            DataType::BinaryView => reverse_binary_views(
                input
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid BinaryView array".into()))?,
            ),
            DataType::List(_) => reverse_list(
                input
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid List array".into()))?,
            )?,
            DataType::LargeList(_) => reverse_large_list(
                input
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid LargeList array".into()))?,
            )?,
            DataType::FixedSizeList(_, _) => reverse_fixed_size_list(
                input
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid FixedSizeList array".into())
                    })?,
            )?,
            _ => unreachable!("return_type checked reverse input type"),
        };
        Ok(ColumnarValue::Array(output))
    }
}

fn supported_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
    )
}

fn reverse_strings(array: &StringArray) -> ArrayRef {
    let mut builder = StringBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).chars().rev().collect::<String>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_large_strings(array: &LargeStringArray) -> ArrayRef {
    let mut builder = LargeStringBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).chars().rev().collect::<String>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_string_views(array: &StringViewArray) -> ArrayRef {
    let mut builder = StringViewBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).chars().rev().collect::<String>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_binary(array: &BinaryArray) -> ArrayRef {
    let mut builder = BinaryBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).iter().rev().copied().collect::<Vec<_>>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_large_binary(array: &LargeBinaryArray) -> ArrayRef {
    let mut builder = LargeBinaryBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).iter().rev().copied().collect::<Vec<_>>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_binary_views(array: &BinaryViewArray) -> ArrayRef {
    let mut builder = BinaryViewBuilder::new();
    for row in 0..array.len() {
        if array.is_null(row) {
            builder.append_null();
        } else {
            builder.append_value(array.value(row).iter().rev().copied().collect::<Vec<_>>());
        }
    }
    Arc::new(builder.finish())
}

fn reverse_list(array: &ListArray) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(array.len() + 1);
    let mut indices = Vec::with_capacity(array.values().len());
    offsets.push(0_i32);
    for row in 0..array.len() {
        if array.is_valid(row) {
            let start = array.value_offsets()[row] as usize;
            let end = array.value_offsets()[row + 1] as usize;
            indices.extend((start..end).rev().map(|index| index as u64));
        }
        offsets.push(i32::try_from(indices.len()).map_err(|_| {
            DataFusionError::Execution("reverse result exceeds Arrow offset limit".into())
        })?);
    }
    let values = take(array.values().as_ref(), &UInt64Array::from(indices), None)?;
    Ok(Arc::new(ListArray::try_new(
        list_field(array.data_type())?,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        array.nulls().cloned(),
    )?))
}

fn reverse_large_list(array: &LargeListArray) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(array.len() + 1);
    let mut indices = Vec::with_capacity(array.values().len());
    offsets.push(0_i64);
    for row in 0..array.len() {
        if array.is_valid(row) {
            let start = usize::try_from(array.value_offsets()[row])
                .map_err(|_| DataFusionError::Execution("negative list offset".into()))?;
            let end = usize::try_from(array.value_offsets()[row + 1])
                .map_err(|_| DataFusionError::Execution("negative list offset".into()))?;
            indices.extend((start..end).rev().map(|index| index as u64));
        }
        offsets.push(i64::try_from(indices.len()).map_err(|_| {
            DataFusionError::Execution("reverse result exceeds Arrow offset limit".into())
        })?);
    }
    let values = take(array.values().as_ref(), &UInt64Array::from(indices), None)?;
    Ok(Arc::new(LargeListArray::try_new(
        list_field(array.data_type())?,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        array.nulls().cloned(),
    )?))
}

fn reverse_fixed_size_list(array: &FixedSizeListArray) -> Result<ArrayRef> {
    let width = usize::try_from(array.value_length())
        .map_err(|_| DataFusionError::Execution("negative fixed list width".into()))?;
    let mut indices = Vec::with_capacity(array.values().len());
    for row in 0..array.len() {
        let start = (array.offset() + row) * width;
        indices.extend((start..start + width).rev().map(|index| index as u64));
    }
    let values = take(array.values().as_ref(), &UInt64Array::from(indices), None)?;
    Ok(Arc::new(FixedSizeListArray::try_new(
        list_field(array.data_type())?,
        array.value_length(),
        values,
        array.nulls().cloned(),
    )?))
}

fn list_field(data_type: &DataType) -> Result<Arc<Field>> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Ok(Arc::clone(field))
        }
        other => Err(DataFusionError::Internal(format!(
            "expected list type, got {other}"
        ))),
    }
}
