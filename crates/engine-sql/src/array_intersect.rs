//! Spark-compatible ordering and schema wrapper for DataFusion's array_intersect.

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::array::{Array, LargeListArray, ListArray, UInt64Array};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayIntersectFunction {
    signature: Signature,
}

impl ArrayIntersectFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::arrays(
                2,
                Some(datafusion::common::utils::ListCoercion::FixedSizedListToList),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ArrayIntersectFunction {
    fn name(&self) -> &str {
        "array_intersect"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        datafusion::functions_nested::set_ops::ArrayIntersect::new().return_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [left, right] = args.arg_fields else {
            return internal_err!("array_intersect requires exactly two arguments");
        };
        let nullable = left.is_nullable()
            || right.is_nullable()
            || left.data_type() == &DataType::Null
            || right.data_type() == &DataType::Null;
        let mut field = datafusion::functions_nested::set_ops::ArrayIntersect::new()
            .return_field_from_args(args)?
            .as_ref()
            .clone()
            .with_name(self.name())
            .with_nullable(nullable);

        // Spark's output elements can be null only if both input arrays allow
        // null elements. Keep the provider's child field metadata and type.
        let output_type = match (left.data_type(), right.data_type(), field.data_type()) {
            (DataType::List(left_field), DataType::List(right_field), DataType::List(_)) => {
                DataType::List(Arc::new(
                    left_field
                        .as_ref()
                        .clone()
                        .with_nullable(left_field.is_nullable() && right_field.is_nullable()),
                ))
            }
            (
                DataType::LargeList(left_field),
                DataType::LargeList(right_field),
                DataType::LargeList(_),
            ) => DataType::LargeList(Arc::new(
                left_field
                    .as_ref()
                    .clone()
                    .with_nullable(left_field.is_nullable() && right_field.is_nullable()),
            )),
            (_, _, output_type) => output_type.clone(),
        };
        field = field.with_data_type(output_type);
        Ok(Arc::new(field))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "array_intersect requires exactly two arguments".into(),
            ));
        };
        let scalar_result =
            matches!(left, ColumnarValue::Scalar(_)) && matches!(right, ColumnarValue::Scalar(_));
        let row_count = if scalar_result { 1 } else { args.number_rows };
        let left_array = left.clone().into_array(row_count)?;
        let right_array = right.clone().into_array(row_count)?;

        // Untyped NULL arrays are already handled by the strict provider.
        if left_array.data_type() == &DataType::Null || right_array.data_type() == &DataType::Null {
            return call_provider(&args, left.clone(), right.clone(), row_count, scalar_result);
        }

        // DataFusion probes the longer side for efficiency, while Spark always
        // keeps first-seen order from the left input. Use the provider's result
        // as a membership set, then gather distinct matches from the left.
        let forward = call_provider_array(&args, left.clone(), right.clone(), row_count)?;
        let output =
            reorder_by_left_order(&left_array, &right_array, &forward, &args.return_field)?;

        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn call_provider_array(
    args: &ScalarFunctionArgs,
    left: ColumnarValue,
    right: ColumnarValue,
    row_count: usize,
) -> Result<ArrayRef> {
    let result = datafusion::functions_nested::set_ops::ArrayIntersect::new().invoke_with_args(
        ScalarFunctionArgs {
            args: vec![left, right],
            arg_fields: args.arg_fields.clone(),
            number_rows: row_count,
            return_field: Arc::clone(&args.return_field),
            config_options: Arc::clone(&args.config_options),
        },
    )?;
    result.into_array(row_count)
}

fn call_provider(
    args: &ScalarFunctionArgs,
    left: ColumnarValue,
    right: ColumnarValue,
    row_count: usize,
    scalar_result: bool,
) -> Result<ColumnarValue> {
    let output = call_provider_array(args, left, right, row_count)?;
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &output, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(output))
    }
}

fn reorder_by_left_order(
    left: &ArrayRef,
    right: &ArrayRef,
    forward: &ArrayRef,
    return_field: &Field,
) -> Result<ArrayRef> {
    match (left.data_type(), right.data_type(), forward.data_type()) {
        (DataType::List(_), DataType::List(_), DataType::List(_)) => {
            let left = left.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("array_intersect left List downcast failed".into())
            })?;
            let right = right.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                DataFusionError::Internal("array_intersect right List downcast failed".into())
            })?;
            let forward = forward
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("array_intersect output List downcast failed".into())
                })?;
            let field = list_field(return_field)?;
            let output = build_list(left, right, forward, field)?;
            Ok(Arc::new(output))
        }
        (DataType::LargeList(_), DataType::LargeList(_), DataType::LargeList(_)) => {
            let left = left
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "array_intersect left LargeList downcast failed".into(),
                    )
                })?;
            let right = right
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "array_intersect right LargeList downcast failed".into(),
                    )
                })?;
            let forward = forward
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal(
                        "array_intersect output LargeList downcast failed".into(),
                    )
                })?;
            let field = large_list_field(return_field)?;
            let output = build_large_list(left, right, forward, field)?;
            Ok(Arc::new(output))
        }
        // Spark SQL ArrayType maps to List/LargeList. Preserve backend handling
        // for Arrow-only list representations outside that contract.
        _ => Ok(Arc::clone(forward)),
    }
}

fn list_field(field: &Field) -> Result<Arc<Field>> {
    match field.data_type() {
        DataType::List(value_field) => Ok(Arc::clone(value_field)),
        other => Err(DataFusionError::Internal(format!(
            "array_intersect expected List return field, got {other}"
        ))),
    }
}

fn large_list_field(field: &Field) -> Result<Arc<Field>> {
    match field.data_type() {
        DataType::LargeList(value_field) => Ok(Arc::clone(value_field)),
        other => Err(DataFusionError::Internal(format!(
            "array_intersect expected LargeList return field, got {other}"
        ))),
    }
}

fn build_list(
    left: &ListArray,
    right: &ListArray,
    forward: &ListArray,
    field: Arc<Field>,
) -> Result<ListArray> {
    let mut offsets = Vec::with_capacity(left.len() + 1);
    let mut indices = Vec::new();
    offsets.push(0_i32);
    let left_values = datafusion::common::float_semantics::normalize_floats(left.values());
    let forward_values = datafusion::common::float_semantics::normalize_floats(forward.values());
    append_left_ordered_indices(
        left.len(),
        left.value_offsets(),
        right.value_offsets(),
        left.nulls(),
        right.nulls(),
        forward.value_offsets(),
        Arc::clone(&left_values),
        forward_values,
        left.value_type(),
        &mut indices,
        &mut offsets,
    )?;
    let values = take(left_values.as_ref(), &UInt64Array::from(indices), None)?;
    ListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        datafusion::arrow::buffer::NullBuffer::union(left.nulls(), right.nulls()),
    )
    .map_err(Into::into)
}

fn build_large_list(
    left: &LargeListArray,
    right: &LargeListArray,
    forward: &LargeListArray,
    field: Arc<Field>,
) -> Result<LargeListArray> {
    let mut offsets = Vec::with_capacity(left.len() + 1);
    let mut indices = Vec::new();
    offsets.push(0_i64);
    let left_values = datafusion::common::float_semantics::normalize_floats(left.values());
    let forward_values = datafusion::common::float_semantics::normalize_floats(forward.values());
    append_left_ordered_indices(
        left.len(),
        left.value_offsets(),
        right.value_offsets(),
        left.nulls(),
        right.nulls(),
        forward.value_offsets(),
        Arc::clone(&left_values),
        forward_values,
        left.value_type(),
        &mut indices,
        &mut offsets,
    )?;
    let values = take(left_values.as_ref(), &UInt64Array::from(indices), None)?;
    LargeListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        datafusion::arrow::buffer::NullBuffer::union(left.nulls(), right.nulls()),
    )
    .map_err(Into::into)
}

fn append_left_ordered_indices<OffsetSize: Copy + Into<i64>, OutOffset>(
    row_count: usize,
    left_offsets: &[OffsetSize],
    right_offsets: &[OffsetSize],
    left_nulls: Option<&datafusion::arrow::buffer::NullBuffer>,
    right_nulls: Option<&datafusion::arrow::buffer::NullBuffer>,
    forward_offsets: &[OutOffset],
    left_values: ArrayRef,
    forward_values: ArrayRef,
    value_type: DataType,
    indices: &mut Vec<u64>,
    offsets: &mut Vec<OutOffset>,
) -> Result<()>
where
    OutOffset: Copy + TryFrom<usize> + Into<i64>,
    <OutOffset as TryFrom<usize>>::Error: std::fmt::Debug,
{
    if value_type == DataType::Null {
        for row in 0..row_count {
            let has_null_match = if left_nulls.is_some_and(|nulls| nulls.is_null(row))
                || right_nulls.is_some_and(|nulls| nulls.is_null(row))
            {
                false
            } else {
                let left_end: i64 = left_offsets[row + 1].into();
                let left_start: i64 = left_offsets[row].into();
                let right_end: i64 = right_offsets[row + 1].into();
                let right_start: i64 = right_offsets[row].into();
                let left_len = left_end - left_start;
                let right_len = right_end - right_start;
                left_len > 0 && right_len > 0
            };
            if has_null_match {
                let left_start: i64 = left_offsets[row].into();
                indices.push(
                    u64::try_from(left_start)
                        .map_err(|_| DataFusionError::Execution("negative List offset".into()))?,
                );
            }
            offsets.push(OutOffset::try_from(indices.len()).map_err(|_| {
                DataFusionError::Execution("array_intersect output offsets overflowed".into())
            })?);
        }
        return Ok(());
    }
    let converter =
        datafusion::arrow::row::RowConverter::new(vec![datafusion::arrow::row::SortField::new(
            value_type,
        )])?;
    let left_rows = converter.convert_columns(&[left_values])?;
    let forward_rows = converter.convert_columns(&[forward_values])?;
    for row in 0..row_count {
        if left_nulls.is_some_and(|nulls| nulls.is_null(row))
            || right_nulls.is_some_and(|nulls| nulls.is_null(row))
        {
            offsets.push(OutOffset::try_from(indices.len()).map_err(|_| {
                DataFusionError::Execution("array_intersect output offsets overflowed".into())
            })?);
            continue;
        }
        let left_start: i64 = left_offsets[row].into();
        let left_end: i64 = left_offsets[row + 1].into();
        let result_start: i64 = forward_offsets[row].into();
        let result_end: i64 = forward_offsets[row + 1].into();
        let left_start = usize::try_from(left_start)
            .map_err(|_| DataFusionError::Execution("negative List offset".into()))?;
        let left_end = usize::try_from(left_end)
            .map_err(|_| DataFusionError::Execution("negative List offset".into()))?;
        let result_start = usize::try_from(result_start)
            .map_err(|_| DataFusionError::Execution("negative List offset".into()))?;
        let result_end = usize::try_from(result_end)
            .map_err(|_| DataFusionError::Execution("negative List offset".into()))?;
        let membership = (result_start..result_end)
            .map(|index| forward_rows.row(index).data())
            .collect::<std::collections::HashSet<_>>();
        let mut seen = std::collections::HashSet::new();
        for index in left_start..left_end {
            let key = left_rows.row(index).data();
            if membership.contains(key) && seen.insert(key) {
                indices.push(index as u64);
            }
        }
        offsets.push(OutOffset::try_from(indices.len()).map_err(|_| {
            DataFusionError::Execution("array_intersect output offsets overflowed".into())
        })?);
    }
    Ok(())
}
