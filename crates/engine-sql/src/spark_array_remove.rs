//! `array_remove` over STRUCT elements: DataFusion's kernel has no nested
//! comparison. Spark compares with its ordering, where NULL fields match.

use std::sync::Arc;

use datafusion::arrow::array::OffsetSizeTrait;
use datafusion::arrow::array::{Array, AsArray, GenericListArray, UInt64Array, make_comparator};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{SortOptions, take};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};

/// The result for STRUCT elements of a LIST, `None` for anything else.
pub(crate) fn remove_struct(args: &ScalarFunctionArgs) -> Option<Result<ColumnarValue>> {
    let [list, element] = args.args.as_slice() else {
        return None;
    };
    if !matches!(element.data_type(), DataType::Struct(_))
        || !matches!(list.data_type(), DataType::List(_) | DataType::LargeList(_))
    {
        return None;
    }
    Some(remove(list, element, args.number_rows))
}

fn remove(list: &ColumnarValue, element: &ColumnarValue, rows: usize) -> Result<ColumnarValue> {
    let list = list.to_array(rows)?;
    let element = element.to_array(rows)?;
    match list.data_type() {
        DataType::List(_) => remove_list(list.as_list::<i32>(), &element, rows),
        DataType::LargeList(_) => remove_list(list.as_list::<i64>(), &element, rows),
        _ => unreachable!("remove_struct only dispatches list types"),
    }
}

fn remove_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    element: &datafusion::arrow::array::ArrayRef,
    rows: usize,
) -> Result<ColumnarValue> {
    let values = list.values();
    let mut kept = Vec::new();
    let mut offsets = vec![O::from_usize(0).expect("zero fits list offset")];
    let mut valid = Vec::with_capacity(rows);
    for row in 0..rows {
        let is_valid = list.is_valid(row) && element.is_valid(row);
        if is_valid {
            let range =
                list.value_offsets()[row].as_usize()..list.value_offsets()[row + 1].as_usize();
            for value in range {
                if values.is_null(value)
                    || !spark_equal_at(values.as_ref(), value, element.as_ref(), row)?
                {
                    kept.push(u64::try_from(value).map_err(|_| {
                        datafusion::common::DataFusionError::Execution(
                            "array_remove index exceeds UInt64".into(),
                        )
                    })?);
                }
            }
        }
        valid.push(is_valid);
        offsets.push(O::from_usize(kept.len()).ok_or_else(|| {
            datafusion::common::DataFusionError::Execution(
                "array_remove result exceeds Arrow list offset limit".into(),
            )
        })?);
    }
    let values = take(values.as_ref(), &UInt64Array::from(kept), None)?;
    Ok(ColumnarValue::Array(Arc::new(
        GenericListArray::<O>::try_new(
            Arc::clone(list.value_field()),
            OffsetBuffer::new(offsets.into()),
            values,
            Some(NullBuffer::from(valid)),
        )?,
    )))
}

/// Spark equality treats signed zeroes as equal, including in nested structs.
/// For the remaining field types Arrow's comparator supplies the ordering
/// semantics Spark uses for arrays and structs.
fn spark_equal_at(
    left: &dyn Array,
    left_index: usize,
    right: &dyn Array,
    right_index: usize,
) -> Result<bool> {
    if left.is_null(left_index) || right.is_null(right_index) {
        return Ok(left.is_null(left_index) && right.is_null(right_index));
    }
    match left.data_type() {
        DataType::Float32 => {
            let left = left
                .as_primitive::<datafusion::arrow::datatypes::Float32Type>()
                .value(left_index);
            let right = right
                .as_primitive::<datafusion::arrow::datatypes::Float32Type>()
                .value(right_index);
            Ok(left == right || (left.is_nan() && right.is_nan()))
        }
        DataType::Float64 => {
            let left = left
                .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
                .value(left_index);
            let right = right
                .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
                .value(right_index);
            Ok(left == right || (left.is_nan() && right.is_nan()))
        }
        DataType::Struct(_) => {
            let left = left.as_struct();
            let right = right.as_struct();
            if left.num_columns() != right.num_columns() {
                return Ok(false);
            }
            for column in 0..left.num_columns() {
                if !spark_equal_at(
                    left.column(column).as_ref(),
                    left_index,
                    right.column(column).as_ref(),
                    right_index,
                )? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => {
            let compare = make_comparator(left, right, SortOptions::default())?;
            Ok(compare(left_index, right_index).is_eq())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        ArrayRef, Float64Array, Int32Array, LargeListArray, ListArray, StructArray,
    };
    use datafusion::arrow::datatypes::{Field, Fields};

    #[test]
    fn removes_equal_structs_and_keeps_nulls() {
        let fields = Fields::from(vec![Field::new("a", DataType::Int32, true)]);
        let structs = |values: Vec<Option<i32>>, nulls: Option<NullBuffer>| -> ArrayRef {
            Arc::new(StructArray::new(
                fields.clone(),
                vec![Arc::new(Int32Array::from(values))],
                nulls,
            ))
        };
        // [{1}, {2}, NULL, {NULL}] minus {1}; [{NULL}] minus {NULL}.
        let values = structs(
            vec![Some(1), Some(2), Some(0), None, None],
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        );
        let field = Arc::new(Field::new("element", values.data_type().clone(), true));
        let list = ListArray::new(field, OffsetBuffer::from_lengths([4, 1]), values, None);
        let element = structs(vec![Some(1), None], None);
        let ColumnarValue::Array(result) = remove(
            &ColumnarValue::Array(Arc::new(list)),
            &ColumnarValue::Array(element),
            2,
        )
        .unwrap() else {
            unreachable!()
        };
        let result = result.as_list::<i32>();
        assert_eq!(result.value_offsets(), &[0, 3, 3]);
        let kept = result
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
            .clone();
        assert_eq!(
            kept.iter().collect::<Vec<_>>(),
            vec![Some(2), Some(0), None]
        );
    }

    #[test]
    fn signed_zeroes_compare_equal_in_structs() {
        let fields = Fields::from(vec![Field::new("x", DataType::Float64, false)]);
        let values: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Float64Array::from(vec![-0.0, 1.0]))],
            None,
        ));
        let element: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Float64Array::from(vec![0.0]))],
            None,
        ));
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        let list = ListArray::new(field, OffsetBuffer::from_lengths([2]), values, None);
        let ColumnarValue::Array(result) = remove(
            &ColumnarValue::Array(Arc::new(list)),
            &ColumnarValue::Array(element),
            1,
        )
        .unwrap() else {
            unreachable!()
        };
        assert_eq!(result.as_list::<i32>().value_offsets(), &[0, 1]);
        let remaining = result.as_list::<i32>().values().as_struct();
        assert_eq!(
            remaining
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
                .value(0),
            1.0
        );
    }

    #[test]
    fn removes_structs_from_large_lists() {
        let fields = Fields::from(vec![Field::new("x", DataType::Int32, false)]);
        let values: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
            None,
        ));
        let element: ArrayRef = Arc::new(StructArray::new(
            fields,
            vec![Arc::new(Int32Array::from(vec![1]))],
            None,
        ));
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        let list = LargeListArray::new(field, OffsetBuffer::from_lengths([2]), values, None);
        let ColumnarValue::Array(result) = remove(
            &ColumnarValue::Array(Arc::new(list)),
            &ColumnarValue::Array(element),
            1,
        )
        .unwrap() else {
            unreachable!()
        };
        let result = result.as_list::<i64>();
        assert_eq!(result.value_offsets(), &[0, 1]);
        assert_eq!(
            result
                .values()
                .as_struct()
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            2
        );
    }
}
