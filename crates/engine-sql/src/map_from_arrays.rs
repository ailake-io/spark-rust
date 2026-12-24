//! Native Rust implementation of Spark SQL `map_from_arrays`.

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
    UInt64Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::config::MapKeyDedupPolicy;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

/// Spark's DUPLICATED_MAP_KEY error (map keys deduplicated as EXCEPTION).
pub(crate) fn duplicate_map_key(key: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[DUPLICATED_MAP_KEY] Duplicate map key {key} was found, please check the input data.\nIf you want to remove the duplicated keys, you can set \"spark.sql.mapKeyDedupPolicy\" to \"LAST_WIN\" so that the key inserted at last takes precedence. SQLSTATE: 23505"
    ))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MapFromArraysFunction {
    signature: Signature,
}

impl MapFromArraysFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapFromArraysFunction {
    fn name(&self) -> &str {
        "map_from_arrays"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [keys, values] = argument_types else {
            return Err(DataFusionError::Plan(
                "map_from_arrays requires exactly two arguments".into(),
            ));
        };
        Ok(map_type(
            array_element_type(keys)?,
            array_element_type(values)?,
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [keys, values] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "map_from_arrays requires exactly two arguments".into(),
            ));
        };
        // Spark's `valueContainsNull`: the values array's `containsNull`.
        let value_nullable = match values.data_type() {
            DataType::List(element)
            | DataType::LargeList(element)
            | DataType::FixedSizeList(element, _) => element.is_nullable(),
            _ => true,
        };
        let data_type =
            self.return_type(&[keys.data_type().clone(), values.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            crate::map_with_value_nullability(data_type, value_nullable),
            keys.is_nullable() || values.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [keys_arg, values_arg] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "map_from_arrays requires exactly two arguments".into(),
            ));
        };
        let key_type = array_element_type(&keys_arg.data_type())?;
        let value_type = array_element_type(&values_arg.data_type())?;
        let output_type = map_type(key_type.clone(), value_type.clone());
        let keys = keys_arg.clone().into_array(args.number_rows)?;
        let values = values_arg.clone().into_array(args.number_rows)?;

        if keys.data_type() == &DataType::Null || values.data_type() == &DataType::Null {
            let nulls = datafusion::arrow::array::new_null_array(
                args.return_field.data_type(),
                args.number_rows,
            );
            return Ok(ColumnarValue::Array(nulls));
        }
        let (key_values, key_offsets, key_validity) = list_values_offsets(&keys)?;
        let (value_values, value_offsets, value_validity) = list_values_offsets(&values)?;
        let DataType::Map(entries_field, ordered) = &output_type else {
            unreachable!();
        };
        let DataType::Struct(entry_fields) = entries_field.data_type() else {
            unreachable!();
        };

        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
        let mut key_indices = Vec::new();
        let mut value_indices = Vec::new();
        let mut offsets = Vec::with_capacity(args.number_rows + 1);
        let mut validity = Vec::with_capacity(args.number_rows);
        offsets.push(0_i32);

        for row in 0..args.number_rows {
            let key_valid = key_validity.as_ref().is_none_or(|n| n.is_valid(row));
            let value_valid = value_validity.as_ref().is_none_or(|n| n.is_valid(row));
            if !key_valid || !value_valid {
                validity.push(false);
                offsets.push(offset_i32(key_indices.len())?);
                continue;
            }
            let (ks, ke) = (key_offsets[row], key_offsets[row + 1]);
            let (vs, ve) = (value_offsets[row], value_offsets[row + 1]);
            if ke - ks != ve - vs {
                return Err(DataFusionError::Execution(
                    "The key array and value array of MapData must have the same length".into(),
                ));
            }
            validity.push(true);
            let row_start = key_indices.len();
            let mut row_keys: Vec<ScalarValue> = Vec::new();
            let mut row_key_indices: Vec<u64> = Vec::new();
            let mut row_value_indices: Vec<u64> = Vec::new();
            for index in 0..(ke - ks) {
                let key_index = usize::try_from(ks + index)
                    .map_err(|_| DataFusionError::Execution("map key offset overflow".into()))?;
                let key = ScalarValue::try_from_array(key_values.as_ref(), key_index)?.compacted();
                if key.is_null() {
                    return Err(DataFusionError::Execution(
                        "[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E".into(),
                    ));
                }
                let value_index = u64::try_from(vs + index)
                    .map_err(|_| DataFusionError::Execution("map value offset overflow".into()))?;
                let key_index = u64::try_from(ks + index)
                    .map_err(|_| DataFusionError::Execution("map key offset overflow".into()))?;
                if let Some(existing) = row_keys
                    .iter()
                    .position(|previous| super::map_key_values_equal(previous, &key))
                {
                    if !last_value_wins {
                        return Err(duplicate_map_key(&key));
                    }
                    row_value_indices[existing] = value_index;
                } else {
                    row_keys.push(key);
                    row_key_indices.push(key_index);
                    row_value_indices.push(value_index);
                }
            }
            key_indices.extend(row_key_indices);
            value_indices.extend(row_value_indices);
            debug_assert_eq!(key_indices.len() - row_start, row_keys.len());
            offsets.push(offset_i32(key_indices.len())?);
        }

        let key_indices = UInt64Array::from(key_indices);
        let value_indices = UInt64Array::from(value_indices);
        let output_keys = take(key_values.as_ref(), &key_indices, None)?;
        let output_values = take(value_values.as_ref(), &value_indices, None)?;
        let entries =
            StructArray::try_new(entry_fields.clone(), vec![output_keys, output_values], None)?;
        let output = MapArray::try_new(
            entries_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            Some(NullBuffer::from(validity)),
            *ordered,
        )?;
        crate::spark_nullability::conform(
            ColumnarValue::Array(Arc::new(output)),
            args.return_field.data_type(),
        )
    }
}

fn array_element_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => Ok(field.data_type().clone()),
        DataType::FixedSizeList(field, _) => Ok(field.data_type().clone()),
        DataType::Null => Ok(DataType::Null),
        other => Err(DataFusionError::Plan(format!(
            "map_from_arrays expects ARRAY arguments, got {other}"
        ))),
    }
}

fn map_type(key_type: DataType, value_type: DataType) -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", key_type, false),
                Field::new("value", value_type, true),
            ])),
            false,
        )),
        false,
    )
}

fn list_values_offsets(array: &ArrayRef) -> Result<(ArrayRef, Vec<i64>, Option<NullBuffer>)> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid ListArray input".into()))?;
            Ok((
                Arc::clone(list.values()),
                list.value_offsets()
                    .iter()
                    .map(|offset| i64::from(*offset))
                    .collect(),
                list.nulls().cloned(),
            ))
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid LargeListArray input".into()))?;
            Ok((
                Arc::clone(list.values()),
                list.value_offsets().to_vec(),
                list.nulls().cloned(),
            ))
        }
        DataType::FixedSizeList(_, size) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid FixedSizeListArray".into()))?;
            let size = i64::from(*size);
            let start = i64::try_from(list.offset())
                .map_err(|_| DataFusionError::Execution("fixed array offset overflow".into()))?
                * size;
            let offsets = (0..=list.len())
                .map(|row| {
                    let row = i64::try_from(row).map_err(|_| {
                        DataFusionError::Execution("fixed array offset overflow".into())
                    })?;
                    row.checked_mul(size)
                        .and_then(|offset| start.checked_add(offset))
                        .ok_or_else(|| {
                            DataFusionError::Execution("fixed array offset overflow".into())
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((Arc::clone(list.values()), offsets, list.nulls().cloned()))
        }
        other => Err(DataFusionError::Execution(format!(
            "map_from_arrays expects ARRAY arguments, got {other}"
        ))),
    }
}

fn offset_i32(offset: usize) -> Result<i32> {
    i32::try_from(offset)
        .map_err(|_| DataFusionError::Execution("map result exceeds Arrow offset limit".into()))
}
