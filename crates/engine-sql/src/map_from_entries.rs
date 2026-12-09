//! Native Rust implementation of Spark SQL `map_from_entries`.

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

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MapFromEntriesFunction {
    signature: Signature,
}

impl MapFromEntriesFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapFromEntriesFunction {
    fn name(&self) -> &str {
        "map_from_entries"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [input] = argument_types else {
            return Err(DataFusionError::Plan(
                "map_from_entries requires exactly one argument".into(),
            ));
        };
        let (key_type, _, value_type, value_nullable, _) = entry_array_details(input)?;
        Ok(map_type(key_type, value_type, value_nullable))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "map_from_entries requires exactly one argument".into(),
            ));
        };
        let (key_type, _, value_type, value_nullable, entries_nullable) =
            entry_array_details(input.data_type())?;
        Ok(Arc::new(Field::new(
            self.name(),
            map_type(key_type, value_type, value_nullable),
            input.is_nullable() || entries_nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "map_from_entries requires exactly one argument".into(),
            ));
        };
        let (key_type, _, value_type, value_nullable, _) =
            entry_array_details(&argument.data_type())?;
        let output_type = map_type(key_type, value_type, value_nullable);
        let input = argument.clone().into_array(args.number_rows)?;
        let (entries, ranges, input_validity) = list_values_offsets(&input)?;
        let DataType::Map(entries_field, ordered) = &output_type else {
            unreachable!();
        };
        let DataType::Struct(entry_fields) = entries_field.data_type() else {
            unreachable!();
        };
        let struct_entries = entries
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DataFusionError::Internal("invalid map entry StructArray".into()))?;
        let key_values = struct_entries.column(0);
        let value_values = struct_entries.column(1);
        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
        let mut key_indices = Vec::<u64>::new();
        let mut value_indices = Vec::<u64>::new();
        let mut offsets = Vec::with_capacity(args.number_rows + 1);
        let mut validity = Vec::with_capacity(args.number_rows);
        offsets.push(0_i32);

        for (row, (start, end)) in ranges.into_iter().enumerate() {
            if input_validity
                .as_ref()
                .is_some_and(|nulls| !nulls.is_valid(row))
            {
                validity.push(false);
                offsets.push(offset_i32(key_indices.len())?);
                continue;
            }
            let start = usize::try_from(start)
                .map_err(|_| DataFusionError::Execution("map entry offset overflow".into()))?;
            let end = usize::try_from(end)
                .map_err(|_| DataFusionError::Execution("map entry offset overflow".into()))?;
            if (start..end).any(|index| struct_entries.is_null(index)) {
                // Spark's MapFromEntries propagates NULL if any array entry is NULL.
                validity.push(false);
                offsets.push(offset_i32(key_indices.len())?);
                continue;
            }

            validity.push(true);
            let mut row_keys = Vec::<ScalarValue>::new();
            let mut row_key_indices = Vec::<u64>::new();
            let mut row_value_indices = Vec::<u64>::new();
            for index in start..end {
                let key = ScalarValue::try_from_array(key_values.as_ref(), index)?.compacted();
                if key.is_null() {
                    return Err(DataFusionError::Execution(
                        "[NULL_MAP_KEY] Cannot use null as map key.".into(),
                    ));
                }
                let index = u64::try_from(index)
                    .map_err(|_| DataFusionError::Execution("map entry offset overflow".into()))?;
                if let Some(existing) = row_keys
                    .iter()
                    .position(|previous| super::map_key_values_equal(previous, &key))
                {
                    if !last_value_wins {
                        return Err(DataFusionError::Execution(format!(
                            "[DUPLICATED_MAP_KEY] Duplicate map key {key} was found."
                        )));
                    }
                    row_value_indices[existing] = index;
                } else {
                    row_keys.push(key);
                    row_key_indices.push(index);
                    row_value_indices.push(index);
                }
            }
            key_indices.extend(row_key_indices);
            value_indices.extend(row_value_indices);
            offsets.push(offset_i32(key_indices.len())?);
        }

        let key_indices = UInt64Array::from(key_indices);
        let value_indices = UInt64Array::from(value_indices);
        let output_keys = take(key_values.as_ref(), &key_indices, None)?;
        let output_values = take(value_values.as_ref(), &value_indices, None)?;
        let output_entries =
            StructArray::try_new(entry_fields.clone(), vec![output_keys, output_values], None)?;
        let output = MapArray::try_new(
            entries_field.clone(),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            output_entries,
            Some(NullBuffer::from(validity)),
            *ordered,
        )?;
        Ok(ColumnarValue::Array(Arc::new(output)))
    }
}

fn entry_array_details(data_type: &DataType) -> Result<(DataType, bool, DataType, bool, bool)> {
    let (DataType::List(entries) | DataType::LargeList(entries)) = data_type else {
        if let DataType::FixedSizeList(entries, _) = data_type {
            return entry_struct_details(entries);
        }
        return Err(DataFusionError::Plan(format!(
            "map_from_entries expects an array of two-field structs, got {data_type}"
        )));
    };
    entry_struct_details(entries)
}

fn entry_struct_details(field: &Field) -> Result<(DataType, bool, DataType, bool, bool)> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(DataFusionError::Plan(format!(
            "map_from_entries expects an array of two-field structs, got {}",
            field.data_type()
        )));
    };
    if fields.len() != 2 {
        return Err(DataFusionError::Plan(format!(
            "map_from_entries expects entry structs with two fields, got {}",
            fields.len()
        )));
    }
    let key = &fields[0];
    let value = &fields[1];
    Ok((
        key.data_type().clone(),
        key.is_nullable(),
        value.data_type().clone(),
        value.is_nullable(),
        field.is_nullable(),
    ))
}

fn map_type(key_type: DataType, value_type: DataType, value_nullable: bool) -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", key_type, false),
                Field::new("value", value_type, value_nullable),
            ])),
            false,
        )),
        false,
    )
}

fn list_values_offsets(
    array: &ArrayRef,
) -> Result<(ArrayRef, Vec<(i64, i64)>, Option<NullBuffer>)> {
    match array.data_type() {
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid ListArray input".into()))?;
            let offsets = list.value_offsets();
            Ok((
                Arc::clone(list.values()),
                (0..list.len())
                    .map(|row| (i64::from(offsets[row]), i64::from(offsets[row + 1])))
                    .collect(),
                list.nulls().cloned(),
            ))
        }
        DataType::LargeList(_) => {
            let list = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid LargeListArray input".into()))?;
            let offsets = list.value_offsets();
            Ok((
                Arc::clone(list.values()),
                (0..list.len())
                    .map(|row| (offsets[row], offsets[row + 1]))
                    .collect(),
                list.nulls().cloned(),
            ))
        }
        DataType::FixedSizeList(_, size) => {
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid FixedSizeListArray".into()))?;
            let size = i64::from(*size);
            let base = i64::try_from(list.offset())
                .map_err(|_| DataFusionError::Execution("fixed array offset overflow".into()))?
                .checked_mul(size)
                .ok_or_else(|| DataFusionError::Execution("fixed array offset overflow".into()))?;
            let ranges = (0..list.len())
                .map(|row| {
                    let row = i64::try_from(row).map_err(|_| {
                        DataFusionError::Execution("fixed array offset overflow".into())
                    })?;
                    let start = row
                        .checked_mul(size)
                        .and_then(|offset| base.checked_add(offset))
                        .ok_or_else(|| {
                            DataFusionError::Execution("fixed array offset overflow".into())
                        })?;
                    Ok((start, start + size))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((Arc::clone(list.values()), ranges, list.nulls().cloned()))
        }
        other => Err(DataFusionError::Execution(format!(
            "map_from_entries expects ARRAY, got {other}"
        ))),
    }
}

fn offset_i32(offset: usize) -> Result<i32> {
    i32::try_from(offset)
        .map_err(|_| DataFusionError::Execution("map result exceeds Arrow offset limit".into()))
}
