//! Spark-compatible three-valued membership for array values.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanBuilder, FixedSizeListArray, LargeListArray, ListArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_ROWS: usize = 1_000_000;
const MAX_ARRAY_BYTES: usize = 128 * 1024 * 1024;
const MAX_ELEMENTS_SCANNED: usize = 8_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayContainsFunction {
    signature: Signature,
    name: &'static str,
}

impl ArrayContainsFunction {
    pub(crate) fn new() -> Self {
        Self::named("array_contains")
    }

    pub(crate) fn named(name: &'static str) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            name,
        }
    }
}

impl ScalarUDFImpl for ArrayContainsFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        let [array_type, needle_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "array_contains expects two arguments, got {}",
                argument_types.len()
            )));
        };
        let element_type = match array_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => field.data_type(),
            DataType::Null => {
                return Err(DataFusionError::Plan(
                    "array_contains requires an ARRAY as its first argument".into(),
                ));
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "array_contains expects an ARRAY, got {other}"
                )));
            }
        };
        if needle_type == &DataType::Null {
            return Err(DataFusionError::Plan(
                "array_contains does not accept an untyped NULL value; cast NULL to the array element type".into(),
            ));
        }
        // STRING with a non-STRING fails (`Utf8` and `Utf8View` are both STRING).
        if is_string_type(element_type) != is_string_type(needle_type) {
            return Err(DataFusionError::Plan(format!(
                "array_contains arguments have incompatible element types {element_type} and {needle_type}"
            )));
        }
        let common_type = datafusion::logical_expr::type_coercion::binary::type_union_resolution(
            &[element_type.clone(), needle_type.clone()],
        )
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "array_contains arguments have incompatible element types {element_type} and {needle_type}"
            ))
        })?;
        let coerced_array = match array_type {
            DataType::List(field) => DataType::List(Arc::new(
                field.as_ref().clone().with_data_type(common_type.clone()),
            )),
            DataType::LargeList(field) => DataType::LargeList(Arc::new(
                field.as_ref().clone().with_data_type(common_type.clone()),
            )),
            DataType::FixedSizeList(field, width) => DataType::FixedSizeList(
                Arc::new(field.as_ref().clone().with_data_type(common_type.clone())),
                *width,
            ),
            _ => unreachable!("array_type validated above"),
        };
        Ok(vec![coerced_array, common_type])
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [
                DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _),
                _,
            ]
            | [DataType::Null, _] => Ok(DataType::Boolean),
            [other, _] => Err(DataFusionError::Plan(format!(
                "array_contains expects an ARRAY, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "array_contains expects two arguments, got {}",
                argument_types.len()
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [array_arg, value_arg] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "array_contains expects two arguments, got {}",
                args.args.len()
            )));
        };
        let scalar = matches!(array_arg, ColumnarValue::Scalar(_))
            && matches!(value_arg, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        if rows > MAX_ROWS {
            return Err(DataFusionError::Execution(format!(
                "array_contains exceeds local row limit of {MAX_ROWS}"
            )));
        }

        let arrays = array_arg.clone().into_array(rows)?;
        if arrays.get_array_memory_size() > MAX_ARRAY_BYTES {
            return Err(DataFusionError::Execution(format!(
                "array_contains input exceeds local Arrow limit of {MAX_ARRAY_BYTES} bytes"
            )));
        }
        let values = value_arg.clone().into_array(rows)?;
        let mut builder = BooleanBuilder::with_capacity(rows);
        let mut total_elements = 0usize;

        for row in 0..rows {
            if arrays.is_null(row) || values.is_null(row) {
                builder.append_null();
                continue;
            }
            let needle = ScalarValue::try_from_array(&values, row)?;
            let (elements, start, end) = match arrays.data_type() {
                DataType::List(_) => {
                    let list = arrays.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                        DataFusionError::Internal("invalid ListArray input".into())
                    })?;
                    let offsets = list.value_offsets();
                    (
                        Arc::clone(list.values()),
                        offsets[row] as usize,
                        offsets[row + 1] as usize,
                    )
                }
                DataType::LargeList(_) => {
                    let list = arrays
                        .as_any()
                        .downcast_ref::<LargeListArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("invalid LargeListArray input".into())
                        })?;
                    let offsets = list.value_offsets();
                    (
                        Arc::clone(list.values()),
                        offsets[row] as usize,
                        offsets[row + 1] as usize,
                    )
                }
                DataType::FixedSizeList(_, width) => {
                    let list = arrays
                        .as_any()
                        .downcast_ref::<FixedSizeListArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("invalid FixedSizeListArray input".into())
                        })?;
                    let width = usize::try_from(*width).map_err(|_| {
                        DataFusionError::Execution("negative fixed array width".into())
                    })?;
                    let start = (list.offset() + row) * width;
                    (Arc::clone(list.values()), start, start + width)
                }
                DataType::Null => {
                    builder.append_null();
                    continue;
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "array_contains expects an ARRAY, got {other}"
                    )));
                }
            };

            total_elements = total_elements.checked_add(end - start).ok_or_else(|| {
                DataFusionError::Execution("array_contains element count overflowed".into())
            })?;
            if total_elements > MAX_ELEMENTS_SCANNED {
                return Err(DataFusionError::Execution(format!(
                    "array_contains exceeds local scan limit of {MAX_ELEMENTS_SCANNED} elements"
                )));
            }

            let mut found = false;
            let mut null_seen = false;
            for index in start..end {
                if elements.is_null(index) {
                    null_seen = true;
                    continue;
                }
                let candidate = ScalarValue::try_from_array(elements.as_ref(), index)?;
                if super::map_key_values_equal(&candidate, &needle) {
                    found = true;
                    break;
                }
            }
            if found {
                builder.append_value(true);
            } else if null_seen {
                builder.append_null();
            } else {
                builder.append_value(false);
            }
        }

        let output = Arc::new(builder.finish()) as ArrayRef;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}
