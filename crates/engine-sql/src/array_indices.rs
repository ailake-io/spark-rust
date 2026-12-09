//! Internal ordinal array used to implement Spark Connect `posexplode`.

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Builder, LargeListArray, ListArray, ListBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

const MAX_ROWS: usize = 1_000_000;
const MAX_INPUT_BYTES: usize = 128 * 1024 * 1024;
const MAX_INDICES: usize = 8_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayIndicesFunction {
    signature: Signature,
}

impl ArrayIndicesFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    fn index_type() -> DataType {
        DataType::List(Arc::new(Field::new("item", DataType::Int32, false)))
    }

    fn list_len(array: &dyn Array, row: usize) -> Result<usize> {
        match array.data_type() {
            DataType::List(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| DataFusionError::Internal("invalid ListArray input".into()))?;
                Ok((list.value_offsets()[row + 1] - list.value_offsets()[row]) as usize)
            }
            DataType::LargeList(_) => {
                let list = array
                    .as_any()
                    .downcast_ref::<LargeListArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("invalid LargeListArray input".into())
                    })?;
                usize::try_from(list.value_offsets()[row + 1] - list.value_offsets()[row])
                    .map_err(|_| DataFusionError::Execution("negative list length".into()))
            }
            DataType::FixedSizeList(_, width) => usize::try_from(*width)
                .map_err(|_| DataFusionError::Execution("negative fixed array width".into())),
            other => Err(DataFusionError::Plan(format!(
                "internal array indices expects ARRAY, got {other}"
            ))),
        }
    }
}

impl ScalarUDFImpl for ArrayIndicesFunction {
    fn name(&self) -> &str {
        "__spark_rust_array_indices"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)] => {
                Ok(Self::index_type())
            }
            [DataType::Null] => Ok(Self::index_type()),
            [other] => Err(DataFusionError::Plan(format!(
                "internal array indices expects ARRAY, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "internal array indices expects one argument, got {}",
                argument_types.len()
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [field] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "internal array indices expects one argument".into(),
            ));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            Self::index_type(),
            field.is_nullable() || field.data_type() == &DataType::Null,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input_arg] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "internal array indices expects one argument".into(),
            ));
        };
        let scalar = matches!(input_arg, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        if rows > MAX_ROWS {
            return Err(DataFusionError::Execution(format!(
                "internal array indices exceeds local row limit of {MAX_ROWS}"
            )));
        }
        let input = input_arg.clone().into_array(rows)?;
        if input.get_array_memory_size() > MAX_INPUT_BYTES {
            return Err(DataFusionError::Execution(format!(
                "internal array indices input exceeds local Arrow limit of {MAX_INPUT_BYTES} bytes"
            )));
        }
        let mut builder = ListBuilder::new(Int32Builder::new()).with_field(Arc::new(Field::new(
            "item",
            DataType::Int32,
            false,
        )));
        let mut total = 0usize;
        for row in 0..rows {
            if input.is_null(row) {
                builder.append(false);
                continue;
            }
            let len = Self::list_len(input.as_ref(), row)?;
            total = total.checked_add(len).ok_or_else(|| {
                DataFusionError::Execution("internal array indices size overflowed".into())
            })?;
            if total > MAX_INDICES {
                return Err(DataFusionError::Execution(format!(
                    "internal array indices exceeds local index limit of {MAX_INDICES}"
                )));
            }
            for index in 0..len {
                let index = i32::try_from(index).map_err(|_| {
                    DataFusionError::Execution("array position exceeds INT range".into())
                })?;
                builder.values().append_value(index);
            }
            builder.append(true);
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
