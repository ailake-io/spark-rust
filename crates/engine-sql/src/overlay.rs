//! Native Spark SQL `overlay` for strings and binary data.
//!
//! Text positions count Unicode code points; binary positions count bytes.

use datafusion::arrow::array::{
    Array, BinaryArray, BinaryBuilder, Int32Array, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const MAX_VALUE_BYTES: usize = 16 * 1024 * 1024;
const MAX_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct OverlayFunction {
    signature: Signature,
}

impl OverlayFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                Volatility::Immutable,
            ),
        }
    }

    fn output_type(types: &[DataType]) -> Result<DataType> {
        if types.len() != 3 && types.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "overlay requires 3 or 4 arguments, got {}",
                types.len()
            )));
        }
        let output = match (&types[0], &types[1]) {
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null,
            ) => DataType::Utf8,
            (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null,
            ) => DataType::Binary,
            _ => {
                return Err(DataFusionError::Plan(
                    "overlay input and replacement must have the same STRING or BINARY type".into(),
                ));
            }
        };
        Ok(output)
    }

    fn coerce_types(types: &[DataType]) -> Result<Vec<DataType>> {
        let output_type = Self::output_type(types)?;
        let mut coerced = vec![output_type.clone(), output_type, DataType::Int32];
        if types.len() == 4 {
            coerced.push(DataType::Int32);
        }
        Ok(coerced)
    }

    fn clamp_i32(value: i64) -> i32 {
        value.clamp(i32::MIN as i64, i32::MAX as i64) as i32
    }

    fn sql_slice<T: Copy>(input: &[T], pos: i32, length: i32) -> &[T] {
        let start = if pos > 0 {
            pos as i64 - 1
        } else if pos < 0 {
            input.len() as i64 + pos as i64
        } else {
            0
        };
        let end = start.saturating_add(length as i64);
        let start = start.clamp(0, input.len() as i64) as usize;
        let end = end.clamp(0, input.len() as i64) as usize;
        if end <= start {
            &input[0..0]
        } else {
            &input[start..end]
        }
    }

    fn overlay_bytes(input: &[u8], replacement: &[u8], pos: i32, len: i32) -> Result<Vec<u8>> {
        let replace_len = if len >= 0 {
            len
        } else {
            replacement.len() as i32
        };
        let prefix = Self::sql_slice(input, 1, Self::clamp_i32(pos as i64 - 1));
        let tail_pos = Self::clamp_i32(pos as i64 + replace_len as i64);
        let tail = Self::sql_slice(input, tail_pos, i32::MAX);
        let capacity = prefix
            .len()
            .saturating_add(replacement.len())
            .saturating_add(tail.len());
        if capacity > MAX_VALUE_BYTES {
            return Err(DataFusionError::Execution(format!(
                "overlay result exceeds local per-value limit of {MAX_VALUE_BYTES} bytes"
            )));
        }
        let mut out = Vec::with_capacity(capacity);
        out.extend_from_slice(prefix);
        out.extend_from_slice(replacement);
        out.extend_from_slice(tail);
        Ok(out)
    }

    fn overlay_string(input: &str, replacement: &str, pos: i32, len: i32) -> Result<String> {
        let input_chars = input.chars().collect::<Vec<_>>();
        let replacement_chars = replacement.chars().collect::<Vec<_>>();
        let replace_len = if len >= 0 {
            len
        } else {
            Self::clamp_i32(replacement_chars.len() as i64)
        };
        let prefix = Self::sql_slice(&input_chars, 1, Self::clamp_i32(pos as i64 - 1));
        let tail_pos = Self::clamp_i32(pos as i64 + replace_len as i64);
        let tail = Self::sql_slice(&input_chars, tail_pos, i32::MAX);
        let output_chars = prefix
            .len()
            .saturating_add(replacement_chars.len())
            .saturating_add(tail.len());
        let output_bytes = prefix
            .iter()
            .chain(replacement_chars.iter())
            .chain(tail.iter())
            .map(|character| character.len_utf8())
            .sum::<usize>();
        if output_bytes > MAX_VALUE_BYTES {
            return Err(DataFusionError::Execution(format!(
                "overlay result exceeds local per-value limit of {MAX_VALUE_BYTES} bytes"
            )));
        }
        let mut out = String::with_capacity(output_bytes.min(output_chars.saturating_mul(4)));
        out.extend(prefix);
        out.extend(replacement_chars);
        out.extend(tail);
        Ok(out)
    }

    fn check_size(bytes: usize, total: &mut usize) -> Result<()> {
        if bytes > MAX_VALUE_BYTES {
            return Err(DataFusionError::Execution(format!(
                "overlay result exceeds local per-value limit of {MAX_VALUE_BYTES} bytes"
            )));
        }
        *total = total
            .checked_add(bytes)
            .ok_or_else(|| DataFusionError::Execution("overlay output size overflowed".into()))?;
        if *total > MAX_BATCH_BYTES {
            return Err(DataFusionError::Execution(format!(
                "overlay output exceeds local batch limit of {MAX_BATCH_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

impl ScalarUDFImpl for OverlayFunction {
    fn name(&self) -> &str {
        "overlay"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        Self::coerce_types(argument_types)
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Self::output_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let output = Self::output_type(&types)?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), output, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 && args.args.len() != 4 {
            return Err(DataFusionError::Execution(format!(
                "overlay requires 3 or 4 arguments, got {}",
                args.args.len()
            )));
        }
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = Self::output_type(&input_types)?;
        let coerced = Self::coerce_types(&input_types)?;
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let mut arrays = args
            .args
            .iter()
            .zip(coerced.iter())
            .map(|(arg, data_type)| {
                let array = arg.clone().into_array(rows)?;
                if array.data_type() == data_type {
                    Ok(array)
                } else {
                    datafusion::arrow::compute::cast(&array, data_type)
                        .map_err(DataFusionError::from)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        if arrays.len() == 3 {
            arrays.push(Arc::new(Int32Array::from(vec![Some(-1); rows])));
        }
        let positions = arrays[2]
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("overlay position cast failed".into()))?;
        let lengths = arrays[3]
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("overlay length cast failed".into()))?;
        let mut total_bytes = 0usize;
        let output = if output_type == DataType::Binary {
            let input = arrays[0]
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| DataFusionError::Internal("overlay input cast failed".into()))?;
            let replacement = arrays[1]
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("overlay replacement cast failed".into())
                })?;
            let mut builder = BinaryBuilder::new();
            for row in 0..rows {
                if input.is_null(row)
                    || replacement.is_null(row)
                    || positions.is_null(row)
                    || lengths.is_null(row)
                {
                    builder.append_null();
                    continue;
                }
                let value = Self::overlay_bytes(
                    input.value(row),
                    replacement.value(row),
                    positions.value(row),
                    lengths.value(row),
                )?;
                Self::check_size(value.len(), &mut total_bytes)?;
                builder.append_value(value);
            }
            Arc::new(builder.finish()) as datafusion::arrow::array::ArrayRef
        } else {
            let input = arrays[0]
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("overlay input cast failed".into()))?;
            let replacement = arrays[1]
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("overlay replacement cast failed".into())
                })?;
            let mut builder = StringBuilder::new();
            for row in 0..rows {
                if input.is_null(row)
                    || replacement.is_null(row)
                    || positions.is_null(row)
                    || lengths.is_null(row)
                {
                    builder.append_null();
                    continue;
                }
                let value = Self::overlay_string(
                    input.value(row),
                    replacement.value(row),
                    positions.value(row),
                    lengths.value(row),
                )?;
                Self::check_size(value.len(), &mut total_bytes)?;
                builder.append_value(value);
            }
            Arc::new(builder.finish()) as datafusion::arrow::array::ArrayRef
        };
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
