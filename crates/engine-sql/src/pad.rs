//! Native Spark SQL `lpad` and `rpad` functions for string and binary values.
//!
//! Spark 3.3+ keeps binary values binary (including a zero-byte default pad);
//! SQL strings are measured in Unicode code points and binary values in bytes.

use datafusion::arrow::array::{Array, BinaryArray, BinaryBuilder, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

const MAX_OUTPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;
const MAX_OUTPUT_BYTES_PER_VALUE: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum PadDirection {
    Left,
    Right,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct PadFunction {
    direction: PadDirection,
    signature: Signature,
    legacy_always_string: bool,
}

impl PadFunction {
    pub(crate) fn lpad(legacy_always_string: bool) -> Self {
        Self::new(PadDirection::Left, legacy_always_string)
    }

    pub(crate) fn rpad(legacy_always_string: bool) -> Self {
        Self::new(PadDirection::Right, legacy_always_string)
    }

    fn new(direction: PadDirection, legacy_always_string: bool) -> Self {
        Self {
            direction,
            legacy_always_string,
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }

    fn name_for(direction: PadDirection) -> &'static str {
        match direction {
            PadDirection::Left => "lpad",
            PadDirection::Right => "rpad",
        }
    }

    fn is_string_type(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        )
    }

    /// Spark uses BinaryPad only when both the value and explicit pad are
    /// binary. Otherwise Catalyst takes the string path and implicitly casts.
    fn output_type(types: &[DataType], legacy_always_string: bool) -> Result<DataType> {
        if !(types.len() == 2 || types.len() == 3) {
            return Err(DataFusionError::Plan(format!(
                "lpad/rpad requires 2 or 3 arguments, got {}",
                types.len()
            )));
        }
        if !legacy_always_string
            && types[0] == DataType::Binary
            && (types.len() == 2 || types.get(2) == Some(&DataType::Binary))
        {
            return Ok(DataType::Binary);
        }
        if Self::is_string_type(&types[0]) || types[0] == DataType::Binary {
            return Ok(DataType::Utf8);
        }
        Err(DataFusionError::Plan(format!(
            "lpad/rpad expects STRING or BINARY input, got {}",
            types[0]
        )))
    }

    fn coerced_types(types: &[DataType], legacy_always_string: bool) -> Result<Vec<DataType>> {
        let output = Self::output_type(types, legacy_always_string)?;
        if types.len() == 2 {
            Ok(vec![output, DataType::Int32])
        } else {
            Ok(vec![output.clone(), DataType::Int32, output])
        }
    }

    fn pad_string(value: &str, target: usize, pad: &str, direction: PadDirection) -> String {
        let char_count = value.chars().count();
        if target <= char_count {
            return value.chars().take(target).collect();
        }
        if pad.is_empty() {
            return value.to_owned();
        }
        let missing = target - char_count;
        let fill = pad.chars().cycle().take(missing).collect::<String>();
        match direction {
            PadDirection::Left => format!("{fill}{value}"),
            PadDirection::Right => format!("{value}{fill}"),
        }
    }

    fn pad_binary(value: &[u8], target: usize, pad: &[u8], direction: PadDirection) -> Vec<u8> {
        if target <= value.len() {
            return value[..target].to_vec();
        }
        if pad.is_empty() {
            return value.to_vec();
        }
        let missing = target - value.len();
        let mut result = Vec::with_capacity(target);
        let fill = pad.iter().copied().cycle().take(missing);
        match direction {
            PadDirection::Left => {
                result.extend(fill);
                result.extend_from_slice(value);
            }
            PadDirection::Right => {
                result.extend_from_slice(value);
                result.extend(fill);
            }
        }
        result
    }

    fn check_size(size: usize, batch_total: &mut usize) -> Result<()> {
        if size > MAX_OUTPUT_BYTES_PER_VALUE {
            return Err(DataFusionError::Execution(format!(
                "lpad/rpad result exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} bytes"
            )));
        }
        *batch_total = batch_total
            .checked_add(size)
            .ok_or_else(|| DataFusionError::Execution("lpad/rpad output size overflowed".into()))?;
        if *batch_total > MAX_OUTPUT_BYTES_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "lpad/rpad output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
            )));
        }
        Ok(())
    }
}

impl ScalarUDFImpl for PadFunction {
    fn name(&self) -> &str {
        Self::name_for(self.direction)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        Self::coerced_types(argument_types, self.legacy_always_string)
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Self::output_type(argument_types, self.legacy_always_string)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let output_type = Self::output_type(&types, self.legacy_always_string)?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), output_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 && args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "{} requires 2 or 3 arguments, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let input_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = Self::output_type(&input_types, self.legacy_always_string)?;
        let types = Self::coerced_types(&input_types, self.legacy_always_string)?;
        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let values = args
            .args
            .iter()
            .zip(types.iter())
            .map(|(argument, data_type)| {
                let array = argument.clone().into_array(rows)?;
                if array.data_type() == data_type {
                    Ok(array)
                } else {
                    cast(&array, data_type).map_err(DataFusionError::from)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let input = &values[0];
        let lengths = values[1]
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("lpad/rpad length cast failed".into()))?;
        let mut batch_bytes = 0usize;

        let output = if output_type == DataType::Binary {
            let input = input
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("binary lpad/rpad input cast failed".into())
                })?;
            let pad = if args.args.len() == 3 {
                Some(
                    values[2]
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("binary lpad/rpad pad cast failed".into())
                        })?,
                )
            } else {
                None
            };
            let mut builder = BinaryBuilder::new();
            for row in 0..rows {
                if input.is_null(row)
                    || lengths.is_null(row)
                    || pad.is_some_and(|array| array.is_null(row))
                {
                    builder.append_null();
                    continue;
                }
                let target = lengths.value(row).max(0) as usize;
                if target > MAX_OUTPUT_BYTES_PER_VALUE {
                    return Err(DataFusionError::Execution(format!(
                        "lpad/rpad target length exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} bytes"
                    )));
                }
                let pad_bytes: &[u8] = pad.map_or(&[0], |array| array.value(row));
                let output_len = if target <= input.value(row).len() || pad_bytes.is_empty() {
                    target.min(input.value(row).len())
                } else {
                    target
                };
                Self::check_size(output_len, &mut batch_bytes)?;
                let value = Self::pad_binary(input.value(row), target, pad_bytes, self.direction);
                builder.append_value(value);
            }
            Arc::new(builder.finish()) as datafusion::arrow::array::ArrayRef
        } else {
            let input = input
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Internal("string lpad/rpad input cast failed".into())
                })?;
            let pad = if args.args.len() == 3 {
                Some(
                    values[2]
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("string lpad/rpad pad cast failed".into())
                        })?,
                )
            } else {
                None
            };
            let mut builder = StringBuilder::new();
            for row in 0..rows {
                if input.is_null(row)
                    || lengths.is_null(row)
                    || pad.is_some_and(|array| array.is_null(row))
                {
                    builder.append_null();
                    continue;
                }
                let target = lengths.value(row).max(0) as usize;
                let pad_value = pad.map_or(" ", |array| array.value(row));
                if target > MAX_OUTPUT_BYTES_PER_VALUE {
                    return Err(DataFusionError::Execution(format!(
                        "lpad/rpad target length exceeds local per-value limit of {MAX_OUTPUT_BYTES_PER_VALUE} code points"
                    )));
                }
                let input_chars = input.value(row).chars().count();
                let predicted_bytes = if target <= input_chars {
                    input
                        .value(row)
                        .chars()
                        .take(target)
                        .map(char::len_utf8)
                        .sum()
                } else if pad_value.is_empty() {
                    input.value(row).len()
                } else {
                    // Four bytes per code point is a safe upper bound before allocation.
                    target.saturating_mul(4).min(MAX_OUTPUT_BYTES_PER_VALUE + 1)
                };
                Self::check_size(predicted_bytes, &mut batch_bytes)?;
                let value = Self::pad_string(input.value(row), target, pad_value, self.direction);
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
