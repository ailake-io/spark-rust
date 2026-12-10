//! Native Apache Spark SQL `conv` implementation.
//!
//! This follows Catalyst's `NumberConverter` algorithm: values pass through an
//! unsigned 64-bit intermediate, invalid input digits terminate parsing, and
//! overflow returns the unsigned all-ones value unless ANSI mode is enabled.

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, LargeStringArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConvFunction {
    signature: Signature,
}

impl ConvFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ConvFunction {
    fn name(&self) -> &str {
        "conv"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [number, from_base, to_base] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "conv requires exactly 3 arguments, got {}",
                argument_types.len()
            )));
        };
        // Catalyst's StringTypeWithCollation input accepts implicit casts from
        // scalar values. Numeric SQL literals such as conv(-10, 16, -10) are a
        // documented example; DataFusion performs the scalar-to-STRING cast in
        // invoke_with_args. Complex nested values remain unsupported.
        if !matches!(
            number,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Null
                | DataType::Boolean
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Duration(_)
        ) && !number.is_numeric()
        {
            return Err(DataFusionError::Plan(format!(
                "conv expects a string or scalar castable to STRING, got {number}"
            )));
        }
        for base in [from_base, to_base] {
            if !matches!(
                base,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Null
            ) {
                return Err(DataFusionError::Plan(format!(
                    "conv bases must be integral, got {base}"
                )));
            }
        }
        Ok(match number {
            DataType::LargeUtf8 => DataType::LargeUtf8,
            DataType::Utf8View => DataType::Utf8View,
            _ => DataType::Utf8,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            "conv",
            self.return_type(&types)?,
            // Invalid bases and empty input return NULL even when all source
            // columns are non-nullable, so this UDF's result is always nullable.
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        let output_type = self.return_type(&types)?;
        let scalar_result = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let arrays = args
            .args
            .iter()
            .map(|value| value.clone().into_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let strings = cast(&arrays[0], &DataType::Utf8)?;
        let from = cast(&arrays[1], &DataType::Int64)?;
        let to = cast(&arrays[2], &DataType::Int64)?;
        let mut output = Vec::with_capacity(rows);

        for row in 0..rows {
            let Some(number) = string_value(&strings, row)? else {
                output.push(None);
                continue;
            };
            let Some(from_base) = integral_value(&from, &types[1], row)? else {
                output.push(None);
                continue;
            };
            let Some(to_base) = integral_value(&to, &types[2], row)? else {
                output.push(None);
                continue;
            };
            let ansi_enabled = args.config_options.execution.enable_ansi_mode;
            let from_base = match i32::try_from(from_base) {
                Ok(value) => value,
                Err(_) if ansi_enabled => {
                    return Err(DataFusionError::Execution(
                        "[ARITHMETIC_OVERFLOW] conv base is outside the INT range".into(),
                    ));
                }
                Err(_) => from_base as i32,
            };
            let to_base = match i32::try_from(to_base) {
                Ok(value) => value,
                Err(_) if ansi_enabled => {
                    return Err(DataFusionError::Execution(
                        "[ARITHMETIC_OVERFLOW] conv base is outside the INT range".into(),
                    ));
                }
                Err(_) => to_base as i32,
            };
            output.push(convert(number, from_base, to_base, ansi_enabled)?);
        }

        let array: ArrayRef = match &output_type {
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(output)),
            _ => {
                let utf8: ArrayRef = Arc::new(StringArray::from(output));
                if output_type == DataType::Utf8View {
                    cast(&utf8, &DataType::Utf8View)?
                } else {
                    utf8
                }
            }
        };
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&array, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn string_value(array: &ArrayRef, row: usize) -> Result<Option<&str>> {
    let values = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DataFusionError::Internal("conv input cast was not Utf8".into()))?;
    Ok((!values.is_null(row)).then(|| values.value(row)))
}

fn integral_value(array: &ArrayRef, input_type: &DataType, row: usize) -> Result<Option<i64>> {
    if input_type == &DataType::Null {
        return Ok(None);
    }
    let values = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Internal("conv base cast was not Int64".into()))?;
    Ok((!values.is_null(row)).then(|| values.value(row)))
}

fn convert(
    input: &str,
    from_base: i32,
    to_base: i32,
    ansi_enabled: bool,
) -> Result<Option<String>> {
    let to_radix = to_base.unsigned_abs();
    if !(2..=36).contains(&from_base) || !(2..=36).contains(&to_radix) {
        return Ok(None);
    }

    // Catalyst's NumberConverter parses bytes from the beginning and stops at
    // the first invalid digit; it does not trim whitespace. Thus trailing
    // whitespace preserves a valid prefix, while leading whitespace yields 0.
    if input.is_empty() {
        return Ok(None);
    }
    let bytes = input.as_bytes();
    let negative = bytes.first() == Some(&b'-');
    let start = usize::from(negative);
    let mut value = 0u64;
    for &byte in &bytes[start..] {
        let Some(digit) = digit_value(byte) else {
            break;
        };
        if digit >= from_base as u32 {
            break;
        }
        value = match value
            .checked_mul(from_base as u64)
            .and_then(|n| n.checked_add(digit as u64))
        {
            Some(value) => value,
            None if ansi_enabled => {
                return Err(DataFusionError::Execution(
                    "[ARITHMETIC_OVERFLOW] numeric overflow in conv".into(),
                ));
            }
            None => {
                value = u64::MAX;
                break;
            }
        };
    }

    if negative && to_base > 0 {
        if value > i64::MAX as u64 {
            value = u64::MAX;
        } else {
            value = value.wrapping_neg();
        }
    }
    let mut output_negative = negative;
    if to_base < 0 && value > i64::MAX as u64 {
        value = value.wrapping_neg();
        output_negative = true;
    }

    let mut digits = Vec::with_capacity(65);
    if value == 0 {
        digits.push('0');
    } else {
        while value != 0 {
            let digit = (value % to_radix as u64) as u32;
            digits.push(
                char::from_digit(digit, to_radix)
                    .unwrap()
                    .to_ascii_uppercase(),
            );
            value /= to_radix as u64;
        }
        digits.reverse();
    }
    let mut result =
        String::with_capacity(digits.len() + usize::from(output_negative && to_base < 0));
    if output_negative && to_base < 0 {
        result.push('-');
    }
    result.extend(digits);
    Ok(Some(result))
}

fn digit_value(byte: u8) -> Option<u32> {
    match byte {
        b'0'..=b'9' => Some((byte - b'0') as u32),
        b'a'..=b'z' => Some((byte - b'a' + 10) as u32),
        b'A'..=b'Z' => Some((byte - b'A' + 10) as u32),
        _ => None,
    }
}
