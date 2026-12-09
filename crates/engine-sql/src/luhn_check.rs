//! Native Apache Spark SQL `luhn_check` implementation.
//!
//! Spark's implementation applies `Character.isDigit(char)` and
//! `Character.getNumericValue(char)` to each UTF-16 code unit. This port accepts
//! BMP Unicode decimal digits and rejects non-digits and supplementary-plane
//! digits, which Spark observes as surrogate code units.

use datafusion::arrow::array::{
    Array, BooleanBuilder, LargeStringArray, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;
use unicode_general_category::{get_general_category, GeneralCategory};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct LuhnCheckFunction {
    signature: Signature,
}

impl LuhnCheckFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for LuhnCheckFunction {
    fn name(&self) -> &str {
        "luhn_check"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null] => {
                Ok(DataType::Boolean)
            }
            [other] => Err(DataFusionError::Plan(format!(
                "luhn_check expects STRING, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(
                "luhn_check requires exactly one argument".into(),
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(
                "luhn_check requires exactly one argument".into(),
            ));
        }
        let input = &args.arg_fields[0];
        self.return_type(&[input.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Boolean,
            input.is_nullable() || input.data_type() == &DataType::Null,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "luhn_check requires exactly one argument".into(),
            ));
        };
        let input_type = argument.data_type();
        self.return_type(&[input_type.clone()])?;
        let input = argument.clone().into_array(args.number_rows)?;
        if input_type == DataType::Null {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&DataType::Boolean, args.number_rows),
            ));
        }

        let values: Box<dyn Iterator<Item = Option<&str>> + '_> = match input_type {
            DataType::Utf8 => {
                let array = input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("luhn_check received invalid Utf8 array".into())
                    })?;
                Box::new(
                    (0..array.len())
                        .map(move |row| (!array.is_null(row)).then(|| array.value(row))),
                )
            }
            DataType::LargeUtf8 => {
                let array = input
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "luhn_check received invalid LargeUtf8 array".into(),
                        )
                    })?;
                Box::new(
                    (0..array.len())
                        .map(move |row| (!array.is_null(row)).then(|| array.value(row))),
                )
            }
            DataType::Utf8View => {
                let array = input
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "luhn_check received invalid Utf8View array".into(),
                        )
                    })?;
                Box::new(
                    (0..array.len())
                        .map(move |row| (!array.is_null(row)).then(|| array.value(row))),
                )
            }
            _ => unreachable!("return_type checked luhn_check input type"),
        };

        let mut output = BooleanBuilder::new();
        for value in values {
            if let Some(value) = value {
                output.append_value(is_luhn_number(value));
            } else {
                output.append_null();
            }
        }
        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

/// Mirrors Spark's `ExpressionImplUtils.isLuhnNumber` over Java UTF-16 chars.
fn is_luhn_number(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }

    let mut checksum = 0u32;
    let mut double_digit = false;
    for ch in value.chars().rev() {
        let Some(digit) = spark_digit_value(ch) else {
            return false;
        };
        let doubled = if double_digit { digit * 2 } else { digit };
        checksum += doubled % 10 + doubled / 10;
        double_digit = !double_digit;
    }
    checksum % 10 == 0
}

fn spark_digit_value(ch: char) -> Option<u32> {
    // Java's Character.isDigit(char) sees a supplementary scalar as a pair of
    // surrogate chars, neither of which is a digit, so Spark rejects it.
    if ch as u32 > 0xFFFF || get_general_category(ch) != GeneralCategory::DecimalNumber {
        return None;
    }

    // Decimal digit sets are contiguous groups of ten. Keep only BMP zero
    // codepoints, matching the UTF-16-char behavior of Spark's Java helper.
    const ZEROES: &[u32] = &[
        0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66,
        0x0CE6, 0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946,
        0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0,
        0xA9F0, 0xAA50, 0xABF0, 0xFF10,
    ];
    let codepoint = ch as u32;
    ZEROES
        .iter()
        .find_map(|zero| (codepoint >= *zero && codepoint < *zero + 10).then_some(codepoint - zero))
}
