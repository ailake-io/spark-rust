//! Native Apache Spark SQL `soundex` implementation.

use datafusion::arrow::array::{
    Array, ArrayRef, LargeStringArray, LargeStringBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SoundexFunction {
    signature: Signature,
}

impl SoundexFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SoundexFunction {
    fn name(&self) -> &str {
        "soundex"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::Utf8] => Ok(DataType::Utf8),
            [DataType::LargeUtf8] => Ok(DataType::LargeUtf8),
            [DataType::Utf8View] => Ok(DataType::Utf8),
            [DataType::Null] => Ok(DataType::Utf8),
            [other] => Err(DataFusionError::Plan(format!(
                "soundex expects STRING, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(
                "soundex requires exactly one argument".into(),
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let input = match args.arg_fields.len() {
            1 => &args.arg_fields[0],
            _ => {
                return Err(DataFusionError::Plan(
                    "soundex requires exactly one argument".into(),
                ));
            }
        };
        let data_type = self.return_type(&[input.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            data_type,
            input.is_nullable() || input.data_type() == &DataType::Null,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "soundex requires exactly one argument".into(),
            ));
        };
        let input_type = argument.data_type();
        let output_type = self.return_type(&[input_type.clone()])?;
        let input = argument.clone().into_array(args.number_rows)?;
        let input = if input_type == DataType::Utf8View {
            cast(&input, &DataType::Utf8)?
        } else {
            input
        };
        if input_type == DataType::Null {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, args.number_rows),
            ));
        }
        let output: ArrayRef = match input_type {
            DataType::Utf8 | DataType::Utf8View => {
                let input = input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("soundex received invalid Utf8 array".into())
                    })?;
                let mut builder = StringBuilder::new();
                for row in 0..input.len() {
                    if input.is_null(row) {
                        builder.append_null();
                    } else {
                        builder.append_value(soundex(input.value(row)));
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::LargeUtf8 => {
                let input = input
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("soundex received invalid LargeUtf8 array".into())
                    })?;
                let mut builder = LargeStringBuilder::new();
                for row in 0..input.len() {
                    if input.is_null(row) {
                        builder.append_null();
                    } else {
                        builder.append_value(soundex(input.value(row)));
                    }
                }
                Arc::new(builder.finish())
            }
            _ => unreachable!("return_type checked soundex input type"),
        };
        Ok(ColumnarValue::Array(output))
    }
}

/// Matches Spark UTF8String.soundex's US-English byte mapping and four-byte output.
fn soundex(value: &str) -> String {
    const MAPPING: [u8; 26] = *b"01230127022455012623017202";
    let bytes = value.as_bytes();
    let Some(&first) = bytes.first() else {
        return String::new();
    };
    let first = first.to_ascii_uppercase();
    if !first.is_ascii_uppercase() {
        return value.to_owned();
    }

    let mut result = [b'0'; 4];
    result[0] = first;
    let mut written = 1;
    let mut last_code = MAPPING[(first - b'A') as usize];
    for &byte in &bytes[1..] {
        let letter = byte.to_ascii_uppercase();
        if !letter.is_ascii_uppercase() {
            // Spark examines UTF-8 bytes: non-ASCII bytes break adjacent-code suppression.
            last_code = b'0';
            continue;
        }
        let code = MAPPING[(letter - b'A') as usize];
        if code == b'7' {
            // Spark ignores H and W without resetting the previous code.
            continue;
        }
        if code != b'0' && code != last_code {
            result[written] = code;
            written += 1;
            if written > 3 {
                break;
            }
        }
        last_code = code;
    }
    String::from_utf8(result.to_vec()).expect("Soundex output is ASCII")
}
