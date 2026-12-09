use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::utils::take_function_args;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

/// Spark 4.3 `encode`: canonical charsets are accepted and unrepresentable
/// characters fail instead of being silently replaced as in Spark 3.x.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkEncodeFunction {
    signature: Signature,
    legacy_java_charsets: bool,
    legacy_coding_error_action: bool,
}

impl SparkEncodeFunction {
    pub fn new(legacy_java_charsets: bool, legacy_coding_error_action: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            legacy_java_charsets,
            legacy_coding_error_action,
        }
    }
}

pub(crate) fn charset_name(array: &ArrayRef, row: usize) -> Result<Option<String>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let value = match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row),
        DataType::Utf8View => array.as_string_view().value(row),
        other => {
            return Err(DataFusionError::Plan(format!(
                "encode expects a string charset second argument, got {other:?}"
            )));
        }
    };
    Ok(Some(value.to_owned()))
}

fn decoded_value(array: &ArrayRef, row: usize) -> Result<Option<String>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let value = match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).to_owned(),
        DataType::Utf8View => array.as_string_view().value(row).to_owned(),
        DataType::Binary => String::from_utf8_lossy(array.as_binary::<i32>().value(row)).into(),
        DataType::LargeBinary => {
            String::from_utf8_lossy(array.as_binary::<i64>().value(row)).into()
        }
        DataType::BinaryView => String::from_utf8_lossy(array.as_binary_view().value(row)).into(),
        DataType::Null => return Ok(None),
        other => {
            return Err(DataFusionError::Plan(format!(
                "encode expects a string or binary first argument, got {other:?}"
            )));
        }
    };
    Ok(Some(value))
}

pub(crate) fn malformed(function: &str, charset: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[MALFORMED_CHARACTER_CODING] Invalid value found when performing `{function}` with {charset} SQLSTATE: 22000"
    ))
}

pub(crate) fn invalid_charset(function: &str, charset: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[INVALID_PARAMETER_VALUE.CHARSET] The value of parameter(s) `charset` in `{function}` is invalid: expects one of the iso-8859-1, us-ascii, utf-16, utf-16be, utf-16le, utf-32, utf-8, but got {charset}. SQLSTATE: 22023"
    ))
}

pub(crate) fn canonical_charset(
    function: &str,
    raw: &str,
    legacy_java_charsets: bool,
) -> Result<&'static str> {
    let upper = raw.to_uppercase();
    let canonical = match upper.as_str() {
        "US-ASCII" => "US-ASCII",
        "ISO-8859-1" => "ISO-8859-1",
        "UTF-8" => "UTF-8",
        "UTF-16" => "UTF-16",
        "UTF-16BE" => "UTF-16BE",
        "UTF-16LE" => "UTF-16LE",
        "UTF-32" => "UTF-32",
        "ASCII" if legacy_java_charsets => "US-ASCII",
        "ISO88591" | "LATIN1" if legacy_java_charsets => "ISO-8859-1",
        "UTF8" if legacy_java_charsets => "UTF-8",
        "UTF16" if legacy_java_charsets => "UTF-16",
        "UTF16BE" if legacy_java_charsets => "UTF-16BE",
        "UTF16LE" if legacy_java_charsets => "UTF-16LE",
        "UTF32" | "UTF-32BE" | "UTF32BE" if legacy_java_charsets => "UTF-32",
        "UTF-32LE" | "UTF32LE" if legacy_java_charsets => "UTF-32LE",
        _ => return Err(invalid_charset(function, raw)),
    };
    Ok(canonical)
}

pub(crate) fn encode_value(
    value: &str,
    charset: &str,
    legacy_coding_error_action: bool,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(value.len().saturating_mul(4));
    match charset {
        "UTF-8" => bytes.extend_from_slice(value.as_bytes()),
        "US-ASCII" => {
            for character in value.chars() {
                if !character.is_ascii() {
                    if legacy_coding_error_action {
                        bytes.push(b'?');
                        continue;
                    }
                    return Err(malformed("encode", charset));
                }
                bytes.push(character as u8);
            }
        }
        "ISO-8859-1" => {
            for character in value.chars() {
                let codepoint = character as u32;
                if codepoint > u8::MAX as u32 {
                    if legacy_coding_error_action {
                        bytes.push(b'?');
                        continue;
                    }
                    return Err(malformed("encode", charset));
                }
                bytes.push(codepoint as u8);
            }
        }
        "UTF-16" => {
            if !value.is_empty() {
                bytes.extend_from_slice(&[0xFE, 0xFF]);
                for unit in value.encode_utf16() {
                    bytes.extend_from_slice(&unit.to_be_bytes());
                }
            }
        }
        "UTF-16BE" => {
            for unit in value.encode_utf16() {
                bytes.extend_from_slice(&unit.to_be_bytes());
            }
        }
        "UTF-16LE" => {
            for unit in value.encode_utf16() {
                bytes.extend_from_slice(&unit.to_le_bytes());
            }
        }
        "UTF-32" => {
            for character in value.chars() {
                bytes.extend_from_slice(&(character as u32).to_be_bytes());
            }
        }
        "UTF-32LE" => {
            for character in value.chars() {
                bytes.extend_from_slice(&(character as u32).to_le_bytes());
            }
        }
        _ => return Err(invalid_charset("encode", charset)),
    }
    Ok(bytes)
}

impl ScalarUDFImpl for SparkEncodeFunction {
    fn name(&self) -> &str {
        "encode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [value_type, charset_type] = take_function_args(self.name(), arg_types)?;
        let value_type = match value_type {
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Null => value_type.clone(),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "encode expects a string or binary first argument, got {other:?}"
                )));
            }
        };
        match charset_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {}
            other => {
                return Err(DataFusionError::Plan(format!(
                    "encode expects a string charset second argument, got {other:?}"
                )));
            }
        }
        Ok(vec![value_type, DataType::Utf8])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Binary,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args: values,
            number_rows,
            ..
        } = args;
        let scalar_result = values
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let [value, charset] = take_function_args(self.name(), values)?;
        let arrays = ColumnarValue::values_to_arrays(&[value, charset])?;
        let rows = if scalar_result { 1 } else { number_rows };
        let mut output = BinaryBuilder::with_capacity(rows, rows.saturating_mul(4));
        for row in 0..rows {
            match (
                decoded_value(&arrays[0], row)?,
                charset_name(&arrays[1], row)?,
            ) {
                (Some(value), Some(raw_charset)) => {
                    let charset =
                        canonical_charset(self.name(), &raw_charset, self.legacy_java_charsets)?;
                    output.append_value(&encode_value(
                        &value,
                        charset,
                        self.legacy_coding_error_action,
                    )?)
                }
                _ => output.append_null(),
            }
        }
        let output: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            ScalarValue::try_from_array(&output, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
