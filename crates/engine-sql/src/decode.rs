use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::utils::take_function_args;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

/// Spark 4.3 `decode`: strict charset allowlist and malformed byte handling.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkDecodeFunction {
    signature: Signature,
    legacy_java_charsets: bool,
    legacy_coding_error_action: bool,
}

impl SparkDecodeFunction {
    pub fn new(legacy_java_charsets: bool, legacy_coding_error_action: bool) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            legacy_java_charsets,
            legacy_coding_error_action,
        }
    }
}

fn binary_value(array: &ArrayRef, row: usize) -> Result<Option<Vec<u8>>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let value = match array.data_type() {
        DataType::Binary => array.as_binary::<i32>().value(row).to_vec(),
        DataType::LargeBinary => array.as_binary::<i64>().value(row).to_vec(),
        DataType::BinaryView => array.as_binary_view().value(row).to_vec(),
        other => {
            return Err(DataFusionError::Plan(format!(
                "decode expects a binary first argument, got {other:?}"
            )));
        }
    };
    Ok(Some(value))
}

fn decode_utf16(bytes: &[u8], little_endian: bool, legacy: bool, charset: &str) -> Result<String> {
    let complete_len = bytes.len() & !1;
    let units = bytes[..complete_len].chunks_exact(2).map(|pair| {
        if little_endian {
            u16::from_le_bytes([pair[0], pair[1]])
        } else {
            u16::from_be_bytes([pair[0], pair[1]])
        }
    });
    let mut output = String::new();
    for decoded in char::decode_utf16(units) {
        match decoded {
            Ok(character) => output.push(character),
            Err(_) if legacy => output.push(char::REPLACEMENT_CHARACTER),
            Err(_) => return Err(super::encode::malformed("decode", charset)),
        }
    }
    if complete_len != bytes.len() {
        if legacy {
            output.push(char::REPLACEMENT_CHARACTER);
        } else {
            return Err(super::encode::malformed("decode", charset));
        }
    }
    Ok(output)
}

fn decode_value(bytes: &[u8], charset: &str, legacy_coding_error_action: bool) -> Result<String> {
    match charset {
        "UTF-8" => match std::str::from_utf8(bytes) {
            Ok(value) => Ok(value.to_owned()),
            Err(_) if legacy_coding_error_action => Ok(String::from_utf8_lossy(bytes).into()),
            Err(_) => Err(super::encode::malformed("decode", charset)),
        },
        "US-ASCII" => {
            let mut output = String::with_capacity(bytes.len());
            for byte in bytes {
                if byte.is_ascii() {
                    output.push(*byte as char);
                } else if legacy_coding_error_action {
                    output.push(char::REPLACEMENT_CHARACTER);
                } else {
                    return Err(super::encode::malformed("decode", charset));
                }
            }
            Ok(output)
        }
        "ISO-8859-1" => Ok(bytes.iter().map(|byte| char::from(*byte)).collect()),
        "UTF-16" => {
            if let Some(rest) = bytes.strip_prefix(&[0xFE, 0xFF]) {
                decode_utf16(rest, false, legacy_coding_error_action, charset)
            } else if let Some(rest) = bytes.strip_prefix(&[0xFF, 0xFE]) {
                decode_utf16(rest, true, legacy_coding_error_action, charset)
            } else {
                decode_utf16(bytes, false, legacy_coding_error_action, charset)
            }
        }
        "UTF-16BE" => decode_utf16(bytes, false, legacy_coding_error_action, charset),
        "UTF-16LE" => decode_utf16(bytes, true, legacy_coding_error_action, charset),
        "UTF-32" => decode_utf32(bytes, false, legacy_coding_error_action, charset),
        "UTF-32LE" => decode_utf32(bytes, true, legacy_coding_error_action, charset),
        _ => Err(super::encode::invalid_charset("decode", charset)),
    }
}

fn decode_utf32(bytes: &[u8], little_endian: bool, legacy: bool, charset: &str) -> Result<String> {
    let complete_len = bytes.len() - bytes.len() % 4;
    let mut output = String::new();
    for chunk in bytes[..complete_len].chunks_exact(4) {
        let encoded = [chunk[0], chunk[1], chunk[2], chunk[3]];
        let codepoint = if little_endian {
            u32::from_le_bytes(encoded)
        } else {
            u32::from_be_bytes(encoded)
        };
        match char::from_u32(codepoint) {
            Some(character) => output.push(character),
            None if legacy => output.push(char::REPLACEMENT_CHARACTER),
            None => return Err(super::encode::malformed("decode", charset)),
        }
    }
    if complete_len != bytes.len() {
        if legacy {
            output.push(char::REPLACEMENT_CHARACTER);
        } else {
            return Err(super::encode::malformed("decode", charset));
        }
    }
    Ok(output)
}

impl ScalarUDFImpl for SparkDecodeFunction {
    fn name(&self) -> &str {
        "decode"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [value_type, charset_type] = take_function_args(self.name(), arg_types)?;
        let value_type = match value_type {
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null => {
                value_type.clone()
            }
            other => {
                return Err(DataFusionError::Plan(format!(
                    "decode expects a binary first argument, got {other:?}"
                )));
            }
        };
        match charset_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {}
            other => {
                return Err(DataFusionError::Plan(format!(
                    "decode expects a string charset second argument, got {other:?}"
                )));
            }
        }
        Ok(vec![value_type, DataType::Utf8])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            self.name(),
            DataType::Utf8,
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
        let mut output = StringBuilder::new();
        for row in 0..rows {
            match (
                binary_value(&arrays[0], row)?,
                super::encode::charset_name(&arrays[1], row)?,
            ) {
                (Some(bytes), Some(raw_charset)) => {
                    let charset = super::encode::canonical_charset(
                        self.name(),
                        &raw_charset,
                        self.legacy_java_charsets,
                    )?;
                    output.append_value(decode_value(
                        &bytes,
                        charset,
                        self.legacy_coding_error_action,
                    )?);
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
