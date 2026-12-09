//! Spark-compatible URL form encoding and decoding scalar functions.

use datafusion::arrow::array::{
    Array, ArrayRef, LargeStringArray, LargeStringBuilder, StringArray, StringBuilder,
    StringViewArray, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::types::{NativeType, logical_string};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    TypeSignatureClass, Volatility,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum UrlCodecKind {
    Encode,
    Decode,
    TryDecode,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct UrlCodecFunction {
    kind: UrlCodecKind,
    signature: Signature,
}

impl UrlCodecFunction {
    pub(crate) fn encode() -> Self {
        Self::new(UrlCodecKind::Encode)
    }

    pub(crate) fn decode(try_mode: bool) -> Self {
        Self::new(if try_mode {
            UrlCodecKind::TryDecode
        } else {
            UrlCodecKind::Decode
        })
    }

    fn new(kind: UrlCodecKind) -> Self {
        let string = TypeSignatureClass::Native(logical_string());
        Self {
            kind,
            signature: Signature::coercible(
                vec![Coercion::new_implicit(
                    string,
                    vec![TypeSignatureClass::Any],
                    NativeType::String,
                )],
                Volatility::Immutable,
            ),
        }
    }

    fn function_name(&self) -> &'static str {
        match self.kind {
            UrlCodecKind::Encode => "url_encode",
            UrlCodecKind::Decode => "url_decode",
            UrlCodecKind::TryDecode => "try_url_decode",
        }
    }

    fn is_try(&self) -> bool {
        self.kind == UrlCodecKind::TryDecode
    }
}

impl ScalarUDFImpl for UrlCodecFunction {
    fn name(&self) -> &str {
        self.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::Utf8] => Ok(DataType::Utf8),
            [DataType::LargeUtf8] => Ok(DataType::LargeUtf8),
            [DataType::Utf8View] => Ok(DataType::Utf8View),
            [DataType::Null] => Ok(DataType::Utf8),
            [other] => Err(DataFusionError::Plan(format!(
                "{} expects STRING, got {other}",
                self.function_name()
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.function_name()
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.function_name()
            )));
        }
        let input = &args.arg_fields[0];
        let data_type = self.return_type(&[input.data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.function_name(),
            data_type,
            input.is_nullable() || input.data_type() == &DataType::Null || self.is_try(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} requires exactly one argument",
                self.function_name()
            )));
        }
        let argument = &args.args[0];
        let input_type = argument.data_type();
        let output_type = self.return_type(&[input_type.clone()])?;
        let input = argument.clone().into_array(args.number_rows)?;
        if input_type == DataType::Null {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_null_array(&output_type, args.number_rows),
            ));
        }

        let output: ArrayRef = match input_type {
            DataType::Utf8 => {
                let input = input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("URL function received invalid Utf8 array".into())
                    })?;
                let mut builder = StringBuilder::new();
                for row in 0..input.len() {
                    if input.is_null(row) {
                        builder.append_null();
                    } else {
                        self.append_result(input.value(row), row, &mut builder)?;
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::LargeUtf8 => {
                let input = input
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "URL function received invalid LargeUtf8 array".into(),
                        )
                    })?;
                let mut builder = LargeStringBuilder::new();
                for row in 0..input.len() {
                    if input.is_null(row) {
                        builder.append_null();
                    } else {
                        self.append_result(input.value(row), row, &mut builder)?;
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Utf8View => {
                let input = input
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "URL function received invalid Utf8View array".into(),
                        )
                    })?;
                let mut builder = StringViewBuilder::new();
                for row in 0..input.len() {
                    if input.is_null(row) {
                        builder.append_null();
                    } else {
                        self.append_result(input.value(row), row, &mut builder)?;
                    }
                }
                Arc::new(builder.finish())
            }
            _ => unreachable!("return_type checked URL function input type"),
        };
        Ok(ColumnarValue::Array(output))
    }
}

trait UrlStringBuilder {
    fn append_value(&mut self, value: &str);
    fn append_null(&mut self);
}

impl UrlStringBuilder for StringBuilder {
    fn append_value(&mut self, value: &str) {
        StringBuilder::append_value(self, value);
    }

    fn append_null(&mut self) {
        StringBuilder::append_null(self);
    }
}

impl UrlStringBuilder for LargeStringBuilder {
    fn append_value(&mut self, value: &str) {
        LargeStringBuilder::append_value(self, value);
    }

    fn append_null(&mut self) {
        LargeStringBuilder::append_null(self);
    }
}

impl UrlStringBuilder for StringViewBuilder {
    fn append_value(&mut self, value: &str) {
        StringViewBuilder::append_value(self, value);
    }

    fn append_null(&mut self) {
        StringViewBuilder::append_null(self);
    }
}

impl UrlCodecFunction {
    fn append_result<B: UrlStringBuilder>(
        &self,
        value: &str,
        row: usize,
        builder: &mut B,
    ) -> Result<()> {
        match self.kind {
            UrlCodecKind::Encode => builder.append_value(&url_encode(value)),
            UrlCodecKind::Decode => {
                let decoded = url_decode(value).map_err(|_| {
                    DataFusionError::Execution(format!(
                        "url_decode failed for malformed form-encoded input at row {row}"
                    ))
                })?;
                builder.append_value(&decoded);
            }
            UrlCodecKind::TryDecode => {
                if let Ok(decoded) = url_decode(value) {
                    builder.append_value(&decoded);
                } else {
                    builder.append_null();
                }
            }
        }
        Ok(())
    }
}

fn url_encode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => {
                encoded.push(byte as char);
            }
            b' ' => encoded.push('+'),
            other => {
                encoded.push('%');
                encoded.push(HEX[(other >> 4) as usize] as char);
                encoded.push(HEX[(other & 0x0f) as usize] as char);
            }
        }
    }
    encoded
}

fn url_decode(value: &str) -> std::result::Result<String, ()> {
    let bytes = value.as_bytes();
    let mut output = String::with_capacity(value.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                output.push(' ');
                index += 1;
            }
            b'%' => {
                let mut decoded = Vec::new();
                while index < bytes.len() && bytes[index] == b'%' {
                    if index + 2 >= bytes.len() {
                        return Err(());
                    }
                    let high = from_hex(bytes[index + 1]).ok_or(())?;
                    let low = from_hex(bytes[index + 2]).ok_or(())?;
                    decoded.push((high << 4) | low);
                    index += 3;
                }
                output.push_str(&String::from_utf8_lossy(&decoded));
            }
            _ => {
                let ch = value[index..].chars().next().ok_or(())?;
                output.push(ch);
                index += ch.len_utf8();
            }
        }
    }
    Ok(output)
}

fn from_hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
