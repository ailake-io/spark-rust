//! Spark `unbase64`: commons-codec's lenient Base64 decoding. Characters
//! outside the alphabet are skipped, `=` ends the input and trailing bits
//! that do not fill a byte are dropped, so malformed text still decodes.

use std::sync::Arc;

use datafusion::arrow::array::{Array, BinaryBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::common::cast::as_string_array;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Unbase64 {
    signature: Signature,
}

impl Unbase64 {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Unbase64 {
    fn name(&self) -> &str {
        "unbase64"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let text = as_string_array(&input)?;
        let mut builder = BinaryBuilder::new();
        for row in 0..text.len() {
            if text.is_null(row) {
                builder.append_null();
            } else {
                builder.append_value(decode(text.value(row)));
            }
        }
        let output: datafusion::arrow::array::ArrayRef = Arc::new(builder.finish());
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

fn decode(text: &str) -> Vec<u8> {
    let mut output = Vec::with_capacity(text.len() * 3 / 4);
    let (mut buffer, mut bits) = (0u32, 0u32);
    for byte in text.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' => break,
            _ => continue,
        };
        buffer = (buffer << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            output.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    output
}

#[cfg(test)]
mod tests {
    #[test]
    fn decodes_leniently_like_commons_codec() {
        assert_eq!(super::decode("U3BhcmsgU1FM"), b"Spark SQL");
        assert_eq!(super::decode("ab"), b"i");
        assert_eq!(super::decode("YQ=="), b"a");
        assert_eq!(super::decode("Y Q"), b"a");
    }
}
