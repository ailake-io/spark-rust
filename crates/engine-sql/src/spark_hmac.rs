//! Spark's `hmac(key, message[, algorithm])`: HMAC with SHA-256 (default),
//! SHA-384 or SHA-512 (RFC 2104), returning BINARY.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sha2::{Digest, Sha256, Sha384, Sha512};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkHmac {
    signature: Signature,
}

impl SparkHmac {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn hmac<D: Digest>(block_size: usize, key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut key = if key.len() > block_size {
        D::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    key.resize(block_size, 0);
    let pad = |byte: u8| key.iter().map(|k| k ^ byte).collect::<Vec<_>>();
    let mut inner = D::new();
    inner.update(pad(0x36));
    inner.update(message);
    let inner = inner.finalize();
    let mut outer = D::new();
    outer.update(pad(0x5c));
    outer.update(inner);
    outer.finalize().to_vec()
}

impl ScalarUDFImpl for SparkHmac {
    fn name(&self) -> &str {
        "hmac"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types.len() {
            2 => Ok(vec![DataType::Binary, DataType::Binary]),
            3 => Ok(vec![DataType::Binary, DataType::Binary, DataType::Utf8]),
            count => plan_err!("hmac expects 2 or 3 arguments, got {count}"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let keys = arrays[0].as_binary::<i32>();
        let messages = arrays[1].as_binary::<i32>();
        let algorithms = match arrays.get(2) {
            Some(array) => Some(cast(array, &DataType::Utf8)?),
            None => None,
        };
        let mut values = Vec::with_capacity(keys.len());
        for row in 0..keys.len() {
            if keys.is_null(row) || messages.is_null(row) {
                values.push(None);
                continue;
            }
            let algorithm = match &algorithms {
                Some(array) if array.is_null(row) => {
                    values.push(None);
                    continue;
                }
                Some(array) => array.as_string::<i32>().value(row).to_ascii_uppercase(),
                None => "SHA-256".to_string(),
            };
            let (key, message) = (keys.value(row), messages.value(row));
            values.push(Some(match algorithm.as_str() {
                "SHA-1" | "SHA1" | "SHA" => hmac::<sha1::Sha1>(64, key, message),
                "SHA-256" | "SHA256" => hmac::<Sha256>(64, key, message),
                "SHA-384" | "SHA384" => hmac::<Sha384>(128, key, message),
                "SHA-512" | "SHA512" => hmac::<Sha512>(128, key, message),
                other => return exec_err!("hmac does not support algorithm '{other}'"),
            }));
        }
        let array: ArrayRef = Arc::new(BinaryArray::from_iter(values));
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}
