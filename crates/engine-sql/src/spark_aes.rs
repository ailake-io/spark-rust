//! Spark's `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt`.
//!
//! Modes and output layout follow Spark (`ExpressionImplUtils.aesInternal`):
//! - ECB: PKCS#7 padding, no IV.
//! - CBC: PKCS#7 padding, 16-byte IV prepended (random unless given).
//! - GCM: no padding, 12-byte IV prepended (random unless given), 16-byte
//!   tag appended, optional AAD.
//! Keys must be 16, 24 or 32 bytes.

use std::sync::Arc;

use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyInit, KeyIvInit, block_padding::Pkcs7};
use aes::{Aes128, Aes192, Aes256};
use aes_gcm::AesGcm;
use aes_gcm::aead::consts::U12;
use aes_gcm::aead::{Aead, Payload};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Operation {
    Encrypt,
    Decrypt,
    TryDecrypt,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkAes {
    operation: Operation,
    signature: Signature,
}

impl SparkAes {
    fn new(operation: Operation) -> Self {
        Self {
            operation,
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }

    pub(crate) fn encrypt() -> Self {
        Self::new(Operation::Encrypt)
    }

    pub(crate) fn decrypt() -> Self {
        Self::new(Operation::Decrypt)
    }

    pub(crate) fn try_decrypt() -> Self {
        Self::new(Operation::TryDecrypt)
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Ecb,
    Cbc,
    Gcm,
}

fn parse_mode(mode: &str, padding: &str) -> std::result::Result<Mode, String> {
    let mode = match mode.to_ascii_uppercase().as_str() {
        "ECB" => Mode::Ecb,
        "CBC" => Mode::Cbc,
        "GCM" => Mode::Gcm,
        other => return Err(format!("unsupported AES mode '{other}'")),
    };
    let padding = padding.to_ascii_uppercase();
    match (mode, padding.as_str()) {
        (_, "DEFAULT") | (Mode::Ecb | Mode::Cbc, "PKCS") | (Mode::Gcm, "NONE") => Ok(mode),
        (_, other) => Err(format!("unsupported AES padding '{other}' for this mode")),
    }
}

fn random_bytes(length: usize) -> std::result::Result<Vec<u8>, String> {
    let mut bytes = vec![0; length];
    getrandom::fill(&mut bytes).map_err(|error| format!("no randomness for AES IV: {error}"))?;
    Ok(bytes)
}

macro_rules! with_aes {
    ($key:expr, |$cipher:ident| $body:expr) => {
        match $key.len() {
            16 => {
                type $cipher = Aes128;
                $body
            }
            24 => {
                type $cipher = Aes192;
                $body
            }
            32 => {
                type $cipher = Aes256;
                $body
            }
            length => Err(format!("AES key must be 16, 24 or 32 bytes, got {length}")),
        }
    };
}

fn encrypt(
    input: &[u8],
    key: &[u8],
    mode: Mode,
    iv: Option<&[u8]>,
    aad: Option<&[u8]>,
) -> std::result::Result<Vec<u8>, String> {
    with_aes!(key, |Cipher| match mode {
        Mode::Ecb => {
            if iv.is_some_and(|iv| !iv.is_empty()) {
                return Err("ECB mode does not use an IV".into());
            }
            let cipher =
                ecb::Encryptor::<Cipher>::new_from_slice(key).map_err(|e| e.to_string())?;
            Ok(cipher.encrypt_padded_vec_mut::<Pkcs7>(input))
        }
        Mode::Cbc => {
            let iv = match iv.filter(|iv| !iv.is_empty()) {
                Some(iv) if iv.len() == 16 => iv.to_vec(),
                Some(iv) => return Err(format!("CBC IV must be 16 bytes, got {}", iv.len())),
                None => random_bytes(16)?,
            };
            let cipher =
                cbc::Encryptor::<Cipher>::new_from_slices(key, &iv).map_err(|e| e.to_string())?;
            let mut output = iv;
            output.extend(cipher.encrypt_padded_vec_mut::<Pkcs7>(input));
            Ok(output)
        }
        Mode::Gcm => {
            let iv = match iv.filter(|iv| !iv.is_empty()) {
                Some(iv) if iv.len() == 12 => iv.to_vec(),
                Some(iv) => return Err(format!("GCM IV must be 12 bytes, got {}", iv.len())),
                None => random_bytes(12)?,
            };
            let cipher = AesGcm::<Cipher, U12>::new_from_slice(key).map_err(|e| e.to_string())?;
            let payload = Payload {
                msg: input,
                aad: aad.unwrap_or_default(),
            };
            let sealed = cipher
                .encrypt(iv.as_slice().into(), payload)
                .map_err(|_| "AES-GCM encryption failed".to_string())?;
            let mut output = iv;
            output.extend(sealed);
            Ok(output)
        }
    })
}

fn decrypt(
    input: &[u8],
    key: &[u8],
    mode: Mode,
    aad: Option<&[u8]>,
) -> std::result::Result<Vec<u8>, String> {
    let failed = || "AES decryption failed: wrong key, mode or corrupt input".to_string();
    with_aes!(key, |Cipher| match mode {
        Mode::Ecb => ecb::Decryptor::<Cipher>::new_from_slice(key)
            .map_err(|e| e.to_string())?
            .decrypt_padded_vec_mut::<Pkcs7>(input)
            .map_err(|_| failed()),
        Mode::Cbc => {
            if input.len() < 16 {
                return Err(failed());
            }
            let (iv, data) = input.split_at(16);
            cbc::Decryptor::<Cipher>::new_from_slices(key, iv)
                .map_err(|e| e.to_string())?
                .decrypt_padded_vec_mut::<Pkcs7>(data)
                .map_err(|_| failed())
        }
        Mode::Gcm => {
            if input.len() < 12 + 16 {
                return Err(failed());
            }
            let (iv, data) = input.split_at(12);
            let cipher = AesGcm::<Cipher, U12>::new_from_slice(key).map_err(|e| e.to_string())?;
            let payload = Payload {
                msg: data,
                aad: aad.unwrap_or_default(),
            };
            cipher.decrypt(iv.into(), payload).map_err(|_| failed())
        }
    })
}

impl ScalarUDFImpl for SparkAes {
    fn name(&self) -> &str {
        match self.operation {
            Operation::Encrypt => "aes_encrypt",
            Operation::Decrypt => "aes_decrypt",
            Operation::TryDecrypt => "try_aes_decrypt",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let max = if self.operation == Operation::Encrypt {
            6
        } else {
            5
        };
        if !(2..=max).contains(&arg_types.len()) {
            return plan_err!("{} expects 2 to {max} arguments", self.name());
        }
        // (input, key, mode, padding, [iv,] aad)
        Ok((0..arg_types.len())
            .map(|index| match index {
                2 | 3 => DataType::Utf8,
                _ => DataType::Binary,
            })
            .collect())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = args
            .args
            .iter()
            .map(|value| value.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let bytes = |index: usize, row: usize| -> Option<Option<&[u8]>> {
            let array = arrays.get(index)?;
            Some((!array.is_null(row)).then(|| array.as_binary::<i32>().value(row)))
        };
        let strings = arrays
            .iter()
            .map(|array| cast(array, &DataType::Utf8))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let text = |index: usize, row: usize, default: &'static str| -> Option<String> {
            match strings.get(index) {
                None => Some(default.to_owned()),
                Some(array) if array.is_null(row) => None,
                Some(array) => Some(array.as_string::<i32>().value(row).to_owned()),
            }
        };
        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            let (Some(Some(input)), Some(Some(key))) = (bytes(0, row), bytes(1, row)) else {
                output.push(None);
                continue;
            };
            let (Some(mode), Some(padding)) = (text(2, row, "GCM"), text(3, row, "DEFAULT")) else {
                output.push(None);
                continue;
            };
            let (iv, aad) = match self.operation {
                Operation::Encrypt => (bytes(4, row).flatten(), bytes(5, row).flatten()),
                _ => (None, bytes(4, row).flatten()),
            };
            let result = parse_mode(&mode, &padding).and_then(|mode| match self.operation {
                Operation::Encrypt => encrypt(input, key, mode, iv, aad),
                _ => decrypt(input, key, mode, aad),
            });
            match result {
                Ok(value) => output.push(Some(value)),
                Err(_) if self.operation == Operation::TryDecrypt => output.push(None),
                Err(message) => return exec_err!("{}: {message}", self.name()),
            }
        }
        let array: ArrayRef = Arc::new(BinaryArray::from_iter(output));
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}
