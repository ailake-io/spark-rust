//! Spark `reflect` / `java_method` / `try_reflect` without a JVM.
//!
//! ponytail: only the documented Java surface is supported —
//! `java.util.UUID.randomUUID`, `java.util.UUID.fromString` and
//! `java.net.URLDecoder.decode`. Everything else is an execution error
//! (`reflect`/`java_method`) or NULL (`try_reflect`, mirroring Spark's
//! try-mode failure semantics).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkReflectFunction {
    try_mode: bool,
    signature: Signature,
}

impl SparkReflectFunction {
    pub(crate) fn reflect() -> Self {
        Self::new(false)
    }

    pub(crate) fn try_reflect() -> Self {
        Self::new(true)
    }

    fn new(try_mode: bool) -> Self {
        Self {
            try_mode,
            signature: Signature::variadic(
                vec![DataType::Utf8, DataType::Utf8],
                Volatility::Volatile,
            ),
        }
    }

    fn name_for(&self) -> &'static str {
        if self.try_mode {
            "try_reflect"
        } else {
            "reflect"
        }
    }
}

fn random_uuid() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| DataFusionError::Execution(format!("no randomness for UUID: {error}")))?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(format_uuid(&bytes))
}

fn format_uuid(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

/// Mirrors `java.util.UUID.fromString`: five dash-separated hex numbers
/// assembled with wrapping 64-bit shifts, rendered canonically.
fn uuid_from_string(input: &str) -> Result<String> {
    let parts: Vec<&str> = input.split('-').collect();
    if parts.len() != 5 {
        return Err(DataFusionError::Execution(format!(
            "Invalid UUID string: {input}"
        )));
    }
    let parse = |part: &str| -> Result<i64> {
        let hex = part.strip_prefix('+').unwrap_or(part);
        i64::from_str_radix(hex, 16)
            .map_err(|_| DataFusionError::Execution(format!("Invalid UUID string: {input}")))
    };
    let numbers: Vec<i64> = parts
        .iter()
        .map(|part| parse(part))
        .collect::<Result<_>>()?;
    let most_significant = (numbers[0] << 32) | (numbers[1] << 16) | numbers[2];
    let least_significant = (numbers[3] << 48) | numbers[4];
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&most_significant.to_be_bytes());
    bytes[8..].copy_from_slice(&least_significant.to_be_bytes());
    Ok(format_uuid(&bytes))
}

/// Mirrors `java.net.URLDecoder.decode` (application/x-www-form-urlencoded
/// decoding with UTF-8 bytes). Malformed `%` escapes are errors.
fn url_decode(input: &str) -> Result<String> {
    let bytes = input.as_bytes();
    let mut decoded: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err(DataFusionError::Execution(format!(
                        "URLDecoder: incomplete trailing escape (%) pattern: {input}"
                    )));
                }
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
                let byte = u8::from_str_radix(hex, 16).map_err(|_| {
                    DataFusionError::Execution(format!(
                        "URLDecoder: illegal hex characters in escape (%) pattern: {input}"
                    ))
                })?;
                decoded.push(byte);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    Ok(String::from_utf8_lossy(&decoded).into_owned())
}

fn invoke_reflect(
    try_mode: bool,
    class: &str,
    method: &str,
    args: &[Option<String>],
) -> Result<Option<String>> {
    let outcome = match (class, method) {
        ("java.util.UUID", "randomUUID") if args.is_empty() => random_uuid().map(Some),
        ("java.util.UUID", "fromString") if args.len() == 1 => match &args[0] {
            Some(value) => uuid_from_string(value).map(Some),
            None => Err(DataFusionError::Execution(
                "UUID.fromString requires a non-null argument".into(),
            )),
        },
        ("java.net.URLDecoder", "decode") if args.len() == 1 || args.len() == 2 => {
            if let Some(Some(charset)) = args.get(1) {
                if !charset.eq_ignore_ascii_case("UTF-8") && !charset.eq_ignore_ascii_case("UTF8") {
                    return Err(DataFusionError::Execution(format!(
                        "URLDecoder: unsupported charset {charset}"
                    )));
                }
            }
            match &args[0] {
                Some(value) => url_decode(value).map(Some),
                None => Err(DataFusionError::Execution(
                    "URLDecoder.decode requires a non-null argument".into(),
                )),
            }
        }
        _ => Err(DataFusionError::Execution(format!(
            "reflect: unsupported class/method without a JVM: {class}.{method}"
        ))),
    };
    match outcome {
        Ok(value) => Ok(value),
        Err(_error) if try_mode => Ok(None),
        Err(error) => Err(error),
    }
}

impl ScalarUDFImpl for SparkReflectFunction {
    fn name(&self) -> &str {
        self.name_for()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() < 2 {
            return if self.try_mode {
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
            } else {
                Err(DataFusionError::Execution(format!(
                    "{} expects at least a class and a method name",
                    self.name()
                )))
            };
        }
        let mut arrays: Vec<StringArray> = Vec::with_capacity(args.args.len());
        for argument in &args.args {
            let array = cast(&argument.to_array(args.number_rows)?, &DataType::Utf8)?;
            arrays.push(array.as_string::<i32>().clone());
        }
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let mut builder = StringBuilder::new();
        for row in 0..arrays[0].len() {
            if arrays[0].is_null(row) || arrays[1].is_null(row) {
                if self.try_mode {
                    builder.append_null();
                    continue;
                }
                return Err(DataFusionError::Execution(format!(
                    "{} class and method name must not be null",
                    self.name()
                )));
            }
            let call_args: Vec<Option<String>> = arrays[2..]
                .iter()
                .map(|array| {
                    if array.is_null(row) {
                        None
                    } else {
                        Some(array.value(row).to_owned())
                    }
                })
                .collect();
            let outcome = invoke_reflect(
                self.try_mode,
                arrays[0].value(row),
                arrays[1].value(row),
                &call_args,
            )?;
            match outcome {
                Some(value) => builder.append_value(value),
                None => builder.append_null(),
            }
        }
        let array: ArrayRef = Arc::new(builder.finish());
        if scalar {
            ScalarValue::try_from_array(&array, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

/// `java_method` is Spark's alias of `reflect`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkJavaMethodFunction {
    inner: SparkReflectFunction,
}

impl SparkJavaMethodFunction {
    pub(crate) fn new() -> Self {
        Self {
            inner: SparkReflectFunction::reflect(),
        }
    }
}

impl ScalarUDFImpl for SparkJavaMethodFunction {
    fn name(&self) -> &str {
        "java_method"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}
