//! Spark-compatible byte and bit lengths for strings and binary values.

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray, Int32Builder, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LengthKind {
    Bits,
    Bytes,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ByteLengthFunction {
    kind: LengthKind,
    signature: Signature,
}

impl ByteLengthFunction {
    pub(crate) fn bit_length() -> Self {
        Self::new(LengthKind::Bits)
    }

    pub(crate) fn octet_length() -> Self {
        Self::new(LengthKind::Bytes)
    }

    fn new(kind: LengthKind) -> Self {
        Self {
            kind,
            signature: Signature::one_of(
                vec![
                    TypeSignature::String(1),
                    TypeSignature::Uniform(
                        1,
                        vec![
                            DataType::Binary,
                            DataType::LargeBinary,
                            DataType::BinaryView,
                        ],
                    ),
                ],
                Volatility::Immutable,
            ),
        }
    }

    fn name(&self) -> &'static str {
        match self.kind {
            LengthKind::Bits => "bit_length",
            LengthKind::Bytes => "octet_length",
        }
    }

    fn input_kind(&self, data_type: &DataType) -> Result<InputKind> {
        match data_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(InputKind::String),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                Ok(InputKind::Binary)
            }
            DataType::Null => Ok(InputKind::Null),
            other => Err(DataFusionError::Plan(format!(
                "{} expects a string or binary value, got {other}",
                self.name()
            ))),
        }
    }
}

#[derive(Clone, Copy)]
enum InputKind {
    String,
    Binary,
    Null,
}

impl ScalarUDFImpl for ByteLengthFunction {
    fn name(&self) -> &str {
        self.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                argument_types.len()
            )));
        }
        self.input_kind(&argument_types[0])?;
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                args.arg_fields.len()
            )));
        }
        let data_type = self.return_type(&[args.arg_fields[0].data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name(),
            data_type,
            args.arg_fields[0].is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(DataFusionError::Execution(format!(
                "{} expects exactly one argument, got {}",
                self.name(),
                args.args.len()
            )));
        }
        let input_type = args.args[0].data_type();
        self.return_type(std::slice::from_ref(&input_type))?;
        let input_kind = self.input_kind(&input_type)?;
        let scalar_result = matches!(args.args[0], ColumnarValue::Scalar(_));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let input = args.args[0].to_array(rows)?;
        let mut output = Int32Builder::with_capacity(rows);

        match input_kind {
            InputKind::String => {
                let input = cast(&input, &DataType::Utf8)?;
                let input = input
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("string byte-length cast was not UTF8".into())
                    })?;
                for row in 0..rows {
                    if input.is_null(row) {
                        output.append_null();
                    } else {
                        let bytes = input.value(row).len();
                        output.append_value(self.result_length(bytes));
                    }
                }
            }
            InputKind::Binary => {
                let input = cast(&input, &DataType::Binary)?;
                let input = input
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("binary byte-length cast was not BINARY".into())
                    })?;
                for row in 0..rows {
                    if input.is_null(row) {
                        output.append_null();
                    } else {
                        output.append_value(self.result_length(input.value(row).len()));
                    }
                }
            }
            InputKind::Null => {
                for _ in 0..rows {
                    output.append_null();
                }
            }
        }

        let result: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

impl ByteLengthFunction {
    fn result_length(&self, bytes: usize) -> i32 {
        let length = bytes as i32;
        match self.kind {
            // Spark evaluates `numBytes * 8` as a JVM Int, including its wrapping behavior.
            LengthKind::Bits => length.wrapping_mul(8),
            LengthKind::Bytes => length,
        }
    }
}
