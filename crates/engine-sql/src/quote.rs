//! Native Spark SQL `quote` implementation.

use datafusion::arrow::array::{Array, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::types::{logical_string, NativeType};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    TypeSignatureClass, Volatility,
};
use std::sync::Arc;

const MAX_OUTPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct QuoteFunction {
    signature: Signature,
}

impl QuoteFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::coercible(
                vec![Coercion::new_implicit(
                    TypeSignatureClass::Native(logical_string()),
                    vec![TypeSignatureClass::Any],
                    NativeType::String,
                )],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for QuoteFunction {
    fn name(&self) -> &str {
        "quote"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null] => {
                Ok(DataType::Utf8)
            }
            [other] => Err(DataFusionError::Plan(format!(
                "quote expects STRING, got {other}"
            ))),
            _ => Err(DataFusionError::Plan(
                "quote requires exactly one argument".into(),
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return Err(DataFusionError::Plan(
                "quote requires exactly one argument".into(),
            ));
        };
        self.return_type(&[input.data_type().clone()])?;
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [argument] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(
                "quote requires exactly one argument".into(),
            ));
        };
        let input_type = argument.data_type();
        self.return_type(&[input_type.clone()])?;
        let scalar = matches!(argument, ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        if input_type == DataType::Null {
            let output = datafusion::arrow::array::new_null_array(&DataType::Utf8, rows);
            return if scalar {
                Ok(ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::try_from_array(&output, 0)?,
                ))
            } else {
                Ok(ColumnarValue::Array(output))
            };
        }
        let input = cast(&argument.clone().into_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("quote input was not coerced to STRING".into())
            })?;

        let mut output_bytes = 0usize;
        for row in 0..input.len() {
            if !input.is_null(row) {
                let value = input.value(row);
                let quotes = value.bytes().filter(|byte| *byte == b'\'').count();
                let row_bytes = value
                    .len()
                    .checked_add(quotes)
                    .and_then(|bytes| bytes.checked_add(2))
                    .ok_or_else(|| {
                        DataFusionError::Execution("quote result size overflowed".into())
                    })?;
                output_bytes = output_bytes.checked_add(row_bytes).ok_or_else(|| {
                    DataFusionError::Execution("quote batch size overflowed".into())
                })?;
                if output_bytes > MAX_OUTPUT_BYTES_PER_BATCH {
                    return Err(DataFusionError::Execution(format!(
                        "quote output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
                    )));
                }
            }
        }

        let mut builder = StringBuilder::with_capacity(rows, output_bytes);
        for row in 0..input.len() {
            if input.is_null(row) {
                builder.append_null();
                continue;
            }
            let value = input.value(row);
            let mut quoted = String::with_capacity(value.len() + 2);
            quoted.push('\'');
            for ch in value.chars() {
                if ch == '\'' {
                    quoted.push('\\');
                }
                quoted.push(ch);
            }
            quoted.push('\'');
            builder.append_value(quoted);
        }
        let output = builder.finish();
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}
