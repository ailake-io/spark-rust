//! Native Spark SQL `find_in_set` for binary-collated strings.

use datafusion::arrow::array::{Array, Int32Builder, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::types::{logical_string, NativeType};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    TypeSignatureClass, Volatility,
};
use std::sync::Arc;

const MAX_INPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct FindInSetFunction {
    signature: Signature,
}

impl FindInSetFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::coercible(
                (0..2)
                    .map(|_| {
                        Coercion::new_implicit(
                            TypeSignatureClass::Native(logical_string()),
                            vec![TypeSignatureClass::Any],
                            NativeType::String,
                        )
                    })
                    .collect(),
                Volatility::Immutable,
            ),
        }
    }

    fn validate_types(argument_types: &[DataType]) -> Result<()> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "find_in_set requires exactly two arguments, got {}",
                argument_types.len()
            )));
        }
        if argument_types.iter().any(|data_type| {
            !matches!(
                data_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            )
        }) {
            return Err(DataFusionError::Plan(
                "find_in_set expects STRING arguments".into(),
            ));
        }
        Ok(())
    }
}

impl ScalarUDFImpl for FindInSetFunction {
    fn name(&self) -> &str {
        "find_in_set"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        Self::validate_types(argument_types)?;
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        Self::validate_types(
            &args
                .arg_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Int32,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "find_in_set requires exactly two arguments, got {}",
                args.args.len()
            )));
        }
        let argument_types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        Self::validate_types(&argument_types)?;

        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let estimated_input_bytes = args.args.iter().fold(0usize, |bytes, argument| {
            bytes.saturating_add(match argument {
                ColumnarValue::Array(array) => array.get_array_memory_size(),
                ColumnarValue::Scalar(scalar) => match scalar {
                    datafusion::common::ScalarValue::Utf8(Some(value))
                    | datafusion::common::ScalarValue::LargeUtf8(Some(value))
                    | datafusion::common::ScalarValue::Utf8View(Some(value)) => {
                        value.len().saturating_mul(rows)
                    }
                    _ => 0,
                },
            })
        });
        if estimated_input_bytes > MAX_INPUT_BYTES_PER_BATCH {
            return Err(DataFusionError::Execution(format!(
                "find_in_set input exceeds local batch limit of {MAX_INPUT_BYTES_PER_BATCH} bytes"
            )));
        }
        let word = cast(&args.args[0].clone().into_array(rows)?, &DataType::Utf8)?;
        let set = cast(&args.args[1].clone().into_array(rows)?, &DataType::Utf8)?;
        if word
            .get_array_memory_size()
            .saturating_add(set.get_array_memory_size())
            > MAX_INPUT_BYTES_PER_BATCH
        {
            return Err(DataFusionError::Execution(format!(
                "find_in_set input exceeds local batch limit of {MAX_INPUT_BYTES_PER_BATCH} bytes"
            )));
        }
        let word = word
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("find_in_set word cast failed".into()))?;
        let set = set
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("find_in_set set cast failed".into()))?;

        let mut output = Int32Builder::with_capacity(rows);
        for row in 0..rows {
            if word.is_null(row) || set.is_null(row) {
                output.append_null();
            } else {
                output.append_value(find_in_set(
                    word.value(row).as_bytes(),
                    set.value(row).as_bytes(),
                ));
            }
        }
        let output = output.finish();
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}

/// Returns the first one-based comma-delimited match, or zero when absent.
/// Spark's `findInSet` treats a comma in the search word as an unconditional miss.
fn find_in_set(word: &[u8], set: &[u8]) -> i32 {
    if word.contains(&b',') {
        return 0;
    }
    set.split(|byte| *byte == b',')
        .position(|candidate| candidate == word)
        .and_then(|index| i32::try_from(index + 1).ok())
        .unwrap_or(0)
}
