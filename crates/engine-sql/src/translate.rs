//! Native Rust implementation of Spark SQL `translate` for binary collation.

use datafusion::arrow::array::{Array, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::types::{NativeType, logical_string};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    TypeSignatureClass, Volatility,
};
use std::collections::HashMap;
use std::sync::Arc;

const MAX_OUTPUT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;
const MAX_MAPPING_CODEPOINTS: usize = 1_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct TranslateFunction {
    signature: Signature,
}

impl TranslateFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::coercible(
                (0..3)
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
}

impl ScalarUDFImpl for TranslateFunction {
    fn name(&self) -> &str {
        "translate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 3 {
            return Err(DataFusionError::Plan(format!(
                "translate requires exactly three arguments, got {}",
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
                "translate expects STRING arguments".into(),
            ));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 3 {
            return Err(DataFusionError::Plan(format!(
                "translate requires exactly three arguments, got {}",
                args.arg_fields.len()
            )));
        }
        self.return_type(
            &args
                .arg_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Utf8,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            return Err(DataFusionError::Execution(format!(
                "translate requires exactly three arguments, got {}",
                args.args.len()
            )));
        }
        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = args
            .args
            .iter()
            .map(|argument| {
                let data_type = argument.data_type();
                self.return_type(&[data_type.clone(), data_type.clone(), data_type])?;
                if argument.data_type() == DataType::Null {
                    Ok(datafusion::arrow::array::new_null_array(
                        &DataType::Utf8,
                        rows,
                    ))
                } else {
                    cast(&argument.clone().into_array(rows)?, &DataType::Utf8)
                        .map_err(DataFusionError::from)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let arrays = arrays
            .iter()
            .map(|array| {
                array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Internal("translate input was not coerced to STRING".into())
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let mut output_bytes = 0_usize;
        let mut builder = StringBuilder::new();
        for row in 0..rows {
            if arrays.iter().any(|array| array.is_null(row)) {
                builder.append_null();
                continue;
            }
            let input = arrays[0].value(row);
            let matching = arrays[1].value(row);
            let replacement = arrays[2].value(row);
            if matching.chars().count() > MAX_MAPPING_CODEPOINTS {
                return Err(DataFusionError::Execution(format!(
                    "translate mapping exceeds local limit of {MAX_MAPPING_CODEPOINTS} code points"
                )));
            }
            let mut mapping = HashMap::new();
            let mut replacements = replacement.chars();
            for character in matching.chars() {
                // Spark keeps the first translation for repeated characters in `from`.
                let translation = replacements.next();
                mapping.entry(character).or_insert(translation);
            }
            let mut translated = String::new();
            for character in input.chars() {
                let replacement = match mapping.get(&character) {
                    Some(Some(replacement)) => Some(*replacement),
                    Some(None) => None,
                    None => Some(character),
                };
                if let Some(replacement) = replacement {
                    translated.push(replacement);
                    if output_bytes.saturating_add(translated.len()) > MAX_OUTPUT_BYTES_PER_BATCH {
                        return Err(DataFusionError::Execution(format!(
                            "translate output exceeds local batch limit of {MAX_OUTPUT_BYTES_PER_BATCH} bytes"
                        )));
                    }
                }
            }
            output_bytes = output_bytes.saturating_add(translated.len());
            builder.append_value(translated);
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
