//! Spark SQL `replace(str, search[, replace])` with native UTF-8 byte matching.

use datafusion::arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ReplaceFunction {
    signature: Signature,
}

impl ReplaceFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ReplaceFunction {
    fn name(&self) -> &str {
        "replace"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(2..=3).contains(&arg_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "replace expects 2 or 3 arguments, got {}",
                arg_types.len()
            )));
        }
        Ok(vec![DataType::Utf8; arg_types.len()])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if !(2..=3).contains(&arg_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "replace expects 2 or 3 arguments, got {}",
                arg_types.len()
            )));
        }
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(DataFusionError::Plan(format!(
                "replace expects 2 or 3 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Utf8,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let argc = args.args.len();
        if !(2..=3).contains(&argc) {
            return Err(DataFusionError::Execution(format!(
                "replace expects 2 or 3 arguments, got {argc}"
            )));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let mut inputs = args
            .args
            .iter()
            .map(|argument| {
                let array = argument.to_array(rows)?;
                cast(&array, &DataType::Utf8).map_err(Into::into)
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        if argc == 2 {
            inputs.push(Arc::new(StringArray::from(vec![Some(""); rows])) as ArrayRef);
        }
        let inputs = inputs
            .iter()
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| DataFusionError::Internal("replace input was not UTF8".into()))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut output = StringBuilder::with_capacity(rows, rows.saturating_mul(8));
        for row in 0..rows {
            if inputs.iter().any(|input| input.is_null(row)) {
                output.append_null();
                continue;
            }
            let source = inputs[0].value(row);
            let search = inputs[1].value(row);
            let replacement = inputs[2].value(row);
            // Spark's CollationAwareUTF8String replacement returns the source
            // unchanged for an empty search string. Binary collations use
            // UTF-8 byte matching, which is equivalent to Rust str matching.
            if search.is_empty() {
                output.append_value(source);
            } else {
                output.append_value(source.replace(search, replacement));
            }
        }
        let result: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}
