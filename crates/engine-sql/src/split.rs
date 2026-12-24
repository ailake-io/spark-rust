//! Spark SQL `split(str, regex[, limit])` using the engine's shared regex split core.

use crate::spark_regex::java_pattern;
use datafusion::arrow::array::{Array, ArrayRef, ListBuilder, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SplitFunction {
    signature: Signature,
}

impl SplitFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SplitFunction {
    fn name(&self) -> &str {
        "split"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(2..=3).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "split expects 2 or 3 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            false,
        ))))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(2..=3).contains(&args.arg_fields.len()) {
            return Err(DataFusionError::Plan(format!(
                "split expects 2 or 3 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(
                &args
                    .arg_fields
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect::<Vec<_>>(),
            )?,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use datafusion::arrow::array::Int32Array;
        use datafusion::common::ScalarValue;

        if !(2..=3).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "split expects 2 or 3 arguments, got {}",
                args.args.len()
            )));
        }
        let scalar_result = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        // DataFusion can invoke a scalar expression while planning an empty
        // batch. Evaluate scalar inputs as one value so this path never tries
        // to read row zero from a zero-length result.
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let input = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let limits = if let Some(limit) = args.args.get(2) {
            cast(&limit.to_array(rows)?, &DataType::Int32)?
        } else {
            Arc::new(Int32Array::from(vec![Some(-1); rows])) as ArrayRef
        };
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("split input was not UTF8".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("split pattern was not UTF8".into()))?;
        let limits = limits
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("split limit was not INT".into()))?;

        let mut regex_cache = HashMap::<String, fancy_regex::Regex>::new();
        let item_field = Arc::new(Field::new("item", DataType::Utf8, false));
        let mut output = ListBuilder::new(StringBuilder::new()).with_field(item_field);
        let mut child_count = 0_usize;
        for row in 0..rows {
            if input.is_null(row) || pattern.is_null(row) || limits.is_null(row) {
                output.append(false);
                continue;
            }
            let pattern_text = pattern.value(row);
            if !regex_cache.contains_key(pattern_text) {
                let regex = fancy_regex::Regex::new(&java_pattern(pattern_text)).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "[INVALID_REGEXP] Invalid regular expression: {error}"
                    ))
                })?;
                regex_cache.insert(pattern_text.to_owned(), regex);
            }
            let regex = regex_cache.get(pattern_text).ok_or_else(|| {
                DataFusionError::Internal("compiled split regex was not cached".into())
            })?;
            let parts = crate::str_to_map::regex_split(input.value(row), regex, limits.value(row))?;
            for part in parts {
                child_count = child_count
                    .checked_add(1)
                    .filter(|count| *count <= i32::MAX as usize)
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "split result exceeds LIST offset capacity".into(),
                        )
                    })?;
                output.values().append_value(part);
            }
            output.append(true);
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
