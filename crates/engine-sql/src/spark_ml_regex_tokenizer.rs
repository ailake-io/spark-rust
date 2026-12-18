//! Worker-registered native expression for Spark ML RegexTokenizer.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::RegexTokenizer;
use fancy_regex::Regex;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct RegexTokenizerFunction {
    signature: Signature,
}

impl RegexTokenizerFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(5), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexTokenizerFunction {
    fn name(&self) -> &str {
        "spark_ml_regex_tokenizer"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 5 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_regex_tokenizer expects 5 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            false,
        ))))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 5 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_regex_tokenizer expects 5 arguments, got {}",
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
        if args.args.len() != 5 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_regex_tokenizer expects 5 arguments, got {}",
                args.args.len()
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
        let input = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let pattern = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let gaps = cast(&args.args[2].to_array(rows)?, &DataType::Boolean)?;
        let min_token_length = cast(&args.args[3].to_array(rows)?, &DataType::Int32)?;
        let to_lowercase = cast(&args.args[4].to_array(rows)?, &DataType::Boolean)?;
        let input = input
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("tokenizer input was not UTF8".into()))?;
        let pattern = pattern
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("tokenizer pattern was not UTF8".into()))?;
        let gaps = gaps
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Internal("tokenizer gaps was not BOOLEAN".into()))?;
        let min_token_length = min_token_length
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("tokenizer min length was not INT".into()))?;
        let to_lowercase = to_lowercase
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("tokenizer lowercase was not BOOLEAN".into())
            })?;

        let mut configured = HashMap::<(String, bool, i32, bool), (RegexTokenizer, Regex)>::new();
        let item_field = Arc::new(Field::new("item", DataType::Utf8, false));
        let mut output = ListBuilder::new(StringBuilder::new()).with_field(item_field);
        for row in 0..rows {
            if input.is_null(row)
                || pattern.is_null(row)
                || gaps.is_null(row)
                || min_token_length.is_null(row)
                || to_lowercase.is_null(row)
            {
                output.append(false);
                continue;
            }

            let key = (
                pattern.value(row).to_owned(),
                gaps.value(row),
                min_token_length.value(row),
                to_lowercase.value(row),
            );
            if !configured.contains_key(&key) {
                let tokenizer = RegexTokenizer::new()
                    .with_pattern(key.0.clone())
                    .with_gaps(key.1)
                    .with_min_token_length(key.2)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?
                    .with_to_lowercase(key.3);
                let regex = tokenizer
                    .compile_pattern()
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                configured.insert(key.clone(), (tokenizer, regex));
            }
            let (tokenizer, regex) = configured.get(&key).ok_or_else(|| {
                DataFusionError::Internal("compiled tokenizer pattern was not cached".into())
            })?;
            let tokens = tokenizer
                .transform_with_compiled_regex(input.value(row), regex)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            for token in tokens {
                output.values().append_value(token);
            }
            output.append(true);
        }

        let output: ArrayRef = Arc::new(output.finish());
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
