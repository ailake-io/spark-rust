//! Worker-registered native expression for Spark ML StopWordsRemover.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, ListArray, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::StopWordsRemover;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StopWordsRemoverFunction {
    signature: Signature,
}

impl StopWordsRemoverFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(4), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StopWordsRemoverFunction {
    fn name(&self) -> &str {
        "spark_ml_stop_words_remover"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_stop_words_remover expects 4 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            true,
        ))))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_stop_words_remover expects 4 arguments, got {}",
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
        if args.args.len() != 4 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_stop_words_remover expects 4 arguments, got {}",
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
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let input = cast(&args.args[0].to_array(rows)?, &list_type)?;
        let stop_words = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let case_sensitive = cast(&args.args[2].to_array(rows)?, &DataType::Boolean)?;
        let locale = cast(&args.args[3].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| DataFusionError::Internal("stop words input was not a list".into()))?;
        let stop_words = stop_words
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("stop words config was not UTF8".into()))?;
        let case_sensitive = case_sensitive
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("caseSensitive config was not BOOLEAN".into())
            })?;
        let locale = locale
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Internal("locale config was not UTF8".into()))?;

        let item_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let mut output = ListBuilder::new(StringBuilder::new()).with_field(item_field);
        if rows == 0 {
            let result: ArrayRef = Arc::new(output.finish());
            return Ok(ColumnarValue::Array(result));
        }
        if stop_words.is_null(0) || case_sensitive.is_null(0) || locale.is_null(0) {
            return Err(DataFusionError::Execution(
                "StopWordsRemover configuration contains null values".into(),
            ));
        }
        let configured_words: Vec<String> = serde_json::from_str(stop_words.value(0))
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let mut remover = StopWordsRemover::new()
            .with_stop_words(configured_words)
            .with_case_sensitive(case_sensitive.value(0));
        if !locale.value(0).is_empty() {
            remover = remover.with_locale(locale.value(0));
        }

        let mut input_rows = Vec::with_capacity(rows);
        for row in 0..rows {
            if input.is_null(row) {
                input_rows.push(None);
                continue;
            }
            let values = input.value(row);
            let strings = values
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    DataFusionError::Execution(
                        "StopWordsRemover input must be array<string>".into(),
                    )
                })?;
            input_rows.push(Some(
                strings
                    .iter()
                    .map(|token| token.map(str::to_owned))
                    .collect::<Vec<_>>(),
            ));
        }

        for row in remover.transform_batch(&input_rows) {
            match row {
                Some(tokens) => {
                    for token in tokens {
                        match token {
                            Some(token) => output.values().append_value(token),
                            None => output.values().append_null(),
                        }
                    }
                    output.append(true);
                }
                None => output.append(false),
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
