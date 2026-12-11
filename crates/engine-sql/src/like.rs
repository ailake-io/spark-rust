//! Spark SQL `LIKE` matching with arbitrary single-character escape markers.

use datafusion::arrow::array::{Array, BooleanBuilder, StringArray};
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
pub(crate) struct LikeFunction {
    signature: Signature,
}

impl LikeFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(3), TypeSignature::Any(4)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for LikeFunction {
    fn name(&self) -> &str {
        "spark_like"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(3..=4).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "spark_like expects 3 or 4 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        self.return_type(
            &args
                .arg_fields
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>(),
        )?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Boolean,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(3..=4).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "spark_like expects 3 or 4 arguments, got {}",
                args.args.len()
            )));
        }

        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let mut strings = Vec::with_capacity(args.args.len());
        for argument in &args.args {
            let array = cast(&argument.to_array(rows)?, &DataType::Utf8)?;
            strings.push(
                array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        DataFusionError::Internal("spark_like argument was not STRING".into())
                    })?
                    .clone(),
            );
        }

        let input = &strings[0];
        let pattern = &strings[1];
        let escape = &strings[2];
        let case_insensitive = strings.get(3);
        let mut regex_cache = HashMap::<(String, char, bool), fancy_regex::Regex>::new();
        let mut output = BooleanBuilder::with_capacity(rows);
        for row in 0..rows {
            let case_insensitive = match case_insensitive {
                Some(values) if !values.is_null(row) => values.value(row) == "true",
                Some(_) => {
                    output.append_null();
                    continue;
                }
                None => false,
            };
            if input.is_null(row) || pattern.is_null(row) || escape.is_null(row) {
                output.append_null();
                continue;
            }
            let mut escape_chars = escape.value(row).chars();
            let Some(escape_char) = escape_chars.next() else {
                return Err(DataFusionError::Execution(
                    "LIKE escape character must contain exactly one character".into(),
                ));
            };
            if escape_chars.next().is_some() {
                return Err(DataFusionError::Execution(
                    "LIKE escape character must contain exactly one character".into(),
                ));
            }
            let key = (pattern.value(row).to_owned(), escape_char, case_insensitive);
            validate_like_pattern(&key.0, escape_char)?;
            if !regex_cache.contains_key(&key) {
                let regex_pattern = like_pattern_to_regex(&key.0, escape_char, case_insensitive);
                let regex = fancy_regex::Regex::new(&regex_pattern).map_err(|error| {
                    DataFusionError::Execution(format!("Invalid LIKE pattern: {error}"))
                })?;
                regex_cache.insert(key.clone(), regex);
            }
            let regex = regex_cache.get(&key).ok_or_else(|| {
                DataFusionError::Internal("compiled LIKE pattern was not cached".into())
            })?;
            output.append_value(regex.is_match(input.value(row)).map_err(|error| {
                DataFusionError::Execution(format!("LIKE pattern evaluation failed: {error}"))
            })?);
        }

        let result = Arc::new(output.finish()) as _;
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

/// Spark only allows the escape character before `%`, `_` or itself.
fn validate_like_pattern(pattern: &str, escape: char) -> Result<()> {
    let display = pattern.replace('\\', "\\\\");
    let mut chars = pattern.chars();
    while let Some(character) = chars.next() {
        if character != escape {
            continue;
        }
        match chars.next() {
            None => {
                return Err(DataFusionError::Execution(format!(
                    "[INVALID_FORMAT.ESC_AT_THE_END] The format is invalid: \
                     '{display}'. The escape character is not allowed to end with. \
                     SQLSTATE: 42601"
                )));
            }
            Some(escaped) if escaped != '%' && escaped != '_' && escaped != escape => {
                return Err(DataFusionError::Execution(format!(
                    "[INVALID_FORMAT.ESC_IN_THE_MIDDLE] The format is invalid: \
                     '{display}'. The escape character is not allowed to precede \
                     '{escaped}'. SQLSTATE: 42601"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn like_pattern_to_regex(pattern: &str, escape: char, case_insensitive: bool) -> String {
    let mut regex = String::with_capacity(pattern.len() * 2 + 12);
    regex.push_str("\\A");
    if case_insensitive {
        regex.push_str("(?i)");
    }
    regex.push_str("(?s:");
    let mut characters = pattern.chars();
    while let Some(character) = characters.next() {
        if character == escape {
            match characters.next() {
                Some(escaped) => regex.push_str(&fancy_regex::escape(&escaped.to_string())),
                None => regex.push_str(&fancy_regex::escape(&character.to_string())),
            }
        } else {
            match character {
                '%' => regex.push_str(".*"),
                '_' => regex.push('.'),
                other => regex.push_str(&fancy_regex::escape(&other.to_string())),
            }
        }
    }
    regex.push_str(")\\z");
    regex
}
