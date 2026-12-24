//! Spark SQL `str_to_map` with regex delimiters and Spark duplicate-key policy.

use crate::spark_regex::java_pattern;
use datafusion::arrow::array::{
    Array, ArrayRef, MapBuilder, MapFieldNames, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::config::MapKeyDedupPolicy;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use fancy_regex::Regex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct StrToMapFunction {
    signature: Signature,
}

impl StrToMapFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::String(1),
                    TypeSignature::String(2),
                    TypeSignature::String(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for StrToMapFunction {
    fn name(&self) -> &str {
        "str_to_map"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _argument_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(
            "str_to_map return_field_from_args must be used".into(),
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(1..=3).contains(&args.arg_fields.len()) {
            return Err(DataFusionError::Plan(format!(
                "str_to_map expects 1-3 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, true)),
                ]
                .into(),
            ),
            false,
        ));
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Map(entries, false),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(1..=3).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "str_to_map expects 1-3 arguments, got {}",
                args.args.len()
            )));
        }

        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let arrays = arrays
            .iter()
            .map(|array| as_string_array(array))
            .collect::<Result<Vec<_>>>()?;
        let text = string_array(&arrays[0])?;
        let pair_delim = arrays.get(1).map(|array| string_array(array)).transpose()?;
        let kv_delim = arrays.get(2).map(|array| string_array(array)).transpose()?;
        let last_value_wins =
            args.config_options.spark.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;

        let names = MapFieldNames {
            entry: "entries".to_owned(),
            key: "key".to_owned(),
            value: "value".to_owned(),
        };
        let mut output = MapBuilder::new(Some(names), StringBuilder::new(), StringBuilder::new());
        let mut seen = HashSet::<String>::new();
        let mut positions = HashMap::<String, usize>::new();
        let mut pairs = Vec::<(String, Option<String>)>::new();

        for row in 0..text.len() {
            let pair_pattern = pair_delim
                .as_ref()
                .filter(|array| array.is_valid(row))
                .map(|array| array.value(row))
                .unwrap_or(",");
            let kv_pattern = kv_delim
                .as_ref()
                .filter(|array| array.is_valid(row))
                .map(|array| array.value(row))
                .unwrap_or(":");
            if !text.is_valid(row)
                || pair_delim.as_ref().is_some_and(|array| array.is_null(row))
                || kv_delim.as_ref().is_some_and(|array| array.is_null(row))
            {
                output.append(false)?;
                continue;
            }

            let pair_regex = Regex::new(&java_pattern(pair_pattern)).map_err(|error| {
                DataFusionError::Execution(format!(
                    "invalid pair delimiter regex {pair_pattern:?}: {error}"
                ))
            })?;
            let kv_regex = Regex::new(&java_pattern(kv_pattern)).map_err(|error| {
                DataFusionError::Execution(format!(
                    "invalid key/value delimiter regex {kv_pattern:?}: {error}"
                ))
            })?;

            let input = text.value(row);
            // Spark's empty input is a single empty key with a null value.
            let components = if input.is_empty() {
                vec![String::new()]
            } else {
                regex_split(input, &pair_regex, -1)?
            };
            seen.clear();
            positions.clear();
            pairs.clear();
            for component in components {
                let (key, value) = regex_split_first(&component, &kv_regex)?;
                if last_value_wins {
                    if let Some(&position) = positions.get(&key) {
                        pairs[position].1 = value;
                    } else {
                        positions.insert(key.clone(), pairs.len());
                        pairs.push((key, value));
                    }
                } else {
                    if !seen.insert(key.clone()) {
                        return Err(crate::map_from_arrays::duplicate_map_key(&key));
                    }
                    pairs.push((key, value));
                }
            }

            for (key, value) in &pairs {
                output.keys().append_value(key);
                match value {
                    Some(value) => output.values().append_value(value),
                    None => output.values().append_null(),
                }
            }
            output.append(true)?;
        }

        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

fn as_string_array(array: &ArrayRef) -> Result<ArrayRef> {
    if matches!(array.data_type(), DataType::Utf8 | DataType::Null) {
        if array.data_type() == &DataType::Null {
            return Ok(datafusion::arrow::array::new_null_array(
                &DataType::Utf8,
                array.len(),
            ));
        }
        return Ok(Arc::clone(array));
    }
    cast(array.as_ref(), &DataType::Utf8).map_err(Into::into)
}

fn string_array(array: &ArrayRef) -> Result<&StringArray> {
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DataFusionError::Internal("str_to_map expected UTF8 array".into()))
}

/// Spark uses Java regex split with a caller-provided limit. A negative limit
/// keeps trailing empty components; a limit of two splits only at the first
/// non-zero-width separator match.
pub(crate) fn regex_split(input: &str, regex: &Regex, limit: i32) -> Result<Vec<String>> {
    if input.is_empty() {
        return Ok(vec![String::new()]);
    }
    // Spark's UTF8String.split: an empty pattern splits into characters
    // (the last part takes the rest), with no trailing empty string.
    if regex.as_str().is_empty() {
        let count = input.chars().count();
        let parts = match usize::try_from(limit) {
            Ok(limit) if limit > 0 && limit < count => limit,
            _ => count,
        };
        let mut split: Vec<String> = input.chars().take(parts - 1).map(String::from).collect();
        let used = split.iter().map(String::len).sum::<usize>();
        split.push(input[used..].to_owned());
        return Ok(split);
    }
    let mut parts = Vec::new();
    let mut start = 0;
    let mut did_split = false;
    for result in regex.find_iter(input) {
        let matched = result.map_err(|error| {
            DataFusionError::Execution(format!("regex delimiter execution failed: {error}"))
        })?;
        if !did_split && start == 0 && matched.start() == 0 && matched.end() == 0 {
            continue;
        }
        if limit > 0 && parts.len() >= (limit - 1) as usize {
            break;
        }
        parts.push(input[start..matched.start()].to_owned());
        start = matched.end();
        did_split = true;
    }
    if !did_split {
        return Ok(vec![input.to_owned()]);
    }
    parts.push(input[start..].to_owned());
    if limit == 0 {
        while parts.last().is_some_and(String::is_empty) {
            parts.pop();
        }
    }
    Ok(parts)
}

fn regex_split_first(input: &str, regex: &Regex) -> Result<(String, Option<String>)> {
    for result in regex.find_iter(input) {
        let matched = result.map_err(|error| {
            DataFusionError::Execution(format!("regex delimiter execution failed: {error}"))
        })?;
        if matched.start() == 0 && matched.end() == 0 {
            // Java String.split ignores only a zero-width match at the start.
            // A later zero-width match is still a separator (for example,
            // splitting "abc" on "" with limit 2 yields ["a", "bc"]).
            continue;
        }
        return Ok((
            input[..matched.start()].to_owned(),
            Some(input[matched.end()..].to_owned()),
        ));
    }
    Ok((input.to_owned(), None))
}
