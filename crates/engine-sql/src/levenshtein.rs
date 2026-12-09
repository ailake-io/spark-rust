//! Native Apache Spark SQL `levenshtein` implementation.

use datafusion::arrow::array::{
    Array, ArrayRef, Int32Array, Int32Builder, LargeStringArray, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct LevenshteinFunction {
    signature: Signature,
}

impl LevenshteinFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for LevenshteinFunction {
    fn name(&self) -> &str {
        "levenshtein"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if !(2..=3).contains(&argument_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "levenshtein expects 2 or 3 arguments, got {}",
                argument_types.len()
            )));
        }
        for data_type in &argument_types[..2] {
            if !matches!(
                data_type,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
            ) {
                return Err(DataFusionError::Plan(format!(
                    "levenshtein expects string arguments, got {data_type}"
                )));
            }
        }
        if argument_types.len() == 3
            && !matches!(argument_types[2], DataType::Int32 | DataType::Null)
        {
            return Err(DataFusionError::Plan(format!(
                "levenshtein threshold must be INT, got {}",
                argument_types[2]
            )));
        }
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let types = args
            .args
            .iter()
            .map(ColumnarValue::data_type)
            .collect::<Vec<_>>();
        self.return_type(&types)?;
        let arrays = args
            .args
            .iter()
            .map(|value| value.clone().into_array(args.number_rows))
            .collect::<Result<Vec<_>>>()?;
        let left = &arrays[0];
        let right = &arrays[1];
        let threshold = arrays.get(2);
        let mut output = Int32Builder::with_capacity(args.number_rows);

        for row in 0..args.number_rows {
            let left_value = string_value(left, &types[0], row)?;
            let right_value = string_value(right, &types[1], row)?;
            let threshold_value = match (threshold, types.get(2)) {
                (Some(_array), Some(DataType::Null)) => None,
                (Some(array), Some(DataType::Int32)) => {
                    let array = array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                        DataFusionError::Internal("invalid INT threshold array".into())
                    })?;
                    if array.is_null(row) {
                        None
                    } else {
                        Some(array.value(row))
                    }
                }
                (None, _) => Some(i32::MAX),
                _ => unreachable!("return_type checked threshold type"),
            };

            match (left_value, right_value, threshold_value) {
                (Some(left), Some(right), Some(max_distance)) => {
                    let distance = strsim::levenshtein(left, right);
                    let distance = i32::try_from(distance).unwrap_or(i32::MAX);
                    output.append_value(if distance > max_distance {
                        -1
                    } else {
                        distance
                    });
                }
                _ => output.append_null(),
            }
        }

        Ok(ColumnarValue::Array(Arc::new(output.finish())))
    }
}

fn string_value<'a>(
    array: &'a ArrayRef,
    data_type: &DataType,
    row: usize,
) -> Result<Option<&'a str>> {
    match data_type {
        DataType::Null => Ok(None),
        DataType::Utf8 => {
            let array = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid Utf8 array".into()))?;
            Ok((!array.is_null(row)).then(|| array.value(row)))
        }
        DataType::LargeUtf8 => {
            let array = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid LargeUtf8 array".into()))?;
            Ok((!array.is_null(row)).then(|| array.value(row)))
        }
        DataType::Utf8View => {
            let array = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .ok_or_else(|| DataFusionError::Internal("invalid Utf8View array".into()))?;
            Ok((!array.is_null(row)).then(|| array.value(row)))
        }
        _ => unreachable!("return_type checked string type"),
    }
}
