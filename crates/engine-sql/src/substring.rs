//! Native Spark SQL `substring`/`substr` for string and binary inputs.

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BinaryViewArray, LargeBinaryArray,
    LargeBinaryBuilder, LargeStringArray, LargeStringBuilder, StringArray, StringBuilder,
    StringViewArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SubstringFunction {
    signature: Signature,
}

impl SubstringFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SubstringFunction {
    fn name(&self) -> &str {
        "substring"
    }

    fn aliases(&self) -> &[String] {
        static ALIASES: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
        ALIASES.get_or_init(|| vec!["substr".to_owned()])
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(2..=3).contains(&arg_types.len()) {
            return Err(DataFusionError::Plan(format!(
                "substring requires two or three arguments, got {}",
                arg_types.len()
            )));
        }
        let input = if arg_types[0] == DataType::Null {
            DataType::Utf8
        } else if is_string_type(&arg_types[0]) || is_binary_type(&arg_types[0]) {
            arg_types[0].clone()
        } else {
            return Err(DataFusionError::Plan(format!(
                "substring expects STRING or BINARY input, got {}",
                arg_types[0]
            )));
        };
        if arg_types[1..].iter().any(|ty| !is_integer_or_null(ty)) {
            return Err(DataFusionError::Plan(
                "substring position and length must be integral".into(),
            ));
        }
        let mut coerced = vec![input, DataType::Int32];
        if arg_types.len() == 3 {
            coerced.push(DataType::Int32);
        }
        Ok(coerced)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let coerced = self.coerce_types(arg_types)?;
        Ok(coerced[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let return_type = self.return_type(&types)?;
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(Field::new(self.name(), return_type, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(2..=3).contains(&args.args.len()) {
            return Err(DataFusionError::Execution(format!(
                "substring requires two or three arguments, got {}",
                args.args.len()
            )));
        }
        let input_type = args.args[0].data_type();
        let return_type = self.return_type(
            &args
                .args
                .iter()
                .map(ColumnarValue::data_type)
                .collect::<Vec<_>>(),
        )?;
        let rows = if args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            1
        } else {
            args.number_rows
        };
        let input = args.args[0].clone().into_array(rows)?;
        let position = cast(&args.args[1].clone().into_array(rows)?, &DataType::Int32)?;
        let position = position
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("substring position cast failed".into()))?;
        let length = if args.args.len() == 3 {
            Some(cast(
                &args.args[2].clone().into_array(rows)?,
                &DataType::Int32,
            )?)
        } else {
            None
        };
        let length = length
            .as_ref()
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int32Array>()
                    .ok_or_else(|| DataFusionError::Internal("substring length cast failed".into()))
            })
            .transpose()?;

        if is_string_type(&input_type) || input_type == DataType::Null {
            build_string_result(&input, &return_type, position, length, rows)
        } else if is_binary_type(&input_type) {
            build_binary_result(&input, &return_type, position, length, rows)
        } else {
            Err(DataFusionError::Plan(format!(
                "substring expects STRING or BINARY input, got {input_type}"
            )))
        }
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_binary_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

fn is_integer_or_null(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn bounds(size: usize, position: i64, length: Option<i64>) -> (usize, usize) {
    let size = size as i128;
    let raw_start = if position > 0 {
        i128::from(position) - 1
    } else if position < 0 {
        size + i128::from(position)
    } else {
        0
    };
    let raw_end = match length {
        Some(length) if length < 0 => raw_start,
        Some(length) => raw_start.saturating_add(i128::from(length)),
        None => size,
    };
    let clamp = |index: i128| index.clamp(0, size) as usize;
    let start = clamp(raw_start);
    let end = clamp(raw_end);
    if end < start {
        (start, start)
    } else {
        (start, end)
    }
}

fn string_at<'a>(array: &'a dyn Array, data_type: &DataType, row: usize) -> Option<&'a str> {
    match data_type {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        DataType::LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        DataType::Null => None,
        other => unreachable!("string_at called with {other}"),
    }
}

fn binary_at<'a>(array: &'a dyn Array, data_type: &DataType, row: usize) -> Option<&'a [u8]> {
    match data_type {
        DataType::Binary => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        DataType::LargeBinary => array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        DataType::BinaryView => array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .map(|a| (!a.is_null(row)).then(|| a.value(row)))?,
        other => unreachable!("binary_at called with {other}"),
    }
}

fn build_string_result(
    input: &ArrayRef,
    return_type: &DataType,
    position: &datafusion::arrow::array::Int32Array,
    length: Option<&datafusion::arrow::array::Int32Array>,
    rows: usize,
) -> Result<ColumnarValue> {
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = string_at(input.as_ref(), &input.data_type(), row) else {
            values.push(None);
            continue;
        };
        if position.is_null(row) || length.is_some_and(|length| length.is_null(row)) {
            values.push(None);
            continue;
        }
        let chars = value
            .char_indices()
            .map(|(index, _)| index)
            .chain([value.len()])
            .collect::<Vec<_>>();
        let (start, end) = bounds(
            chars.len().saturating_sub(1),
            i64::from(position.value(row)),
            length.map(|length| i64::from(length.value(row))),
        );
        values.push(Some(value[chars[start]..chars[end]].to_owned()));
    }
    let output: ArrayRef = match return_type {
        DataType::Utf8 => {
            let mut builder = StringBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        DataType::LargeUtf8 => {
            let mut builder = LargeStringBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        DataType::Utf8View => {
            let mut builder = datafusion::arrow::array::StringViewBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        other => {
            return Err(DataFusionError::Internal(format!(
                "unexpected STRING result type {other}"
            )));
        }
    };
    Ok(ColumnarValue::Array(output))
}

fn build_binary_result(
    input: &ArrayRef,
    return_type: &DataType,
    position: &datafusion::arrow::array::Int32Array,
    length: Option<&datafusion::arrow::array::Int32Array>,
    rows: usize,
) -> Result<ColumnarValue> {
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let Some(value) = binary_at(input.as_ref(), &input.data_type(), row) else {
            values.push(None);
            continue;
        };
        if position.is_null(row) || length.is_some_and(|length| length.is_null(row)) {
            values.push(None);
            continue;
        }
        let (start, end) = bounds(
            value.len(),
            i64::from(position.value(row)),
            length.map(|length| i64::from(length.value(row))),
        );
        values.push(Some(value[start..end].to_vec()));
    }
    let output: ArrayRef = match return_type {
        DataType::Binary => {
            let mut builder = BinaryBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        DataType::LargeBinary => {
            let mut builder = LargeBinaryBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        DataType::BinaryView => {
            let mut builder = datafusion::arrow::array::BinaryViewBuilder::new();
            for value in values {
                if let Some(value) = value {
                    builder.append_value(value);
                } else {
                    builder.append_null();
                }
            }
            Arc::new(builder.finish())
        }
        other => {
            return Err(DataFusionError::Internal(format!(
                "unexpected BINARY result type {other}"
            )));
        }
    };
    Ok(ColumnarValue::Array(output))
}
