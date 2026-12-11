//! Native Spark SQL `left` and `right` string functions.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct LeftRightFunction {
    name: &'static str,
    from_left: bool,
    signature: Signature,
}

impl LeftRightFunction {
    pub(crate) fn left() -> Self {
        Self::new("left", true)
    }

    pub(crate) fn right() -> Self {
        Self::new("right", false)
    }

    fn new(name: &'static str, from_left: bool) -> Self {
        Self {
            name,
            from_left,
            signature: Signature::one_of(vec![TypeSignature::Any(2)], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for LeftRightFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [input, length] = arg_types else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly two arguments",
                self.name
            )));
        };
        let input = match input {
            DataType::Null => DataType::Utf8,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => input.clone(),
            // Spark's left/right on BINARY is a byte substring returning BINARY.
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "{} expects STRING input, got {other}",
                    self.name
                )));
            }
        };
        // Spark accepts a string expression for `len` and applies its usual
        // cast to INT; the UDF performs this cast during evaluation.
        if !supported_length_type(length) {
            return Err(DataFusionError::Plan(format!(
                "{} expects an integral or STRING length, got {length}",
                self.name
            )));
        }
        Ok(vec![input, length.clone()])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [DataType::Null, length] if supported_length_type(length) => Ok(DataType::Utf8),
            [
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                length,
            ] if supported_length_type(length) => Ok(arg_types[0].clone()),
            [DataType::Binary, length] if supported_length_type(length) => Ok(DataType::Binary),
            [input, length] => Err(DataFusionError::Plan(format!(
                "{} expects STRING and an integral or STRING length, got {input} and {length}",
                self.name
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} requires exactly two arguments",
                self.name
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input, length] = args.arg_fields else {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly two arguments",
                self.name
            )));
        };
        let types = self.coerce_types(&[input.data_type().clone(), length.data_type().clone()])?;
        let result_type = self.return_type(&types)?;
        Ok(Arc::new(Field::new(
            self.name,
            result_type,
            input.is_nullable() || length.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input, length] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} requires exactly two arguments",
                self.name
            )));
        };
        let input_type = input.data_type();
        let return_type = self.return_type(&[input_type.clone(), length.data_type()])?;
        let all_scalar =
            matches!(input, ColumnarValue::Scalar(_)) && matches!(length, ColumnarValue::Scalar(_));
        let rows = if all_scalar { 1 } else { args.number_rows };
        let input = input.clone().into_array(rows)?;
        let length = length.clone().into_array(rows)?;
        let mut output = Vec::with_capacity(rows);

        for row in 0..rows {
            let input = ScalarValue::try_from_array(&input, row)?;
            let length = ScalarValue::try_from_array(&length, row)?;
            if input.is_null() || length.is_null() {
                output.push(ScalarValue::try_from(&return_type)?);
                continue;
            }

            if let ScalarValue::Binary(Some(bytes)) = &input {
                let length = match length.cast_to(&DataType::Int32)? {
                    ScalarValue::Int32(Some(length)) => length.max(0) as usize,
                    _ => 0,
                };
                let length = length.min(bytes.len());
                let slice = if self.from_left {
                    &bytes[..length]
                } else {
                    &bytes[bytes.len() - length..]
                };
                output.push(ScalarValue::Binary(Some(slice.to_vec())));
                continue;
            }
            let input = match input {
                ScalarValue::Utf8(Some(value))
                | ScalarValue::LargeUtf8(Some(value))
                | ScalarValue::Utf8View(Some(value)) => value,
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "{} received non-STRING input {other:?}",
                        self.name
                    )));
                }
            };
            let length = length.cast_to(&DataType::Int32)?;
            let ScalarValue::Int32(Some(length)) = length else {
                return Err(DataFusionError::Internal(format!(
                    "{} length cast did not produce INT",
                    self.name
                )));
            };

            let result = slice_string(&input, length, self.from_left);
            output.push(match return_type {
                DataType::Utf8 => ScalarValue::Utf8(Some(result)),
                DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(result)),
                DataType::Utf8View => ScalarValue::Utf8View(Some(result)),
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "{} has unexpected return type {other}",
                        self.name
                    )));
                }
            });
        }

        if all_scalar {
            return Ok(ColumnarValue::Scalar(
                output.into_iter().next().ok_or_else(|| {
                    DataFusionError::Internal("scalar left/right produced no value".into())
                })?,
            ));
        }
        if output.is_empty() {
            return Ok(ColumnarValue::Array(
                datafusion::arrow::array::new_empty_array(&return_type),
            ));
        }
        Ok(ColumnarValue::Array(ScalarValue::iter_to_array(
            output.into_iter(),
        )?))
    }
}

fn slice_string(value: &str, length: i32, from_left: bool) -> String {
    if length <= 0 {
        return String::new();
    }
    let length = length as usize;
    let characters = value.chars().count();
    if length >= characters {
        return value.to_owned();
    }
    if from_left {
        value.chars().take(length).collect()
    } else {
        value.chars().skip(characters - length).collect()
    }
}

fn supported_length_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Null
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
    )
}
