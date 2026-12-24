//! Spark SQL `concat` for strings, binary values and arrays.

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryBuilder, LargeListArray, ListArray, StringBuilder,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ConcatFunction {
    signature: Signature,
}

impl ConcatFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn array_field(data_type: &DataType) -> Option<FieldRef> {
        match data_type {
            DataType::List(field) | DataType::LargeList(field) => Some(Arc::clone(field)),
            _ => None,
        }
    }
}

impl ScalarUDFImpl for ConcatFunction {
    fn name(&self) -> &str {
        "concat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return Ok(vec![]);
        }

        if let Some(array_type) = arg_types
            .iter()
            .find(|data_type| Self::array_field(data_type).is_some())
        {
            let first_field = Self::array_field(array_type).expect("array type was found");
            let first_large = matches!(array_type, DataType::LargeList(_));
            // Inputs may differ in (nested) nullability only: all of them
            // take the common type, NULL elements allowed where any input has
            // them, so the result's declared element type holds every input.
            let relaxed = |field: &FieldRef| crate::as_nullable_field(field).data_type().clone();
            let mut common = array_type.clone();
            for data_type in arg_types {
                if matches!(data_type, DataType::Null) {
                    continue;
                }
                let Some(field) = Self::array_field(data_type) else {
                    return Err(DataFusionError::Plan(
                        "concat requires all inputs to be arrays when any input is an array".into(),
                    ));
                };
                let large = matches!(data_type, DataType::LargeList(_));
                if large != first_large || relaxed(&field) != relaxed(&first_field) {
                    return Err(DataFusionError::Plan(
                        "concat array inputs must have the same element type and list width".into(),
                    ));
                }
                common = comparison_coercion(&common, data_type).ok_or_else(|| {
                    DataFusionError::Plan(
                        "concat array inputs must have the same element type and list width".into(),
                    )
                })?;
            }
            return Ok(vec![common; arg_types.len()]);
        }

        if arg_types.iter().any(|data_type| is_binary_type(data_type)) {
            return arg_types
                .iter()
                .map(|data_type| {
                    if matches!(data_type, DataType::Null) {
                        Ok(DataType::Binary)
                    } else if is_binary_type(data_type) {
                        Ok(DataType::Binary)
                    } else {
                        Err(DataFusionError::Plan(
                            "concat binary inputs cannot be mixed with strings, numerics, or arrays"
                                .into(),
                        ))
                    }
                })
                .collect();
        }

        // Reuse DataFusion's Spark provider coercion for string and numeric
        // inputs, while handling binary and array inputs with their Spark types.
        datafusion::functions::string::concat::ConcatFunc::new().coerce_types(arg_types)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(
            "concat return type must be derived from argument fields".into(),
        ))
    }

    fn return_field_from_args(
        &self,
        args: ReturnFieldArgs,
    ) -> Result<Arc<datafusion::arrow::datatypes::Field>> {
        if args.arg_fields.is_empty() {
            return Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
                "concat",
                DataType::Utf8,
                false,
            )));
        }
        let data_type = if args.arg_fields[0].data_type() == &DataType::Utf8View {
            // Spark exposes STRING as Arrow UTF-8 in the Connect wire schema;
            // DataFusion's string concat coercion uses the newer UTF8View type.
            DataType::Utf8
        } else {
            args.arg_fields[0].data_type().clone()
        };
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable());
        Ok(Arc::new(datafusion::arrow::datatypes::Field::new(
            "concat", data_type, nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let output_type = args.return_type().clone();
        if args.args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                Some(String::new()),
            )));
        }
        if Self::array_field(&output_type).is_some() {
            return concat_arrays(args, &output_type);
        }

        let rows = if args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            1
        } else {
            args.number_rows
        };
        let scalar_inputs = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        let arrays = args
            .args
            .iter()
            .map(|arg| arg.clone().into_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let result = match output_type {
            DataType::Utf8 => {
                let mut builder = StringBuilder::new();
                for row in 0..rows {
                    if arrays.iter().any(|array| array.is_null(row)) {
                        builder.append_null();
                        continue;
                    }
                    let mut value = String::new();
                    for array in &arrays {
                        value.push_str(string_at(array.as_ref(), row)?);
                    }
                    builder.append_value(value);
                }
                Arc::new(builder.finish()) as ArrayRef
            }
            DataType::Binary => {
                let mut builder = BinaryBuilder::new();
                for row in 0..rows {
                    if arrays.iter().any(|array| array.is_null(row)) {
                        builder.append_null();
                        continue;
                    }
                    let mut value = Vec::new();
                    for array in &arrays {
                        value.extend_from_slice(binary_at(array.as_ref(), row)?);
                    }
                    builder.append_value(value);
                }
                Arc::new(builder.finish()) as ArrayRef
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "concat does not support output type {other}"
                )));
            }
        };
        if scalar_inputs {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                result.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn is_binary_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    )
}

fn string_at(array: &dyn Array, row: usize) -> Result<&str> {
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| DataFusionError::Internal("concat expected STRING array".into()))?
            .value(row)),
        DataType::Utf8View => Ok(array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringViewArray>()
            .ok_or_else(|| DataFusionError::Internal("concat expected STRING_VIEW array".into()))?
            .value(row)),
        other => Err(DataFusionError::Execution(format!(
            "concat expected STRING input, received {other}"
        ))),
    }
}

fn binary_at(array: &dyn Array, row: usize) -> Result<&[u8]> {
    use datafusion::arrow::array::{BinaryArray, BinaryViewArray};
    match array.data_type() {
        DataType::Binary => Ok(array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Internal("concat expected BINARY array".into()))?
            .value(row)),
        DataType::BinaryView => Ok(array
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .ok_or_else(|| DataFusionError::Internal("concat expected BINARY array".into()))?
            .value(row)),
        other => Err(DataFusionError::Execution(format!(
            "concat expected BINARY input, received {other}"
        ))),
    }
}

fn concat_arrays(args: ScalarFunctionArgs, output_type: &DataType) -> Result<ColumnarValue> {
    let rows = if args
        .args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        1
    } else {
        args.number_rows
    };
    let arrays = args
        .args
        .iter()
        .map(|arg| arg.clone().into_array(rows))
        .collect::<Result<Vec<_>>>()?;
    let first_field = ConcatFunction::array_field(output_type).ok_or_else(|| {
        DataFusionError::Internal("concat array output lost its element type".into())
    })?;
    let validity = (0..rows)
        .map(|row| !arrays.iter().any(|array| array.is_null(row)))
        .collect::<Vec<_>>();
    let mut child_arrays = Vec::new();
    let mut child_count = 0_i64;
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0_i64);
    for (row, valid) in validity.iter().copied().enumerate() {
        if valid {
            for array in &arrays {
                match array.data_type() {
                    DataType::List(_) => {
                        let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                            DataFusionError::Internal("concat expected ListArray".into())
                        })?;
                        let values = list.value(row);
                        child_count = child_count.saturating_add(values.len() as i64);
                        child_arrays.push(values);
                    }
                    DataType::LargeList(_) => {
                        let list =
                            array
                                .as_any()
                                .downcast_ref::<LargeListArray>()
                                .ok_or_else(|| {
                                    DataFusionError::Internal(
                                        "concat expected LargeListArray".into(),
                                    )
                                })?;
                        let values = list.value(row);
                        child_count = child_count.saturating_add(values.len() as i64);
                        child_arrays.push(values);
                    }
                    other => {
                        return Err(DataFusionError::Execution(format!(
                            "concat expected array input, received {other}"
                        )));
                    }
                }
            }
        }
        offsets.push(child_count);
    }
    let child_values = if child_arrays.is_empty() {
        datafusion::arrow::array::new_empty_array(first_field.data_type())
    } else {
        let refs = child_arrays
            .iter()
            .map(|array| array.as_ref())
            .collect::<Vec<_>>();
        datafusion::arrow::compute::concat(&refs)?
    };
    let nulls = Some(NullBuffer::from(validity));
    let output = match output_type {
        DataType::List(field) => {
            let offsets = offsets
                .into_iter()
                .map(i32::try_from)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| {
                    DataFusionError::Execution("concat result exceeds List offset limit".into())
                })?;
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                child_values,
                nulls,
            )?) as ArrayRef
        }
        DataType::LargeList(field) => Arc::new(LargeListArray::try_new(
            Arc::clone(field),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            child_values,
            nulls,
        )?) as ArrayRef,
        other => {
            return Err(DataFusionError::Execution(format!(
                "concat expected ARRAY output, received {other}"
            )));
        }
    };
    if args
        .args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            output.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(output))
    }
}
