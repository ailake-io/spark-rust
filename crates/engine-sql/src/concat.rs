//! Spark SQL `concat` for strings, binary values and arrays.

use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeBinaryArray,
    LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, NullBufferBuilder, StringArray,
    StringViewArray,
};
use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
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
        let result = match output_type {
            DataType::Utf8 => concat_strings(&args.args, rows)?,
            DataType::Binary => concat_binaries(&args.args, rows)?,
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

enum StrInput<'a> {
    Scalar(&'a str),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
}

impl<'a> StrInput<'a> {
    #[inline]
    fn null_count(&self) -> usize {
        match self {
            Self::Scalar(_) => 0,
            Self::Utf8(a) => a.null_count(),
            Self::LargeUtf8(a) => a.null_count(),
            Self::Utf8View(a) => a.null_count(),
        }
    }

    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Scalar(_) => false,
            Self::Utf8(a) => a.is_null(row),
            Self::LargeUtf8(a) => a.is_null(row),
            Self::Utf8View(a) => a.is_null(row),
        }
    }

    #[inline]
    fn value(&self, row: usize) -> &'a str {
        match self {
            Self::Scalar(s) => s,
            Self::Utf8(a) => a.value(row),
            Self::LargeUtf8(a) => a.value(row),
            Self::Utf8View(a) => a.value(row),
        }
    }

    fn estimated_bytes(&self, rows: usize) -> usize {
        match self {
            Self::Scalar(s) => s.len().saturating_mul(rows),
            Self::Utf8(a) => {
                if a.is_empty() {
                    0
                } else {
                    let offsets = a.value_offsets();
                    (offsets[a.len()] - offsets[0]).max(0) as usize
                }
            }
            Self::LargeUtf8(a) => {
                if a.is_empty() {
                    0
                } else {
                    let offsets = a.value_offsets();
                    (offsets[a.len()] - offsets[0]).max(0) as usize
                }
            }
            Self::Utf8View(a) => a.views().iter().map(|v| (*v as u32) as usize).sum(),
        }
    }
}

fn concat_strings(args: &[ColumnarValue], rows: usize) -> Result<ArrayRef> {
    let mut inputs = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            ColumnarValue::Scalar(scalar) => match scalar {
                ScalarValue::Utf8(Some(s))
                | ScalarValue::LargeUtf8(Some(s))
                | ScalarValue::Utf8View(Some(s)) => inputs.push(StrInput::Scalar(s.as_str())),
                ScalarValue::Null
                | ScalarValue::Utf8(None)
                | ScalarValue::LargeUtf8(None)
                | ScalarValue::Utf8View(None) => {
                    return Ok(new_null_array(&DataType::Utf8, rows));
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "concat expected STRING input, received {}",
                        other.data_type()
                    )));
                }
            },
            ColumnarValue::Array(array) => match array.data_type() {
                DataType::Null => return Ok(new_null_array(&DataType::Utf8, rows)),
                DataType::Utf8 => {
                    let a = array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                        DataFusionError::Internal("concat expected STRING array".into())
                    })?;
                    inputs.push(StrInput::Utf8(a));
                }
                DataType::LargeUtf8 => {
                    let a = array
                        .as_any()
                        .downcast_ref::<LargeStringArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("concat expected LARGE_STRING array".into())
                        })?;
                    inputs.push(StrInput::LargeUtf8(a));
                }
                DataType::Utf8View => {
                    let a = array
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("concat expected STRING_VIEW array".into())
                        })?;
                    inputs.push(StrInput::Utf8View(a));
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "concat expected STRING input, received {other}"
                    )));
                }
            },
        }
    }

    let total_bytes: usize = inputs.iter().map(|i| i.estimated_bytes(rows)).sum();
    let has_nulls = inputs.iter().any(|i| i.null_count() > 0);
    if !has_nulls && total_bytes > i32::MAX as usize {
        return Err(DataFusionError::Execution(
            "concat string output exceeds 2 GiB Utf8 offset limit".into(),
        ));
    }

    let mut data = Vec::<u8>::with_capacity(total_bytes.min(i32::MAX as usize));
    let mut offsets = Vec::<i32>::with_capacity(rows + 1);
    offsets.push(0);

    if !has_nulls {
        // Common 2-argument fast path (e.g. `concat('user_', col)`).
        if let [a, b] = inputs.as_slice() {
            for row in 0..rows {
                data.extend_from_slice(a.value(row).as_bytes());
                data.extend_from_slice(b.value(row).as_bytes());
                offsets.push(data.len() as i32);
            }
        } else {
            for row in 0..rows {
                for input in &inputs {
                    data.extend_from_slice(input.value(row).as_bytes());
                }
                offsets.push(data.len() as i32);
            }
        }
        // Safety: every input slice is valid UTF-8 and offsets monotonically track `data.len()`.
        return Ok(Arc::new(StringArray::new(
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Buffer::from_vec(data),
            None,
        )));
    }

    let mut nulls = NullBufferBuilder::new(rows);
    for row in 0..rows {
        if inputs.iter().any(|input| input.is_null(row)) {
            nulls.append_null();
            offsets.push(data.len() as i32);
            continue;
        }
        nulls.append_non_null();
        for input in &inputs {
            data.extend_from_slice(input.value(row).as_bytes());
        }
        let end = i32::try_from(data.len()).map_err(|_| {
            DataFusionError::Execution(
                "concat string output exceeds 2 GiB Utf8 offset limit".into(),
            )
        })?;
        offsets.push(end);
    }
    Ok(Arc::new(StringArray::new(
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Buffer::from_vec(data),
        nulls.finish(),
    )))
}

enum BinInput<'a> {
    Scalar(&'a [u8]),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    FixedSize(&'a FixedSizeBinaryArray),
}

impl<'a> BinInput<'a> {
    #[inline]
    fn null_count(&self) -> usize {
        match self {
            Self::Scalar(_) => 0,
            Self::Binary(a) => a.null_count(),
            Self::LargeBinary(a) => a.null_count(),
            Self::BinaryView(a) => a.null_count(),
            Self::FixedSize(a) => a.null_count(),
        }
    }

    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Scalar(_) => false,
            Self::Binary(a) => a.is_null(row),
            Self::LargeBinary(a) => a.is_null(row),
            Self::BinaryView(a) => a.is_null(row),
            Self::FixedSize(a) => a.is_null(row),
        }
    }

    #[inline]
    fn value(&self, row: usize) -> &'a [u8] {
        match self {
            Self::Scalar(b) => b,
            Self::Binary(a) => a.value(row),
            Self::LargeBinary(a) => a.value(row),
            Self::BinaryView(a) => a.value(row),
            Self::FixedSize(a) => a.value(row),
        }
    }

    fn estimated_bytes(&self, rows: usize) -> usize {
        match self {
            Self::Scalar(b) => b.len().saturating_mul(rows),
            Self::Binary(a) => {
                if a.is_empty() {
                    0
                } else {
                    let offsets = a.value_offsets();
                    (offsets[a.len()] - offsets[0]).max(0) as usize
                }
            }
            Self::LargeBinary(a) => {
                if a.is_empty() {
                    0
                } else {
                    let offsets = a.value_offsets();
                    (offsets[a.len()] - offsets[0]).max(0) as usize
                }
            }
            Self::BinaryView(a) => a.views().iter().map(|v| (*v as u32) as usize).sum(),
            Self::FixedSize(a) => (a.value_length().max(0) as usize).saturating_mul(a.len()),
        }
    }
}

fn concat_binaries(args: &[ColumnarValue], rows: usize) -> Result<ArrayRef> {
    let mut inputs = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            ColumnarValue::Scalar(scalar) => match scalar {
                ScalarValue::Binary(Some(b))
                | ScalarValue::LargeBinary(Some(b))
                | ScalarValue::BinaryView(Some(b))
                | ScalarValue::FixedSizeBinary(_, Some(b)) => {
                    inputs.push(BinInput::Scalar(b.as_slice()))
                }
                ScalarValue::Null
                | ScalarValue::Binary(None)
                | ScalarValue::LargeBinary(None)
                | ScalarValue::BinaryView(None)
                | ScalarValue::FixedSizeBinary(_, None) => {
                    return Ok(new_null_array(&DataType::Binary, rows));
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "concat expected BINARY input, received {}",
                        other.data_type()
                    )));
                }
            },
            ColumnarValue::Array(array) => match array.data_type() {
                DataType::Null => return Ok(new_null_array(&DataType::Binary, rows)),
                DataType::Binary => {
                    let a = array.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
                        DataFusionError::Internal("concat expected BINARY array".into())
                    })?;
                    inputs.push(BinInput::Binary(a));
                }
                DataType::LargeBinary => {
                    let a = array
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("concat expected LARGE_BINARY array".into())
                        })?;
                    inputs.push(BinInput::LargeBinary(a));
                }
                DataType::BinaryView => {
                    let a = array
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("concat expected BINARY_VIEW array".into())
                        })?;
                    inputs.push(BinInput::BinaryView(a));
                }
                DataType::FixedSizeBinary(_) => {
                    let a = array
                        .as_any()
                        .downcast_ref::<FixedSizeBinaryArray>()
                        .ok_or_else(|| {
                            DataFusionError::Internal("concat expected FIXED_BINARY array".into())
                        })?;
                    inputs.push(BinInput::FixedSize(a));
                }
                other => {
                    return Err(DataFusionError::Execution(format!(
                        "concat expected BINARY input, received {other}"
                    )));
                }
            },
        }
    }

    let total_bytes: usize = inputs.iter().map(|i| i.estimated_bytes(rows)).sum();
    let has_nulls = inputs.iter().any(|i| i.null_count() > 0);
    if !has_nulls && total_bytes > i32::MAX as usize {
        return Err(DataFusionError::Execution(
            "concat binary output exceeds 2 GiB Binary offset limit".into(),
        ));
    }

    let mut data = Vec::<u8>::with_capacity(total_bytes.min(i32::MAX as usize));
    let mut offsets = Vec::<i32>::with_capacity(rows + 1);
    offsets.push(0);

    if !has_nulls {
        for row in 0..rows {
            for input in &inputs {
                data.extend_from_slice(input.value(row));
            }
            offsets.push(data.len() as i32);
        }
        return Ok(Arc::new(BinaryArray::new(
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            Buffer::from_vec(data),
            None,
        )));
    }

    let mut nulls = NullBufferBuilder::new(rows);
    for row in 0..rows {
        if inputs.iter().any(|input| input.is_null(row)) {
            nulls.append_null();
            offsets.push(data.len() as i32);
            continue;
        }
        nulls.append_non_null();
        for input in &inputs {
            data.extend_from_slice(input.value(row));
        }
        let end = i32::try_from(data.len()).map_err(|_| {
            DataFusionError::Execution(
                "concat binary output exceeds 2 GiB Binary offset limit".into(),
            )
        })?;
        offsets.push(end);
    }
    Ok(Arc::new(BinaryArray::new(
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Buffer::from_vec(data),
        nulls.finish(),
    )))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concat_strings_fast_path_handles_scalars_views_and_nulls() {
        let args = vec![
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("user_".to_owned()))),
            ColumnarValue::Array(Arc::new(StringViewArray::from(vec!["0", "999", "12345"]))),
        ];
        let out = concat_strings(&args, 3).unwrap();
        let arr = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.null_count(), 0);
        assert_eq!(
            (0..3).map(|i| arr.value(i)).collect::<Vec<_>>(),
            vec!["user_0", "user_999", "user_12345"]
        );

        let args_with_null = vec![
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("p_".to_owned()))),
            ColumnarValue::Array(Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("_s".to_owned()))),
        ];
        let out = concat_strings(&args_with_null, 3).unwrap();
        let arr = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "p_a_s");
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2), "p_c_s");

        let null_scalar = vec![
            ColumnarValue::Scalar(ScalarValue::Utf8(None)),
            ColumnarValue::Array(Arc::new(StringArray::from(vec!["a", "b"]))),
        ];
        let out = concat_strings(&null_scalar, 2).unwrap();
        assert_eq!(out.null_count(), 2);
    }
}
