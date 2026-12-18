//! Worker scalar expression for Spark ML `OneHotEncoderModel`.

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int8Array, Int32Array, ListArray, StringArray,
    StructArray,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::{MlVector, OneHotEncoderHandleInvalid, OneHotEncoderModel, SparseVector};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct OneHotEncoderFunction {
    signature: Signature,
}

impl OneHotEncoderFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(4), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for OneHotEncoderFunction {
    fn name(&self) -> &str {
        "spark_ml_one_hot_encoder"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_one_hot_encoder expects 4 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 4 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_one_hot_encoder expects 4 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 4 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_one_hot_encoder expects 4 arguments, got {}",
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
        let fields = vector_udt_fields();
        if rows == 0 {
            return Ok(ColumnarValue::Array(empty_vector_array(fields)?));
        }

        let input = cast(&args.args[0].to_array(rows)?, &DataType::Float64)?;
        let category_size = cast(&args.args[1].to_array(rows)?, &DataType::Int64)?;
        let drop_last = cast(&args.args[2].to_array(rows)?, &DataType::Boolean)?;
        let handle_invalid = cast(&args.args[3].to_array(rows)?, &DataType::Utf8)?;
        let input = input
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("OneHotEncoder input was not Float64".into())
            })?;
        let category_size = category_size
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal("OneHotEncoder category size was not Int64".into())
            })?;
        let drop_last = drop_last
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("OneHotEncoder dropLast was not Boolean".into())
            })?;
        let handle_invalid = handle_invalid
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("OneHotEncoder handleInvalid was not UTF8".into())
            })?;

        let parameter_row = (0..rows)
            .find(|row| {
                !category_size.is_null(*row)
                    && !drop_last.is_null(*row)
                    && !handle_invalid.is_null(*row)
            })
            .ok_or_else(|| {
                DataFusionError::Execution("OneHotEncoder parameters are null".into())
            })?;
        let category_size = usize::try_from(category_size.value(parameter_row)).map_err(|_| {
            DataFusionError::Execution("OneHotEncoder category size must be non-negative".into())
        })?;
        let drop_last = drop_last.value(parameter_row);
        let handle_invalid = match handle_invalid.value(parameter_row) {
            "error" => OneHotEncoderHandleInvalid::Error,
            "keep" => OneHotEncoderHandleInvalid::Keep,
            mode => {
                return Err(DataFusionError::Execution(format!(
                    "OneHotEncoder handleInvalid {mode:?} is not supported (error/keep only)"
                )));
            }
        };
        let model = OneHotEncoderModel::new(category_size, drop_last, handle_invalid)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;

        let mut sparse_rows = Vec::with_capacity(rows);
        for row in 0..rows {
            if input.is_null(row) {
                sparse_rows.push(None);
                continue;
            }
            let sparse = model
                .transform_nullable(Some(input.value(row)))
                .ok()
                .flatten()
                .and_then(|vector| match vector {
                    MlVector::Sparse(sparse) => Some(sparse),
                    MlVector::Dense(_) => None,
                });
            sparse_rows.push(sparse);
        }
        let output = sparse_vector_array(&sparse_rows, fields)?;
        if scalar_result {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn vector_udt_fields() -> datafusion::arrow::datatypes::Fields {
    vec![
        Field::new("type", DataType::Int8, false),
        Field::new("size", DataType::Int32, true),
        Field::new(
            "indices",
            DataType::List(Arc::new(Field::new("element", DataType::Int32, false))),
            true,
        ),
        Field::new(
            "values",
            DataType::List(Arc::new(Field::new("element", DataType::Float64, false))),
            true,
        ),
    ]
    .into()
}

fn vector_udt_type() -> DataType {
    DataType::Struct(vector_udt_fields())
}

fn empty_vector_array(fields: datafusion::arrow::datatypes::Fields) -> Result<ArrayRef> {
    let empty_indices = ListArray::new(
        Arc::new(Field::new("element", DataType::Int32, false)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32])),
        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
        None,
    );
    let empty_values = ListArray::new(
        Arc::new(Field::new("element", DataType::Float64, false)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0_i32])),
        Arc::new(Float64Array::from(Vec::<f64>::new())) as ArrayRef,
        None,
    );
    Ok(Arc::new(StructArray::try_new(
        fields,
        vec![
            Arc::new(Int8Array::from(Vec::<i8>::new())) as ArrayRef,
            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            Arc::new(empty_indices) as ArrayRef,
            Arc::new(empty_values) as ArrayRef,
        ],
        None,
    )?))
}

fn sparse_vector_array(
    sparse_rows: &[Option<SparseVector>],
    fields: datafusion::arrow::datatypes::Fields,
) -> Result<ArrayRef> {
    let rows = sparse_rows.len();
    let mut index_values = Vec::new();
    let mut index_offsets = Vec::with_capacity(rows + 1);
    let mut feature_values = Vec::new();
    let mut feature_offsets = Vec::with_capacity(rows + 1);
    let mut sizes = Vec::with_capacity(rows);
    let mut validity = Vec::with_capacity(rows);
    index_offsets.push(0_i32);
    feature_offsets.push(0_i32);
    for sparse in sparse_rows {
        if let Some(sparse) = sparse {
            sizes.push(Some(i32::try_from(sparse.size()).map_err(|_| {
                DataFusionError::Execution("OneHotEncoder vector size exceeds INT32".into())
            })?));
            index_values.extend(sparse.indices().iter().map(|index| *index as i32));
            feature_values.extend(sparse.values().iter().copied());
            validity.push(true);
        } else {
            sizes.push(None);
            validity.push(false);
        }
        index_offsets.push(i32::try_from(index_values.len()).map_err(|_| {
            DataFusionError::Execution("OneHotEncoder sparse index array exceeds INT32".into())
        })?);
        feature_offsets.push(i32::try_from(feature_values.len()).map_err(|_| {
            DataFusionError::Execution("OneHotEncoder sparse value array exceeds INT32".into())
        })?);
    }
    let indices = ListArray::new(
        Arc::new(Field::new("element", DataType::Int32, false)),
        OffsetBuffer::new(ScalarBuffer::from(index_offsets)),
        Arc::new(Int32Array::from(index_values)) as ArrayRef,
        None,
    );
    let values = ListArray::new(
        Arc::new(Field::new("element", DataType::Float64, false)),
        OffsetBuffer::new(ScalarBuffer::from(feature_offsets)),
        Arc::new(Float64Array::from(feature_values)) as ArrayRef,
        None,
    );
    let output = StructArray::try_new(
        fields,
        vec![
            Arc::new(Int8Array::from(vec![0_i8; rows])) as ArrayRef,
            Arc::new(Int32Array::from(sizes)) as ArrayRef,
            Arc::new(indices) as ArrayRef,
            Arc::new(values) as ArrayRef,
        ],
        Some(NullBuffer::new(BooleanBuffer::from(validity))),
    )?;
    Ok(Arc::new(output))
}
