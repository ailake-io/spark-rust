//! Worker scalar expression for Spark ML `MaxAbsScalerModel`.

use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int8Array, Int32Array, ListArray, StructArray,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use engine_ml::{MaxAbsScaler, MlVector, SparseVector};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct MaxAbsScalerFunction {
    signature: Signature,
}

impl MaxAbsScalerFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MaxAbsScalerFunction {
    fn name(&self) -> &str {
        "spark_ml_max_abs_scaler"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_max_abs_scaler expects 2 arguments, got {}",
                argument_types.len()
            )));
        }
        Ok(vector_udt_type())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "spark_ml_max_abs_scaler expects 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        Ok(Arc::new(Field::new(self.name(), vector_udt_type(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(DataFusionError::Execution(format!(
                "spark_ml_max_abs_scaler expects 2 arguments, got {}",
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
            return Ok(ColumnarValue::Array(vector_array(&[], fields)?));
        }

        let vectors = args.args[0].to_array(rows)?;
        let maxima_json = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let maxima_json = maxima_json
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("MaxAbsScaler parameters were not UTF8".into())
            })?;
        let parameter_row = (0..rows)
            .find(|row| !maxima_json.is_null(*row))
            .ok_or_else(|| DataFusionError::Execution("MaxAbsScaler maxAbs is null".into()))?;
        let maxima: Vec<f64> =
            serde_json::from_str(maxima_json.value(parameter_row)).map_err(|error| {
                DataFusionError::Execution(format!("invalid MaxAbsScaler maxAbs: {error}"))
            })?;
        let scaler = MaxAbsScaler::new()
            .fit_from_max_abs(maxima)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;

        let mut scaled = Vec::with_capacity(rows);
        for row in 0..rows {
            let Some(vector) = decode_vector(&vectors, row)? else {
                return Err(DataFusionError::Execution(
                    "MaxAbsScaler input vector is null".into(),
                ));
            };
            let vector = scaler
                .transform(&vector)
                .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            scaled.push(Some(vector));
        }
        let output = vector_array(&scaled, fields)?;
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

pub(crate) fn vector_udt_fields() -> datafusion::arrow::datatypes::Fields {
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

pub(crate) fn vector_udt_type() -> DataType {
    DataType::Struct(vector_udt_fields())
}

pub(crate) fn decode_vector(array: &ArrayRef, row: usize) -> Result<Option<MlVector>> {
    if array.is_null(row) {
        return Ok(None);
    }
    let vector = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| DataFusionError::Execution("MaxAbsScaler input is not VectorUDT".into()))?;
    if vector.num_columns() < 4 {
        return Err(DataFusionError::Execution(
            "MaxAbsScaler input VectorUDT has fewer than four fields".into(),
        ));
    }
    let kind = vector
        .column(0)
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| DataFusionError::Execution("VectorUDT.type is not Int8".into()))?;
    if kind.is_null(row) {
        return Err(DataFusionError::Execution("VectorUDT.type is null".into()));
    }
    let values = list_f64(vector.column(3), row, "VectorUDT.values")?;
    match kind.value(row) {
        1 => Ok(Some(MlVector::Dense(values))),
        0 => {
            let size = vector
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| DataFusionError::Execution("VectorUDT.size is not Int32".into()))?;
            if size.is_null(row) || size.value(row) < 0 {
                return Err(DataFusionError::Execution(
                    "VectorUDT sparse size is null or negative".into(),
                ));
            }
            let indices = list_i32(vector.column(2), row, "VectorUDT.indices")?;
            let sparse = SparseVector::new(
                size.value(row) as usize,
                indices.into_iter().map(|index| index as usize).collect(),
                values,
            )
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
            Ok(Some(MlVector::Sparse(sparse)))
        }
        other => Err(DataFusionError::Execution(format!(
            "unknown VectorUDT type code {other}"
        ))),
    }
}

fn list_f64(array: &ArrayRef, row: usize, name: &str) -> Result<Vec<f64>> {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| DataFusionError::Execution(format!("{name} is not a list")))?;
    if list.is_null(row) {
        return Err(DataFusionError::Execution(format!("{name} is null")));
    }
    let values_array = list.value(row);
    let values = values_array
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| DataFusionError::Execution(format!("{name} elements are not Float64")))?;
    if values.null_count() > 0 {
        return Err(DataFusionError::Execution(format!(
            "{name} contains null elements"
        )));
    }
    Ok(values.values().to_vec())
}

fn list_i32(array: &ArrayRef, row: usize, name: &str) -> Result<Vec<i32>> {
    let list = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| DataFusionError::Execution(format!("{name} is not a list")))?;
    if list.is_null(row) {
        return Err(DataFusionError::Execution(format!("{name} is null")));
    }
    let values_array = list.value(row);
    let values = values_array
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| DataFusionError::Execution(format!("{name} elements are not Int32")))?;
    if values.null_count() > 0 {
        return Err(DataFusionError::Execution(format!(
            "{name} contains null elements"
        )));
    }
    Ok(values.values().to_vec())
}

pub(crate) fn vector_array(
    vectors: &[Option<MlVector>],
    fields: datafusion::arrow::datatypes::Fields,
) -> Result<ArrayRef> {
    let row_count = vectors.len();
    let mut types = Vec::with_capacity(row_count);
    let mut sizes = Vec::with_capacity(row_count);
    let mut indices_flat = Vec::new();
    let mut values_flat = Vec::new();
    let mut indices_offsets = Vec::with_capacity(row_count + 1);
    let mut values_offsets = Vec::with_capacity(row_count + 1);
    let mut indices_validity = Vec::with_capacity(row_count);
    let mut values_validity = Vec::with_capacity(row_count);
    let mut struct_validity = Vec::with_capacity(row_count);
    indices_offsets.push(0_i32);
    values_offsets.push(0_i32);

    for vector in vectors {
        match vector {
            None => {
                types.push(1_i8);
                sizes.push(None);
                indices_validity.push(false);
                values_validity.push(false);
                struct_validity.push(false);
            }
            Some(MlVector::Dense(values)) => {
                types.push(1_i8);
                sizes.push(None);
                values_flat.extend(values.iter().copied());
                indices_validity.push(false);
                values_validity.push(true);
                struct_validity.push(true);
            }
            Some(MlVector::Sparse(vector)) => {
                types.push(0_i8);
                sizes.push(Some(i32::try_from(vector.size()).map_err(|_| {
                    DataFusionError::Execution("MaxAbsScaler vector size exceeds INT32".into())
                })?));
                indices_flat.extend(vector.indices().iter().map(|index| *index as i32));
                values_flat.extend(vector.values().iter().copied());
                indices_validity.push(true);
                values_validity.push(true);
                struct_validity.push(true);
            }
        }
        indices_offsets.push(
            i32::try_from(indices_flat.len()).map_err(|_| {
                DataFusionError::Execution("MaxAbsScaler indices exceed INT32".into())
            })?,
        );
        values_offsets.push(
            i32::try_from(values_flat.len()).map_err(|_| {
                DataFusionError::Execution("MaxAbsScaler values exceed INT32".into())
            })?,
        );
    }

    let indices = ListArray::new(
        Arc::new(Field::new("element", DataType::Int32, false)),
        OffsetBuffer::new(ScalarBuffer::from(indices_offsets)),
        Arc::new(Int32Array::from(indices_flat)) as ArrayRef,
        Some(NullBuffer::new(BooleanBuffer::from(indices_validity))),
    );
    let values = ListArray::new(
        Arc::new(Field::new("element", DataType::Float64, false)),
        OffsetBuffer::new(ScalarBuffer::from(values_offsets)),
        Arc::new(Float64Array::from(values_flat)) as ArrayRef,
        Some(NullBuffer::new(BooleanBuffer::from(values_validity))),
    );
    Ok(Arc::new(StructArray::try_new(
        fields,
        vec![
            Arc::new(Int8Array::from(types)) as ArrayRef,
            Arc::new(Int32Array::from(sizes)) as ArrayRef,
            Arc::new(indices) as ArrayRef,
            Arc::new(values) as ArrayRef,
        ],
        Some(NullBuffer::new(BooleanBuffer::from(struct_validity))),
    )?))
}
