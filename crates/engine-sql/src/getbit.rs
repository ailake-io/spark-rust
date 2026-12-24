//! Native Spark SQL `getbit` (alias of `bit_get`) implementation.

use datafusion::arrow::array::{Array, ArrayRef, Int8Array, Int32Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct GetBitFunction {
    signature: Signature,
}

impl GetBitFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for GetBitFunction {
    fn name(&self) -> &str {
        "getbit"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        let [value_type, position_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "getbit requires exactly 2 arguments, got {}",
                argument_types.len()
            )));
        };
        self.return_type(argument_types)?;
        // Keep the source position type through planning. Spark 4.3's ANSI
        // coercion rejects fractional-to-integral casts, while legacy mode
        // allows numeric positions and truncates them to INT at evaluation.
        Ok(vec![value_type.clone(), position_type.clone()])
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        let [value_type, position_type] = argument_types else {
            return Err(DataFusionError::Plan(format!(
                "getbit requires exactly 2 arguments, got {}",
                argument_types.len()
            )));
        };
        if !matches!(
            value_type,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Null
        ) {
            return Err(DataFusionError::Plan(format!(
                "getbit expects an integral value, got {value_type}"
            )));
        }
        if !is_numeric_position_type(position_type) {
            return Err(DataFusionError::Plan(format!(
                "getbit expects a numeric position coercible to INT, got {position_type}"
            )));
        }
        Ok(DataType::Int8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "getbit requires exactly 2 arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            "getbit",
            self.return_type(&types)?,
            args.arg_fields.iter().any(|field| field.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value, position] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "getbit requires exactly 2 arguments, got {}",
                args.args.len()
            )));
        };
        let input_types = [value.data_type(), position.data_type()];
        self.return_type(&input_types)?;
        if args.config_options.execution.enable_ansi_mode
            && !is_integral_position_type(&input_types[1])
        {
            return Err(DataFusionError::Execution(format!(
                "getbit expects an integral position in ANSI mode, got {}",
                input_types[1]
            )));
        }
        let bit_width = match input_types[0] {
            DataType::Int8 => 8,
            DataType::Int16 => 16,
            DataType::Int32 | DataType::Null => 32,
            DataType::Int64 => 64,
            _ => unreachable!("return_type validates getbit input type"),
        };
        let scalar_result = matches!(value, ColumnarValue::Scalar(_))
            && matches!(position, ColumnarValue::Scalar(_));
        let rows = if scalar_result {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let value_array = value.clone().into_array(rows)?;
        let position_array = position.clone().into_array(rows)?;

        // Preserve the original width for range checking, then use sign-
        // extended i64 values for the actual indexed shift.
        let values = cast(&value_array, &DataType::Int64)?;
        let positions = cast(&position_array, &DataType::Int32)?;
        let values = values
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Internal("getbit value cast was not BIGINT".into()))?;
        let positions = positions
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| DataFusionError::Internal("getbit position cast was not INT".into()))?;

        let mut output = Vec::with_capacity(rows);
        for row in 0..rows {
            if values.is_null(row) || positions.is_null(row) {
                output.push(None);
                continue;
            }
            let bit = positions.value(row);
            if bit < 0 || bit >= bit_width {
                return Err(DataFusionError::Execution(format!(
                    "[INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE] The value of parameter(s) `pos` in `getbit` is invalid: expects an integer value in [0, {bit_width}), but got {bit}. SQLSTATE: 22023"
                )));
            }
            output.push(Some(((values.value(row) >> bit) & 1) as i8));
        }

        let result: ArrayRef = Arc::new(Int8Array::from(output));
        if scalar_result {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn is_integral_position_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Null
    )
}

fn is_numeric_position_type(data_type: &DataType) -> bool {
    is_integral_position_type(data_type)
        || matches!(
            data_type,
            DataType::Float32
                | DataType::Float64
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        )
}
