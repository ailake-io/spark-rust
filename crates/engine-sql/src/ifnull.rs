//! Spark-compatible native `ifnull` UDF, kept distinct from variadic `coalesce`.

use datafusion::arrow::array::{Array, BooleanArray, Datum};
use datafusion::arrow::compute::kernels::zip::zip;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct IfNullFunction {
    signature: Signature,
}

impl IfNullFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    fn common_type(types: &[DataType]) -> Result<DataType> {
        if types.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "ifnull requires exactly two arguments, got {}",
                types.len()
            )));
        }
        if types.iter().all(|data_type| data_type == &DataType::Null) {
            return Ok(DataType::Null);
        }
        datafusion::logical_expr::type_coercion::binary::type_union_resolution(types).ok_or_else(
            || {
                DataFusionError::Plan(format!(
                    "ifnull arguments have no common type: {} and {}",
                    types[0], types[1]
                ))
            },
        )
    }
}

impl ScalarUDFImpl for IfNullFunction {
    fn name(&self) -> &str {
        "ifnull"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let common = Self::common_type(arg_types)?;
        Ok(vec![common.clone(), common])
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Self::common_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "ifnull requires exactly two arguments, got {}",
                args.arg_fields.len()
            )));
        }
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let nullable = args.arg_fields.iter().all(|field| field.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            Self::common_type(&types)?,
            nullable,
        )))
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        if args.len() == 2 {
            Some((vec![&args[0]], vec![&args[1]]))
        } else {
            None
        }
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [first, second] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "ifnull requires exactly two arguments, got {}",
                args.args.len()
            )));
        };
        let output_type = Self::common_type(&[first.data_type(), second.data_type()])?;

        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        // Connect expressions can reach the UDF without DataFusion having
        // materialized the casts requested by `coerce_types`. Apply the
        // Catalyst common type here as well so runtime values and the declared
        // result schema agree for cases such as INT + DOUBLE.
        let first = first.cast_to(&output_type, None)?.into_array(rows)?;
        let second = second.cast_to(&output_type, None)?.into_array(rows)?;
        let mask = BooleanArray::from((0..rows).map(|row| first.is_valid(row)).collect::<Vec<_>>());
        let first_array: &dyn Array = first.as_ref();
        let second_array: &dyn Array = second.as_ref();
        let first_datum: &dyn Datum = &first_array;
        let second_datum: &dyn Datum = &second_array;
        let output = zip(&mask, first_datum, second_datum)?;
        if output.data_type() != &output_type {
            return Err(DataFusionError::Internal(format!(
                "ifnull provider returned {}, expected {output_type}",
                output.data_type()
            )));
        }
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
