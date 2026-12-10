//! Spark-compatible schema wrapper for DataFusion's native array_union.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayUnionFunction {
    signature: Signature,
}

impl ArrayUnionFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayUnionFunction {
    fn name(&self) -> &str {
        "array_union"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, argument_types: &[DataType]) -> Result<Vec<DataType>> {
        let output_type = spark_array_union_type(argument_types)?;
        Ok(vec![output_type.clone(), output_type])
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        spark_array_union_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [left, right] = args.arg_fields else {
            return Err(DataFusionError::Internal(
                "array_union requires exactly two arguments".into(),
            ));
        };
        let nullable = left.is_nullable()
            || right.is_nullable()
            || left.data_type() == &DataType::Null
            || right.data_type() == &DataType::Null;
        Ok(Arc::new(Field::new(
            self.name(),
            spark_array_union_type(&[left.data_type().clone(), right.data_type().clone()])?,
            nullable,
        )))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions_nested::set_ops::ArrayUnion::new().invoke_with_args(args)
    }
}

fn spark_array_union_type(argument_types: &[DataType]) -> Result<DataType> {
    let [left, right] = argument_types else {
        return Err(DataFusionError::Plan(format!(
            "array_union requires exactly two arguments, got {}",
            argument_types.len()
        )));
    };
    let left_element = array_element_type(left)?;
    let right_element = array_element_type(right)?;
    let element_type =
        spark_common_element_type(&left_element, &right_element).ok_or_else(|| {
            datafusion::common::DataFusionError::Plan(format!(
                "array_union has incompatible element types {left_element} and {right_element}"
            ))
        })?;
    let contains_null = array_element_nullable(left) || array_element_nullable(right);
    let field = Arc::new(Field::new_list_field(element_type, contains_null));
    if matches!(left, DataType::LargeList(_)) || matches!(right, DataType::LargeList(_)) {
        Ok(DataType::LargeList(field))
    } else {
        Ok(DataType::List(field))
    }
}

fn array_element_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Ok(field.data_type().clone())
        }
        DataType::Null => Ok(DataType::Null),
        other => Err(datafusion::common::DataFusionError::Plan(format!(
            "array_union expects ARRAY arguments, got {other}"
        ))),
    }
}

fn array_element_nullable(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            field.is_nullable()
        }
        DataType::Null => true,
        _ => false,
    }
}

fn spark_common_element_type(left: &DataType, right: &DataType) -> Option<DataType> {
    let left_decimal = is_decimal_type(left);
    let right_decimal = is_decimal_type(right);
    let left_float = matches!(
        left,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    );
    let right_float = matches!(
        right,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    );
    if (left_decimal && right_float) || (right_decimal && left_float) {
        // Spark widens DECIMAL mixed with FLOAT/DOUBLE to DOUBLE for complex
        // type merging; DataFusion's generic union resolver retains DECIMAL.
        Some(DataType::Float64)
    } else {
        datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[
            left.clone(),
            right.clone(),
        ])
    }
}

fn is_decimal_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}
