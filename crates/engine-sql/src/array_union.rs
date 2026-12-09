//! Spark-compatible schema wrapper for DataFusion's native array_union.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, internal_err};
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
            signature: Signature::arrays(
                2,
                Some(datafusion::common::utils::ListCoercion::FixedSizedListToList),
                Volatility::Immutable,
            ),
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

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        datafusion::functions_nested::set_ops::ArrayUnion::new().return_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [left, right] = args.arg_fields else {
            return internal_err!("array_union requires exactly two arguments");
        };
        let nullable = left.is_nullable()
            || right.is_nullable()
            || left.data_type() == &DataType::Null
            || right.data_type() == &DataType::Null;
        let mut field = datafusion::functions_nested::set_ops::ArrayUnion::new()
            .return_field_from_args(args)?
            .as_ref()
            .clone()
            .with_name(self.name())
            .with_nullable(nullable);

        // Spark's result can contain a NULL if either input array permits one.
        // Keep the provider's coerced element type and metadata.
        let output_type = match (left.data_type(), right.data_type(), field.data_type()) {
            (DataType::List(left_field), DataType::List(right_field), DataType::List(output)) => {
                DataType::List(Arc::new(
                    output
                        .as_ref()
                        .clone()
                        .with_nullable(left_field.is_nullable() || right_field.is_nullable()),
                ))
            }
            (
                DataType::LargeList(left_field),
                DataType::LargeList(right_field),
                DataType::LargeList(output),
            ) => DataType::LargeList(Arc::new(
                output
                    .as_ref()
                    .clone()
                    .with_nullable(left_field.is_nullable() || right_field.is_nullable()),
            )),
            (_, _, output_type) => output_type.clone(),
        };
        field = field.with_data_type(output_type);
        Ok(Arc::new(field))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions_nested::set_ops::ArrayUnion::new().invoke_with_args(args)
    }
}
