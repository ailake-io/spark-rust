//! Spark-compatible schema wrapper for DataFusion's native array_except.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::utils::ListCoercion;
use datafusion::common::{Result, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayExceptFunction {
    signature: Signature,
}

impl ArrayExceptFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::arrays(
                2,
                Some(ListCoercion::FixedSizedListToList),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ArrayExceptFunction {
    fn name(&self) -> &str {
        "array_except"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        datafusion::functions_nested::except::ArrayExcept::new().return_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [left, right] = args.arg_fields else {
            return internal_err!("array_except requires exactly two arguments");
        };
        let nullable = left.is_nullable()
            || right.is_nullable()
            || left.data_type() == &DataType::Null
            || right.data_type() == &DataType::Null;
        let field = datafusion::functions_nested::except::ArrayExcept::new()
            .return_field_from_args(args)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(nullable)))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions_nested::except::ArrayExcept::new().invoke_with_args(args)
    }
}
