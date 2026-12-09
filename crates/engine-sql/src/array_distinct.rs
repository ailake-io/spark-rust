//! Spark-compatible schema wrapper for DataFusion's native array_distinct.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{internal_err, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayDistinctFunction {
    signature: Signature,
}

impl ArrayDistinctFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::array(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayDistinctFunction {
    fn name(&self) -> &str {
        "array_distinct"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        if argument_types.len() != 1 {
            return internal_err!("array_distinct requires exactly one argument");
        }
        datafusion::functions_nested::set_ops::ArrayDistinct::new().return_type(argument_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [input] = args.arg_fields else {
            return internal_err!("array_distinct requires exactly one argument");
        };
        Ok(Arc::new(
            input
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_nullable(input.is_nullable() || input.data_type() == &DataType::Null),
        ))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        datafusion::functions_nested::set_ops::ArrayDistinct::new().invoke_with_args(args)
    }
}
