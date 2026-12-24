//! Spark-compatible schema wrapper for DataFusion's native array_except.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::utils::ListCoercion;
use datafusion::common::{Result, internal_err};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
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

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let except = datafusion::functions_nested::except::ArrayExcept::new();
        // The kernel wants both lists of one type; Spark's take lists whose
        // (nested) nullability differs. Compare over the common type, then
        // return the declared one: every result element is a left element.
        let common = match args.arg_fields.as_slice() {
            [left, right] if left.data_type() != right.data_type() => {
                comparison_coercion(left.data_type(), right.data_type())
            }
            _ => None,
        };
        let Some(common) = common else {
            return except.invoke_with_args(args);
        };
        let return_type = args.return_field.data_type().clone();
        for arg in &mut args.args {
            *arg = arg.cast_to(&common, None)?;
        }
        except.invoke_with_args(args)?.cast_to(&return_type, None)
    }
}
