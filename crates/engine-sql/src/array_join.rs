//! Spark-compatible adapter for DataFusion's native array-to-string provider.

use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::functions_nested::string::ArrayToString;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct ArrayJoinFunction {
    signature: Signature,
}

impl ArrayJoinFunction {
    pub(crate) fn new() -> Self {
        Self {
            signature: ArrayToString::new().signature().clone(),
        }
    }
}

impl ScalarUDFImpl for ArrayJoinFunction {
    fn name(&self) -> &str {
        "array_join"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        ArrayToString::new().coerce_types(arg_types)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        ArrayToString::new().return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let nullable = args.arg_fields.iter().any(|field| field.is_nullable())
            || args
                .scalar_arguments
                .iter()
                .flatten()
                .any(|value| value.is_null());
        let field = ArrayToString::new().return_field_from_args(args)?;
        Ok(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_nullable(nullable),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let has_replacement = match args.args.as_slice() {
            [_, _] => false,
            [_, _, _] => true,
            _ => {
                return Err(DataFusionError::Execution(
                    "array_join requires two or three arguments".into(),
                ));
            }
        };
        let scalar = args
            .args
            .iter()
            .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
        let rows = if scalar {
            args.number_rows.max(1)
        } else {
            args.number_rows
        };
        let joined = ArrayToString::new().invoke_with_args(args.clone())?;

        // DataFusion treats an omitted null_string and an explicit NULL
        // null_string identically. Catalyst skips NULL array members only for
        // the omitted argument; an explicitly NULL replacement nulls the row.
        if !has_replacement {
            return Ok(joined);
        }
        let replacement = args.args[2].clone().into_array(rows)?;
        let joined = joined.into_array(rows)?;
        let joined = joined
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("array_join provider returned a non-STRING array".into())
            })?;
        let output = StringArray::from_iter((0..rows).map(|row| {
            if replacement.is_null(row) || joined.is_null(row) {
                None
            } else {
                Some(joined.value(row))
            }
        }));
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&output, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(Arc::new(output)))
        }
    }
}
