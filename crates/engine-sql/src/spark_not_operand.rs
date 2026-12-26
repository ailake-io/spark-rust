//! `NOT x` of a STRING: Spark casts the operand to BOOLEAN when it runs
//! (`CAST_INVALID_INPUT` for `'7'`); DataFusion's planner refuses it. The SQL
//! rewrite plans `NOT spark_not_operand(x)`, which simplifies to `x` (or its
//! cast) before execution.

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::expr::Cast;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::sync::Arc;

pub(crate) const NAME: &str = "spark_not_operand";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct NotOperandFunction {
    signature: Signature,
}

impl NotOperandFunction {
    pub(crate) fn new() -> Self {
        Self { signature: Signature::user_defined(Volatility::Immutable) }
    }
}

fn is_text(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

impl ScalarUDFImpl for NotOperandFunction {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [t] if is_text(t) || matches!(t, DataType::Boolean | DataType::Null) => Ok(arg_types.to_vec()),
            // The planner's own refusal, which the SQL error translator words.
            [other] => plan_err!("Unary operator 'NOT' requires a boolean expression, got {other}"),
            _ => plan_err!("{NAME} expects one argument"),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.first().is_none_or(|field| field.is_nullable());
        Ok(Arc::new(Field::new(NAME, DataType::Boolean, nullable)))
    }

    fn simplify(&self, mut args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let Some(arg) = args.pop() else {
            return plan_err!("{NAME} expects one argument");
        };
        Ok(ExprSimplifyResult::Simplified(match info.get_data_type(&arg)? {
            DataType::Boolean => arg,
            _ => Expr::Cast(Cast::new(Box::new(arg), DataType::Boolean)),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return plan_err!("{NAME} expects one argument");
        };
        value.cast_to(&DataType::Boolean, None)
    }
}
