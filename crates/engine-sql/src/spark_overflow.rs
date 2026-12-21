//! ANSI integer arithmetic: Spark raises ARITHMETIC_OVERFLOW where
//! DataFusion's `+ - *` wrap around. Under `spark.sql.ansi.enabled`, INT and
//! BIGINT `+ - *` become checked functions.

use std::sync::Arc;

use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkOverflowRule;

fn result_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Int64, DataType::Int64 | DataType::Int32 | DataType::Int16 | DataType::Int8)
        | (DataType::Int32 | DataType::Int16 | DataType::Int8, DataType::Int64) => {
            Some(DataType::Int64)
        }
        (DataType::Int32, DataType::Int32 | DataType::Int16 | DataType::Int8)
        | (DataType::Int16 | DataType::Int8, DataType::Int32) => Some(DataType::Int32),
        _ => None,
    }
}

impl AnalyzerRule for SparkOverflowRule {
    fn name(&self) -> &str {
        "spark_ansi_integer_overflow"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        if !config.execution.enable_ansi_mode {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|expr| {
                    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = &expr else {
                        return Ok(Transformed::no(expr));
                    };
                    let op = match op {
                        Operator::Plus => CheckedOp::Add,
                        Operator::Minus => CheckedOp::Subtract,
                        Operator::Multiply => CheckedOp::Multiply,
                        _ => return Ok(Transformed::no(expr)),
                    };
                    let (Ok(left_type), Ok(right_type)) =
                        (left.get_type(&schema), right.get_type(&schema))
                    else {
                        return Ok(Transformed::no(expr));
                    };
                    let Some(target) = result_type(&left_type, &right_type) else {
                        return Ok(Transformed::no(expr));
                    };
                    let args = vec![
                        left.as_ref().clone().cast_to(&target, &schema)?,
                        right.as_ref().clone().cast_to(&target, &schema)?,
                    ];
                    Ok(Transformed::yes(Expr::ScalarFunction(
                        ScalarFunction::new_udf(
                            Arc::new(ScalarUDF::new_from_impl(CheckedArithmetic::new(op))),
                            args,
                        ),
                    )))
                })?;
                Ok(rewritten.update_data(|expr| name.restore(expr)))
            })
        })
        .map(|transformed| transformed.data)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CheckedOp {
    Add,
    Subtract,
    Multiply,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CheckedArithmetic {
    op: CheckedOp,
    signature: Signature,
}

impl CheckedArithmetic {
    pub(crate) fn new(op: CheckedOp) -> Self {
        Self {
            op,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(Self::new(match name {
            "spark_checked_add" => CheckedOp::Add,
            "spark_checked_subtract" => CheckedOp::Subtract,
            "spark_checked_multiply" => CheckedOp::Multiply,
            _ => return None,
        }))
    }
}

impl ScalarUDFImpl for CheckedArithmetic {
    fn name(&self) -> &str {
        match self.op {
            CheckedOp::Add => "spark_checked_add",
            CheckedOp::Subtract => "spark_checked_subtract",
            CheckedOp::Multiply => "spark_checked_multiply",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|value| matches!(value, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let left = args.args[0].to_array(rows)?;
        let right = args.args[1].to_array(rows)?;
        let result = match self.op {
            CheckedOp::Add => numeric::add(&left, &right),
            CheckedOp::Subtract => numeric::sub(&left, &right),
            CheckedOp::Multiply => numeric::mul(&left, &right),
        };
        let try_name = match self.op {
            CheckedOp::Add => "try_add",
            CheckedOp::Subtract => "try_subtract",
            CheckedOp::Multiply => "try_multiply",
        };
        let result = result.map_err(|_| {
            let width = if left.data_type() == &DataType::Int64 {
                "long"
            } else {
                "integer"
            };
            DataFusionError::Execution(format!(
                "[ARITHMETIC_OVERFLOW] {width} overflow. Use '{try_name}' to tolerate overflow \
                 and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \
                 \"false\" to bypass this error. SQLSTATE: 22003"
            ))
        })?;
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion::common::ScalarValue::try_from_array(&result, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}
