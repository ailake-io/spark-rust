//! Spark-compatible NULL propagation for the date overload of `trunc`
//! (NULL or unsupported format: NULL).
//!
//! DataFusion's Spark `trunc` provider requires its format argument to be a
//! non-null scalar during simplification. Spark treats a NULL format as a NULL
//! result, so normalize that date overload before the optimizer evaluates it.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, expr_fn::cast};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct TruncNullFormatRule;

impl AnalyzerRule for TruncNullFormatRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let inputs = plan.inputs();
                let input_schema = if inputs.len() == 1 {
                    inputs[0].schema().clone()
                } else {
                    plan.schema().clone()
                };
                plan.map_expressions(|expression| {
                    expression.transform_up(|expression| {
                        let Expr::ScalarFunction(function) = expression else {
                            return Ok(Transformed::no(expression));
                        };
                        if !function.name().eq_ignore_ascii_case("trunc")
                            || function.args.len() != 2
                        {
                            return Ok(Transformed::no(Expr::ScalarFunction(function)));
                        }
                        // Spark's `trunc(date, fmt)` is NULL for a format
                        // finer than a week (`day`, `hour`) or unknown.
                        let date_level = |format: &str| {
                            matches!(
                                format.to_ascii_uppercase().as_str(),
                                "WEEK" | "MON" | "MONTH" | "MM" | "QUARTER" | "YEAR" | "YYYY" | "YY"
                            )
                        };
                        let is_null_format = is_null_literal(&function.args[1])
                            || matches!(&function.args[1], Expr::Literal(value, _)
                                if value.try_as_str().flatten().is_some_and(|format| !date_level(format)));
                        if !is_null_format {
                            return Ok(Transformed::no(Expr::ScalarFunction(function)));
                        }
                        let input_type = function.args[0].get_type(&input_schema)?;
                        if !matches!(input_type, DataType::Date32 | DataType::Date64) {
                            return Ok(Transformed::no(Expr::ScalarFunction(function)));
                        }
                        let null = cast(Expr::Literal(ScalarValue::Null, None), input_type);
                        Ok(Transformed::yes(null))
                    })
                })
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_trunc_null_date_format"
    }
}

fn is_null_literal(expression: &Expr) -> bool {
    match expression {
        Expr::Literal(value, _) => value.is_null(),
        Expr::Cast(cast) => is_null_literal(&cast.expr),
        Expr::TryCast(cast) => is_null_literal(&cast.expr),
        _ => false,
    }
}
