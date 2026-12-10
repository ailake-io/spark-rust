//! Validate Spark's foldable `roundOff` argument for `months_between`.

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkMonthsBetweenRule;

impl AnalyzerRule for SparkMonthsBetweenRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        plan.map_expressions(|expression| {
            expression.transform_up(|expression| {
                if let Expr::ScalarFunction(function) = &expression {
                    if function.func.name().eq_ignore_ascii_case("months_between")
                        && function.args.len() == 3
                        && !is_foldable(&function.args[2])
                    {
                        return Err(datafusion::common::DataFusionError::Plan(
                            "months_between roundOff must be a foldable boolean expression".into(),
                        ));
                    }
                }
                Ok(Transformed::no(expression))
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_months_between_foldable_round_off"
    }
}

fn is_foldable(expression: &Expr) -> bool {
    !expression.is_volatile()
        && expression
            .exists(|node| {
                Ok(matches!(
                    node,
                    Expr::Column(_) | Expr::ScalarVariable(_, _) | Expr::OuterReferenceColumn(_, _)
                ))
            })
            .map(|contains_column| !contains_column)
            .unwrap_or(false)
}
