//! Spark-compatible rewrites for multi-expression COUNT(DISTINCT ...).

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::Result;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::logical_plan::LogicalPlan;
use datafusion::logical_expr::{Expr, ScalarUDF};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkCountDistinctRule;

impl AnalyzerRule for SparkCountDistinctRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let LogicalPlan::Aggregate(mut aggregate) = plan else {
                    return Ok(Transformed::no(plan));
                };
                let mut changed = false;
                let original_expressions = std::mem::take(&mut aggregate.aggr_expr);
                let mut expressions = Vec::with_capacity(original_expressions.len());
                for expression in original_expressions {
                    let preserve_name = if matches!(&expression, Expr::Alias(_)) {
                        None
                    } else {
                        Some(expression.schema_name().to_string())
                    };
                    let rewritten = expression.transform_up(rewrite_count_distinct)?;
                    changed |= rewritten.transformed;
                    let expression = if rewritten.transformed {
                        if let Some(name) = preserve_name {
                            rewritten.data.alias(name)
                        } else {
                            rewritten.data
                        }
                    } else {
                        rewritten.data
                    };
                    expressions.push(expression);
                }
                if !changed {
                    aggregate.aggr_expr = expressions;
                    return Ok(Transformed::no(LogicalPlan::Aggregate(aggregate)));
                }
                aggregate.aggr_expr = expressions;
                Ok(Transformed::yes(LogicalPlan::Aggregate(aggregate)))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_multi_column_count_distinct"
    }
}

fn rewrite_count_distinct(expression: Expr) -> Result<Transformed<Expr>> {
    let Expr::AggregateFunction(function) = expression else {
        return Ok(Transformed::no(expression));
    };
    if function.func.name() != "count"
        || !function.params.distinct
        || function.params.args.len() < 2
    {
        return Ok(Transformed::no(Expr::AggregateFunction(function)));
    }

    let arguments = function.params.args;
    let struct_udf =
        ScalarUDF::new_from_impl(datafusion::functions::core::r#struct::StructFunc::new());
    let tuple = struct_udf.call(arguments.clone());
    let all_non_null = arguments
        .into_iter()
        .map(Expr::is_not_null)
        .reduce(Expr::and)
        .expect("multi-expression count has at least two arguments");
    let filter = match function.params.filter {
        Some(filter) => Some(Box::new((*filter).and(all_non_null))),
        None => Some(Box::new(all_non_null)),
    };

    let rewritten = AggregateFunction::new_udf(
        function.func,
        vec![tuple],
        true,
        filter,
        function.params.order_by,
        function.params.null_treatment,
    );
    Ok(Transformed::yes(Expr::AggregateFunction(rewritten)))
}
