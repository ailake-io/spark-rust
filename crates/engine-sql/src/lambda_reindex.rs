//! DataFusion indexes a lambda's own parameters after the input columns
//! (`input ++ params`), but projection pushdown/collapse remaps only
//! `Column`s: when a merged input is wider than the one the lambda was
//! planned against, `x@1` ends up naming a real column and evaluation
//! fails (`transform(arr, x -> x + id)` over a view). This rule, run last,
//! re-derives every lambda variable's index from the operator's actual
//! input width.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, config::ConfigOptions};
use datafusion::physical_expr::expressions::{LambdaExpr, LambdaVariable};
use datafusion::physical_expr::{PhysicalExpr, projection::ProjectionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;

#[derive(Debug, Default)]
pub struct LambdaReindexRule;

/// `expr` with lambda variables re-indexed as `width + position in scope`.
fn reindex(
    expr: &Arc<dyn PhysicalExpr>,
    width: usize,
    scope: &[String],
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    if let Some(variable) = expr.downcast_ref::<LambdaVariable>() {
        let Some(position) = scope.iter().rposition(|n| n == variable.field().name()) else {
            return Ok(None);
        };
        let index = width + position;
        return Ok((index != variable.index()).then(|| {
            Arc::new(LambdaVariable::new(index, Arc::clone(variable.field())))
                as Arc<dyn PhysicalExpr>
        }));
    }
    if let Some(lambda) = expr.downcast_ref::<LambdaExpr>() {
        let mut inner = scope.to_vec();
        inner.extend(lambda.params().iter().cloned());
        return match reindex(lambda.body(), width, &inner)? {
            Some(body) => Ok(Some(Arc::new(LambdaExpr::try_new(
                lambda.params().to_vec(),
                body,
            )?))),
            None => Ok(None),
        };
    }
    let children = expr.children();
    let mut changed = false;
    let mut rebuilt = Vec::with_capacity(children.len());
    for child in children {
        match reindex(child, width, scope)? {
            Some(new) => {
                changed = true;
                rebuilt.push(new);
            }
            None => rebuilt.push(Arc::clone(child)),
        }
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(Arc::clone(expr).with_new_children(rebuilt)?))
}

impl PhysicalOptimizerRule for LambdaReindexRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
                let width = projection.input().schema().fields().len();
                let mut changed = false;
                let mut exprs = Vec::with_capacity(projection.expr().len());
                for item in projection.expr() {
                    let expr = match reindex(&item.expr, width, &[])? {
                        Some(new) => {
                            changed = true;
                            new
                        }
                        None => Arc::clone(&item.expr),
                    };
                    exprs.push(ProjectionExpr::new(expr, item.alias.clone()));
                }
                if changed {
                    let rebuilt = ProjectionExec::try_new(exprs, Arc::clone(projection.input()))?;
                    return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
                }
            } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
                let width = filter.input().schema().fields().len();
                if let Some(predicate) = reindex(filter.predicate(), width, &[])? {
                    #[allow(deprecated)]
                    let rebuilt = FilterExec::try_new(predicate, Arc::clone(filter.input()))?
                        .with_projection(filter.projection().as_ref().map(|p| p.to_vec()))?;
                    return Ok(Transformed::yes(Arc::new(rebuilt) as Arc<dyn ExecutionPlan>));
                }
            }
            Ok(Transformed::no(plan))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "spark_lambda_reindex"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;

    #[tokio::test]
    async fn lambda_capturing_a_column_of_a_wider_input() {
        let session = crate::NativeSession::new();
        let batches = session
            .sql(
                "SELECT transform(array(1, 2), x -> x + id) AS r \
                 FROM (SELECT * FROM VALUES ('a', 1), ('b', 2) AS t(g, id)) ORDER BY id",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let text = pretty_format_batches(&batches).unwrap().to_string();
        assert!(text.contains("[2, 3]") && text.contains("[3, 4]"), "{text}");
    }
}
