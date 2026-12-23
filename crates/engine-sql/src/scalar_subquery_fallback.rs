//! Correlated scalar subqueries DataFusion cannot decorrelate (non-equi
//! correlation such as `(SELECT max(w) FROM u WHERE u.id <= t.id)`) are left
//! as `ScalarSubquery`, which has no physical plan. Spark evaluates them; here
//! the aggregate subquery becomes, per outer row (numbered with
//! `row_number`), a LEFT JOIN on the correlation predicate followed by the
//! same aggregate grouped by the outer row.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, Result};
use datafusion::functions_aggregate::count::count;
use datafusion::functions_window::row_number::row_number;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Aggregate, Expr, Filter, JoinType, LogicalPlan, LogicalPlanBuilder, Projection, Subquery, col,
    lit,
};
use datafusion::optimizer::AnalyzerRule;

const ROW_ID: &str = "__sq_rid";
const MATCHED: &str = "__sq_m";

#[derive(Debug, Default)]
pub(crate) struct ScalarSubqueryFallbackRule;

impl AnalyzerRule for ScalarSubqueryFallbackRule {
    fn name(&self) -> &str {
        "spark_scalar_subquery_fallback"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        // One subquery per pass: repeat on the node until none is left.
        plan.transform_down(|mut node| {
            let mut changed = false;
            loop {
                let step = rewrite(node)?;
                node = step.data;
                if !step.transformed {
                    break;
                }
                changed = true;
            }
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })
        .map(|t| t.data)
    }
}

fn rewrite(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    {
        let (exprs, input) = match &plan {
            LogicalPlan::Projection(p) => (p.expr.clone(), Arc::clone(&p.input)),
            LogicalPlan::Filter(f) => (vec![f.predicate.clone()], Arc::clone(&f.input)),
            _ => return Ok(Transformed::no(plan)),
        };
        let Some(subquery) = exprs.iter().find_map(correlated_scalar) else {
            return Ok(Transformed::no(plan));
        };
        let value_name = format!(
            "__sq_v{}",
            input
                .schema()
                .fields()
                .iter()
                .filter(|f| f.name().starts_with("__sq_v"))
                .count()
        );
        let Some(joined) = per_row_aggregate(&input, &subquery, &value_name)? else {
            return Ok(Transformed::no(plan));
        };
        // Swap the subquery for its per-row value.
        let replace = |expr: Expr| {
            expr.transform_up(|e| match &e {
                Expr::ScalarSubquery(s) if *s == subquery => {
                    Ok(Transformed::yes(col(value_name.as_str())))
                }
                _ => Ok(Transformed::no(e)),
            })
            .map(|t| t.data)
        };
        let keep = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let rewritten = match plan {
            LogicalPlan::Projection(p) => {
                let exprs = p
                    .expr
                    .into_iter()
                    .map(|e| {
                        let name = e.schema_name().to_string();
                        let fixed = replace(e.clone())?;
                        Ok(if fixed == e { e } else { fixed.alias(name) })
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(joined))?)
            }
            LogicalPlan::Filter(f) => {
                let filtered = Filter::try_new(replace(f.predicate)?, Arc::new(joined))?;
                LogicalPlanBuilder::from(LogicalPlan::Filter(filtered))
                    .project(keep)?
                    .build()?
            }
            _ => unreachable!(),
        };
        Ok(Transformed::yes(rewritten))
    }
}

fn correlated_scalar(expr: &Expr) -> Option<Subquery> {
    let mut found = None;
    let _ = expr.apply(|e| {
        if let Expr::ScalarSubquery(s) = e {
            if !s.outer_ref_columns.is_empty() && found.is_none() {
                found = Some(s.clone());
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    found
}

/// `input` plus `__sq_v`, the subquery's value for each input row; None when
/// the subquery is not `[Projection] -> Aggregate(no keys) -> Filter(corr) -> R`.
fn per_row_aggregate(
    input: &Arc<LogicalPlan>,
    subquery: &Subquery,
    value_name: &str,
) -> Result<Option<LogicalPlan>> {
    let mut plan = subquery.subquery.as_ref();
    let mut top: Option<&Projection> = None;
    if let LogicalPlan::Projection(p) = plan {
        top = Some(p);
        plan = p.input.as_ref();
    }
    let LogicalPlan::Aggregate(Aggregate {
        group_expr,
        aggr_expr,
        input: agg_input,
        ..
    }) = plan
    else {
        return Ok(None);
    };
    if !group_expr.is_empty() {
        return Ok(None);
    }
    // Column-only projections / aliases the optimizer put above the filter.
    let mut below = agg_input.as_ref();
    loop {
        match below {
            LogicalPlan::Projection(p)
                if p.expr
                    .iter()
                    .all(|e| matches!(e.clone().unalias(), Expr::Column(_))) =>
            {
                below = p.input.as_ref()
            }
            _ => break,
        }
    }
    let LogicalPlan::Filter(Filter {
        predicate,
        input: inner,
        ..
    }) = below
    else {
        return Ok(None);
    };
    let original_predicate = predicate.clone();
    let predicate = predicate
        .clone()
        .transform_up(|e| match e {
            Expr::OuterReferenceColumn(_, c) => Ok(Transformed::yes(Expr::Column(c))),
            other => Ok(Transformed::no(other)),
        })?
        .data;
    if predicate.contains_outer() {
        return Ok(None);
    }
    // Equality-only correlation is DataFusion's own decorrelation.
    let non_equi = datafusion::logical_expr::utils::split_conjunction(&original_predicate)
        .into_iter()
        .any(|c| {
            c.contains_outer()
                && !matches!(
                    c,
                    Expr::BinaryExpr(b) if b.op == datafusion::logical_expr::Operator::Eq
                )
        });
    if !non_equi {
        return Ok(None);
    }

    let outer_columns = input.schema().columns();
    let numbered = LogicalPlanBuilder::from(input.as_ref().clone())
        .window(vec![row_number().alias(ROW_ID)])?
        .build()?;
    let mut inner_exprs = inner
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    inner_exprs.push(lit(true).alias(MATCHED));
    let marked = LogicalPlanBuilder::from(inner.as_ref().clone())
        .project(inner_exprs)?
        .build()?;
    // An unmatched outer row joins one all-NULL inner row: count must ignore it.
    let aggregates = aggr_expr
        .iter()
        .map(|agg| {
            let name = agg.schema_name().to_string();
            let fixed = agg
                .clone()
                .transform_up(|e| match &e {
                    Expr::AggregateFunction(AggregateFunction { func, params })
                        if func.name() == "count"
                            // `count(1)`, also as `CAST(1 AS INT)`.
                            && params.args.iter().all(|a| a.column_refs().is_empty()) =>
                    {
                        Ok(Transformed::yes(count(col(MATCHED))))
                    }
                    _ => Ok(Transformed::no(e)),
                })?
                .data;
            Ok(fixed.alias(name))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut keys = outer_columns
        .iter()
        .cloned()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    keys.push(Expr::Column(Column::from_name(ROW_ID)));
    let grouped = LogicalPlanBuilder::from(numbered)
        .join_on(marked, JoinType::Left, vec![predicate])?
        .aggregate(keys, aggregates)?
        .build()?;
    let value = match top {
        Some(p) if p.expr.len() == 1 => p.expr[0].clone().unalias(),
        None if aggr_expr.len() == 1 => col(aggr_expr[0].schema_name().to_string()),
        _ => return Ok(None),
    };
    let mut output = outer_columns
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    output.push(value.alias(value_name));
    Ok(Some(
        LogicalPlanBuilder::from(grouped).project(output)?.build()?,
    ))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::pretty::pretty_format_batches;

    #[tokio::test]
    async fn non_equi_correlated_scalar_subquery() {
        let session = crate::NativeSession::new();
        let batches = session
            .sql(
                "SELECT id, (SELECT sum(w) FROM VALUES (1, 5), (3, 7), (3, 9) AS u(uid, w) \
                 WHERE uid <= t.id) AS m, \
                 (SELECT count(*) FROM VALUES (1, 5), (3, 7) AS u(uid, w) WHERE uid > t.id) AS c \
                 FROM VALUES (0), (1), (3) AS t(id) ORDER BY id",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let text = pretty_format_batches(&batches).unwrap().to_string();
        let rows: Vec<_> = text
            .lines()
            .filter(|l| l.starts_with("| "))
            .skip(1)
            .collect();
        assert_eq!(
            rows,
            ["| 0  |    | 2 |", "| 1  | 5  | 1 |", "| 3  | 21 | 0 |"],
            "{text}"
        );
    }
}
