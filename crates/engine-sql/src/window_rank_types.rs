//! Spark-compatible output types for ranking window functions.
//!
//! DataFusion computes ranking windows as unsigned 64-bit values, while Spark
//! exposes `row_number`, `rank`, and `dense_rank` as INT. Keep the Window node
//! and its schema unchanged, then cast references to those results in the
//! projection above it. This preserves DataFusion's optimizer invariants and
//! presents Spark's output schema at the query boundary.

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan, expr_fn::cast};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkWindowRankTypesRule;

impl AnalyzerRule for SparkWindowRankTypesRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        Ok(plan
            .transform_down_with_subqueries(|plan| {
                let spark_int_columns = spark_int_rank_columns(&plan);
                let is_projection = matches!(&plan, LogicalPlan::Projection(_));
                if spark_int_columns.is_empty() && !is_projection {
                    return Ok(Transformed::no(plan));
                }

                plan.map_expressions(|expression| {
                    expression.transform_up(|expression| match expression {
                        // Keep user casts and a previous analyzer pass intact.
                        // Skipping the subtree also makes this rewrite idempotent.
                        Expr::Cast(cast) => Ok(Transformed::new(
                            Expr::Cast(cast),
                            false,
                            TreeNodeRecursion::Jump,
                        )),
                        Expr::TryCast(cast) => Ok(Transformed::new(
                            Expr::TryCast(cast),
                            false,
                            TreeNodeRecursion::Jump,
                        )),
                        // In some plans (notably a SELECT over an empty input),
                        // the Projection still carries the WindowFunction
                        // instead of a reference to a Window output column.
                        // Cast it at the Projection boundary so schema-only
                        // queries also expose Spark's INT type.
                        Expr::WindowFunction(function)
                            if is_projection
                                && (is_spark_int_rank_name(function.fun.name())
                                    || is_spark_int_rank_field_name(
                                        &Expr::WindowFunction(function.clone()).to_string(),
                                    )) =>
                        {
                            Ok(Transformed::yes(cast(
                                Expr::WindowFunction(function),
                                DataType::Int32,
                            )))
                        }
                        Expr::Column(column) if spark_int_columns.contains(&column.name) => Ok(
                            Transformed::yes(cast(Expr::Column(column), DataType::Int32)),
                        ),
                        other => Ok(Transformed::no(other)),
                    })
                })
            })?
            .data)
    }

    fn name(&self) -> &str {
        "spark_window_rank_output_types"
    }
}

/// Return names of ranking-window fields and projected aliases that reference
/// them. The physical Window operator remains UInt64 internally; projections
/// apply Spark's Int32 type at the API boundary.
fn spark_int_rank_columns(plan: &LogicalPlan) -> HashSet<String> {
    let mut rank_columns = HashSet::new();
    collect_spark_int_rank_columns(plan, &mut rank_columns);
    rank_columns
}

/// Collect internal Window field names and the aliases that projections give
/// those fields. SQL planning may place Sort or extra Projection nodes between
/// a Window and the projection that ultimately exposes its result.
fn collect_spark_int_rank_columns(plan: &LogicalPlan, rank_columns: &mut HashSet<String>) {
    match plan {
        LogicalPlan::Window(window) => {
            let input_fields = window.input.schema().fields().len();
            rank_columns.extend(
                window
                    .window_expr
                    .iter()
                    .enumerate()
                    .filter(|(_, expression)| is_spark_int_rank_window(expression))
                    .filter_map(|(index, _)| window.schema.fields().get(input_fields + index))
                    .map(|field| field.name().clone()),
            );
            collect_spark_int_rank_columns(window.input.as_ref(), rank_columns);
        }
        LogicalPlan::Projection(projection) => {
            collect_spark_int_rank_columns(projection.input.as_ref(), rank_columns);
            for (index, expression) in projection.expr.iter().enumerate() {
                if expression
                    .column_refs()
                    .iter()
                    .any(|column| rank_columns.contains(&column.name))
                {
                    if let Some(field) = projection.schema.fields().get(index) {
                        rank_columns.insert(field.name().clone());
                    }
                }
            }
        }
        _ => {
            for input in plan.inputs() {
                collect_spark_int_rank_columns(input, rank_columns);
            }
        }
    }
}

fn is_spark_int_rank_window(expression: &Expr) -> bool {
    expression
        .exists(|node| {
            Ok(matches!(
                node,
                Expr::WindowFunction(function)
                    if is_spark_int_rank_name(function.fun.name())
            ) || matches!(node, Expr::Column(column) if is_spark_int_rank_field_name(&column.name)))
        })
        .unwrap_or(false)
}

fn is_spark_int_rank_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    let name = name.trim_end_matches("()");
    matches!(name, "row_number" | "rank" | "dense_rank" | "ntile")
}

/// SQL planning can materialize a window expression as a column whose name
/// begins with the original function call (for example
/// `row_number() PARTITION BY ...`) before building the Window node.
fn is_spark_int_rank_field_name(name: &str) -> bool {
    let name = name.trim_start().to_ascii_lowercase();
    ["row_number(", "dense_rank(", "rank(", "ntile("]
        .iter()
        .any(|prefix| name.starts_with(prefix))
}
