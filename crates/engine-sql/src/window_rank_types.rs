//! Spark-compatible output types for ranking window functions.
//!
//! DataFusion computes ranking windows as unsigned 64-bit values, while Spark
//! exposes `row_number`, `rank`, and `dense_rank` as INT. Keep the Window node
//! and its schema unchanged, then cast references to those results in the
//! projection above it. This preserves DataFusion's optimizer invariants and
//! presents Spark's output schema at the query boundary.

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, plan_err};
use datafusion::logical_expr::{Expr, LogicalPlan, expr_fn::cast};
use datafusion::logical_expr::{WindowFrame, WindowFrameBound};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug, Default)]
pub(crate) struct SparkWindowRankTypesRule;

impl AnalyzerRule for SparkWindowRankTypesRule {
    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        reject_custom_frames(&plan)?;
        Ok(plan
            .transform_down_with_subqueries(|plan| {
                let spark_int_columns = spark_int_rank_columns(&plan);
                let is_projection = matches!(&plan, LogicalPlan::Projection(_));
                if spark_int_columns.is_empty() && !is_projection {
                    return Ok(Transformed::no(plan));
                }

                plan.map_expressions(|expression| {
                    // A projected column keeps its name (and qualifier) once cast.
                    let projected = match &expression {
                        Expr::Column(column) if is_projection => Some(column.clone()),
                        _ => None,
                    };
                    let result = expression.transform_up(|expression| match expression {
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
                    })?;
                    Ok(match projected {
                        Some(column) if result.transformed => {
                            result.update_data(|cast| cast.alias_qualified(column.relation, column.name))
                        }
                        _ => result,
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

/// Spark fixes the frame of offset and ranking window functions and rejects
/// an explicit one that differs (`ROWS BETWEEN UNBOUNDED PRECEDING AND
/// UNBOUNDED FOLLOWING` and the like). DataFusion keeps no "unspecified"
/// marker, so the default frames are accepted.
fn reject_custom_frames(plan: &LogicalPlan) -> Result<()> {
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expression| {
            expression.apply(|expression| {
                let Expr::WindowFunction(function) = expression else {
                    return Ok(TreeNodeRecursion::Continue);
                };
                let name = function.fun.name().to_ascii_lowercase();
                let offset = matches!(name.as_str(), "lag" | "lead");
                let ranking = matches!(
                    name.as_str(),
                    "ntile" | "cume_dist" | "percent_rank" | "rank" | "dense_rank" | "row_number"
                );
                let params = &function.params;
                if (offset || ranking)
                    && !default_frame(&params.window_frame, params.order_by.is_empty())
                {
                    if offset {
                        return plan_err!("Cannot specify window frame for {name} function.");
                    }
                    return plan_err!(
                        "Window Frame {} must match the required frame ROWS BETWEEN UNBOUNDED \
                         PRECEDING AND CURRENT ROW.",
                        params.window_frame
                    );
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(())
}

fn default_frame(frame: &WindowFrame, no_order: bool) -> bool {
    let unbounded_preceding = matches!(
        &frame.start_bound,
        WindowFrameBound::Preceding(bound) if bound.is_null()
    );
    let end = &frame.end_bound;
    unbounded_preceding
        && (matches!(end, WindowFrameBound::CurrentRow)
            || (no_order && matches!(end, WindowFrameBound::Following(bound) if bound.is_null())))
}

/// Window functions Spark computes over an ordered window only.
const ORDER_REQUIRED: &[&str] = &[
    "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
    "nth_value",
];

/// Spark's analysis errors for window calls in SQL text: an unordered
/// ranking/offset window and a DISTINCT aggregate window. (A check on the
/// logical plan would also reject the unordered `row_number()` internal
/// rewrites use.)
pub(crate) fn check_sql(sql: &str) -> Result<()> {
    use sqlparser::ast::{
        Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, SetExpr, TableFactor, Visit,
        Visitor, WindowType,
    };
    use std::ops::ControlFlow;
    if !sql.to_ascii_lowercase().contains("over") {
        return Ok(());
    }
    let Ok(statements) =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql)
    else {
        return Ok(());
    };
    /// The relation name columns of a single-relation SELECT are qualified by.
    fn qualifier(query: &Query) -> Option<String> {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let [from] = select.from.as_slice() else {
            return None;
        };
        if !from.joins.is_empty() {
            return None;
        }
        match &from.relation {
            TableFactor::Table { alias: Some(alias), .. }
            | TableFactor::Derived { alias: Some(alias), .. } => Some(alias.name.value.clone()),
            TableFactor::Table { name, .. } => Some(name.to_string()),
            TableFactor::Derived { .. } => Some("__auto_generated_subquery_name".into()),
            _ => None,
        }
    }
    struct Check {
        error: Option<String>,
        qualifiers: Vec<Option<String>>,
    }
    impl Visitor for Check {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            self.qualifiers.push(qualifier(query));
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.qualifiers.pop();
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            let Some(WindowType::WindowSpec(spec)) = &function.over else {
                return ControlFlow::Continue(());
            };
            let name = function.name.to_string().to_ascii_lowercase();
            let FunctionArguments::List(list) = &function.args else {
                return ControlFlow::Continue(());
            };
            if list.duplicate_treatment == Some(sqlparser::ast::DuplicateTreatment::Distinct) {
                let start = sqlparser::ast::Spanned::span(expr).start;
                self.error = Some(format!(
                    "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not \
                     supported: \"{}\". SQLSTATE: 0A000; line {} pos {};",
                    crate::spark_names::spark_name(expr).unwrap_or_else(|| expr.to_string()),
                    start.line,
                    start.column.saturating_sub(1)
                ));
                return ControlFlow::Break(());
            }
            if !ORDER_REQUIRED.contains(&name.as_str())
                || !spec.order_by.is_empty()
                || spec.window_name.is_some()
            {
                return ControlFlow::Continue(());
            }
            let qualifier = self.qualifiers.last().cloned().flatten();
            let args = list
                .args
                .iter()
                .map(|arg| match (arg, &qualifier) {
                    (FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(id))), Some(q)) => {
                        format!("{q}.{}", id.value)
                    }
                    (FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)), _) => {
                        crate::spark_names::spark_name(arg).unwrap_or_else(|| arg.to_string())
                    }
                    (arg, _) => arg.to_string(),
                })
                .collect::<Vec<_>>();
            let call = match name.as_str() {
                "rank" | "dense_rank" | "percent_rank" => format!("{}()", name.to_ascii_uppercase()),
                "row_number" | "cume_dist" => format!("{name}()"),
                "lag" | "lead" if !args.is_empty() => format!(
                    "{name}({}, {}, {})",
                    args[0],
                    args.get(1).map_or("1", String::as_str),
                    args.get(2).map_or("NULL", String::as_str)
                ),
                _ => format!("{name}({})", args.join(", ")),
            };
            self.error = Some(format!(
                "[WINDOW_FUNCTION_FRAME_NOT_ORDERED] Window function {name} requires the window \
                 to be ordered. You need to add an ORDER BY clause. For example: SELECT {call} \
                 OVER (PARTITION BY window_partition ORDER BY window_ordering) FROM table. \
                 SQLSTATE: 42601"
            ));
            ControlFlow::Break(())
        }
    }
    let mut check = Check {
        error: None,
        qualifiers: Vec::new(),
    };
    let _ = statements.visit(&mut check);
    match check.error {
        Some(message) => Err(datafusion::common::DataFusionError::Plan(message)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod check_sql_tests {
    #[test]
    fn rejects_unordered_and_distinct_windows() {
        let error = |sql: &str| super::check_sql(sql).err().map(|e| e.to_string());
        let message = error("SELECT lag(x) OVER () FROM VALUES (1) t(x)").unwrap();
        assert!(message.contains("Window function lag requires") && message.contains("SELECT lag(t.x, 1, NULL) OVER"), "{message}");
        let message = error("SELECT rank() OVER (PARTITION BY x) FROM t").unwrap();
        assert!(message.contains("SELECT RANK() OVER"), "{message}");
        let message = error("SELECT x, count(DISTINCT x) OVER () FROM t").unwrap();
        assert!(message.contains("[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]") && message.ends_with("line 1 pos 10;"), "{message}");
        assert_eq!(error("SELECT row_number() OVER (ORDER BY x), sum(x) OVER () FROM t"), None);
        assert_eq!(error("SELECT row_number() OVER w FROM t WINDOW w AS (ORDER BY x)"), None);
    }
}
