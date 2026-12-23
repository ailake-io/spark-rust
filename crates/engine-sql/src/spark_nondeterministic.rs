//! Spark's analysis check that aggregate functions (outside a window) take
//! no non-deterministic arguments or FILTER.

use std::ops::ControlFlow;

use datafusion::common::{DataFusionError, Result};
use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Spanned, Visit, Visitor};

/// Spark 4.3.0's aggregate functions (`DESCRIBE FUNCTION` class in the
/// `aggregate` package, plus the bitmap aggregates).
const AGGREGATES: &[&str] = &[
    "any", "any_value", "approx_count_distinct", "approx_percentile", "approx_top_k",
    "approx_top_k_accumulate", "approx_top_k_combine", "array_agg", "avg", "bit_and", "bit_or",
    "bit_xor", "bitmap_and_agg", "bitmap_construct_agg", "bitmap_or_agg", "bool_and", "bool_or",
    "collect_list", "collect_set", "collect_union", "corr", "count", "count_if",
    "count_min_sketch", "covar_pop", "covar_samp", "every", "first", "first_value",
    "histogram_numeric", "hll_sketch_agg", "hll_union_agg", "kll_merge_agg_bigint",
    "kll_merge_agg_double", "kll_merge_agg_float", "kll_sketch_agg_bigint",
    "kll_sketch_agg_double", "kll_sketch_agg_float", "kurtosis", "last", "last_value", "listagg",
    "max", "max_by", "mean", "measure", "median", "min", "min_by", "mode", "percentile",
    "percentile_approx", "percentile_cont", "percentile_disc", "regr_avgx", "regr_avgy",
    "regr_count", "regr_intercept", "regr_r2", "regr_slope", "regr_sxx", "regr_sxy", "regr_syy",
    "skewness", "some", "std", "stddev", "stddev_pop", "stddev_samp", "string_agg", "sum",
    "theta_intersection_agg", "theta_sketch_agg", "theta_union_agg", "try_avg", "try_sum",
    "tuple_intersection_agg_double", "tuple_intersection_agg_integer", "tuple_sketch_agg_double",
    "tuple_sketch_agg_integer", "tuple_union_agg_double", "tuple_union_agg_integer", "var_pop",
    "var_samp", "variance",
];

/// Spark's non-deterministic functions.
const NONDETERMINISTIC: &[&str] = &[
    "input_file_block_length", "input_file_block_start", "input_file_name", "java_method",
    "monotonically_increasing_id", "rand", "randn", "random", "randstr", "reflect", "shuffle",
    "spark_partition_id", "try_reflect", "uniform", "uuid",
];

fn function_name(function: &sqlparser::ast::Function) -> String {
    function.name.to_string().to_ascii_lowercase()
}

fn nondeterministic(expr: &Expr) -> bool {
    struct Find(bool);
    impl Visitor for Find {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr {
                if NONDETERMINISTIC.contains(&function_name(function).as_str()) {
                    self.0 = true;
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut find = Find(false);
    let _ = expr.visit(&mut find);
    find.0
}

/// Spark's text for `expr` in an error: a seedless `rand()`/`randn()`
/// shows no seed (a column name would carry the generated one).
fn shown(expr: &Expr) -> String {
    use sqlparser::ast::VisitMut;
    const SEEDLESS: &str = "__spark_seedless__";
    struct Seed;
    impl sqlparser::ast::VisitorMut for Seed {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Function(function) = expr {
                let empty = match &function.args {
                    FunctionArguments::None => true,
                    FunctionArguments::List(list) => list.args.is_empty(),
                    FunctionArguments::Subquery(_) => false,
                };
                if empty && matches!(function_name(function).as_str(), "rand" | "randn" | "random") {
                    function.args = FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                        duplicate_treatment: None,
                        args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                            sqlparser::ast::Ident::new(SEEDLESS),
                        )))],
                        clauses: Vec::new(),
                    });
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut seeded = expr.clone();
    let _ = VisitMut::visit(&mut seeded, &mut Seed);
    crate::spark_names::spark_name(&seeded)
        .map(|name| name.replace(&format!("({SEEDLESS})"), "()"))
        .unwrap_or_else(|| expr.to_string())
}

/// `line L pos P` of `expr` (Spark counts positions from 0); `shift`
/// columns of generated prefix come off line 1.
fn origin(expr: &impl Spanned, shift: u64) -> String {
    let start = expr.span().start;
    let shift = if start.line == 1 { shift } else { 0 };
    format!("line {} pos {}", start.line, start.column.saturating_sub(1 + shift))
}

/// The first aggregate in `statements` (outside a window) with a
/// non-deterministic argument or FILTER, as Spark's analysis error.
pub(crate) fn check<V: Visit>(statements: &V, shift: u64) -> Result<()> {
    struct Check(Option<String>, u64);
    impl Visitor for Check {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            let Expr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            if function.over.is_some() || !AGGREGATES.contains(&function_name(function).as_str()) {
                return ControlFlow::Continue(());
            }
            if let FunctionArguments::List(list) = &function.args {
                let argument = list.args.iter().find_map(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))
                    | FunctionArg::Named { arg: FunctionArgExpr::Expr(argument), .. }
                        if nondeterministic(argument) =>
                    {
                        Some(argument)
                    }
                    _ => None,
                });
                if let Some(argument) = argument {
                    self.0 = Some(format!(
                        "[AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION] Non-deterministic expression \"{}\" should not appear in the arguments of an aggregate function. SQLSTATE: 42845; {};",
                        shown(expr),
                        origin(argument, self.1)
                    ));
                    return ControlFlow::Break(());
                }
            }
            if let Some(filter) = function.filter.as_deref().filter(|filter| nondeterministic(filter)) {
                self.0 = Some(format!(
                    "[INVALID_AGGREGATE_FILTER.NON_DETERMINISTIC] The FILTER expression \"{}\" in an aggregate function is invalid. Expected a deterministic FILTER expression. SQLSTATE: 42903; {}",
                    shown(filter),
                    origin(expr, self.1)
                ));
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut check = Check(None, shift);
    let _ = statements.visit(&mut check);
    match check.0 {
        Some(message) => Err(DataFusionError::Plan(message)),
        None => Ok(()),
    }
}

/// [`check`] over SQL text (skipped when it names no non-deterministic
/// function, or does not parse here).
pub(crate) fn check_sql(sql: &str) -> Result<()> {
    let lower = sql.to_ascii_lowercase();
    if !NONDETERMINISTIC.iter().any(|name| lower.contains(name)) {
        return Ok(());
    }
    match sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql) {
        Ok(statements) => check(&statements, 0),
        Err(_) => Ok(()),
    }
}

/// [`check`] over one DataFrame expression string (`selectExpr`, `expr`);
/// positions count from the start of `text`.
pub fn spark_check_nondeterministic_expression(text: &str) -> Result<()> {
    let lower = text.to_ascii_lowercase();
    if !NONDETERMINISTIC.iter().any(|name| lower.contains(name)) {
        return Ok(());
    }
    match sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, &format!("SELECT {text}")) {
        Ok(statements) => check(&statements, 7),
        Err(_) => Ok(()),
    }
}

/// Whether `name` is one of Spark's aggregate functions.
pub fn spark_is_aggregate_function(name: &str) -> bool {
    AGGREGATES.contains(&name.to_ascii_lowercase().as_str())
}

/// Whether `name` is one of Spark's non-deterministic functions.
pub fn spark_is_nondeterministic_function(name: &str) -> bool {
    NONDETERMINISTIC.contains(&name.to_ascii_lowercase().as_str())
}

/// Whether expression text calls a non-deterministic function.
pub fn spark_expression_is_nondeterministic(text: &str) -> bool {
    sqlparser::parser::Parser::new(&crate::spark_dialect::SparkDialect)
        .try_with_sql(text)
        .and_then(|mut parser| parser.parse_expr())
        .is_ok_and(|expr| nondeterministic(&expr))
}

#[cfg(test)]
mod tests {
    fn error(sql: &str) -> Option<String> {
        let statements =
            sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).unwrap();
        super::check(&statements, 0).err().map(|error| error.to_string())
    }

    #[test]
    fn rejects_nondeterministic_aggregate_inputs() {
        let message = error("SELECT\n  id,\n  sum(abs(rand(1)))\nFROM range(2) GROUP BY id").unwrap();
        assert!(message.contains("\"sum(abs(rand(1)))\"") && message.ends_with("line 3 pos 6;"), "{message}");
        let message = error("SELECT count(DISTINCT id) FILTER (WHERE rand() > 0) FROM range(2)").unwrap();
        assert!(message.contains("\"(rand() > 0)\"") && message.ends_with("line 1 pos 7"), "{message}");
        assert_eq!(error("SELECT sum(rand(1)) OVER () FROM range(2)"), None);
        assert_eq!(error("SELECT max(id) + rand(1) FROM range(2)"), None);
    }
}
