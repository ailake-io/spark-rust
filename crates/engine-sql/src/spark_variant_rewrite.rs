//! SQL rewrite for Spark's `variant_explode` table functions.

/// Drops Spark's `input =>` named argument from `variant_explode[_outer]`
/// table functions, which DataFusion's table-function planner rejects.
pub(crate) fn rewrite_variant_explode_args(sql: &str) -> Option<String> {
    use sqlparser::ast::{FunctionArg, ObjectNamePart, TableFactor, VisitMut, VisitorMut};
    use std::ops::ControlFlow;

    if !sql.to_ascii_lowercase().contains("variant_explode") {
        return None;
    }
    struct Rewriter(bool);
    impl VisitorMut for Rewriter {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            let TableFactor::Table {
                name,
                args: Some(args),
                ..
            } = factor
            else {
                return ControlFlow::Continue(());
            };
            let is_explode = matches!(name.0.last(), Some(ObjectNamePart::Identifier(id))
                if id.value.eq_ignore_ascii_case("variant_explode")
                    || id.value.eq_ignore_ascii_case("variant_explode_outer"));
            if !is_explode {
                return ControlFlow::Continue(());
            }
            for arg in &mut args.args {
                if let FunctionArg::Named {
                    name, arg: value, ..
                } = arg
                {
                    if name.value.eq_ignore_ascii_case("input") {
                        *arg = FunctionArg::Unnamed(value.clone());
                        self.0 = true;
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = Rewriter(false);
    let _ = statements.visit(&mut rewriter);
    rewriter.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// Rewrites `CAST(x AS VARIANT)` / `TRY_CAST(x AS VARIANT)`, which DataFusion
/// cannot plan, into the internal `spark_cast_to_variant(x)`.
pub(crate) fn rewrite_variant_casts(sql: &str) -> Option<String> {
    use sqlparser::ast::{
        DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
        FunctionArguments, Ident, ObjectName, ObjectNamePart, VisitMut, VisitorMut,
    };
    use std::ops::ControlFlow;

    if !sql.to_ascii_lowercase().contains("variant") {
        return None;
    }
    struct Rewriter(bool);
    impl VisitorMut for Rewriter {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let Expr::Cast {
                expr: inner,
                data_type: DataType::Custom(name, modifiers),
                ..
            } = expr
            else {
                return ControlFlow::Continue(());
            };
            let is_variant = modifiers.is_empty()
                && matches!(name.0.as_slice(), [ObjectNamePart::Identifier(id)]
                    if id.value.eq_ignore_ascii_case("variant"));
            if !is_variant {
                return ControlFlow::Continue(());
            }
            *expr = Expr::Function(Function {
                name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
                    "spark_cast_to_variant",
                ))]),
                uses_odbc_syntax: false,
                parameters: FunctionArguments::None,
                args: FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(
                        inner.as_ref().clone(),
                    ))],
                    clauses: vec![],
                }),
                filter: None,
                null_treatment: None,
                over: None,
                within_group: vec![],
            });
            self.0 = true;
            ControlFlow::Continue(())
        }
    }
    let mut statements =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = Rewriter(false);
    let _ = statements.visit(&mut rewriter);
    rewriter.0.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}
