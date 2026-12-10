//! Rewrite Spark's zero-argument `map()` to a typed empty map expression.

use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, VisitMut, VisitorMut,
};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_empty_map_calls(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    let mut rewriter = EmptyMapRewriter::default();
    let _ = statements.visit(&mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct EmptyMapRewriter {
    changed: bool,
}

impl VisitorMut for EmptyMapRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        if !function.name.to_string().eq_ignore_ascii_case("map")
            || !matches!(
                &function.args,
                FunctionArguments::List(arguments) if arguments.args.is_empty()
            )
        {
            return ControlFlow::Continue(());
        }

        *expression = map_from_empty_arrays();
        self.changed = true;
        ControlFlow::Continue(())
    }
}

fn map_from_empty_arrays() -> Expr {
    function(
        "map_from_arrays",
        vec![function("array", vec![]), function("array", vec![])],
    )
}

fn function(name: &str, arguments: Vec<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: arguments
                .into_iter()
                .map(|expression| FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)))
                .collect(),
            clauses: vec![],
        }),
        within_group: vec![],
        filter: None,
        null_treatment: None,
        over: None,
    })
}

#[cfg(test)]
mod tests {
    use super::rewrite_empty_map_calls;

    #[test]
    fn rewrites_only_zero_argument_map_calls() {
        assert_eq!(
            rewrite_empty_map_calls("SELECT map()"),
            Some("SELECT map_from_arrays(array(), array())".to_owned())
        );
        assert_eq!(rewrite_empty_map_calls("SELECT map(1, 'one')"), None);
        assert_eq!(rewrite_empty_map_calls("SELECT array()"), None);
    }
}
