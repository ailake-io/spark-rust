//! Rewrite SQL `array_position` calls to the native Spark UDF alias.

use sqlparser::ast::{Expr, Ident, ObjectName, ObjectNamePart, VisitMut, VisitorMut};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_array_position_calls(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    let mut rewriter = ArrayPositionRewriter::default();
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
struct ArrayPositionRewriter {
    changed: bool,
}

impl VisitorMut for ArrayPositionRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        // In SparkSqlDialect, an unqualified function call is represented by
        // Expr::Function with a one-part ObjectName; qualified names retain
        // their prefix in this Display value and therefore do not match.
        if !function
            .name
            .to_string()
            .eq_ignore_ascii_case("array_position")
        {
            return ControlFlow::Continue(());
        }

        function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
            "spark_array_position",
        ))]);
        self.changed = true;
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite_array_position_calls;
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement};
    use sqlparser::dialect::SparkSqlDialect;
    use sqlparser::parser::Parser;

    #[test]
    fn spark_parser_sees_unqualified_call_as_one_part_function_name() {
        let statements =
            Parser::parse_sql(&SparkSqlDialect {}, "SELECT array_position(NULL, 1)").unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("SELECT should parse as a query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("SELECT body should be a projection");
        };
        let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
            panic!("array_position should parse as Expr::Function");
        };
        assert_eq!(function.name.0.len(), 1);
        assert_eq!(function.name.to_string(), "array_position");
    }

    #[test]
    fn rewrites_only_unqualified_calls_outside_string_literals() {
        assert_eq!(
            rewrite_array_position_calls(
                "SELECT array_position(a, 1), ARRAY_POSITION(b, 2), other.array_position(c, 3), 'array_position(d, 4)'"
            )
            .as_deref(),
            Some(
                "SELECT spark_array_position(a, 1), spark_array_position(b, 2), other.array_position(c, 3), 'array_position(d, 4)'"
            )
        );
    }

    #[test]
    fn rewrites_the_untyped_null_sql_call_to_the_native_alias() {
        assert_eq!(
            rewrite_array_position_calls("SELECT array_position(NULL, 1)").as_deref(),
            Some("SELECT spark_array_position(NULL, 1)")
        );
    }

    #[test]
    fn leaves_queries_without_the_builtin_unchanged() {
        assert_eq!(rewrite_array_position_calls("SELECT array(1)"), None);
        assert_eq!(
            rewrite_array_position_calls("SELECT other.array_position(a, 1)"),
            None
        );
    }
}
