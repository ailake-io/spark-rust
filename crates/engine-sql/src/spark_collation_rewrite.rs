//! Rewrite `collation(x COLLATE name)` to the normalized collation name
//! literal, e.g. `SYSTEM.BUILTIN.UTF8_LCASE`. The scalar `collation` UDF
//! (spark_misc) covers the plain `collation(x)` form with the default.

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, ObjectName, ObjectNamePart, Statement,
    Value, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_collation_calls(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("collation") {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
        return None;
    }
    let mut visitor = CollationRewriter { changed: false };
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct CollationRewriter {
    changed: bool,
}

fn collation_name(name: &ObjectName) -> String {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|part| match part {
            ObjectNamePart::Identifier(ident) => Some(ident.value.to_ascii_uppercase()),
            _ => None,
        })
        .collect();
    if parts.len() == 1 {
        format!("SYSTEM.BUILTIN.{}", parts[0])
    } else {
        parts.join(".")
    }
}

impl VisitorMut for CollationRewriter {
    type Break = ();

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        if function.name.to_string().to_ascii_lowercase() != "collation" {
            return ControlFlow::Continue(());
        }
        let FunctionArguments::List(arguments) = &function.args else {
            return ControlFlow::Continue(());
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Collate { collation, .. }))] =
            arguments.args.as_slice()
        else {
            return ControlFlow::Continue(());
        };
        let normalized = collation_name(collation);
        *expression = Expr::Value(Value::SingleQuotedString(normalized).with_empty_span());
        self.changed = true;
        ControlFlow::Continue(())
    }
}
