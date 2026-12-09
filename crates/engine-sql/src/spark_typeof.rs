//! SQL AST normalization for Spark `typeof` integer literal types.

use sqlparser::ast::{
    CastKind, DataType, Expr, Function, FunctionArguments, Value, VisitMut, VisitorMut,
};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_integer_literals(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("typeof") {
        return None;
    }
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let mut visitor = TypeOfIntegerLiteralRewriter {
        depth: 0,
        changed: false,
    };
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct TypeOfIntegerLiteralRewriter {
    depth: usize,
    changed: bool,
}

impl VisitorMut for TypeOfIntegerLiteralRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if matches!(expression, Expr::Function(function) if is_typeof(function)) {
            self.depth += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if self.depth > 0 {
            if let Expr::Value(value) = expression {
                if let Value::Number(number, is_long) = &value.value {
                    let normalized = number.replace('_', "");
                    if !is_long && normalized.parse::<i32>().is_ok() {
                        let original = expression.clone();
                        *expression = Expr::Cast {
                            kind: CastKind::Cast,
                            expr: Box::new(original),
                            data_type: DataType::Int(None),
                            format: None,
                        };
                        self.changed = true;
                    }
                }
            }
        }
        if matches!(expression, Expr::Function(function) if is_typeof(function)) {
            self.depth = self.depth.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }
}

fn is_typeof(function: &Function) -> bool {
    function.name.to_string().eq_ignore_ascii_case("typeof")
        && matches!(function.args, FunctionArguments::List(_))
}
