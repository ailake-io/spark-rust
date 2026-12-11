//! Route SQL `EXTRACT(field FROM value)` through the Spark date_part UDF.

use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, Value, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_extract_calls(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = ExtractRewriter::default();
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
struct ExtractRewriter {
    changed: bool,
}

impl VisitorMut for ExtractRewriter {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Extract { field, expr, .. } = expression else {
            return ControlFlow::Continue(());
        };
        let field = Expr::Value(Value::SingleQuotedString(field.to_string()).with_empty_span());
        *expression = date_part_call(
            field,
            std::mem::replace(expr, Box::new(Expr::Value(Value::Null.into()))),
        );
        self.changed = true;
        ControlFlow::Continue(())
    }
}

fn date_part_call(field: Expr, value: Box<Expr>) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new("date_part"))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![field, *value]
                .into_iter()
                .map(|expression| FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}
