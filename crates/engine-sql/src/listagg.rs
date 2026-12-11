//! Spark `listagg`/`string_agg`: rewritten onto DataFusion's `string_agg`.
//! Spark's delimiter is optional (default `''`) and the order comes from
//! `WITHIN GROUP (ORDER BY ...)`, which DataFusion only accepts for
//! ordered-set aggregates; DataFusion's `string_agg` takes the order as an
//! inline `ORDER BY` argument clause instead.

use sqlparser::ast::{
    DuplicateTreatment, Expr, FunctionArg, FunctionArgExpr, FunctionArgumentClause,
    FunctionArguments, Ident, ObjectName, Statement, Value, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_listagg(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("listagg") && !lower.contains("string_agg") {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
        return None;
    }
    let mut visitor = ListaggRewriter { changed: false };
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct ListaggRewriter {
    changed: bool,
}

impl VisitorMut for ListaggRewriter {
    type Break = ();

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let name = function.name.to_string().to_ascii_lowercase();
        if name != "listagg" && name != "string_agg" {
            return ControlFlow::Continue(());
        }
        let FunctionArguments::List(arguments) = &mut function.args else {
            return ControlFlow::Continue(());
        };
        if arguments.args.len() == 1 {
            arguments
                .args
                .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString(String::new()).with_empty_span(),
                ))));
        }
        if !function.within_group.is_empty() {
            let order_by = std::mem::take(&mut function.within_group);
            arguments
                .clauses
                .push(FunctionArgumentClause::OrderBy(order_by));
        }
        // DataFusion's DISTINCT wrapper would reorder values through a hash
        // set; spark_listagg deduplicates preserving first-seen order.
        let distinct = matches!(
            arguments.duplicate_treatment,
            Some(DuplicateTreatment::Distinct)
        );
        if distinct {
            arguments.duplicate_treatment = None;
        }
        function.name = ObjectName::from(vec![Ident::new(if distinct {
            "spark_listagg"
        } else {
            "string_agg"
        })]);
        self.changed = true;
        ControlFlow::Continue(())
    }
}
