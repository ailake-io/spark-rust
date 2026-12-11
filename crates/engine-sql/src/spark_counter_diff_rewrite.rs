//! Rewrite Spark's `counter_diff` window function onto `LAG`:
//! `counter_diff(c)` is `c - prev(c)` when `c >= prev(c)`, else NULL
//! (first row or counter reset). The two-argument form
//! `counter_diff(c, start)` additionally requires the start timestamp to
//! be unchanged from the previous row. Matches Spark 4.3.0 examples.

use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    Ident, ObjectName, Statement, Value, VisitMut, VisitorMut, WindowSpec, WindowType,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_counter_diff(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("counter_diff") {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
        return None;
    }
    let mut visitor = CounterDiffRewriter { changed: false };
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct CounterDiffRewriter {
    changed: bool,
}

fn lag_call(argument: Expr, spec: &WindowSpec) -> Expr {
    let mut spec = spec.clone();
    spec.window_frame = None;
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("lag")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: Some(WindowType::WindowSpec(spec)),
        within_group: Vec::new(),
    })
}

fn binary(left: Expr, op: BinaryOperator, right: Expr) -> Expr {
    Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

impl VisitorMut for CounterDiffRewriter {
    type Break = ();

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        if function.name.to_string().to_ascii_lowercase() != "counter_diff" {
            return ControlFlow::Continue(());
        }
        let Some(WindowType::WindowSpec(spec)) = &function.over else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(arguments) = &function.args else {
            return ControlFlow::Continue(());
        };
        let values: Vec<Expr> = arguments
            .args
            .iter()
            .filter_map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr.clone()),
                _ => None,
            })
            .collect();
        if !(1..=2).contains(&values.len()) || values.len() != arguments.args.len() {
            return ControlFlow::Continue(());
        }
        let current = values[0].clone();
        let previous = lag_call(current.clone(), spec);
        let mut condition = binary(
            Expr::IsNotNull(Box::new(previous.clone())),
            BinaryOperator::And,
            binary(current.clone(), BinaryOperator::GtEq, previous.clone()),
        );
        if let Some(start) = &values.get(1) {
            let previous_start = lag_call((*start).clone(), spec);
            condition = binary(
                condition,
                BinaryOperator::And,
                binary((*start).clone(), BinaryOperator::Eq, previous_start),
            );
        }
        let difference = binary(current, BinaryOperator::Minus, previous);
        *expression = Expr::Case {
            case_token: AttachedToken::empty(),
            end_token: AttachedToken::empty(),
            operand: None,
            conditions: vec![CaseWhen {
                condition,
                result: difference,
            }],
            else_result: Some(Box::new(Expr::Value(Value::Null.with_empty_span()))),
        };
        self.changed = true;
        ControlFlow::Continue(())
    }
}
