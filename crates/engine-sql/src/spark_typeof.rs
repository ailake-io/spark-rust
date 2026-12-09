//! SQL AST normalization for Spark integral literal types.

use sqlparser::ast::{
    CastKind, DataType, Expr, Fetch, LimitClause, Query, SetExpr, Statement, UnaryOperator, Value,
    VisitMut, VisitorMut,
};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

/// Rewrites Spark's unsuffixed 32-bit integral literals before DataFusion
/// parses them. DataFusion defaults these literals to INT64, while Spark uses
/// INT when the value fits in i32. Restrict this rewrite to SELECT queries so
/// command, DDL, and DML literals keep their parser-specific meaning.
pub(crate) fn rewrite_integer_literals(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    if statements.is_empty()
        || statements.iter().any(|statement| match statement {
            Statement::Query(query) => !is_select_query(&query.body),
            _ => true,
        })
    {
        return None;
    }

    let mut visitor = SparkIntegerLiteralRewriter::default();
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

fn is_select_query(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(_) => true,
        SetExpr::Query(query) => is_select_query(&query.body),
        SetExpr::SetOperation { left, right, .. } => {
            is_select_query(left) && is_select_query(right)
        }
        SetExpr::Values(_)
        | SetExpr::Insert(_)
        | SetExpr::Update(_)
        | SetExpr::Delete(_)
        | SetExpr::Merge(_)
        | SetExpr::Table(_) => false,
    }
}

#[derive(Default)]
struct SparkIntegerLiteralRewriter {
    changed: bool,
    /// Keep LIMIT/OFFSET and FETCH expressions out of the expression visitor.
    query_limits: Vec<(Option<LimitClause>, Option<Fetch>)>,
    /// A direct numeric ORDER BY expression can be a positional ordinal.
    order_by_ordinals: Vec<bool>,
    signed_min_depth: usize,
}

impl VisitorMut for SparkIntegerLiteralRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.query_limits
            .push((query.limit_clause.take(), query.fetch.take()));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let Some((limit_clause, fetch)) = self.query_limits.pop() {
            query.limit_clause = limit_clause;
            query.fetch = fetch;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_order_by_expr(
        &mut self,
        order_by_expr: &mut sqlparser::ast::OrderByExpr,
    ) -> ControlFlow<Self::Break> {
        self.order_by_ordinals
            .push(is_numeric_order_ordinal(&order_by_expr.expr));
        ControlFlow::Continue(())
    }

    fn post_visit_order_by_expr(
        &mut self,
        _order_by_expr: &mut sqlparser::ast::OrderByExpr,
    ) -> ControlFlow<Self::Break> {
        self.order_by_ordinals.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if !self.order_by_ordinals.last().copied().unwrap_or(false)
            && is_int_min_literal(expression)
        {
            self.signed_min_depth += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if self.order_by_ordinals.last().copied().unwrap_or(false) {
            return ControlFlow::Continue(());
        }

        if self.signed_min_depth > 0 {
            if matches!(
                expression,
                Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    ..
                }
            ) {
                self.signed_min_depth -= 1;
                cast_to_int(expression, &mut self.changed);
            }
            return ControlFlow::Continue(());
        }

        if let Expr::Value(value) = expression {
            if let Value::Number(number, is_long) = &value.value {
                if !is_long && number.replace('_', "").parse::<i32>().is_ok() {
                    cast_to_int(expression, &mut self.changed);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn cast_to_int(expression: &mut Expr, changed: &mut bool) {
    let original = expression.clone();
    *expression = Expr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(original),
        data_type: DataType::Int(None),
        format: None,
    };
    *changed = true;
}

fn is_int_min_literal(expression: &Expr) -> bool {
    matches!(
        expression,
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if matches!(
            expr.as_ref(),
            Expr::Value(value)
                if matches!(&value.value, Value::Number(number, false) if number.replace('_', "") == "2147483648")
        )
    )
}

fn is_numeric_order_ordinal(expression: &Expr) -> bool {
    match expression {
        Expr::Value(value) => matches!(value.value, Value::Number(_, _)),
        Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr,
        } => is_numeric_order_ordinal(expr),
        Expr::Nested(expr) => is_numeric_order_ordinal(expr),
        _ => false,
    }
}
