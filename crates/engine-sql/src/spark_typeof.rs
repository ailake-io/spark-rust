//! SQL AST normalization for Spark integral literal types.

use sqlparser::ast::{
    CastKind, DataType, Expr, Fetch, FunctionArg, FunctionArgExpr, FunctionArguments, LimitClause,
    Query, SetExpr, Statement, UnaryOperator, Value, VisitMut, VisitorMut, WindowFrameBound,
    WindowType,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

/// Rewrites Spark's unsuffixed 32-bit integral literals before DataFusion
/// parses them. DataFusion defaults these literals to INT64, while Spark uses
/// INT when the value fits in i32. Restrict this rewrite to SELECT queries so
/// command, DDL, and DML literals keep their parser-specific meaning.
pub(crate) fn rewrite_integer_literals(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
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
    // `GROUP BY 1` is a column position, not an INT value: keep it a bare
    // number so the planner resolves the ordinal.
    let _ = statements.visit(&mut GroupByOrdinals);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct GroupByOrdinals;

impl VisitorMut for GroupByOrdinals {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        restore_group_by_ordinals(&mut query.body);
        ControlFlow::Continue(())
    }
}

fn restore_group_by_ordinals(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            // `WINDOW w AS (... ROWS 1 PRECEDING)`: frame offsets stay bare
            // literals, as `set_range_offset_literal_type` keeps inline ones.
            for sqlparser::ast::NamedWindowDefinition(_, window) in &mut select.named_window {
                let sqlparser::ast::NamedWindowExpr::WindowSpec(spec) = window else {
                    continue;
                };
                let Some(frame) = &mut spec.window_frame else {
                    continue;
                };
                for bound in std::iter::once(&mut frame.start_bound).chain(frame.end_bound.as_mut())
                {
                    if let WindowFrameBound::Preceding(Some(offset))
                    | WindowFrameBound::Following(Some(offset)) = bound
                    {
                        if let Some(bare) = bare_integer(offset) {
                            **offset = bare;
                        }
                    }
                }
            }
            if let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &mut select.group_by {
                for expr in exprs {
                    if let Expr::Cast { expr: inner, .. } = expr {
                        if matches!(
                            inner.as_ref(),
                            Expr::Value(v) if matches!(v.value, sqlparser::ast::Value::Number(..))
                        ) {
                            *expr = (**inner).clone();
                        }
                    }
                }
            }
        }
        SetExpr::Query(query) => restore_group_by_ordinals(&mut query.body),
        SetExpr::SetOperation { left, right, .. } => {
            restore_group_by_ordinals(left);
            restore_group_by_ordinals(right);
        }
        _ => {}
    }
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

fn is_table_function(table_factor: &sqlparser::ast::TableFactor) -> bool {
    matches!(
        table_factor,
        sqlparser::ast::TableFactor::Table { args: Some(_), .. }
            | sqlparser::ast::TableFactor::Function { .. }
    )
}

#[derive(Default)]
struct SparkIntegerLiteralRewriter {
    changed: bool,
    /// Keep LIMIT/OFFSET and FETCH expressions out of the expression visitor.
    query_limits: Vec<(Option<LimitClause>, Option<Fetch>)>,
    /// A direct numeric ORDER BY expression can be a positional ordinal.
    order_by_ordinals: Vec<bool>,
    signed_min_depth: usize,
    /// Interval fields carry numeric tokens whose SQL type is not Spark INT.
    interval_depth: usize,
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

    /// Table functions such as `range(1)` take BIGINT literals; keep them as
    /// written instead of casting them to Spark INT.
    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut sqlparser::ast::TableFactor,
    ) -> ControlFlow<Self::Break> {
        if is_table_function(table_factor) {
            self.interval_depth += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(
        &mut self,
        table_factor: &mut sqlparser::ast::TableFactor,
    ) -> ControlFlow<Self::Break> {
        if is_table_function(table_factor) {
            self.interval_depth -= 1;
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
        mark_explicit_int_cast(expression, &mut self.changed);
        set_range_offset_literal_type(expression, true);
        if matches!(expression, Expr::Interval(_)) {
            self.interval_depth += 1;
            return ControlFlow::Continue(());
        }
        if self.interval_depth > 0 {
            return ControlFlow::Continue(());
        }
        if !self.order_by_ordinals.last().copied().unwrap_or(false)
            && is_int_min_literal(expression)
        {
            self.signed_min_depth += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        restore_bround_scale_literal(expression, &mut self.changed);
        set_range_offset_literal_type(expression, false);
        if matches!(expression, Expr::Interval(_)) {
            self.interval_depth -= 1;
            return ControlFlow::Continue(());
        }
        if self.interval_depth > 0 {
            return ControlFlow::Continue(());
        }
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

/// An explicit `CAST(<int literal> AS INT)` is an INT expression, not a
/// literal: Spark types it DECIMAL(10,0) in decimal arithmetic. Literals
/// themselves become `CAST(n AS INT)` below, so route the explicit cast
/// through BIGINT to keep the two apart.
fn mark_explicit_int_cast(expression: &mut Expr, changed: &mut bool) {
    let Expr::Cast {
        expr, data_type, ..
    } = expression
    else {
        return;
    };
    if !matches!(
        data_type,
        sqlparser::ast::DataType::Int(None) | sqlparser::ast::DataType::Integer(None)
    ) {
        return;
    }
    let literal = match expr.as_ref() {
        Expr::Value(value) => matches!(value.value, Value::Number(_, false)),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => matches!(expr.as_ref(), Expr::Value(value) if matches!(value.value, Value::Number(_, false))),
        _ => false,
    };
    if literal {
        let inner = expr.as_ref().clone();
        **expr = Expr::Cast {
            kind: sqlparser::ast::CastKind::Cast,
            expr: Box::new(inner),
            data_type: sqlparser::ast::DataType::BigInt(None),
            format: None,
        };
        *changed = true;
    }
}

/// Keep constant arguments that DataFusion's return-field callbacks inspect as
/// bare literals. Other integer literals still receive Spark's INT typing
/// rewrite.
fn restore_bround_scale_literal(expression: &mut Expr, changed: &mut bool) {
    let Expr::Function(function) = expression else {
        return;
    };
    // Arguments DataFusion reads as constants while planning (scale of
    // bround/ceil/floor, row count of stack, clock precision) must stay bare
    // literals.
    let indices: &[usize] = match function.name.to_string().to_ascii_lowercase().as_str() {
        "bround" | "round" | "ceil" | "ceiling" | "floor" => &[1],
        "randstr" => &[0, 1],
        "rand" | "random" | "randn" => &[0],
        "stack" => &[0],
        "uniform" => &[2],
        "current_time" | "localtime" => &[0],
        // The SRID fixes the GEOMETRY(srid) result type.
        "st_geomfromwkb" | "st_geogfromwkb" | "st_setsrid" => &[1],
        _ => return,
    };
    let FunctionArguments::List(arguments) = &mut function.args else {
        return;
    };
    for &index in indices {
        let literal = match arguments.args.get(index) {
            Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(value))) => bare_integer(value),
            _ => None,
        };
        if let Some(literal) = literal {
            arguments.args[index] = FunctionArg::Unnamed(FunctionArgExpr::Expr(literal));
            *changed = true;
        }
    }
}

/// `CAST(n AS INT)` or `-CAST(n AS INT)` (or the cast of `-n`) as a bare literal.
fn bare_integer(expression: &Expr) -> Option<Expr> {
    match expression {
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type: DataType::Int(_),
            ..
        } => match expr.as_ref() {
            Expr::Value(value) if matches!(value.value, Value::Number(_, false)) => {
                Some(expr.as_ref().clone())
            }
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: inner,
            } if matches!(inner.as_ref(), Expr::Value(value) if matches!(value.value, Value::Number(_, false))) => {
                Some(expr.as_ref().clone())
            }
            // An explicit `CAST(n AS INT)` (see `mark_explicit_int_cast`).
            Expr::Cast {
                data_type: DataType::BigInt(_),
                expr: inner,
                ..
            } => bare_integer(inner).or_else(|| match inner.as_ref() {
                Expr::Value(value) if matches!(value.value, Value::Number(_, false)) => {
                    Some(inner.as_ref().clone())
                }
                _ => None,
            }),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => bare_integer(expr).map(|inner| Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: Box::new(inner),
        }),
        _ => None,
    }
}

/// Frame offsets must stay bare literals: DataFusion requires a non-negative
/// integer literal for ROWS/GROUPS, and RANGE offsets participate in
/// arithmetic with the ORDER BY key, so DataFusion coerces them to that key's
/// type during window analysis. Wrapping them in `CAST(... AS INT)` breaks
/// both.
fn set_range_offset_literal_type(expression: &mut Expr, long_suffix: bool) {
    let Expr::Function(function) = expression else {
        return;
    };
    let Some(WindowType::WindowSpec(window)) = &mut function.over else {
        return;
    };
    let Some(frame) = &mut window.window_frame else {
        return;
    };
    let mark_bound = |bound: &mut WindowFrameBound| {
        let expression = match bound {
            WindowFrameBound::Preceding(Some(expression))
            | WindowFrameBound::Following(Some(expression)) => expression.as_mut(),
            _ => return,
        };
        mark_integer_literal_long(expression, long_suffix);
    };
    mark_bound(&mut frame.start_bound);
    if let Some(end_bound) = &mut frame.end_bound {
        mark_bound(end_bound);
    }
}

fn mark_integer_literal_long(expression: &mut Expr, long_suffix: bool) {
    match expression {
        Expr::Value(value) => {
            if let Value::Number(_, is_long) = &mut value.value {
                *is_long = long_suffix;
            }
        }
        Expr::UnaryOp { expr, .. } => mark_integer_literal_long(expr, long_suffix),
        _ => {}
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
