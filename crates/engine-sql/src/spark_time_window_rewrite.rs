//! Expand Spark `window` grouping expressions through DataFusion UNNEST.

use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
    GroupByExpr, Ident, ObjectName, ObjectNamePart, OrderBy, OrderByKind, Query, Select,
    SelectItem, SetExpr, TableAlias, TableFactor, TableWithJoins, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_time_windows(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut sessions = SessionWindowRewriter { changed: false };
    let _ = statements.visit(&mut sessions);
    let mut rewriter = TimeWindowRewriter::default();
    let _ = statements.visit(&mut rewriter);
    rewriter.changed |= sessions.changed;
    let mut plain = PlainWindowRewriter { changed: false };
    let _ = statements.visit(&mut plain);
    rewriter.changed |= plain.changed;
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// `SELECT window(ts, '5 minutes')` outside GROUP BY: the row's (first)
/// window, named `window` as Spark does.
struct PlainWindowRewriter {
    changed: bool,
}

impl VisitorMut for PlainWindowRewriter {
    type Break = ();

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        if !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty()) {
            return ControlFlow::Continue(());
        }
        for item in &mut select.projection {
            let (expression, alias) = match item {
                SelectItem::UnnamedExpr(expression) => (expression.clone(), None),
                SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
                _ => continue,
            };
            let Expr::Function(function) = &expression else {
                continue;
            };
            if !function.name.to_string().eq_ignore_ascii_case("window") || function.over.is_some() {
                continue;
            }
            let first = function_call(
                "array_element",
                FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(function_call(
                            "spark_window_array",
                            function.args.clone(),
                        ))),
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                            sqlparser::ast::Value::Number("1".into(), false).with_empty_span(),
                        ))),
                    ],
                    clauses: vec![],
                }),
            );
            *item = SelectItem::ExprWithAlias {
                expr: first,
                alias: alias.unwrap_or_else(|| Ident::with_quote('`', "window")),
            };
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

struct SessionWindowRewriter {
    changed: bool,
}

impl VisitorMut for SessionWindowRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return ControlFlow::Continue(());
        };
        let GroupByExpr::Expressions(group_expressions, _) = &select.group_by else {
            return ControlFlow::Continue(());
        };
        if group_expressions.is_empty() {
            if let SetExpr::Select(select) = query.body.as_mut() {
                self.changed |= project_session_windows(select);
            }
            return ControlFlow::Continue(());
        }
        let Some(session_call) = group_expressions.iter().find_map(|expression| {
            let Expr::Function(function) = expression else {
                return None;
            };
            function
                .name
                .to_string()
                .eq_ignore_ascii_case("session_window")
                .then(|| function.clone())
        }) else {
            return ControlFlow::Continue(());
        };
        let keys = group_expressions.iter()
            .filter(|expression| !matches!(expression, Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("session_window")))
            .cloned()
            .collect::<Vec<_>>();
        if keys
            .iter()
            .any(|key| !matches!(key, Expr::Identifier(_) | Expr::CompoundIdentifier(_)))
        {
            return ControlFlow::Continue(());
        }
        let mut inner_select = (**select).clone();
        let mut projection = keys
            .iter()
            .cloned()
            .map(SelectItem::UnnamedExpr)
            .collect::<Vec<_>>();
        projection.push(SelectItem::ExprWithAlias {
            expr: unnest_session_array(&session_call),
            alias: Ident::new("__session"),
        });
        inner_select.projection = projection;
        inner_select.group_by = GroupByExpr::Expressions(keys.clone(), vec![]);
        inner_select.having = None;
        let mut inner_query = query.clone();
        inner_query.body = Box::new(SetExpr::Select(Box::new(inner_select)));
        inner_query.order_by = None;
        inner_query.limit_clause = None;
        inner_query.fetch = None;

        let SetExpr::Select(original) = query.body.as_ref() else {
            unreachable!()
        };
        let Some(outer_projection) = session_projection(&original.projection, &keys) else {
            return ControlFlow::Continue(());
        };
        let relation = TableFactor::Derived {
            lateral: false,
            subquery: Box::new(inner_query),
            alias: Some(TableAlias {
                explicit: true,
                name: Ident::new("__sessionized"),
                columns: vec![],
                at: None,
            }),
            sample: None,
        };
        let mut outer_select = (**original).clone();
        outer_select.projection = outer_projection;
        outer_select.from = vec![TableWithJoins {
            relation,
            joins: vec![],
        }];
        outer_select.selection = None;
        outer_select.group_by = GroupByExpr::Expressions(vec![], vec![]);
        outer_select.having = None;
        query.body = Box::new(SetExpr::Select(Box::new(outer_select)));
        self.changed = true;
        ControlFlow::Continue(())
    }
}

fn session_projection(items: &[SelectItem], keys: &[Expr]) -> Option<Vec<SelectItem>> {
    items
        .iter()
        .map(|item| {
            let (expression, alias) = match item {
                SelectItem::UnnamedExpr(expression) => (expression, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.clone())),
                _ => return None,
            };
            if keys.contains(expression) {
                return Some(match alias {
                    Some(alias) => SelectItem::ExprWithAlias {
                        expr: expression.clone(),
                        alias,
                    },
                    None => SelectItem::UnnamedExpr(expression.clone()),
                });
            }
            let replacement = match expression {
                Expr::CompoundIdentifier(parts)
                    if parts.len() == 2
                        && parts[0].value.eq_ignore_ascii_case("session_window") =>
                {
                    let field = parts[1].value.to_ascii_lowercase();
                    if !matches!(field.as_str(), "start" | "end") {
                        return None;
                    }
                    get_field(Expr::Identifier(Ident::new("__session")), &field)
                }
                Expr::Function(function)
                    if function.name.to_string().eq_ignore_ascii_case("count") =>
                {
                    get_field(Expr::Identifier(Ident::new("__session")), "count")
                }
                _ => return None,
            };
            let alias = alias.or_else(|| match expression {
                Expr::CompoundIdentifier(parts) => Some(Ident::new(parts[1].value.clone())),
                _ => Some(Ident::new("cnt")),
            });
            Some(SelectItem::ExprWithAlias {
                expr: replacement,
                alias: alias?,
            })
        })
        .collect()
}

fn unnest_session_array(function: &Function) -> Expr {
    function_call(
        "unnest",
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(function_call(
                "spark_session_window_array",
                function.args.clone(),
            )))],
            clauses: vec![],
        }),
    )
}

#[derive(Default)]
struct TimeWindowRewriter {
    windows: Vec<Option<Expr>>,
    changed: bool,
}

impl TimeWindowRewriter {
    fn current_window(&self) -> Option<&Expr> {
        self.windows.last().and_then(Option::as_ref)
    }
}

impl VisitorMut for TimeWindowRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if query.order_by.is_none() {
            if let Some(order_by) = wrapper_window_order_by(query) {
                query.order_by = Some(order_by);
                self.changed = true;
            } else if query_projects_window_time(query) {
                if let Some(order_by) = nested_window_order_by(query) {
                    query.order_by = Some(order_by);
                    self.changed = true;
                }
            }
        }
        let window = match query.body.as_ref() {
            SetExpr::Select(select) => match &select.group_by {
                GroupByExpr::Expressions(expressions, _) => expressions
                    .iter()
                    .find_map(|expression| is_window_call(expression).then(|| expression.clone())),
                GroupByExpr::All(_) => None,
            },
            _ => None,
        };
        self.windows.push(window);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.windows.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let Some(window) = self.current_window().cloned() else {
            return ControlFlow::Continue(());
        };
        for item in &mut select.projection {
            match item {
                SelectItem::UnnamedExpr(Expr::Identifier(identifier))
                    if identifier.value.eq_ignore_ascii_case("window") =>
                {
                    *item = SelectItem::ExprWithAlias {
                        expr: unnest_window_array(&window),
                        alias: Ident::new("window"),
                    };
                    self.changed = true;
                }
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts))
                    if parts.len() == 2 && parts[0].value.eq_ignore_ascii_case("window") =>
                {
                    let field = parts[1].value.clone();
                    *item = SelectItem::ExprWithAlias {
                        expr: get_field(unnest_window_array(&window), &field),
                        alias: Ident::new(field),
                    };
                    self.changed = true;
                }
                _ => {}
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Some(window) = self.current_window().cloned() else {
            return ControlFlow::Continue(());
        };
        if is_window_call(expression) {
            *expression = unnest_window_array(&window);
            self.changed = true;
            return ControlFlow::Continue(());
        }
        let field = match expression {
            Expr::CompoundIdentifier(parts)
                if parts.len() == 2 && parts[0].value.eq_ignore_ascii_case("window") =>
            {
                Some(parts[1].value.clone())
            }
            _ => None,
        };
        if let Some(field) = field {
            *expression = get_field(unnest_window_array(&window), &field);
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

fn is_window_call(expression: &Expr) -> bool {
    let Expr::Function(function) = expression else {
        return false;
    };
    function.name.to_string().eq_ignore_ascii_case("window")
}

fn query_projects_window_time(query: &Query) -> bool {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    select.projection.iter().any(|item| {
        let expression = match item {
            SelectItem::UnnamedExpr(expression) => expression,
            SelectItem::ExprWithAlias { expr, .. } => expr,
            _ => return false,
        };
        matches!(expression, Expr::Function(function) if function.name.to_string().eq_ignore_ascii_case("window_time"))
    })
}

fn nested_window_order_by(query: &Query) -> Option<OrderBy> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let [
        TableWithJoins {
            relation: TableFactor::Derived { subquery, .. },
            joins,
        },
    ] = select.from.as_slice()
    else {
        return None;
    };
    if !joins.is_empty() {
        return None;
    }
    let OrderByKind::Expressions(expressions) = &subquery.order_by.as_ref()?.kind else {
        return None;
    };
    let mut expressions = expressions.clone();
    for order in &mut expressions {
        if let Expr::CompoundIdentifier(parts) = &order.expr {
            if parts.len() == 2
                && parts[0].value.eq_ignore_ascii_case("window")
                && matches!(
                    parts[1].value.to_ascii_lowercase().as_str(),
                    "start" | "end"
                )
            {
                order.expr = Expr::Identifier(Ident::new(parts[1].value.clone()));
            }
        }
    }
    Some(OrderBy {
        kind: OrderByKind::Expressions(expressions),
        interpolate: None,
    })
}

fn wrapper_window_order_by(query: &Query) -> Option<OrderBy> {
    let SetExpr::Select(outer) = query.body.as_ref() else {
        return None;
    };
    let [
        TableWithJoins {
            relation:
                TableFactor::Derived {
                    subquery,
                    alias: Some(alias),
                    ..
                },
            joins,
        },
    ] = outer.from.as_slice()
    else {
        return None;
    };
    if !joins.is_empty()
        || alias.columns.is_empty()
        || !subquery.to_string().to_ascii_lowercase().contains("window")
    {
        return None;
    }
    let order_by = subquery
        .order_by
        .clone()
        .or_else(|| nested_window_order_by(subquery))?;
    let OrderByKind::Expressions(expressions) = order_by.kind else {
        return None;
    };
    let SetExpr::Select(inner) = subquery.body.as_ref() else {
        return None;
    };
    let mut result = Vec::with_capacity(expressions.len());
    for mut expression in expressions {
        let order_name = final_identifier(&expression.expr)?;
        let index = inner.projection.iter().position(|item| {
            projection_name(item).is_some_and(|name| name.eq_ignore_ascii_case(&order_name))
        })?;
        let _column = alias.columns.get(index)?;
        expression.expr = Expr::Value(
            sqlparser::ast::Value::Number((2 * index + 2).to_string(), false).with_empty_span(),
        );
        result.push(expression);
    }
    Some(OrderBy {
        kind: OrderByKind::Expressions(result),
        interpolate: None,
    })
}

fn final_identifier(expression: &Expr) -> Option<String> {
    match expression {
        Expr::Identifier(identifier) => Some(identifier.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|part| part.value.clone()),
        _ => None,
    }
}

fn projection_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        SelectItem::UnnamedExpr(expression) => final_identifier(expression),
        _ => None,
    }
}

fn unnest_window_array(expression: &Expr) -> Expr {
    let Expr::Function(window) = expression else {
        unreachable!("window rewrite context stores a function call")
    };
    function_call(
        "unnest",
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(function_call(
                "spark_window_array",
                window.args.clone(),
            )))],
            clauses: vec![],
        }),
    )
}

fn get_field(expression: Expr, field: &str) -> Expr {
    function_call(
        "get_field",
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    sqlparser::ast::Value::SingleQuotedString(field.to_owned()).with_empty_span(),
                ))),
            ],
            clauses: vec![],
        }),
    )
}

fn function_call(name: &str, args: FunctionArguments) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// `session_window(ts, gap)` outside GROUP BY is the row's own session
/// `[ts, ts + gap)`; Spark drops rows whose window is NULL.
fn project_session_windows(select: &mut Select) -> bool {
    let mut filters = Vec::new();
    for item in &mut select.projection {
        let (expression, alias) = match item {
            SelectItem::UnnamedExpr(expression) => (expression, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.clone())),
            _ => continue,
        };
        let whole_call = is_session_call(expression);
        let before = filters.len();
        let _ = sqlparser::ast::visit_expressions_mut(expression, |node| {
            if let Some((window, filter)) = session_parts(node) {
                *node = window;
                filters.push(filter);
            }
            // `session_window(..).end`: DataFusion cannot dot into a
            // parenthesized struct, so read the field with get_field.
            let field_read = match &*node {
                Expr::CompoundFieldAccess { root, access_chain }
                    if matches!(root.as_ref(), Expr::Nested(inner)
                        if matches!(inner.as_ref(), Expr::Function(f) if f.name.to_string() == "named_struct")) =>
                {
                    match access_chain.first() {
                        Some(sqlparser::ast::AccessExpr::Dot(Expr::Identifier(field))) => {
                            Some((root.clone(), field.clone(), access_chain[1..].to_vec()))
                        }
                        _ => None,
                    }
                }
                _ => None,
            };
            if let Some((root, field, rest)) = field_read {
                let field = Expr::value(sqlparser::ast::Value::SingleQuotedString(
                    field.value.clone(),
                ));
                let read = crate::spark_dialect::call("get_field", vec![*root, field]);
                *node = if rest.is_empty() {
                    read
                } else {
                    Expr::CompoundFieldAccess {
                        root: Box::new(read),
                        access_chain: rest,
                    }
                };
            }
            ControlFlow::<()>::Continue(())
        });
        if whole_call && alias.is_none() && filters.len() > before {
            let expr = expression.clone();
            *item = SelectItem::ExprWithAlias {
                expr,
                alias: Ident::new("session_window"),
            };
        }
    }
    if filters.is_empty() {
        return false;
    }
    for filter in filters {
        select.selection = Some(match select.selection.take() {
            Some(existing) => Expr::BinaryOp {
                left: Box::new(Expr::Nested(Box::new(existing))),
                op: sqlparser::ast::BinaryOperator::And,
                right: Box::new(filter),
            },
            None => filter,
        });
    }
    true
}

fn is_session_call(expression: &Expr) -> bool {
    matches!(expression, Expr::Function(function)
        if function.name.to_string().eq_ignore_ascii_case("session_window"))
}

fn session_parts(expression: &Expr) -> Option<(Expr, Expr)> {
    let Expr::Function(function) = expression else {
        return None;
    };
    if !is_session_call(expression) {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let [
        FunctionArg::Unnamed(FunctionArgExpr::Expr(ts)),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(gap)),
    ] = list.args.as_slice()
    else {
        return None;
    };
    let start = format!("CAST({ts} AS TIMESTAMP)");
    let end = format!("{start} + TRY_CAST({gap} AS INTERVAL)");
    let parse = |text: &str| {
        Parser::new(&crate::spark_dialect::SparkDialect)
            .try_with_sql(text)
            .and_then(|mut parser| parser.parse_expr())
            .ok()
    };
    Some((
        Expr::Nested(Box::new(parse(&format!(
            "named_struct('start', {start}, 'end', {end})"
        ))?)),
        parse(&format!("({end}) IS NOT NULL"))?,
    ))
}
