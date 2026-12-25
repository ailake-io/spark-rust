//! Spark readings DataFusion's SQL planner would change:
//! - `transform(arr, x -> x.a)`: `x.a` is field `a` of the lambda variable
//!   (DataFusion reads a qualified column); inside a lambda body
//!   `param.f.g` becomes `param['f']['g']`.
//! - `CAST(s AS STRUCT<B: INT>)`: Spark keeps the field name's case
//!   (DataFusion lowercases unquoted names); cast types get quoted names.
//! - `VALUES (DATE '..'), (TIMESTAMP '..')`: Spark's wider type is TIMESTAMP
//!   (DataFusion's is a zone-less nanosecond timestamp); such DATE literals
//!   are written as TIMESTAMP literals (midnight in the session zone).
//! - `NOT 'text'`: Spark casts the text to BOOLEAN.
//! - `SELECT 1 HAVING 1 > 0`: without FROM, GROUP BY or aggregates Spark's
//!   HAVING filters the one row (DataFusion asks for a GROUP BY).

use sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, CastKind, DataType, Expr, Ident, Query, SetExpr,
    Subscript, TimezoneInfo, UnaryOperator, Value, ValueWithSpan, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

pub(crate) fn rewrite_spark_ast(sql: &str) -> Option<String> {
    let upper = sql.to_ascii_uppercase();
    if !sql.contains("->")
        && !upper.contains("STRUCT<")
        && !upper.contains("VALUES")
        && !upper.contains("HAVING")
        && !upper.contains("NOT '")
    {
        return None;
    }
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut rewriter = LambdaFields::default();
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
struct LambdaFields {
    /// Parameters of the lambdas being visited, innermost last.
    params: Vec<Vec<Ident>>,
    changed: bool,
}

impl LambdaFields {
    fn is_param(&self, ident: &Ident) -> bool {
        self.params
            .iter()
            .flatten()
            .any(|param| param.value.eq_ignore_ascii_case(&ident.value))
    }
}

impl VisitorMut for LambdaFields {
    type Break = ();

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        if let SetExpr::Select(select) = query.body.as_mut() {
            let global = select.from.is_empty()
                && crate::spark_error_sql::group_by_is_empty(select)
                && !crate::spark_error_sql::has_aggregate(&select.projection)
                && !crate::spark_error_sql::has_aggregate(&select.having);
            if global {
                if let Some(having) = select.having.take() {
                    select.selection = Some(match select.selection.take() {
                        Some(selection) => Expr::BinaryOp {
                            left: Box::new(selection),
                            op: BinaryOperator::And,
                            right: Box::new(having),
                        },
                        None => having,
                    });
                    self.changed = true;
                }
            }
        }
        let SetExpr::Values(values) = query.body.as_mut() else {
            return ControlFlow::Continue(());
        };
        let typed = |expr: &Expr| match expr {
            Expr::TypedString(typed) => Some(typed.data_type.clone()),
            _ => None,
        };
        let columns = values
            .rows
            .iter()
            .map(|row| row.content.len())
            .max()
            .unwrap_or(0);
        for column in 0..columns {
            let cells = || values.rows.iter().filter_map(|row| row.content.get(column));
            let timestamp =
                cells().any(|cell| matches!(typed(cell), Some(DataType::Timestamp(..))));
            if !timestamp || !cells().any(|cell| typed(cell) == Some(DataType::Date)) {
                continue;
            }
            for row in &mut values.rows {
                if let Some(Expr::TypedString(typed)) = row.content.get_mut(column) {
                    if typed.data_type == DataType::Date {
                        typed.data_type = DataType::Timestamp(None, TimezoneInfo::None);
                        self.changed = true;
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Lambda(lambda) = expr {
            self.params.push(
                lambda
                    .params
                    .iter()
                    .map(|param| param.name.clone())
                    .collect(),
            );
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Lambda(_) => {
                self.params.pop();
            }
            Expr::Cast { data_type, .. } => {
                self.changed |= quote_struct_fields(data_type);
            }
            Expr::UnaryOp { op: UnaryOperator::Not, expr: inner }
                if matches!(
                    inner.as_ref(),
                    Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(_), .. })
                ) =>
            {
                let text = std::mem::replace(inner.as_mut(), Expr::value(Value::Null));
                **inner = Expr::Cast {
                    kind: CastKind::Cast,
                    expr: Box::new(text),
                    data_type: DataType::Boolean,
                    format: None,
                };
                self.changed = true;
            }
            Expr::CompoundIdentifier(parts) if parts.len() > 1 && self.is_param(&parts[0]) => {
                let access_chain = parts[1..]
                    .iter()
                    .map(|field| {
                        AccessExpr::Subscript(Subscript::Index {
                            index: Expr::value(Value::SingleQuotedString(field.value.clone())),
                        })
                    })
                    .collect();
                *expr = Expr::CompoundFieldAccess {
                    root: Box::new(Expr::Identifier(parts[0].clone())),
                    access_chain,
                };
                self.changed = true;
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Quotes the unquoted field names of STRUCT types in `data_type`.
fn quote_struct_fields(data_type: &mut DataType) -> bool {
    match data_type {
        DataType::Struct(fields, _) => {
            let mut changed = false;
            for field in fields {
                if let Some(name) = &mut field.field_name {
                    if name.quote_style.is_none() {
                        name.quote_style = Some('`');
                        changed = true;
                    }
                }
                changed |= quote_struct_fields(&mut field.field_type);
            }
            changed
        }
        DataType::Array(
            ArrayElemTypeDef::AngleBracket(element)
            | ArrayElemTypeDef::SquareBracket(element, _)
            | ArrayElemTypeDef::Parenthesis(element),
        ) => quote_struct_fields(element),
        DataType::Map(key, value, _) => {
            // Both sides are visited.
            let key = quote_struct_fields(key);
            quote_struct_fields(value) || key
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::rewrite_spark_ast;

    #[test]
    fn lambda_variable_fields_become_subscripts() {
        assert_eq!(
            rewrite_spark_ast("SELECT transform(s, x -> x.a.b + t.c) FROM t").as_deref(),
            Some("SELECT transform(s, x -> x['a']['b'] + t.c) FROM t")
        );
        assert_eq!(rewrite_spark_ast("SELECT t.a FROM t"), None);
        assert_eq!(
            rewrite_spark_ast("SELECT * FROM VALUES (DATE '2024-01-01', DATE '2024-01-02'), (TIMESTAMP '2024-01-01 10:00:00', DATE '2024-01-03') t(x, y)").as_deref(),
            Some("SELECT * FROM (VALUES (TIMESTAMP '2024-01-01', DATE '2024-01-02'), (TIMESTAMP '2024-01-01 10:00:00', DATE '2024-01-03')) t (x, y)")
        );
        assert_eq!(
            rewrite_spark_ast("SELECT CAST(s AS ARRAY<STRUCT<B: INT>>) FROM t").as_deref(),
            Some("SELECT CAST(s AS ARRAY<STRUCT<`B` INT>>) FROM t")
        );
    }
}
