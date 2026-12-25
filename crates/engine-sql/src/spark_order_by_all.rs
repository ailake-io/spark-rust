//! Spark's `ORDER BY ALL`: sort by every output column, left to right, with
//! the clause's direction and NULLS placement. A select column named `all`
//! takes precedence, as in Spark.

use sqlparser::ast::{
    Expr, OrderBy, OrderByExpr, OrderByKind, OrderByOptions, Query, SelectItem, SetExpr,
    Statement, Value,
};

fn order_by_all(query: &Query) -> Option<OrderByOptions> {
    let order_by = query.order_by.as_ref()?;
    let options = match &order_by.kind {
        OrderByKind::All(options) => options.clone(),
        OrderByKind::Expressions(exprs) => match exprs.as_slice() {
            [OrderByExpr { expr: Expr::Identifier(ident), options, with_fill: None }]
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("all") =>
            {
                options.clone()
            }
            _ => return None,
        },
    };
    if let SetExpr::Select(select) = query.body.as_ref() {
        let names_all = select.projection.iter().any(|item| match item {
            SelectItem::ExprWithAlias { alias, .. } => alias.value.eq_ignore_ascii_case("all"),
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                ident.value.eq_ignore_ascii_case("all")
            }
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                parts.last().is_some_and(|ident| ident.value.eq_ignore_ascii_case("all"))
            }
            _ => false,
        });
        if names_all {
            return None;
        }
    }
    Some(options)
}

fn single_query(sql: &str) -> Option<Query> {
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    if statements.len() != 1 {
        return None;
    }
    match statements.pop()? {
        Statement::Query(query) => Some(*query),
        _ => None,
    }
}

/// The query without its `ORDER BY ALL`, planned to learn the output width.
pub(crate) fn source_query(sql: &str) -> Option<String> {
    let mut query = single_query(sql)?;
    order_by_all(&query)?;
    query.order_by = None;
    Some(query.to_string())
}

/// `ORDER BY ALL` replaced by the ordinals `1..=columns`.
pub(crate) fn rewrite(sql: &str, columns: usize) -> Option<String> {
    let mut query = single_query(sql)?;
    let options = order_by_all(&query)?;
    query.order_by = Some(OrderBy {
        kind: OrderByKind::Expressions(
            (1..=columns)
                .map(|ordinal| OrderByExpr {
                    expr: Expr::value(Value::Number(ordinal.to_string(), false)),
                    options: options.clone(),
                    with_fill: None,
                })
                .collect(),
        ),
        interpolate: None,
    });
    Some(query.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_order_by_all() {
        assert_eq!(
            source_query("SELECT k, a FROM t ORDER BY ALL DESC").as_deref(),
            Some("SELECT k, a FROM t")
        );
        assert_eq!(
            rewrite("SELECT k, a FROM t ORDER BY ALL DESC NULLS FIRST LIMIT 3", 2).as_deref(),
            Some("SELECT k, a FROM t ORDER BY 1 DESC NULLS FIRST, 2 DESC NULLS FIRST LIMIT 3")
        );
        assert!(source_query("SELECT k AS all FROM t ORDER BY all").is_none());
        assert!(source_query("SELECT k FROM t ORDER BY `all`").is_none());
        assert!(source_query("SELECT k FROM t ORDER BY k").is_none());
    }
}
