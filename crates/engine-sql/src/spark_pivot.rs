//! Spark SQL `PIVOT`, which DataFusion does not plan:
//! `src PIVOT (agg(x) [AS a], ... FOR col IN (v1 [AS n1], ...))` becomes
//! `(SELECT <other columns>, agg(CASE WHEN col <=> v1 THEN x END) AS n1, ...
//!   FROM src GROUP BY <other columns>)`, the grouping columns being the
//! source's columns not used by the aggregates or the pivot column (which
//! needs the source schema: [`pivot_sources`] lists the sources to plan,
//! [`rewrite_pivots`] uses their column names).

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, ExprWithAlias, FunctionArg, FunctionArgExpr, FunctionArguments, PivotValueSource, Query,
    Statement, TableFactor, Value, Visit, VisitMut, Visitor, VisitorMut,
};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

fn parse(sql: &str) -> Option<Vec<Statement>> {
    if !sql.to_ascii_lowercase().contains("pivot") {
        return None;
    }
    Parser::parse_sql(&SparkDialect, sql).ok()
}

/// SQL text of each PIVOT source, in rewrite order; `None` without PIVOT.
pub(crate) fn pivot_sources(sql: &str) -> Option<Vec<String>> {
    struct Sources(Vec<String>);
    impl Visitor for Sources {
        type Break = ();
        fn post_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            if let TableFactor::Pivot { table, .. } = factor {
                self.0.push(table.to_string());
            }
            ControlFlow::Continue(())
        }
    }
    let statements = parse(sql)?;
    let mut sources = Sources(Vec::new());
    let _ = statements.visit(&mut sources);
    (!sources.0.is_empty()).then_some(sources.0)
}

/// `sql` with each PIVOT rewritten, given the column names of every source
/// from [`pivot_sources`]; `None` when a PIVOT form is not covered.
pub(crate) fn rewrite_pivots(sql: &str, columns: &[Vec<String>]) -> Option<String> {
    struct Rewriter<'a> {
        columns: std::slice::Iter<'a, Vec<String>>,
        failed: bool,
        counter: usize,
    }
    impl VisitorMut for Rewriter<'_> {
        type Break = ();
        fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Pivot { .. } = factor {
                let columns = self.columns.next();
                self.counter += 1;
                match columns.and_then(|columns| derived(factor, columns, self.counter)) {
                    Some(replacement) => *factor = replacement,
                    None => self.failed = true,
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = parse(sql)?;
    let mut rewriter = Rewriter {
        columns: columns.iter(),
        failed: false,
        counter: 0,
    };
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    if rewriter.failed || rewriter.counter == 0 {
        return None;
    }
    Some(
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(";\n"),
    )
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Spark's pivot column name for a value: the string itself, else its SQL.
fn value_name(value: &ExprWithAlias) -> String {
    if let Some(alias) = &value.alias {
        return alias.value.clone();
    }
    match &value.expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            other => other.to_string(),
        },
        other => other.to_string(),
    }
}

fn identifiers(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    let _ = sqlparser::ast::visit_expressions(expr, |e| {
        match e {
            Expr::Identifier(ident) => names.push(ident.value.to_ascii_lowercase()),
            Expr::CompoundIdentifier(parts) => {
                if let Some(last) = parts.last() {
                    names.push(last.value.to_ascii_lowercase());
                }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    names
}

/// `agg(args)` with each argument kept only where `condition` holds.
fn conditional_aggregate(aggregate: &Expr, condition: &str) -> Option<String> {
    let Expr::Function(function) = aggregate else {
        return None;
    };
    let mut function = function.clone();
    let FunctionArguments::List(list) = &mut function.args else {
        return None;
    };
    for arg in &mut list.args {
        let FunctionArg::Unnamed(arg) = arg else {
            return None;
        };
        let value = match arg {
            FunctionArgExpr::Expr(expr) => expr.to_string(),
            FunctionArgExpr::Wildcard => "1".to_string(),
            _ => return None,
        };
        let case = format!("CASE WHEN {condition} THEN {value} END");
        *arg = FunctionArgExpr::Expr(
            Parser::new(&SparkDialect)
                .try_with_sql(&case)
                .ok()?
                .parse_expr()
                .ok()?,
        );
    }
    Some(function.to_string())
}

fn derived(factor: &TableFactor, columns: &[String], counter: usize) -> Option<TableFactor> {
    let TableFactor::Pivot {
        table,
        aggregate_functions,
        value_column,
        value_source: PivotValueSource::List(values),
        default_on_null: None,
        alias,
    } = factor
    else {
        return None;
    };
    let [pivot_column] = value_column.as_slice() else {
        return None;
    };
    let mut used: Vec<String> = identifiers(pivot_column);
    for aggregate in aggregate_functions {
        used.extend(identifiers(&aggregate.expr));
    }
    let group: Vec<String> = columns
        .iter()
        .filter(|c| !used.contains(&c.to_ascii_lowercase()))
        .map(|c| quote(c))
        .collect();
    let mut select = group.clone();
    for value in values {
        let condition = format!("{pivot_column} IS NOT DISTINCT FROM {}", value.expr);
        for aggregate in aggregate_functions {
            let mut name = value_name(value);
            if aggregate_functions.len() > 1 {
                let suffix = match &aggregate.alias {
                    Some(alias) => alias.value.clone(),
                    None => aggregate.expr.to_string(),
                };
                name = format!("{name}_{suffix}");
            }
            let cell = conditional_aggregate(&aggregate.expr, &condition)?;
            // Spark's PivotFirst: a cell without input rows is NULL (count
            // too) when the result is atomic; collections keep the
            // conditional aggregate's own empty value.
            let lowered = aggregate.expr.to_string().to_ascii_lowercase();
            let collection = ["collect_list(", "collect_set(", "array_agg(", "histogram_numeric(", "map_agg("]
                .iter()
                .any(|name| lowered.starts_with(name));
            let cell = if collection {
                cell
            } else {
                format!("CASE WHEN count(CASE WHEN {condition} THEN 1 END) > 0 THEN {cell} END")
            };
            select.push(format!("{cell} AS {}", quote(&name)));
        }
    }
    let group_by = if group.is_empty() {
        String::new()
    } else {
        format!(" GROUP BY {}", group.join(", "))
    };
    let sql = format!("SELECT {} FROM {table}{group_by}", select.join(", "));
    let subquery: Query = Parser::new(&SparkDialect)
        .try_with_sql(&sql)
        .ok()?
        .parse_query()
        .ok()?
        .as_ref()
        .clone();
    let alias = alias.clone().unwrap_or_else(|| sqlparser::ast::TableAlias {
        explicit: true,
        at: None,
        name: sqlparser::ast::Ident::new(format!("__spark_pivot_{counter}")),
        columns: Vec::new(),
    });
    Some(TableFactor::Derived {
        lateral: false,
        subquery: Box::new(subquery),
        alias: Some(alias),
        sample: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_pivot_to_conditional_aggregates() {
        let sql =
            "SELECT * FROM (SELECT g, k, id FROM t) PIVOT (count(id) FOR g IN ('a', 'b' AS bee))";
        assert_eq!(
            pivot_sources(sql).unwrap(),
            vec!["(SELECT g, k, id FROM t)".to_string()]
        );
        let columns = vec![vec!["g".to_string(), "k".to_string(), "id".to_string()]];
        let rewritten = rewrite_pivots(sql, &columns).unwrap();
        assert!(rewritten.contains("GROUP BY `k`"), "{rewritten}");
        assert!(
            rewritten.contains("THEN count(CASE WHEN g IS NOT DISTINCT FROM 'a' THEN id END) END AS `a`"),
            "{rewritten}"
        );
        assert!(rewritten.contains("AS `bee`"), "{rewritten}");
        assert!(pivot_sources("SELECT 1").is_none());
    }
}
