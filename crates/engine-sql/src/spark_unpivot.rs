//! Spark SQL `UNPIVOT`, which DataFusion does not plan:
//! `src UNPIVOT [INCLUDE|EXCLUDE NULLS] (v FOR n IN (a [AS x], b, ...))`
//! becomes one row per source row and listed column, in that order:
//! `SELECT <other columns>, CASE k WHEN 0 THEN 'x' ... END AS n,
//!  CASE k WHEN 0 THEN a ... END AS v FROM (SELECT *, explode(array(0, ...)) AS k FROM src)`,
//! filtered on non-NULL values unless `INCLUDE NULLS`. Several value
//! columns (`(v1, v2) FOR n IN ((a, b) AS x, ...)`) unpivot together; the
//! other columns need the source schema ([`unpivot_sources`]).

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, ExprWithAlias, NullInclusion, Query, Statement, TableFactor, Visit, VisitMut, Visitor,
    VisitorMut,
};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

const KEY: &str = "__spark_unpivot_k";

fn parse(sql: &str) -> Option<Vec<Statement>> {
    if !sql.to_ascii_lowercase().contains("unpivot") {
        return None;
    }
    Parser::parse_sql(&SparkDialect, sql).ok()
}

/// SQL text of each UNPIVOT source, in rewrite order; `None` without UNPIVOT.
pub(crate) fn unpivot_sources(sql: &str) -> Option<Vec<String>> {
    struct Sources(Vec<String>);
    impl Visitor for Sources {
        type Break = ();
        fn post_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            if let TableFactor::Unpivot { table, .. } = factor {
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

/// `sql` with each UNPIVOT rewritten, given every source's column names.
pub(crate) fn rewrite_unpivots(sql: &str, columns: &[Vec<String>]) -> Option<String> {
    struct Rewriter<'a> {
        columns: std::slice::Iter<'a, Vec<String>>,
        failed: bool,
        counter: usize,
    }
    impl VisitorMut for Rewriter<'_> {
        type Break = ();
        fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Unpivot { .. } = factor {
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
    let mut rewriter = Rewriter { columns: columns.iter(), failed: false, counter: 0 };
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    if rewriter.failed || rewriter.counter == 0 {
        return None;
    }
    Some(statements.iter().map(ToString::to_string).collect::<Vec<_>>().join(";\n"))
}

/// Spark's `UNPIVOT_VALUE_DATA_TYPE_MISMATCH` when the columns unpivoted
/// into one value have no least common type (numbers widen, dates and
/// timestamps widen, NULL fits anything, nothing promotes to STRING), given
/// every source's fields. Several value columns compare as structs.
pub(crate) fn unpivot_type_error(sql: &str, sources: &[Vec<datafusion::arrow::datatypes::Field>]) -> Option<String> {
    use datafusion::arrow::datatypes::{DataType as T, Field};
    struct Finder<'a> {
        sources: std::slice::Iter<'a, Vec<Field>>,
        error: Option<String>,
    }
    fn compatible(types: &[&T]) -> bool {
        let types: Vec<&T> = types.iter().copied().filter(|t| !matches!(t, T::Null)).collect();
        let text = |t: &T| matches!(t, T::Utf8 | T::LargeUtf8 | T::Utf8View);
        let datetime = |t: &T| matches!(t, T::Date32 | T::Date64 | T::Timestamp(..));
        types.windows(2).all(|pair| pair[0] == pair[1])
            || types.iter().all(|t| t.is_numeric())
            || types.iter().all(|t| datetime(t))
            || types.iter().all(|t| text(t))
    }
    impl Visitor for Finder<'_> {
        type Break = ();
        fn post_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            let TableFactor::Unpivot { table, value, columns, .. } = factor else {
                return ControlFlow::Continue(());
            };
            let Some(source) = self.sources.next() else {
                return ControlFlow::Continue(());
            };
            let field = |expr: &Expr| {
                let name = column_name(expr)?;
                source.iter().find(|f| f.name().eq_ignore_ascii_case(&name))
            };
            // Each entry's fields, in value order (unknown columns: no check).
            let mut entries: Vec<Vec<&Field>> = Vec::new();
            for ExprWithAlias { expr, .. } in columns {
                match tuple(expr).into_iter().map(field).collect::<Option<Vec<_>>>() {
                    Some(fields) => entries.push(fields),
                    None => return ControlFlow::Continue(()),
                }
            }
            let width = tuple(value).len();
            let fine = (0..width).all(|position| {
                compatible(&entries.iter().filter_map(|e| e.get(position).map(|f| f.data_type())).collect::<Vec<_>>())
            });
            if fine {
                return ControlFlow::Continue(());
            }
            let type_sql = crate::spark_error_sql::type_sql;
            // Spark's qualifier of the source columns in the struct's name.
            let qualifier = match table.as_ref() {
                TableFactor::Derived { alias: Some(alias), .. } | TableFactor::Table { alias: Some(alias), .. } => {
                    alias.name.value.clone()
                }
                TableFactor::Table { name, .. } => name.0.last().map(|part| part.to_string()).unwrap_or_default(),
                _ => "__auto_generated_subquery_name".to_owned(),
            };
            let mut groups: Vec<(String, Vec<String>)> = Vec::new();
            for fields in &entries {
                let (sql, column) = match fields.as_slice() {
                    [only] if width == 1 => {
                        if matches!(only.data_type(), T::Null) {
                            continue;
                        }
                        (type_sql(only.data_type()), quote(only.name()))
                    }
                    _ => {
                        let members = fields
                            .iter()
                            .map(|f| {
                                format!("{}: {}{}", f.name(), type_sql(f.data_type()), if f.is_nullable() { "" } else { " NOT NULL" })
                            })
                            .collect::<Vec<_>>()
                            .join(", ");
                        let args = fields
                            .iter()
                            .map(|f| format!("'{}', {qualifier}.{}", f.name(), f.name()))
                            .collect::<Vec<_>>()
                            .join(", ");
                        // `toSQLId` of the name: each `.` part quoted.
                        let name = format!("named_struct({args})");
                        (format!("STRUCT<{members}>"), format!("`{}`", name.split('.').collect::<Vec<_>>().join("`.`")))
                    }
                };
                match groups.iter_mut().find(|(known, _)| *known == sql) {
                    Some((_, columns)) => columns.push(column),
                    None => groups.push((sql, vec![column])),
                }
            }
            groups.sort();
            let shown = groups
                .iter()
                .map(|(sql, columns)| format!("\"{sql}\" ({})", columns.join(", ")))
                .collect::<Vec<_>>()
                .join(", ");
            self.error = Some(format!(
                "[UNPIVOT_VALUE_DATA_TYPE_MISMATCH] Unpivot value columns must share a least common type, some types do not: [{shown}]. SQLSTATE: 42K09;"
            ));
            ControlFlow::Break(())
        }
    }
    let statements = parse(sql)?;
    let mut finder = Finder { sources: sources.iter(), error: None };
    let _ = statements.visit(&mut finder);
    finder.error
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The column name an unpivoted expression stands for.
fn column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|ident| ident.value.clone()),
        _ => None,
    }
}

fn tuple(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Tuple(items) => items.iter().collect(),
        Expr::Nested(inner) => vec![inner.as_ref()],
        other => vec![other],
    }
}

fn derived(factor: &TableFactor, source_columns: &[String], counter: usize) -> Option<TableFactor> {
    let TableFactor::Unpivot { table, value, name, columns, null_inclusion, alias } = factor else {
        return None;
    };
    let values: Vec<String> = tuple(value).into_iter().map(column_name).collect::<Option<_>>()?;
    let mut used = Vec::new();
    let mut entries: Vec<(String, Vec<&Expr>)> = Vec::new();
    for ExprWithAlias { expr, alias } in columns {
        let items = tuple(expr);
        if items.len() != values.len() {
            return None;
        }
        let names: Vec<String> = items.iter().map(|e| column_name(e)).collect::<Option<_>>()?;
        used.extend(names.iter().map(|n| n.to_ascii_lowercase()));
        let label = match alias {
            Some(alias) => alias.value.clone(),
            None => names.join("_"),
        };
        entries.push((label, items));
    }
    if entries.is_empty() {
        return None;
    }
    let mut select: Vec<String> = source_columns
        .iter()
        .filter(|c| !used.contains(&c.to_ascii_lowercase()))
        .map(|c| quote(c))
        .collect();
    let key = quote(KEY);
    let cases = |cell: &dyn Fn(usize) -> String| {
        let arms: String = (0..entries.len())
            .map(|i| format!(" WHEN {i} THEN {}", cell(i)))
            .collect();
        format!("CASE {key}{arms} END")
    };
    select.push(format!("{} AS {}", cases(&|i| string_literal(&entries[i].0)), quote(&name.value)));
    for (position, value) in values.iter().enumerate() {
        select.push(format!(
            "{} AS {}",
            cases(&|i| entries[i].1[position].to_string()),
            quote(value)
        ));
    }
    let keys = (0..entries.len()).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let mut sql = format!(
        "SELECT {} FROM (SELECT *, explode(array({keys})) AS {key} FROM {table}) AS `__spark_unpivot_src_{counter}`",
        select.join(", ")
    );
    if !matches!(null_inclusion, Some(NullInclusion::IncludeNulls)) {
        let any_value = values
            .iter()
            .map(|v| format!("{} IS NOT NULL", quote(v)))
            .collect::<Vec<_>>()
            .join(" OR ");
        sql = format!("SELECT * FROM ({sql}) AS `__spark_unpivot_all_{counter}` WHERE {any_value}");
    }
    let subquery: Query =
        Parser::new(&SparkDialect).try_with_sql(&sql).ok()?.parse_query().ok()?.as_ref().clone();
    let alias = alias.clone().unwrap_or_else(|| sqlparser::ast::TableAlias {
        explicit: true,
        at: None,
        name: sqlparser::ast::Ident::new(format!("__spark_unpivot_{counter}")),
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
    fn rewrites_unpivot() {
        let sql = "SELECT * FROM (SELECT 1 id, 2 a, 3 b) UNPIVOT (v FOR k IN (a, b AS bee))";
        assert_eq!(unpivot_sources(sql).unwrap(), vec!["(SELECT 1 AS id, 2 AS a, 3 AS b)".to_string()]);
        let columns = vec![vec!["id".to_string(), "a".to_string(), "b".to_string()]];
        let rewritten = rewrite_unpivots(sql, &columns).unwrap();
        assert!(rewritten.contains("SELECT `id`, CASE `__spark_unpivot_k` WHEN 0 THEN 'a' WHEN 1 THEN 'bee' END AS `k`"), "{rewritten}");
        assert!(rewritten.contains("WHERE `v` IS NOT NULL"), "{rewritten}");
        let include = rewrite_unpivots(
            "SELECT * FROM t UNPIVOT INCLUDE NULLS ((x, y) FOR k IN ((a, b) AS p, (c, d)))",
            &[vec!["id".into(), "a".into(), "b".into(), "c".into(), "d".into()]],
        )
        .unwrap();
        assert!(include.contains("WHEN 1 THEN 'c_d'"), "{include}");
        assert!(!include.contains("IS NOT NULL"), "{include}");
        assert!(unpivot_sources("SELECT 1").is_none());
    }
}
