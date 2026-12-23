//! `input_file_name()`, `input_file_block_start()`, `input_file_block_length()`
//! and `_metadata` over file reads. Each file of the read gets hidden columns
//! with its values; the expressions read those columns. Shared by the SQL
//! file tables (`json.\`path\``) and the Connect file reads.

use std::ops::ControlFlow;

use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::prelude::lit;
use sqlparser::ast::{
    Expr, FunctionArguments, Ident, SelectItem, Statement, TableFactor, VisitMut,
    VisitorMut, WildcardAdditionalOptions,
};

use crate::NativeQuery;

pub const FILE: &str = "__spark_rust_input_file";
pub const START: &str = "__spark_rust_input_block_start";
pub const LENGTH: &str = "__spark_rust_input_block_length";
pub const METADATA: &str = "__spark_rust_file_metadata";
pub const HIDDEN: [&str; 4] = [FILE, START, LENGTH, METADATA];

/// Spark's `file:` URI form of an absolute path.
pub fn uri_path(path: &str) -> String {
    let mut encoded = String::with_capacity(path.len());
    for character in path.chars() {
        match character {
            ' ' => encoded.push_str("%20"),
            '%' => encoded.push_str("%25"),
            '#' => encoded.push_str("%23"),
            '?' => encoded.push_str("%3F"),
            other => encoded.push(other),
        }
    }
    encoded
}

/// `query` (one file's rows) with the hidden columns of `path`.
pub fn tag_input_file(query: NativeQuery, path: &std::path::Path) -> Result<NativeQuery> {
    let meta = std::fs::metadata(path)
        .map_err(|error| DataFusionError::Execution(format!("{}: {error}", path.display())))?;
    let absolute = std::path::absolute(path)
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|_| path.to_string_lossy().into_owned());
    let uri = uri_path(&absolute);
    let size = meta.len() as i64;
    let modified = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |duration| duration.as_micros() as i64);
    let metadata = datafusion::functions::core::expr_fn::named_struct(vec![
        lit("file_path"),
        lit(format!("file:{uri}")),
        lit("file_name"),
        lit(absolute.rsplit('/').next().unwrap_or_default().to_owned()),
        lit("file_size"),
        lit(size),
        lit("file_block_start"),
        lit(0i64),
        lit("file_block_length"),
        lit(size),
        lit("file_modification_time"),
        lit(ScalarValue::TimestampMicrosecond(Some(modified), Some("UTC".into()))),
    ]);
    query.with_columns(vec![
        (FILE.into(), lit(format!("file://{uri}"))),
        (START.into(), lit(0i64)),
        (LENGTH.into(), lit(size)),
        (METADATA.into(), metadata),
    ])
}

/// Whether SQL text may use the file expressions.
/// Whether SQL text may use the file expressions (`input_file_*()`,
/// `_metadata`).
pub fn mentions_file_expressions(sql: &str) -> bool {
    mentions(sql)
}

pub(crate) fn mentions(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    lower.contains("input_file_") || lower.contains("_metadata")
}

/// Rewrites the file expressions to the hidden columns and leaves those
/// columns out of `*` in the SELECTs reading one of `tagged` (generated
/// table names). Returns whether `input_file_name()` and friends were used.
pub(crate) fn rewrite_statements(statements: &mut [Statement], tagged: &[String]) -> bool {
    struct Expressions(bool);
    impl VisitorMut for Expressions {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            match expr {
                Expr::Function(function)
                    if matches!(&function.args, FunctionArguments::None)
                        || matches!(&function.args, FunctionArguments::List(list) if list.args.is_empty()) =>
                {
                    let column = match function.name.to_string().to_ascii_lowercase().as_str() {
                        "input_file_name" => FILE,
                        "input_file_block_start" => START,
                        "input_file_block_length" => LENGTH,
                        _ => return ControlFlow::Continue(()),
                    };
                    *expr = Expr::Identifier(Ident::new(column));
                    self.0 = true;
                }
                Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("_metadata") => {
                    *ident = Ident::new(METADATA);
                }
                Expr::CompoundIdentifier(parts) => {
                    for part in parts.iter_mut() {
                        if part.value.eq_ignore_ascii_case("_metadata") {
                            *part = Ident::new(METADATA);
                        }
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    struct Stars<'a>(&'a [String]);
    impl VisitorMut for Stars<'_> {
        type Break = ();
        fn post_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
            let reads_tagged = select.from.iter().any(|from| {
                std::iter::once(&from.relation)
                    .chain(from.joins.iter().map(|join| &join.relation))
                    .any(|factor| match factor {
                        TableFactor::Table { name, .. } => {
                            self.0.iter().any(|tagged| name.to_string() == *tagged)
                        }
                        _ => false,
                    })
            });
            if !reads_tagged {
                return ControlFlow::Continue(());
            }
            for item in &mut select.projection {
                let (SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options)) = item
                else {
                    continue;
                };
                hide(options);
            }
            ControlFlow::Continue(())
        }
    }
    // `_metadata` and its fields keep Spark's names (`file_size`) once
    // they read the hidden column.
    struct Names;
    impl VisitorMut for Names {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                let SelectItem::UnnamedExpr(expr) = item else { continue };
                let parts: Vec<&Ident> = match &*expr {
                    Expr::Identifier(ident) => vec![ident],
                    Expr::CompoundIdentifier(parts) => parts.iter().collect(),
                    _ => continue,
                };
                if !parts.iter().any(|part| part.value.eq_ignore_ascii_case("_metadata")) {
                    continue;
                }
                let alias = Ident::with_quote('`', parts[parts.len() - 1].value.clone());
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
            }
            ControlFlow::Continue(())
        }
    }
    let mut expressions = Expressions(false);
    for statement in statements.iter_mut() {
        let _ = statement.visit(&mut Names);
        let _ = statement.visit(&mut expressions);
        let _ = statement.visit(&mut Stars(tagged));
    }
    expressions.0
}

fn hide(options: &mut WildcardAdditionalOptions) {
    use sqlparser::ast::ExceptSelectItem;
    let mut names: Vec<Ident> = HIDDEN.iter().map(|name| Ident::new(*name)).collect();
    if let Some(except) = options.opt_except.take() {
        names.insert(0, except.first_element);
        names.extend(except.additional_elements);
    }
    let first_element = names.remove(0);
    options.opt_except = Some(ExceptSelectItem { first_element, additional_elements: names });
}

/// A query that uses the file expressions with each table `resolve` maps to
/// `(format, path)` read as the file table `format.\`path\`` (keeping the
/// table name as alias), so the expressions see its files; an empty format
/// names a view that already carries the input-file columns (see
/// [`tag_input_file`]). `None` when nothing changes.
pub fn read_tables_as_files(
    sql: &str,
    resolve: impl Fn(&[String]) -> Option<(String, String)>,
) -> Result<Option<String>> {
    if !mentions(sql) {
        return Ok(None);
    }
    rewrite_tables(sql, resolve)
}

/// [`read_tables_as_files`] for any query: each table `resolve` maps to
/// `("", name)` reads `name`, to `(format, path)` reads `` format.`path` ``.
pub fn rewrite_tables(
    sql: &str,
    resolve: impl Fn(&[String]) -> Option<(String, String)>,
) -> Result<Option<String>> {
    // CTE names shadow tables.
    struct Tables<F>(F, usize, Vec<String>, Vec<String>);
    impl<F: Fn(&[String]) -> Option<(String, String)>> VisitorMut for Tables<F> {
        type Break = ();
        fn pre_visit_query(&mut self, query: &mut sqlparser::ast::Query) -> ControlFlow<()> {
            if let Some(with) = &query.with {
                self.2.extend(with.cte_tables.iter().map(|cte| cte.alias.name.value.to_lowercase()));
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, alias, args: None, .. } = factor {
                let parts: Option<Vec<String>> = name
                    .0
                    .iter()
                    .map(|part| part.as_ident().map(|ident| ident.value.clone()))
                    .collect();
                let Some(parts) = parts else {
                    return ControlFlow::Continue(());
                };
                if parts.len() == 1 && self.2.contains(&parts[0].to_lowercase()) {
                    return ControlFlow::Continue(());
                }
                if let Some((format, path)) = (self.0)(&parts) {
                    if format.is_empty() {
                        // `format.\`path\`` has no name to keep.
                        let path_read = parts.len() == 2 && parts[1].contains(['/', ':']);
                        if alias.is_none() && !path_read {
                            *alias = Some(sqlparser::ast::TableAlias {
                                explicit: true,
                                name: Ident::new(parts.last().cloned().unwrap_or_default()),
                                columns: Vec::new(),
                                at: None,
                            });
                        }
                        *name = sqlparser::ast::ObjectName::from(vec![Ident::new(path.clone())]);
                        self.3.push(path);
                        self.1 += 1;
                        return ControlFlow::Continue(());
                    }
                    if alias.is_none() {
                        *alias = Some(sqlparser::ast::TableAlias {
                            explicit: true,
                            name: Ident::new(parts.last().cloned().unwrap_or_default()),
                            columns: Vec::new(),
                            at: None,
                        });
                    }
                    *name = sqlparser::ast::ObjectName::from(vec![
                        Ident::new(format),
                        Ident::with_quote('`', path),
                    ]);
                    self.1 += 1;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let Ok(mut statements) =
        sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql)
    else {
        return Ok(None);
    };
    if statements.len() != 1 || !matches!(statements[0], Statement::Query(_)) {
        return Ok(None);
    }
    let mut tables = Tables(resolve, 0, Vec::new(), Vec::new());
    let _ = statements[0].visit(&mut tables);
    if !tables.3.is_empty() && rewrite_statements(&mut statements, &tables.3) && tables.1 > 1 {
        return Err(multi_sources_error(sql));
    }
    Ok((tables.1 > 0).then(|| statements[0].to_string()))
}

/// Spark's error for `input_file_name()` over more than one source.
pub fn multi_sources_error(sql: &str) -> DataFusionError {
    let at = sql
        .to_ascii_lowercase()
        .find("input_file_name")
        .map(|offset| {
            let before = &sql[..offset];
            let line = before.matches('\n').count() + 1;
            let pos = before.rsplit('\n').next().unwrap_or_default().chars().count();
            format!(" line {line} pos {pos};")
        })
        .unwrap_or_default();
    DataFusionError::Plan(format!(
        "[MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION] The expression \"input_file_name()\" does not support more than one source. SQLSTATE: 42K0E;{at}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_tables_as_files_except_ctes() {
        let resolve = |parts: &[String]| (parts == ["t"]).then(|| ("json".into(), "/d/a`b".into()));
        let sql = read_tables_as_files("SELECT input_file_name() FROM t", resolve).unwrap().unwrap();
        assert_eq!(sql, "SELECT input_file_name() FROM json.`/d/a``b` AS t");
        assert!(read_tables_as_files("WITH t AS (SELECT 1) SELECT input_file_name() FROM t", resolve).unwrap().is_none());
        assert!(read_tables_as_files("SELECT * FROM t", resolve).unwrap().is_none());
    }

    #[test]
    fn rewrites_expressions_and_hides_columns_from_star() {
        let mut statements = sqlparser::parser::Parser::parse_sql(
            &crate::spark_dialect::SparkDialect,
            "SELECT *, input_file_name(), _metadata.file_name FROM t0",
        )
        .unwrap();
        assert!(rewrite_statements(&mut statements, &["t0".into()]));
        let text = statements[0].to_string();
        assert!(text.contains("EXCEPT (__spark_rust_input_file"), "{text}");
        assert!(text.contains(", __spark_rust_input_file, __spark_rust_file_metadata.file_name"), "{text}");
    }
}
