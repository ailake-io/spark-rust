//! Spark resolves column names case-insensitively and keeps their stored
//! case; DataFusion lowercases unquoted identifiers and matches exactly, so
//! `SELECT A FROM t` misses a column stored as `A`. Unquoted identifiers that
//! match a mixed-case column (ignoring case) are rewritten to that column,
//! quoted; a bare projected identifier keeps its typed name as alias.

use std::ops::ControlFlow;

use sqlparser::ast::{Expr, Ident, SelectItem, Statement, VisitMut, VisitorMut};

/// Rewrites `statements` against the known column `names`; true if changed.
pub(crate) fn fix_identifier_case(statements: &mut [Statement], names: &[String]) -> bool {
    fix(statements, names, true)
}

/// Same, for an expression string: no projection aliases.
pub(crate) fn fix_expression_case(statements: &mut [Statement], names: &[String]) -> bool {
    fix(statements, names, false)
}

fn fix(statements: &mut [Statement], names: &[String], alias_projection: bool) -> bool {
    let mut visitor = CaseFixer {
        names,
        alias_projection,
        changed: false,
    };
    for statement in statements.iter_mut() {
        let _ = statement.visit(&mut visitor);
    }
    visitor.changed
}

/// Column names the query itself defines (aliases, `AS t(cols)`, CTE
/// columns), as DataFusion stores them: quoted as written, unquoted lowercase.
pub(crate) fn defined_names(statements: &[Statement]) -> Vec<String> {
    use sqlparser::ast::{Query, Select, TableFactor, Visit, Visitor};
    struct Names(Vec<String>);
    impl Names {
        fn push(&mut self, ident: &Ident) {
            self.0.push(match ident.quote_style {
                Some(_) => ident.value.clone(),
                None => ident.value.to_lowercase(),
            });
        }
    }
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            for cte in query.with.iter().flat_map(|with| &with.cte_tables) {
                for column in &cte.alias.columns {
                    self.push(&column.name);
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
            for item in &select.projection {
                if let SelectItem::ExprWithAlias { alias, expr } = item {
                    // `x AS X` only renames a column that resolves already.
                    let renames_itself = match expr {
                        Expr::Identifier(ident) => ident.value.eq_ignore_ascii_case(&alias.value),
                        Expr::CompoundIdentifier(parts) => {
                            parts.last().is_some_and(|last| last.value.eq_ignore_ascii_case(&alias.value))
                        }
                        _ => false,
                    };
                    if !renames_itself {
                        self.push(alias);
                    }
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
            let alias = match factor {
                TableFactor::Derived { alias, .. }
                | TableFactor::Table { alias, .. }
                | TableFactor::UNNEST { alias, .. }
                | TableFactor::Function { alias, .. } => alias.as_ref(),
                _ => None,
            };
            for column in alias.iter().flat_map(|alias| &alias.columns) {
                self.push(&column.name);
            }
            ControlFlow::Continue(())
        }
    }
    let mut names = Names(Vec::new());
    for statement in statements {
        let _ = statement.visit(&mut names);
    }
    names.0
}

struct CaseFixer<'a> {
    names: &'a [String],
    alias_projection: bool,
    changed: bool,
}

impl CaseFixer<'_> {
    /// The stored name for unquoted `ident` when lowercasing would miss it.
    fn stored(&self, ident: &Ident) -> Option<String> {
        if ident.quote_style.is_some() {
            return None;
        }
        let mut matches = self
            .names
            .iter()
            .filter(|name| name.eq_ignore_ascii_case(&ident.value));
        let found = matches.next()?;
        if matches.next().is_some() || *found == found.to_lowercase() {
            return None;
        }
        Some(found.clone())
    }

    fn fix(&mut self, ident: &mut Ident) {
        if let Some(stored) = self.stored(ident) {
            *ident = Ident::with_quote('`', stored);
            self.changed = true;
        }
    }
}

impl VisitorMut for CaseFixer<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
        // A bare projected column keeps the name as typed (`SELECT a` -> `a`).
        if !self.alias_projection {
            return ControlFlow::Continue(());
        }
        for item in &mut select.projection {
            let SelectItem::UnnamedExpr(expr) = item else { continue };
            let typed = match &*expr {
                Expr::Identifier(ident) => ident,
                Expr::CompoundIdentifier(parts) => match parts.last() {
                    Some(last) => last,
                    None => continue,
                },
                _ => continue,
            };
            if self.stored(typed).is_some() {
                let alias = Ident::with_quote('`', typed.value.clone());
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(ident) => self.fix(ident),
            Expr::CompoundIdentifier(parts) => {
                if let Some(last) = parts.last_mut() {
                    self.fix(last);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn mixed_case_columns_are_quoted() {
        let mut statements = crate::parse_spark_sql("SELECT a, B + 1 AS s FROM t WHERE deptid = 1").unwrap();
        let names = ["A".to_owned(), "B".to_owned(), "deptId".to_owned()];
        assert!(super::fix_identifier_case(&mut statements, &names));
        let sql = statements[0].to_string();
        assert!(sql.contains("`A` AS `a`"), "{sql}");
        assert!(sql.contains("`B` + 1 AS s"), "{sql}");
        assert!(sql.contains("`deptId` = 1"), "{sql}");
        let statements = crate::parse_spark_sql("SELECT name FROM (SELECT 1 AS `Name`, 2 AS low) AS t(`X`, y)").unwrap();
        assert_eq!(super::defined_names(&statements), ["X", "y", "Name", "low"]);
    }
}
