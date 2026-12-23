//! Correlated `LATERAL (subquery)` joins DataFusion cannot decorrelate
//! (a LIMIT, a non-equi aggregate, outer columns in the select list, a LEFT
//! JOIN without ON).
//!
//! `FROM a [AS A], LATERAL (sub) [AS X]` (or `a JOIN|LEFT JOIN LATERAL ...`)
//! runs `sub` once per distinct set of `A.col` values, with the values bound
//! as literals, and the query then reads two materialized tables joined on a
//! row id: `FROM l AS A [LEFT] JOIN r AS X ON A.rid = X.rid [AND on]`.
//! ponytail: one subquery run per distinct outer binding; unqualified outer
//! columns and a left side with more than one table are not handled.

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, Ident, JoinOperator, Query, Select, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

pub(crate) const ROW_ID: &str = "__spark_lateral_rid";

/// A top-level lateral join split into its sides.
pub(crate) struct Lateral {
    statement: Statement,
    /// The query's `WITH` clause, which the sides may read.
    with: String,
    /// The left relation, as a `SELECT *` query.
    pub left_sql: String,
    left_alias: String,
    subquery: Query,
    right_alias: Option<sqlparser::ast::TableAlias>,
    left_join: bool,
    on: Option<Expr>,
    /// Position: FROM item, and whether the lateral is its first join (else
    /// the next FROM item).
    from_index: usize,
    as_join: bool,
}

fn unsafe_name(name: &str) -> bool {
    name.contains(['`', '\\'])
}

fn parse(sql: &str) -> Option<Statement> {
    if !sql.to_ascii_lowercase().contains("lateral") {
        return None;
    }
    let mut statements = Parser::parse_sql(&SparkDialect, sql).ok()?;
    (statements.len() == 1).then(|| statements.remove(0))
}

fn top_select(statement: &mut Statement) -> Option<&mut Select> {
    let Statement::Query(query) = statement else {
        return None;
    };
    match query.body.as_mut() {
        SetExpr::Select(select) => Some(select),
        _ => None,
    }
}

fn factor_alias(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, alias, .. } => Some(match alias {
            Some(alias) => alias.name.value.clone(),
            None => name.0.last()?.as_ident()?.value.clone(),
        }),
        TableFactor::Derived {
            lateral: false,
            alias: Some(alias),
            ..
        } => Some(alias.name.value.clone()),
        _ => None,
    }
}

/// The first lateral join of the top-level SELECT, if its left side is one
/// named relation.
pub(crate) fn split(sql: &str) -> Option<Lateral> {
    let statement = parse(sql)?;
    let with = match &statement {
        Statement::Query(query) => query.with.as_ref().map(|with| format!("{with} ")).unwrap_or_default(),
        _ => String::new(),
    };
    let mut probe = statement.clone();
    let select = top_select(&mut probe)?;
    for (index, from) in select.from.iter().enumerate() {
        if let Some(join) = from.joins.first() {
            let TableFactor::Derived {
                lateral: true,
                subquery,
                alias,
                ..
            } = &join.relation
            else {
                continue;
            };
            let (left_join, on) = match &join.join_operator {
                JoinOperator::Join(constraint)
                | JoinOperator::Inner(constraint)
                | JoinOperator::CrossJoin(constraint) => (false, constraint),
                JoinOperator::Left(constraint) | JoinOperator::LeftOuter(constraint) => {
                    (true, constraint)
                }
                _ => return None,
            };
            let on = match on {
                sqlparser::ast::JoinConstraint::On(expression) => Some(expression.clone()),
                sqlparser::ast::JoinConstraint::None => None,
                _ => return None,
            };
            return Some(Lateral {
                left_sql: format!("{with}SELECT * FROM {}", from.relation),
                with: with.clone(),
                left_alias: factor_alias(&from.relation)?,
                subquery: subquery.as_ref().clone(),
                right_alias: alias.clone(),
                left_join,
                on,
                from_index: index,
                as_join: true,
                statement,
            });
        }
        let Some(next) = select.from.get(index + 1) else {
            break;
        };
        if let TableFactor::Derived {
            lateral: true,
            subquery,
            alias,
            ..
        } = &next.relation
        {
            if !from.joins.is_empty() {
                return None;
            }
            return Some(Lateral {
                left_sql: format!("{with}SELECT * FROM {}", from.relation),
                with: with.clone(),
                left_alias: factor_alias(&from.relation)?,
                subquery: subquery.as_ref().clone(),
                right_alias: alias.clone(),
                left_join: false,
                on: None,
                from_index: index,
                as_join: false,
                statement,
            });
        }
    }
    None
}

impl Lateral {
    /// The subquery with each `left_alias.column` replaced by
    /// `(SELECT column FROM left_table WHERE row_id = row)`, and the indexes
    /// (into `columns`) of the left columns it reads. No data value enters
    /// the SQL text. `None` when the subquery itself names a relation like
    /// the left alias or reads a column the left side lacks.
    pub(crate) fn bind(
        &self,
        columns: &[String],
        left_table: &str,
        row: usize,
    ) -> Option<(String, Vec<usize>)> {
        struct Shadow<'a>(&'a str, bool);
        impl sqlparser::ast::Visitor for Shadow<'_> {
            type Break = ();
            fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
                if factor_alias(factor).is_some_and(|alias| alias.eq_ignore_ascii_case(self.0)) {
                    self.1 = true;
                }
                ControlFlow::Continue(())
            }
        }
        // Names go back into SQL text quoted: refuse the ones whose quoting
        // another reader could take differently.
        if columns.iter().any(|name| unsafe_name(name)) {
            return None;
        }
        let mut shadow = Shadow(&self.left_alias, false);
        let _ = sqlparser::ast::Visit::visit(&self.subquery, &mut shadow);
        if shadow.1 {
            return None;
        }
        // `left_table` and `row` are generated here, never user text.
        let template = format!("(SELECT c FROM {left_table} WHERE {ROW_ID} = {row})");
        let template = Parser::new(&SparkDialect)
            .try_with_sql(&template)
            .and_then(|mut parser| parser.parse_expr())
            .ok()?;
        struct Binder<'a> {
            alias: Option<&'a str>,
            columns: &'a [String],
            template: &'a Expr,
            used: Vec<usize>,
            failed: bool,
        }
        impl Binder<'_> {
            fn value(&mut self, column: &Ident) -> Option<Expr> {
                let Some(index) = self
                    .columns
                    .iter()
                    .position(|name| name.eq_ignore_ascii_case(&column.value))
                else {
                    return None;
                };
                if !self.used.contains(&index) {
                    self.used.push(index);
                }
                let mut value = self.template.clone();
                if let Expr::Subquery(query) = &mut value {
                    if let SetExpr::Select(select) = query.body.as_mut() {
                        select.projection = vec![SelectItem::UnnamedExpr(Expr::Identifier(
                            Ident::with_quote('`', &self.columns[index]),
                        ))];
                    }
                }
                Some(value)
            }
        }
        impl VisitorMut for Binder<'_> {
            type Break = ();
            fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
                match (expression.clone(), self.alias) {
                    (Expr::CompoundIdentifier(parts), Some(alias)) => {
                        if let [table, column] = parts.as_slice() {
                            if table.value.eq_ignore_ascii_case(alias) {
                                match self.value(column) {
                                    Some(value) => *expression = value,
                                    None => self.failed = true,
                                }
                            }
                        }
                    }
                    (Expr::Identifier(name), None) => {
                        if let Some(value) = self.value(&name) {
                            *expression = value;
                        }
                    }
                    _ => {}
                }
                ControlFlow::Continue(())
            }
        }
        let mut subquery = self.subquery.clone();
        let mut binder = Binder {
            alias: Some(&self.left_alias),
            columns,
            template: &template,
            used: Vec::new(),
            failed: false,
        };
        let _ = subquery.visit(&mut binder);
        // Without a FROM of its own, a bare name can only be an outer column.
        if let SetExpr::Select(select) = subquery.body.as_mut() {
            if select.from.is_empty() {
                binder.alias = None;
                let _ = select.visit(&mut binder);
            }
        }
        if binder.failed {
            return None;
        }
        let with = if subquery.with.is_some() { "" } else { self.with.as_str() };
        Some((format!("{with}{subquery}"), binder.used))
    }

    /// The query reading `left_table` and `right_table` (each with the row
    /// id column) in place of the lateral join.
    pub(crate) fn rewrite(
        &self,
        left_table: &str,
        right_table: &str,
        left_columns: &[String],
        right_columns: &[String],
    ) -> Option<String> {
        if left_columns.iter().chain(right_columns).any(|name| unsafe_name(name)) {
            return None;
        }
        let right_alias = match &self.right_alias {
            Some(alias) if !alias.columns.is_empty() => {
                let columns: Vec<String> = alias
                    .columns
                    .iter()
                    .map(|column| column.name.to_string())
                    .chain([ROW_ID.to_owned()])
                    .collect();
                format!("{}({})", alias.name, columns.join(", "))
            }
            Some(alias) => alias.name.to_string(),
            None => "__spark_lateral_right".to_owned(),
        };
        let right_name = self
            .right_alias
            .as_ref()
            .map_or_else(|| "__spark_lateral_right".to_owned(), |alias| alias.name.to_string());
        let left_alias = Ident::with_quote('`', &self.left_alias).to_string();
        let mut condition = format!("{left_alias}.{ROW_ID} = {right_name}.{ROW_ID}");
        if let Some(on) = &self.on {
            condition = format!("{condition} AND ({on})");
        }
        let join = if self.left_join { "LEFT JOIN" } else { "JOIN" };
        let replacement_sql = format!(
            "SELECT * FROM {left_table} AS {left_alias} {join} {right_table} AS {right_alias} ON {condition}"
        );
        let mut replacement = Parser::parse_sql(&SparkDialect, &replacement_sql).ok()?.remove(0);
        let replacement: TableWithJoins = top_select(&mut replacement)?.from.remove(0);
        let mut statement = self.statement.clone();
        let select = top_select(&mut statement)?;
        if self.as_join {
            let from = select.from.get_mut(self.from_index)?;
            let rest: Vec<_> = from.joins.drain(1..).collect();
            *from = replacement;
            from.joins.extend(rest);
        } else {
            select.from.remove(self.from_index + 1);
            select.from[self.from_index] = replacement;
        }
        // `*` and `A.*`/`X.*` list the columns, leaving the row ids out.
        let item = |table: &str, column: &str| {
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                Ident::with_quote('`', table),
                Ident::with_quote('`', column),
            ]))
        };
        let right_columns: Vec<String> = match &self.right_alias {
            Some(alias) if !alias.columns.is_empty() => {
                alias.columns.iter().map(|column| column.name.value.clone()).collect()
            }
            _ => right_columns.to_vec(),
        };
        let right_table = self
            .right_alias
            .as_ref()
            .map_or_else(|| "__spark_lateral_right".to_owned(), |alias| alias.name.value.clone());
        let left_items: Vec<SelectItem> = left_columns.iter().map(|c| item(&self.left_alias, c)).collect();
        let right_items: Vec<SelectItem> = right_columns.iter().map(|c| item(&right_table, c)).collect();
        let others: Vec<SelectItem> = select
            .from
            .iter()
            .enumerate()
            .flat_map(|(index, from)| {
                let own = index == self.from_index;
                std::iter::once(&from.relation)
                    .filter(move |_| !own)
                    .chain(from.joins.iter().skip(if own { 2 } else { 0 }).map(|join| &join.relation))
                    .filter_map(factor_alias)
                    .map(|alias| {
                        SelectItem::QualifiedWildcard(
                            sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(
                                sqlparser::ast::ObjectName::from(vec![Ident::with_quote('`', alias)]),
                            ),
                            Default::default(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut projection = Vec::new();
        for item in std::mem::take(&mut select.projection) {
            match &item {
                SelectItem::Wildcard(_) => {
                    projection.extend(left_items.iter().cloned());
                    projection.extend(right_items.iter().cloned());
                    projection.extend(others.iter().cloned());
                }
                SelectItem::QualifiedWildcard(kind, _) => {
                    let target = kind.to_string().replace('`', "");
                    let target = target.trim_end_matches(".*");
                    if target.eq_ignore_ascii_case(&self.left_alias) {
                        projection.extend(left_items.iter().cloned());
                    } else if target.eq_ignore_ascii_case(&right_table) {
                        projection.extend(right_items.iter().cloned());
                    } else {
                        projection.push(item);
                    }
                }
                _ => projection.push(item),
            }
        }
        select.projection = projection;
        Some(statement.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_binds_and_rewrites_a_lateral_join() {
        let lateral = split(
            "SELECT t.k, x.s FROM t LEFT JOIN LATERAL (SELECT s FROM u WHERE u.k = t.k LIMIT 1) x ORDER BY t.k",
        )
        .unwrap();
        assert_eq!(lateral.left_sql, "SELECT * FROM t");
        let (bound, used) = lateral.bind(&["v".into(), "K".into()], "l0", 3).unwrap();
        assert_eq!(
            bound,
            "SELECT s FROM u WHERE u.k = (SELECT `K` FROM l0 WHERE __spark_lateral_rid = 3) LIMIT 1"
        );
        assert_eq!(used, vec![1]);
        let rewritten = lateral.rewrite("l0", "r0", &["k".into()], &["s".into()]).unwrap();
        assert!(rewritten.contains("FROM l0 AS `t` LEFT JOIN r0 AS x ON `t`.__spark_lateral_rid = x.__spark_lateral_rid"), "{rewritten}");
        let comma = split("SELECT * FROM t, LATERAL (SELECT t.v * 2 AS y)").unwrap();
        let rewritten = comma.rewrite("l1", "r1", &["k".into(), "v".into()], &["y".into()]).unwrap();
        assert!(rewritten.starts_with("SELECT `t`.`k`, `t`.`v`, `__spark_lateral_right`.`y` FROM"), "{rewritten}");
    }
}
