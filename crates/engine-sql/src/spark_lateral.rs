//! Correlated `LATERAL (subquery)` joins DataFusion cannot decorrelate
//! (a LIMIT, a non-equi aggregate, outer columns in the select list, a LEFT
//! JOIN without ON).
//!
//! `FROM a [AS A], LATERAL (sub) [AS X]` (or `a JOIN|LEFT JOIN LATERAL ...`;
//! the left side may hold several relations) runs `sub` once per distinct
//! set of outer values, each read from the materialized left table, and the
//! query then reads that table (one view per left alias) and the results
//! joined on a row id. A chain of laterals resolves one at a time.
//! ponytail: one subquery run per distinct outer binding.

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
    /// The left side (every relation before the lateral), as `SELECT *`.
    pub left_sql: String,
    /// The aliases of the left side's relations, in order.
    pub left_aliases: Vec<String>,
    subquery: Query,
    right_alias: Option<sqlparser::ast::TableAlias>,
    left_join: bool,
    on: Option<Expr>,
    /// The lateral is `from[from_index].joins[j]` (`Some(j)`), else the
    /// FROM item `from[from_index + 1]` (its left: `from[..=from_index]`).
    from_index: usize,
    join_index: Option<usize>,
}

/// A left-side column: its relation's alias and its name.
pub(crate) type LeftColumn = (String, String);

/// Name of left column `index` in the materialized left table.
pub(crate) fn left_storage(index: usize) -> String {
    format!("__spark_lateral_c{index}")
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

/// Every relation's alias in `items`, or `None` if one has none.
fn aliases_of(items: &[TableWithJoins]) -> Option<Vec<String>> {
    items
        .iter()
        .flat_map(|item| {
            std::iter::once(&item.relation).chain(item.joins.iter().map(|join| &join.relation))
        })
        .map(factor_alias)
        .collect()
}

fn comma(items: &[TableWithJoins]) -> String {
    items.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
}

fn lateral_of(factor: &TableFactor) -> Option<(&Query, &Option<sqlparser::ast::TableAlias>)> {
    match factor {
        TableFactor::Derived { lateral: true, subquery, alias, .. } => Some((subquery, alias)),
        _ => None,
    }
}

/// The first lateral join of the top-level SELECT, if every relation on
/// its left has a name.
pub(crate) fn split(sql: &str) -> Option<Lateral> {
    let statement = parse(sql)?;
    let with = match &statement {
        Statement::Query(query) => query.with.as_ref().map(|with| format!("{with} ")).unwrap_or_default(),
        _ => String::new(),
    };
    let mut probe = statement.clone();
    let select = top_select(&mut probe)?;
    for (index, from) in select.from.iter().enumerate() {
        if let Some((position, join)) =
            from.joins.iter().enumerate().find(|(_, join)| lateral_of(&join.relation).is_some())
        {
            let (subquery, alias) = lateral_of(&join.relation)?;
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
            // The left side: earlier FROM items and the joins before it.
            let mut left: Vec<TableWithJoins> = select.from[..index].to_vec();
            left.push(TableWithJoins {
                relation: from.relation.clone(),
                joins: from.joins[..position].to_vec(),
            });
            return Some(Lateral {
                left_sql: format!("{with}SELECT * FROM {}", comma(&left)),
                left_aliases: aliases_of(&left)?,
                with: with.clone(),
                subquery: subquery.clone(),
                right_alias: alias.clone(),
                left_join,
                on,
                from_index: index,
                join_index: Some(position),
                statement,
            });
        }
        let Some(next) = select.from.get(index + 1) else {
            break;
        };
        if let Some((subquery, alias)) = lateral_of(&next.relation) {
            if !next.joins.is_empty() {
                return None;
            }
            let left = &select.from[..=index];
            return Some(Lateral {
                left_sql: format!("{with}SELECT * FROM {}", comma(left)),
                left_aliases: aliases_of(left)?,
                with: with.clone(),
                subquery: subquery.clone(),
                right_alias: alias.clone(),
                left_join: false,
                on: None,
                from_index: index,
                join_index: None,
                statement,
            });
        }
    }
    None
}

impl Lateral {
    /// The subquery with each outer column (`A.column` of a left alias, or
    /// a bare name when the subquery has no FROM) replaced by
    /// `(SELECT stored FROM left_table WHERE row_id = row)`, and the indexes
    /// (into `columns`) of the left columns it reads. No data value enters
    /// the SQL text. `None` when the subquery itself names a relation like
    /// a left alias, reads a column the left side lacks, or a bare name is
    /// ambiguous.
    pub(crate) fn bind(
        &self,
        columns: &[LeftColumn],
        left_table: &str,
        row: usize,
    ) -> Option<(String, Vec<usize>)> {
        struct Shadow<'a>(&'a [String], bool);
        impl sqlparser::ast::Visitor for Shadow<'_> {
            type Break = ();
            fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
                if factor_alias(factor)
                    .is_some_and(|alias| self.0.iter().any(|left| left.eq_ignore_ascii_case(&alias)))
                {
                    self.1 = true;
                }
                ControlFlow::Continue(())
            }
        }
        let mut shadow = Shadow(&self.left_aliases, false);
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
            aliases: &'a [String],
            bare: bool,
            columns: &'a [LeftColumn],
            template: &'a Expr,
            used: Vec<usize>,
            failed: bool,
        }
        impl Binder<'_> {
            fn value(&mut self, alias: Option<&str>, column: &Ident) -> Option<Expr> {
                let mut found = self.columns.iter().enumerate().filter(|(_, (table, name))| {
                    name.eq_ignore_ascii_case(&column.value)
                        && alias.is_none_or(|alias| table.eq_ignore_ascii_case(alias))
                });
                let (index, _) = found.next()?;
                if found.next().is_some() {
                    self.failed = true;
                    return None;
                }
                if !self.used.contains(&index) {
                    self.used.push(index);
                }
                let mut value = self.template.clone();
                if let Expr::Subquery(query) = &mut value {
                    if let SetExpr::Select(select) = query.body.as_mut() {
                        select.projection = vec![SelectItem::UnnamedExpr(Expr::Identifier(
                            Ident::new(left_storage(index)),
                        ))];
                    }
                }
                Some(value)
            }
        }
        impl VisitorMut for Binder<'_> {
            type Break = ();
            fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
                match expression.clone() {
                    Expr::CompoundIdentifier(parts) if !self.bare => {
                        if let [table, column] = parts.as_slice() {
                            if let Some(alias) =
                                self.aliases.iter().find(|alias| alias.eq_ignore_ascii_case(&table.value))
                            {
                                match self.value(Some(alias), column) {
                                    Some(value) => *expression = value,
                                    None => self.failed = true,
                                }
                            }
                        }
                    }
                    Expr::Identifier(name) if self.bare => {
                        if let Some(value) = self.value(None, &name) {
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
            aliases: &self.left_aliases,
            bare: false,
            columns,
            template: &template,
            used: Vec::new(),
            failed: false,
        };
        let _ = subquery.visit(&mut binder);
        // Without a FROM of its own, a bare name can only be an outer column.
        if let SetExpr::Select(select) = subquery.body.as_mut() {
            if select.from.is_empty() {
                binder.bare = true;
                let _ = select.visit(&mut binder);
            }
        }
        if binder.failed {
            return None;
        }
        let with = if subquery.with.is_some() { "" } else { self.with.as_str() };
        Some((format!("{with}{subquery}"), binder.used))
    }

    /// The query reading `left_table` (left columns stored as
    /// [`left_storage`] names) and `right_table`, each with the row id
    /// column, in place of the lateral join. Each left alias comes back as
    /// a view of its own columns, so `A.col` still resolves.
    pub(crate) fn rewrite(
        &self,
        left_table: &str,
        right_table: &str,
        left_columns: &[LeftColumn],
        right_columns: &[String],
    ) -> Option<String> {
        if left_columns
            .iter()
            .flat_map(|(alias, name)| [alias, name])
            .chain(right_columns)
            .any(|name| unsafe_name(name))
        {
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
        let quoted = |name: &str| Ident::with_quote('`', name).to_string();
        let mut views = Vec::new();
        for alias in &self.left_aliases {
            let mut items: Vec<String> = left_columns
                .iter()
                .enumerate()
                .filter(|(_, (table, _))| table == alias)
                .map(|(index, (_, name))| format!("{} AS {}", left_storage(index), quoted(name)))
                .collect();
            items.push(ROW_ID.to_owned());
            views.push(format!("(SELECT {} FROM {left_table}) AS {}", items.join(", "), quoted(alias)));
        }
        let first = quoted(self.left_aliases.first()?);
        let mut replacement_sql = format!("SELECT * FROM {}", views[0]);
        for (view, alias) in views.iter().zip(&self.left_aliases).skip(1) {
            replacement_sql.push_str(&format!(
                " JOIN {view} ON {first}.{ROW_ID} = {}.{ROW_ID}",
                quoted(alias)
            ));
        }
        let mut condition = format!("{first}.{ROW_ID} = {right_name}.{ROW_ID}");
        if let Some(on) = &self.on {
            condition = format!("{condition} AND ({on})");
        }
        let join = if self.left_join { "LEFT JOIN" } else { "JOIN" };
        replacement_sql.push_str(&format!(" {join} {right_table} AS {right_alias} ON {condition}"));
        let mut replacement = Parser::parse_sql(&SparkDialect, &replacement_sql).ok()?.remove(0);
        let replacement: TableWithJoins = top_select(&mut replacement)?.from.remove(0);
        let mut statement = self.statement.clone();
        let select = top_select(&mut statement)?;
        // The left side and the lateral become `replacement`; joins after
        // the lateral and later FROM items stay (and their columns go to `*`).
        let (later_joins, later_items) = match self.join_index {
            Some(position) => {
                let joins = select.from.get(self.from_index)?.joins[position + 1..].to_vec();
                (joins, select.from[self.from_index + 1..].to_vec())
            }
            None => (Vec::new(), select.from.get(self.from_index + 2..)?.to_vec()),
        };
        let mut joined = replacement;
        joined.joins.extend(later_joins.iter().cloned());
        select.from = std::iter::once(joined).chain(later_items.iter().cloned()).collect();
        let others: Vec<SelectItem> = later_joins
            .iter()
            .map(|join| &join.relation)
            .chain(later_items.iter().flat_map(|item| {
                std::iter::once(&item.relation).chain(item.joins.iter().map(|join| &join.relation))
            }))
            // A later lateral is named like `rewrite` names its right side.
            .filter_map(|factor| match lateral_of(factor) {
                Some((_, alias)) => Some(
                    alias.as_ref().map_or_else(|| "__spark_lateral_right".to_owned(), |a| a.name.value.clone()),
                ),
                None => factor_alias(factor),
            })
            .collect::<Vec<_>>()
        .into_iter()
        .map(|alias| {
            SelectItem::QualifiedWildcard(
                sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(
                    sqlparser::ast::ObjectName::from(vec![Ident::with_quote('`', alias)]),
                ),
                Default::default(),
            )
        })
        .collect();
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
        let left_items = |only: Option<&str>| -> Vec<SelectItem> {
            left_columns
                .iter()
                .filter(|(alias, _)| only.is_none_or(|only| alias.eq_ignore_ascii_case(only)))
                .map(|(alias, name)| item(alias, name))
                .collect()
        };
        let right_items: Vec<SelectItem> = right_columns.iter().map(|c| item(&right_table, c)).collect();
        let mut projection = Vec::new();
        for item in std::mem::take(&mut select.projection) {
            match &item {
                SelectItem::Wildcard(_) => {
                    projection.extend(left_items(None));
                    projection.extend(right_items.iter().cloned());
                    projection.extend(others.iter().cloned());
                }
                SelectItem::QualifiedWildcard(kind, _) => {
                    let target = kind.to_string().replace('`', "");
                    let target = target.trim_end_matches(".*");
                    if let Some(alias) =
                        self.left_aliases.iter().find(|alias| alias.eq_ignore_ascii_case(target))
                    {
                        projection.extend(left_items(Some(alias)));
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

    fn columns(pairs: &[(&str, &str)]) -> Vec<LeftColumn> {
        pairs.iter().map(|(a, n)| (a.to_string(), n.to_string())).collect()
    }

    #[test]
    fn splits_binds_and_rewrites_a_lateral_join() {
        let lateral = split(
            "SELECT t.k, x.s FROM t LEFT JOIN LATERAL (SELECT s FROM u WHERE u.k = t.k LIMIT 1) x ORDER BY t.k",
        )
        .unwrap();
        assert_eq!(lateral.left_sql, "SELECT * FROM t");
        let left = columns(&[("t", "v"), ("t", "K")]);
        let (bound, used) = lateral.bind(&left, "l0", 3).unwrap();
        assert_eq!(
            bound,
            "SELECT s FROM u WHERE u.k = (SELECT __spark_lateral_c1 FROM l0 WHERE __spark_lateral_rid = 3) LIMIT 1"
        );
        assert_eq!(used, vec![1]);
        let rewritten = lateral.rewrite("l0", "r0", &left, &["s".into()]).unwrap();
        assert!(rewritten.contains("FROM (SELECT __spark_lateral_c0 AS `v`, __spark_lateral_c1 AS `K`, __spark_lateral_rid FROM l0) AS `t` LEFT JOIN r0 AS x ON `t`.__spark_lateral_rid = x.__spark_lateral_rid"), "{rewritten}");
        let comma = split("SELECT * FROM t, LATERAL (SELECT t.v * 2 AS y)").unwrap();
        let rewritten = comma.rewrite("l1", "r1", &columns(&[("t", "k"), ("t", "v")]), &["y".into()]).unwrap();
        assert!(rewritten.starts_with("SELECT `t`.`k`, `t`.`v`, `__spark_lateral_right`.`y` FROM"), "{rewritten}");
    }

    #[test]
    fn chained_laterals_see_every_left_relation() {
        // After the first lateral ran, the second reads both left aliases.
        let lateral = split(
            "SELECT t.k, x.a, y.b FROM (SELECT 1) AS t JOIN r0 AS x ON t.rid = x.rid, LATERAL (SELECT x.a * 2 AS b) y",
        )
        .unwrap();
        assert_eq!(lateral.left_aliases, vec!["t", "x"]);
        let left = columns(&[("t", "k"), ("x", "a")]);
        let (bound, used) = lateral.bind(&left, "l2", 0).unwrap();
        assert!(bound.contains("SELECT __spark_lateral_c1 FROM l2"), "{bound}");
        assert_eq!(used, vec![1]);
        let rewritten = lateral.rewrite("l2", "r2", &left, &["b".into()]).unwrap();
        assert!(rewritten.contains("AS `t` JOIN (SELECT __spark_lateral_c1 AS `a`, __spark_lateral_rid FROM l2) AS `x` ON `t`.__spark_lateral_rid = `x`.__spark_lateral_rid JOIN r2 AS y"), "{rewritten}");
        // A bare name two left relations share is ambiguous.
        let bare = split("SELECT * FROM a, b, LATERAL (SELECT k + 1 AS z)").unwrap();
        assert!(bare.bind(&columns(&[("a", "k"), ("b", "k")]), "l3", 0).is_none());
    }
}
