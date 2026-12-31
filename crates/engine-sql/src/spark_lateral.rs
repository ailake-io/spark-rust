//! Correlated `LATERAL (subquery)` joins DataFusion cannot decorrelate
//! (a LIMIT, an aggregate, outer columns in the select list, a LEFT JOIN
//! without ON).
//!
//! [`Lateral::decorrelate`] does what Spark's DecorrelateInnerQuery does,
//! as SQL: the subquery runs once over the distinct outer values the left
//! side holds (or, when the WHERE equates each outer column to an input
//! column, over its input alone), carries them as keys and joins the left
//! side on them. No size limits; one plan.
//!
//! Shapes it does not cover (FETCH, a qualified `*` over unnamed
//! relations, ...) run per binding: `FROM a [AS A], LATERAL (sub) [AS X]`
//! runs `sub` once per distinct set of outer values, each read from the
//! materialized left table, and the query reads that table and the results
//! joined on a row id. A chain of laterals resolves one at a time.
//! ponytail: the per-binding path is capped (SPARK_RUST_LATERAL_MAX_*).

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, Ident, JoinOperator, Query, Select, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

pub(crate) const ROW_ID: &str = "__spark_lateral_rid";

/// A top-level lateral join split into its sides.
#[derive(Clone)]
pub(crate) struct Lateral {
    statement: Statement,
    /// The query's `WITH` clause, which the sides may read.
    with: String,
    /// The left side (every relation before the lateral), as `SELECT *`.
    pub left_sql: String,
    /// The left side's FROM list.
    left_from: String,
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
    let mut statement = parse(sql)?;
    if let Some(select) = top_select(&mut statement) {
        ensure_from_aliases(&mut select.from);
    }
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
                left_from: comma(&left),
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
                left_from: comma(left),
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
        // If the subquery calls a table function (e.g. `variant_explode(j)`)
        // whose arguments reference an outer column, `TableFunctionImpl` cannot
        // evaluate scalar subqueries; callers can pass `bind_with_literals` for
        // those cases.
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

    /// Like [`Self::bind`], except outer column references inside table-function
    /// arguments (e.g. `FROM variant_explode(j)`) are substituted using
    /// `literal_for(col_index)` (a SQL literal expression for the current row)
    /// so `TableFunctionImpl` can evaluate constant arguments directly.
    pub(crate) fn bind_with_table_fn_literals(
        &self,
        columns: &[LeftColumn],
        left_table: &str,
        row: usize,
        literal_for: &dyn Fn(usize) -> Option<String>,
    ) -> Option<(String, Vec<usize>)> {
        let mut has_table_fn = false;
        let _ = sqlparser::ast::Visit::visit(&self.subquery, &mut {
            struct Check<'a>(&'a mut bool);
            impl sqlparser::ast::Visitor for Check<'_> {
                type Break = ();
                fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
                    if matches!(factor, TableFactor::Table { args: Some(_), .. }) {
                        *self.0 = true;
                    }
                    ControlFlow::Continue(())
                }
            }
            Check(&mut has_table_fn)
        });
        if !has_table_fn {
            return self.bind(columns, left_table, row);
        }
        let mut subquery = self.subquery.clone();
        let mut used: Vec<usize> = Vec::new();
        let mut failed = false;
        let aliases = &self.left_aliases;
        struct TfBinder<'a> {
            aliases: &'a [String],
            columns: &'a [LeftColumn],
            literal_for: &'a dyn Fn(usize) -> Option<String>,
            used: &'a mut Vec<usize>,
            failed: &'a mut bool,
        }
        impl TfBinder<'_> {
            fn resolve_literal(&mut self, alias: Option<&str>, col: &Ident) -> Option<Expr> {
                let mut found = self.columns.iter().enumerate().filter(|(_, (table, name))| {
                    name.eq_ignore_ascii_case(&col.value)
                        && alias.is_none_or(|alias| table.eq_ignore_ascii_case(alias))
                });
                let (index, _) = found.next()?;
                if found.next().is_some() {
                    *self.failed = true;
                    return None;
                }
                if !self.used.contains(&index) {
                    self.used.push(index);
                }
                let sql_text = (self.literal_for)(index)?;
                Parser::new(&SparkDialect)
                    .try_with_sql(&sql_text)
                    .and_then(|mut p| p.parse_expr())
                    .ok()
            }
        }
        impl VisitorMut for TfBinder<'_> {
            type Break = ();
            fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
                let TableFactor::Table {
                    args: Some(args), ..
                } = factor
                else {
                    return ControlFlow::Continue(());
                };
                for arg in &mut args.args {
                    let expr = match arg {
                        sqlparser::ast::FunctionArg::Unnamed(
                            sqlparser::ast::FunctionArgExpr::Expr(e),
                        )
                        | sqlparser::ast::FunctionArg::Named {
                            arg: sqlparser::ast::FunctionArgExpr::Expr(e),
                            ..
                        } => e,
                        _ => continue,
                    };
                    let mut inner = |e: &mut Expr| {
                        match e.clone() {
                            Expr::CompoundIdentifier(parts) => {
                                if let [table, col] = parts.as_slice() {
                                    if let Some(alias) = self
                                        .aliases
                                        .iter()
                                        .find(|a| a.eq_ignore_ascii_case(&table.value))
                                        .cloned()
                                    {
                                        if let Some(lit_expr) =
                                            self.resolve_literal(Some(&alias), col)
                                        {
                                            *e = lit_expr;
                                        } else {
                                            *self.failed = true;
                                        }
                                    }
                                }
                            }
                            Expr::Identifier(ident) => {
                                if let Some(lit_expr) = self.resolve_literal(None, &ident) {
                                    *e = lit_expr;
                                }
                            }
                            _ => {}
                        }
                    };
                    struct ExprRewriter<F>(F);
                    impl<F: FnMut(&mut Expr)> VisitorMut for ExprRewriter<F> {
                        type Break = ();
                        fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
                            (self.0)(e);
                            ControlFlow::Continue(())
                        }
                    }
                    let _ = expr.visit(&mut ExprRewriter(&mut inner));
                }
                ControlFlow::Continue(())
            }
        }
        let mut tf_binder = TfBinder {
            aliases,
            columns,
            literal_for,
            used: &mut used,
            failed: &mut failed,
        };
        let _ = subquery.visit(&mut tf_binder);
        if failed {
            return None;
        }
        let mut tmp = self.clone();
        tmp.subquery = subquery;
        let (sql_text, mut rest_used) = tmp.bind(columns, left_table, row)?;
        for idx in rest_used.drain(..) {
            if !used.contains(&idx) {
                used.push(idx);
            }
        }
        Some((sql_text, used))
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
        self.expand_projection(select, left_columns, right_columns)?;
        Some(statement.to_string())
    }

    /// The relations after the lateral: its FROM item's later joins and
    /// the later FROM items.
    fn later(&self) -> Option<(Vec<sqlparser::ast::Join>, Vec<TableWithJoins>)> {
        let mut statement = self.statement.clone();
        let select = top_select(&mut statement)?;
        Some(match self.join_index {
            Some(position) => {
                let joins = select.from.get(self.from_index)?.joins[position + 1..].to_vec();
                (joins, select.from[self.from_index + 1..].to_vec())
            }
            None => (Vec::new(), select.from.get(self.from_index + 2..)?.to_vec()),
        })
    }

    /// `*`, `A.*` and `X.*` of `select` as column lists, so the hidden
    /// columns (row ids, keys) of the replaced sides stay out.
    fn expand_projection(
        &self,
        select: &mut Select,
        left_columns: &[LeftColumn],
        right_columns: &[String],
    ) -> Option<()> {
        let (later_joins, later_items) = self.later()?;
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
            .map(|alias| {
                SelectItem::QualifiedWildcard(
                    sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(
                        sqlparser::ast::ObjectName::from(vec![Ident::with_quote('`', alias)]),
                    ),
                    Default::default(),
                )
            })
            .collect();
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
        Some(())
    }
}

/// The domain of outer values a decorrelated subquery runs over.
const DOMAIN: &str = "__spark_lateral_d";
/// Marks the rows of a scalar aggregate's input (NULL: no input row).
const MARK: &str = "__spark_lateral_m";
/// Row number of a subquery row within its outer values (LIMIT/OFFSET).
const ROW_NUMBER: &str = "__spark_lateral_rn";

/// Hidden right-side column `j`: the `j`th outer value.
fn key_name(j: usize) -> String {
    format!("__spark_lateral_k{j}")
}

fn quoted(name: &str) -> String {
    Ident::with_quote('`', name).to_string()
}

fn parse_query(sql: &str) -> Option<Query> {
    match Parser::parse_sql(&SparkDialect, sql).ok()?.pop()? {
        Statement::Query(query) => Some(*query),
        _ => None,
    }
}

fn parse_expr(sql: &str) -> Option<Expr> {
    Parser::new(&SparkDialect).try_with_sql(sql).ok()?.parse_expr().ok()
}

fn first_relation(query: Query) -> Option<TableFactor> {
    match *query.body {
        SetExpr::Select(select) => Some(select.from.into_iter().next()?.relation),
        _ => None,
    }
}

fn and(left: Expr, right: Option<Expr>) -> Expr {
    match right {
        Some(right) => Expr::BinaryOp {
            left: Box::new(left),
            op: sqlparser::ast::BinaryOperator::And,
            right: Box::new(Expr::Nested(Box::new(right))),
        },
        None => left,
    }
}

/// Calls `f` on every expression of a node outside its nested queries.
struct Top<F: FnMut(&mut Expr)>(usize, F);

impl<F: FnMut(&mut Expr)> VisitorMut for Top<F> {
    type Break = ();
    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.0 += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.0 -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.0 == 0 {
            (self.1)(expr);
        }
        ControlFlow::Continue(())
    }
}

fn top_exprs<N: VisitMut>(node: &mut N, f: impl FnMut(&mut Expr)) {
    let _ = node.visit(&mut Top(0, f));
}

fn domain_ref(expr: &Expr) -> bool {
    matches!(expr, Expr::CompoundIdentifier(parts) if parts.first().is_some_and(|part| part.value == DOMAIN))
}

/// Outer column references of a lateral subquery.
struct Outer<'a> {
    aliases: &'a [String],
    columns: &'a [LeftColumn],
    bare: bool,
    replace: &'a dyn Fn(usize) -> Expr,
    used: Vec<usize>,
    failed: bool,
}

impl Outer<'_> {
    fn index(&mut self, alias: Option<&str>, column: &Ident) -> Option<usize> {
        let mut found = self.columns.iter().enumerate().filter(|(_, (table, name))| {
            name.eq_ignore_ascii_case(&column.value) && alias.is_none_or(|alias| table.eq_ignore_ascii_case(alias))
        });
        let (index, _) = found.next()?;
        if found.next().is_some() {
            self.failed = true;
            return None;
        }
        Some(index)
    }
}

impl VisitorMut for Outer<'_> {
    type Break = ();
    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
        let index = match &*expression {
            Expr::CompoundIdentifier(parts) if !self.bare => match parts.as_slice() {
                [table, column] => match self.aliases.iter().find(|alias| alias.eq_ignore_ascii_case(&table.value)) {
                    Some(alias) => {
                        let alias = alias.clone();
                        let index = self.index(Some(&alias), column);
                        if index.is_none() {
                            self.failed = true;
                        }
                        index
                    }
                    None => None,
                },
                _ => None,
            },
            Expr::Identifier(name) if self.bare => {
                let name = name.clone();
                self.index(None, &name)
            }
            _ => None,
        };
        if let Some(index) = index {
            if !self.used.contains(&index) {
                self.used.push(index);
            }
            *expression = (self.replace)(index);
        }
        ControlFlow::Continue(())
    }
}

/// A lateral subquery evaluated once over the domain of its outer values.
pub(crate) struct Decorrelated {
    /// The subquery's rows for every outer value (with the query's WITH):
    /// its columns, then the outer values ([`key_name`]), then `hidden -
    /// used.len()` more internal columns.
    pub sql: String,
    query: Query,
    /// The left columns (indexes) the subquery reads, in key order.
    used: Vec<usize>,
    /// How many trailing columns are internal.
    pub hidden: usize,
}

impl Lateral {
    /// Spark's error for an outer column an aggregate's select list reads.
    fn correlated_reference(item: &SelectItem, columns: &[LeftColumn]) -> String {
        let mut item = item.clone();
        top_exprs(&mut item, |expr| {
            if let Expr::CompoundIdentifier(parts) = expr {
                if domain_ref(&Expr::CompoundIdentifier(parts.clone())) {
                    if let Some(index) = parts
                        .get(1)
                        .and_then(|part| part.value.strip_prefix("__spark_lateral_c"))
                        .and_then(|index| index.parse::<usize>().ok())
                    {
                        *expr = Expr::Identifier(Ident::new(columns[index].1.clone()));
                    }
                }
            }
        });
        let text = match &item {
            SelectItem::ExprWithAlias { expr, alias } => format!(
                "{} AS {}",
                crate::spark_names::spark_expression_name(&expr.to_string()).unwrap_or_else(|| expr.to_string()),
                alias.value
            ),
            other => other.to_string(),
        };
        format!(
            "[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE] Unsupported subquery expression: Expressions referencing the outer query are not supported outside of WHERE/HAVING clauses: \"{text}\". SQLSTATE: 0A000"
        )
    }

    /// The subquery as one query over the distinct outer values the left
    /// side holds (Spark's DecorrelateInnerQuery, as SQL): each SELECT
    /// joins the domain and carries its values as keys; a scalar aggregate
    /// left-joins its input so a value without rows still gets its row;
    /// LIMIT/OFFSET count rows per value. `Ok(None)`: a shape this does not
    /// cover (the per-binding path runs it). `Err`: Spark's analysis error.
    pub(crate) fn decorrelate(&self, columns: &[LeftColumn]) -> Result<Option<Decorrelated>, String> {
        let mut shadowed = false;
        let mut probe = self.subquery.clone();
        let _ = probe.visit(&mut ShadowCheck(&self.left_aliases, &mut shadowed));
        if shadowed || columns.iter().any(|(alias, name)| unsafe_name(alias) || unsafe_name(name)) {
            return Ok(None);
        }
        let mut subquery = self.subquery.clone();
        let own_with = subquery.with.is_some();
        // Unaliased items reading outer columns: Spark's name, with each
        // outer column shown as `outer(A.col)`.
        let shown = |index: usize| {
            let (alias, name) = &columns[index];
            Expr::Identifier(Ident::with_quote('`', format!("outer({alias}.{name})")))
        };
        let bare = matches!(subquery.body.as_ref(), SetExpr::Select(select) if select.from.is_empty());
        if let SetExpr::Select(select) = subquery.body.as_mut() {
            for item in &mut select.projection {
                let SelectItem::UnnamedExpr(expr) = item else { continue };
                let mut named = expr.clone();
                let mut outer = Outer { aliases: &self.left_aliases, columns, bare: false, replace: &shown, used: Vec::new(), failed: false };
                let _ = named.visit(&mut outer);
                if bare {
                    outer.bare = true;
                    let _ = named.visit(&mut outer);
                }
                let Some(&first) = outer.used.first() else { continue };
                let name = if matches!(named, Expr::Identifier(_)) {
                    Some(columns[first].1.clone())
                } else {
                    crate::spark_names::spark_expression_name(&named.to_string())
                };
                if let Some(name) = name {
                    *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias: Ident::with_quote('`', name) };
                }
            }
        }
        let domain_column = |index: usize| {
            Expr::CompoundIdentifier(vec![Ident::new(DOMAIN), Ident::new(left_storage(index))])
        };
        let mut outer = Outer { aliases: &self.left_aliases, columns, bare: false, replace: &domain_column, used: Vec::new(), failed: false };
        let _ = subquery.visit(&mut outer);
        if bare {
            outer.bare = true;
            if let SetExpr::Select(select) = subquery.body.as_mut() {
                let _ = select.visit(&mut outer);
            }
        }
        if outer.failed || outer.used.is_empty() {
            return Ok(None);
        }
        let used = outer.used;
        let items: Vec<String> = used
            .iter()
            .map(|&index| {
                let (alias, name) = &columns[index];
                format!("{}.{} AS {}", quoted(alias), quoted(name), left_storage(index))
            })
            .collect();
        let Some(domain) = parse_query(&format!(
            "SELECT * FROM (SELECT DISTINCT {} FROM {}) AS {DOMAIN}",
            items.join(", "),
            self.left_from
        ))
        .and_then(first_relation) else {
            return Ok(None);
        };
        let shape = Shape { keys: used.iter().map(|&index| domain_column(index)).collect(), domain, columns };
        let Some(extra) = shape.query(&mut subquery)? else {
            return Ok(None);
        };
        let with = if own_with { "" } else { self.with.as_str() };
        Ok(Some(Decorrelated { sql: format!("{with}{subquery}"), hidden: used.len() + extra, query: subquery, used }))
    }

    /// Whether the subquery aggregates or limits at its top: DataFusion's
    /// own decorrelation refuses those or loses a count's empty groups.
    pub(crate) fn aggregates_or_limits(&self) -> bool {
        if self.subquery.limit_clause.is_some() || self.subquery.fetch.is_some() {
            return true;
        }
        let SetExpr::Select(select) = self.subquery.body.as_ref() else {
            return true;
        };
        let mut select = select.clone();
        let mut aggregate = select.having.is_some() || !crate::spark_error_sql::group_by_is_empty(&select);
        for item in &mut select.projection {
            top_exprs(item, |expr| {
                if let Expr::Function(function) = expr {
                    aggregate |= crate::spark_error_sql::is_aggregate(function);
                }
            });
        }
        aggregate
    }

    /// The query with the lateral replaced by `right` (from
    /// [`Self::decorrelate`]; `right_columns`: its visible columns), joined
    /// on the outer values it carries.
    pub(crate) fn rewrite_decorrelated(
        &self,
        right: &Decorrelated,
        left_columns: &[LeftColumn],
        right_columns: &[String],
    ) -> Option<String> {
        if right_columns.iter().any(|name| unsafe_name(name)) {
            return None;
        }
        let right_name = self
            .right_alias
            .as_ref()
            .map_or_else(|| Ident::new("__spark_lateral_right"), |alias| alias.name.clone());
        let keys = (0..right.used.len()).map(key_name).collect::<Vec<_>>();
        let subquery = match &self.right_alias {
            Some(alias) if !alias.columns.is_empty() => {
                if alias.columns.len() != right_columns.len() {
                    return None;
                }
                let renamed = right_columns
                    .iter()
                    .zip(&alias.columns)
                    .map(|(column, name)| format!("{} AS {}", quoted(column), quoted(&name.name.value)))
                    .chain(keys.iter().cloned())
                    .collect::<Vec<_>>();
                format!("SELECT {} FROM ({}) AS __spark_lateral_a", renamed.join(", "), right.query)
            }
            _ => right.query.to_string(),
        };
        let factor = parse_query(&format!("SELECT * FROM ({subquery}) AS {right_name}")).and_then(first_relation)?;
        let condition = right
            .used
            .iter()
            .enumerate()
            .map(|(j, &index)| {
                let (alias, name) = &left_columns[index];
                format!("{}.{} IS NOT DISTINCT FROM {right_name}.{}", quoted(alias), quoted(name), key_name(j))
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let condition = parse_expr(&condition)?;
        let mut statement = self.statement.clone();
        let select = top_select(&mut statement)?;
        match self.join_index {
            None => {
                select.from.get_mut(self.from_index + 1)?.relation = factor;
                select.selection = Some(and(condition, select.selection.take()));
            }
            Some(position) => {
                let from = select.from.get_mut(self.from_index)?;
                let preserving = |operator: &JoinOperator| {
                    matches!(
                        operator,
                        JoinOperator::Join(_)
                            | JoinOperator::Inner(_)
                            | JoinOperator::CrossJoin(_)
                            | JoinOperator::Left(_)
                            | JoinOperator::LeftOuter(_)
                    )
                };
                if !from.joins[position + 1..].iter().all(|join| preserving(&join.join_operator)) {
                    return None;
                }
                if self.left_join {
                    // ON sees only this FROM item's relations.
                    let visible = std::iter::once(&from.relation)
                        .chain(from.joins[..position].iter().map(|join| &join.relation))
                        .filter_map(factor_alias)
                        .collect::<Vec<_>>();
                    if !right
                        .used
                        .iter()
                        .all(|&index| visible.iter().any(|alias| alias.eq_ignore_ascii_case(&left_columns[index].0)))
                    {
                        return None;
                    }
                    let on = and(condition, self.on.clone());
                    let join = from.joins.get_mut(position)?;
                    join.relation = factor;
                    join.join_operator = JoinOperator::LeftOuter(sqlparser::ast::JoinConstraint::On(on));
                } else {
                    from.joins.get_mut(position)?.relation = factor;
                    select.selection = Some(and(condition, select.selection.take()));
                }
            }
        }
        self.expand_projection(select, left_columns, right_columns)?;
        Some(statement.to_string())
    }
}

/// Finds a relation of the subquery named like a left alias.
struct ShadowCheck<'a>(&'a [String], &'a mut bool);

impl VisitorMut for ShadowCheck<'_> {
    type Break = ();
    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        if factor_alias(factor).is_some_and(|alias| self.0.iter().any(|left| left.eq_ignore_ascii_case(&alias))) {
            *self.1 = true;
        }
        ControlFlow::Continue(())
    }
}

/// Rewrites a subquery's parts to run over the domain.
struct Shape<'a> {
    /// The outer values, as domain columns.
    keys: Vec<Expr>,
    domain: TableFactor,
    columns: &'a [LeftColumn],
}

impl Shape<'_> {
    /// `query` over the domain; `Some(n)`: it gained `n` internal columns
    /// after the keys.
    fn query(&self, query: &mut Query) -> Result<Option<usize>, String> {
        let (fetch_limit, with_ties) = match query.fetch.take() {
            Some(fetch) if !fetch.percent => (
                Some(fetch.quantity.unwrap_or_else(|| {
                    Expr::value(sqlparser::ast::Value::Number("1".to_owned(), false))
                })),
                fetch.with_ties,
            ),
            Some(fetch) => {
                query.fetch = Some(fetch);
                return Ok(None);
            }
            None => (None, false),
        };
        let limit_clause = query.limit_clause.take();
        if limit_clause.is_none() && fetch_limit.is_none() {
            // Without a LIMIT/FETCH the order of a subquery's rows is unseen.
            query.order_by = None;
            return Ok(self.body(&mut query.body)?.map(|()| 0));
        }
        let (limit, offset) = match (limit_clause, fetch_limit) {
            (
                Some(sqlparser::ast::LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                }),
                fetch,
            ) if limit_by.is_empty() => {
                let effective_limit = match (limit, fetch) {
                    (Some(l), None) => Some(l),
                    (None, Some(f)) => Some(f),
                    (None, None) => None,
                    (Some(_), Some(_)) => return Ok(None),
                };
                (effective_limit, offset.map(|offset| offset.value))
            }
            (None, Some(fetch)) => (Some(fetch), None),
            _ => return Ok(None),
        };
        let order = match query.order_by.take() {
            None => Vec::new(),
            Some(sqlparser::ast::OrderBy { kind: sqlparser::ast::OrderByKind::Expressions(order), .. }) => order,
            Some(_) => return Ok(None),
        };
        if with_ties && (offset.is_some() || order.is_empty()) {
            return Ok(None);
        }
        let rank_fn = if with_ties { "RANK" } else { "ROW_NUMBER" };
        let order_sql = |order: &[sqlparser::ast::OrderByExpr]| {
            if order.is_empty() {
                String::new()
            } else {
                format!(" ORDER BY {}", order.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "))
            }
        };
        match query.body.as_mut() {
            SetExpr::Select(select) if select.distinct.is_none() => {
                // A window ORDER BY cannot name select aliases or positions.
                let mut resolved = Vec::new();
                for mut item in order {
                    item.expr = match &item.expr {
                        Expr::Identifier(name) => select
                            .projection
                            .iter()
                            .find_map(|projected| match projected {
                                SelectItem::ExprWithAlias { expr, alias } if alias.value.eq_ignore_ascii_case(&name.value) => {
                                    Some(expr.clone())
                                }
                                _ => None,
                            })
                            .unwrap_or_else(|| item.expr.clone()),
                        Expr::Value(value) => match &value.value {
                            sqlparser::ast::Value::Number(number, _) => {
                                let Some(position) = number.parse::<usize>().ok().and_then(|n| n.checked_sub(1)) else {
                                    return Ok(None);
                                };
                                match select.projection.get(position) {
                                    Some(SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) => expr.clone(),
                                    _ => return Ok(None),
                                }
                            }
                            _ => item.expr.clone(),
                        },
                        _ => item.expr.clone(),
                    };
                    resolved.push(item);
                }
                // LIMIT alone keeps an order of our own: by the columns.
                if resolved.is_empty() {
                    resolved = select
                        .projection
                        .iter()
                        .filter_map(|item| match item {
                            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                                Some(sqlparser::ast::OrderByExpr {
                                    expr: expr.clone(),
                                    options: Default::default(),
                                    with_fill: None,
                                })
                            }
                            _ => None,
                        })
                        .collect();
                }
                if self.select(select)?.is_none() {
                    return Ok(None);
                }
                // The keys as the select carries them (domain columns, or
                // the input expressions they equal).
                let keys = (0..self.keys.len())
                    .map(|j| {
                        select.projection.iter().find_map(|item| match item {
                            SelectItem::ExprWithAlias { expr, alias } if alias.value == key_name(j) => Some(expr.to_string()),
                            _ => None,
                        })
                    })
                    .collect::<Option<Vec<_>>>();
                let Some(number) = keys.and_then(|keys| {
                    parse_expr(&format!("{rank_fn}() OVER (PARTITION BY {}{})", keys.join(", "), order_sql(&resolved)))
                }) else {
                    return Ok(None);
                };
                select.projection.push(SelectItem::ExprWithAlias { expr: number, alias: Ident::new(ROW_NUMBER) });
            }
            body => {
                if order.iter().any(|item| !matches!(item.expr, Expr::Identifier(_))) || self.body(body)?.is_none() {
                    return Ok(None);
                }
                let keys = (0..self.keys.len()).map(key_name).collect::<Vec<_>>().join(", ");
                let Some(numbered) = parse_query(&format!(
                    "SELECT *, {rank_fn}() OVER (PARTITION BY {keys}{}) AS {ROW_NUMBER} FROM ({body}) AS __spark_lateral_q",
                    order_sql(&order)
                )) else {
                    return Ok(None);
                };
                *body = *numbered.body;
            }
        }
        let mut bounds = Vec::new();
        if let Some(offset) = &offset {
            bounds.push(format!("{ROW_NUMBER} > {offset}"));
        }
        if let Some(limit) = &limit {
            match &offset {
                Some(offset) => bounds.push(format!("{ROW_NUMBER} <= ({offset}) + ({limit})")),
                None => bounds.push(format!("{ROW_NUMBER} <= {limit}")),
            }
        }
        let filter = if bounds.is_empty() { String::new() } else { format!(" WHERE {}", bounds.join(" AND ")) };
        let Some(wrapped) = parse_query(&format!("SELECT * FROM ({query}) AS __spark_lateral_w{filter}")) else {
            return Ok(None);
        };
        *query = wrapped;
        Ok(Some(1))
    }

    fn body(&self, body: &mut SetExpr) -> Result<Option<()>, String> {
        match body {
            SetExpr::Select(select) => self.select(select),
            SetExpr::SetOperation { left, right, .. } => match self.body(left)? {
                Some(()) => self.body(right),
                None => Ok(None),
            },
            SetExpr::Query(query) => Ok(match self.query(query)? {
                Some(0) => Some(()),
                _ => None,
            }),
            _ => Ok(None),
        }
    }

    fn select(&self, select: &mut Select) -> Result<Option<()>, String> {
        if select.projection.iter().any(|item| matches!(item, SelectItem::Wildcard(_))) {
            ensure_from_aliases(&mut select.from);
            let Some(aliases) = aliases_of(&select.from) else {
                return Ok(None);
            };
            let qualified = aliases
                .iter()
                .map(|alias| {
                    SelectItem::QualifiedWildcard(
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(
                            sqlparser::ast::ObjectName::from(vec![Ident::with_quote('`', alias.clone())]),
                        ),
                        Default::default(),
                    )
                })
                .collect::<Vec<_>>();
            select.projection = std::mem::take(&mut select.projection)
                .into_iter()
                .flat_map(|item| match item {
                    SelectItem::Wildcard(_) => qualified.clone(),
                    other => vec![other],
                })
                .collect();
        }
        let mut aggregate = select.having.is_some() || !crate::spark_error_sql::group_by_is_empty(select);
        for item in &mut select.projection {
            top_exprs(item, |expr| {
                if let Expr::Function(function) = expr {
                    aggregate |= crate::spark_error_sql::is_aggregate(function);
                }
            });
        }
        if aggregate {
            for item in &mut select.projection {
                let mut correlated = false;
                top_exprs(item, |expr| correlated |= domain_ref(expr));
                if correlated {
                    return Err(Lateral::correlated_reference(item, self.columns));
                }
            }
        }
        // Window functions run per outer value.
        let keys = self.keys.clone();
        let mut partition = |expr: &mut Expr| {
            if let Expr::Function(function) = expr {
                if let Some(sqlparser::ast::WindowType::WindowSpec(spec)) = &mut function.over {
                    spec.partition_by.splice(0..0, keys.iter().cloned());
                }
            }
        };
        for item in &mut select.projection {
            top_exprs(item, &mut partition);
        }
        for window in &mut select.named_window {
            if let sqlparser::ast::NamedWindowExpr::WindowSpec(spec) = &mut window.1 {
                spec.partition_by.splice(0..0, self.keys.iter().cloned());
            }
        }
        let scalar = aggregate && crate::spark_error_sql::group_by_is_empty(select);
        if !scalar && !select.from.is_empty() {
            let mut eliminated = select.clone();
            if self.eliminate(&mut eliminated, aggregate) {
                *select = eliminated;
                return Ok(Some(()));
            }
        }
        select.projection.extend(self.keys.iter().enumerate().map(|(j, key)| SelectItem::ExprWithAlias {
            expr: key.clone(),
            alias: Ident::new(key_name(j)),
        }));
        let domain = TableWithJoins { relation: self.domain.clone(), joins: Vec::new() };

        if select.from.is_empty() {
            select.from = vec![domain];
            if aggregate {
                self.group_by_keys(select);
            }
            return Ok(Some(()));
        }
        let cross = |relation: TableFactor| sqlparser::ast::Join {
            relation,
            global: false,
            join_operator: JoinOperator::CrossJoin(sqlparser::ast::JoinConstraint::None),
        };
        if !aggregate || !crate::spark_error_sql::group_by_is_empty(select) {
            let first = select.from.remove(0);
            let mut joined = domain;
            joined.joins.push(cross(first.relation));
            joined.joins.extend(first.joins);
            // A derived table reading outer values now reads the domain
            // before it: a lateral, decorrelated in turn.
            for join in &mut joined.joins {
                if let TableFactor::Derived { lateral, subquery, .. } = &mut join.relation {
                    let mut reads = false;
                    let _ = sqlparser::ast::visit_expressions(&**subquery, |expr| {
                        reads |= domain_ref(expr);
                        ControlFlow::<()>::Continue(())
                    });
                    *lateral |= reads;
                }
            }
            select.from.insert(0, joined);
            if aggregate {
                self.group_by_keys(select);
            }
            return Ok(Some(()));
        }
        // A scalar aggregate: one row per outer value, rows or not. Its
        // input is left-joined (the WHERE as the condition) and each
        // aggregate reads only rows that matched.
        let mut items = std::mem::take(&mut select.from);
        let mut inner = items.remove(0);
        ensure_factor_alias(&mut inner.relation, 0);
        let Some(alias) = factor_alias(&inner.relation) else {
            return Ok(None);
        };
        let has_columns = match &inner.relation {
            TableFactor::Table { alias: Some(alias), .. } | TableFactor::Derived { alias: Some(alias), .. } => {
                !alias.columns.is_empty()
            }
            _ => false,
        };
        if has_columns {
            return Ok(None);
        }
        let Some(marked) = parse_query(&format!(
            "SELECT * FROM (SELECT *, TRUE AS {MARK} FROM {}) AS {}",
            inner.relation,
            quoted(&alias)
        ))
        .and_then(first_relation) else {
            return Ok(None);
        };
        inner.relation = marked;
        for item in items {
            inner.joins.push(cross(item.relation));
            inner.joins.extend(item.joins);
        }
        let Some(on) = select.selection.take().or_else(|| parse_expr("TRUE")) else {
            return Ok(None);
        };
        let mut joined = domain;
        joined.joins.push(sqlparser::ast::Join {
            relation: if inner.joins.is_empty() {
                inner.relation
            } else {
                TableFactor::NestedJoin { table_with_joins: Box::new(inner), alias: None }
            },
            global: false,
            join_operator: JoinOperator::LeftOuter(sqlparser::ast::JoinConstraint::On(on)),
        });
        select.from = vec![joined];
        let Some(matched) = parse_expr(&format!("{}.{MARK} IS NOT NULL", quoted(&alias))) else {
            return Ok(None);
        };
        let filter = |expr: &mut Expr| {
            if let Expr::Function(function) = expr {
                if crate::spark_error_sql::is_aggregate(function) {
                    let condition = match function.filter.take() {
                        Some(filter) => and(matched.clone(), Some(*filter)),
                        None => matched.clone(),
                    };
                    function.filter = Some(Box::new(condition));
                }
            }
        };
        for item in &mut select.projection {
            top_exprs(item, filter.clone());
        }
        if let Some(having) = &mut select.having {
            top_exprs(having, filter);
        }
        self.group_by_keys(select);
        Ok(Some(()))
    }

    /// Spark's domain join elimination: when the WHERE equates every
    /// outer value to an input expression, those expressions are the keys
    /// and no domain is joined. `x = x` stays and drops the NULLs `=` never
    /// joins. `false` (select untouched in meaning) when it does not apply.
    fn eliminate(&self, select: &mut Select, aggregate: bool) -> bool {
        let Some(values) = self.equated(select) else {
            return false;
        };
        let mut replace = |expr: &mut Expr| {
            if let Some(j) = self.keys.iter().position(|key| key == expr) {
                *expr = values[j].clone();
            }
        };
        for item in &mut select.projection {
            top_exprs(item, &mut replace);
        }
        if let Some(selection) = &mut select.selection {
            top_exprs(selection, &mut replace);
        }
        if let Some(having) = &mut select.having {
            top_exprs(having, &mut replace);
        }
        if let sqlparser::ast::GroupByExpr::Expressions(list, _) = &mut select.group_by {
            for expr in list.iter_mut() {
                top_exprs(expr, &mut replace);
            }
            if aggregate {
                list.extend(values.iter().cloned());
            }
        }
        for window in &mut select.named_window {
            top_exprs(&mut window.1, &mut replace);
        }
        select.projection.extend(values.iter().enumerate().map(|(j, value)| SelectItem::ExprWithAlias {
            expr: value.clone(),
            alias: Ident::new(key_name(j)),
        }));
        // A domain column left (a nested query's) cannot resolve.
        let mut left = false;
        let _ = sqlparser::ast::visit_expressions(&*select, |expr| {
            left |= domain_ref(expr);
            ControlFlow::<()>::Continue(())
        });
        !left
    }

    /// For each key, an expression of the input the WHERE equates it to
    /// (`input = key` or `key = input` conjuncts), if every key has one.
    fn equated(&self, select: &Select) -> Option<Vec<Expr>> {
        fn conjuncts<'e>(expr: &'e Expr, out: &mut Vec<&'e Expr>) {
            match expr {
                Expr::BinaryOp { left, op: sqlparser::ast::BinaryOperator::And, right } => {
                    conjuncts(left, out);
                    conjuncts(right, out);
                }
                Expr::Nested(inner) => conjuncts(inner, out),
                other => out.push(other),
            }
        }
        let free = |expr: &Expr| {
            let mut found = false;
            let _ = sqlparser::ast::visit_expressions(expr, |inner| {
                found |= domain_ref(inner) || matches!(inner, Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. });
                ControlFlow::<()>::Continue(())
            });
            !found
        };
        let mut parts = Vec::new();
        conjuncts(select.selection.as_ref()?, &mut parts);
        self.keys
            .iter()
            .map(|key| {
                parts.iter().find_map(|part| match part {
                    Expr::BinaryOp { left, op: sqlparser::ast::BinaryOperator::Eq | sqlparser::ast::BinaryOperator::Spaceship, right } => {
                        if left.as_ref() == key && free(right) {
                            Some(right.as_ref().clone())
                        } else if right.as_ref() == key && free(left) {
                            Some(left.as_ref().clone())
                        } else {
                            None
                        }
                    }
                    Expr::IsNotDistinctFrom(left, right) => {
                        if left.as_ref() == key && free(right) {
                            Some(right.as_ref().clone())
                        } else if right.as_ref() == key && free(left) {
                            Some(left.as_ref().clone())
                        } else {
                            None
                        }
                    }
                    _ => None,
                })
            })
            .collect()
    }

    fn group_by_keys(&self, select: &mut Select) {
        match &mut select.group_by {
            sqlparser::ast::GroupByExpr::Expressions(list, _) => list.extend(self.keys.iter().cloned()),
            sqlparser::ast::GroupByExpr::All(_) => {}
        }
    }
}

fn ensure_factor_alias(factor: &mut TableFactor, index: usize) {
    if let TableFactor::Derived {
        lateral: false,
        alias: alias @ None,
        ..
    } = factor
    {
        *alias = Some(sqlparser::ast::TableAlias {
            explicit: true,
            name: Ident::new(format!("__spark_lateral_f{index}")),
            columns: Vec::new(),
            at: None,
        });
    }
}

fn ensure_from_aliases(items: &mut [TableWithJoins]) {
    let mut index = 0usize;
    for item in items {
        ensure_factor_alias(&mut item.relation, index);
        index += 1;
        for join in &mut item.joins {
            ensure_factor_alias(&mut join.relation, index);
            index += 1;
        }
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
    fn decorrelates_over_the_outer_values() {
        let left = columns(&[("t", "k"), ("t", "v")]);
        // Equi-correlated: the input's own column is the key, no domain.
        let top = split("SELECT * FROM t, LATERAL (SELECT v FROM u WHERE u.k = t.k ORDER BY v DESC LIMIT 2) x").unwrap();
        let right = top.decorrelate(&left).unwrap().unwrap();
        assert_eq!(right.hidden, 2);
        assert!(right.sql.contains("u.k AS __spark_lateral_k0, ROW_NUMBER() OVER (PARTITION BY u.k ORDER BY v DESC)"), "{}", right.sql);
        assert!(!right.sql.contains(DOMAIN), "{}", right.sql);
        let rewritten = top.rewrite_decorrelated(&right, &left, &["v".into()]).unwrap();
        assert!(rewritten.starts_with("SELECT `t`.`k`, `t`.`v`, `x`.`v` FROM t, (SELECT * FROM"), "{rewritten}");
        assert!(rewritten.ends_with("WHERE `t`.`k` IS NOT DISTINCT FROM x.__spark_lateral_k0"), "{rewritten}");
        // A scalar aggregate keeps a row per outer value: domain LEFT JOIN
        // input, each aggregate over the matched rows only.
        let scalar = split("SELECT * FROM t, LATERAL (SELECT count(*) c FROM u WHERE u.k > t.k) x").unwrap();
        let right = scalar.decorrelate(&left).unwrap().unwrap();
        assert!(right.sql.contains("count(*) FILTER (WHERE `u`.__spark_lateral_m IS NOT NULL) AS c"), "{}", right.sql);
        assert!(right.sql.contains("AS __spark_lateral_d LEFT OUTER JOIN (SELECT *, true AS __spark_lateral_m FROM u) AS `u` ON u.k > __spark_lateral_d.__spark_lateral_c0 GROUP BY __spark_lateral_d.__spark_lateral_c0"), "{}", right.sql);
        // Spark refuses outer columns in an aggregate's select list.
        let refused = split("SELECT * FROM t, LATERAL (SELECT max(v) + t.k m FROM u WHERE u.k = t.k) x").unwrap();
        assert!(refused.decorrelate(&left).err().unwrap().contains("CORRELATED_REFERENCE"));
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

    #[test]
    fn decorrelates_fetch_and_unaliased_derived_star() {
        let left = columns(&[("t", "k"), ("t", "v")]);

        // FETCH FIRST N ROWS ONLY decorrelates like LIMIT N.
        let fetch = split(
            "SELECT * FROM t, LATERAL (SELECT v FROM u WHERE u.k = t.k ORDER BY v DESC FETCH FIRST 2 ROWS ONLY) x",
        )
        .unwrap();
        let right = fetch.decorrelate(&left).unwrap().unwrap();
        assert_eq!(right.hidden, 2);
        assert!(right.sql.contains("ROW_NUMBER() OVER (PARTITION BY u.k ORDER BY v DESC)"), "{}", right.sql);
        assert!(right.sql.contains("__spark_lateral_rn <= 2"), "{}", right.sql);

        // OFFSET + FETCH NEXT decorrelates with both bounds.
        let fetch_off = split(
            "SELECT * FROM t, LATERAL (SELECT v FROM u WHERE u.k = t.k ORDER BY v OFFSET 1 ROWS FETCH NEXT 3 ROWS ONLY) x",
        )
        .unwrap();
        let right_off = fetch_off.decorrelate(&left).unwrap().unwrap();
        assert!(right_off.sql.contains("__spark_lateral_rn > 1"), "{}", right_off.sql);
        assert!(right_off.sql.contains("__spark_lateral_rn <= (1) + (3)"), "{}", right_off.sql);

        // FETCH WITH TIES decorrelates using RANK() <= N.
        let ties = split(
            "SELECT * FROM t, LATERAL (SELECT v FROM u WHERE u.k = t.k ORDER BY v FETCH FIRST 2 ROWS WITH TIES) x",
        )
        .unwrap();
        let right_ties = ties.decorrelate(&left).unwrap().unwrap();
        assert!(right_ties.sql.contains("RANK() OVER"), "{}", right_ties.sql);
        assert!(right_ties.sql.contains("__spark_lateral_rn <= 2"), "{}", right_ties.sql);

        // FETCH PERCENT stays on the fallback path.
        let pct = split(
            "SELECT * FROM t, LATERAL (SELECT v FROM u WHERE u.k = t.k ORDER BY v FETCH FIRST 50 PERCENT ROWS ONLY) x",
        )
        .unwrap();
        assert!(pct.decorrelate(&left).unwrap().is_none());

        // SELECT * over an unaliased derived relation gets a synthetic alias and decorrelates.
        let star = split(
            "SELECT * FROM t, LATERAL (SELECT * FROM (SELECT k, v FROM u) WHERE k = t.k) x",
        )
        .unwrap();
        let right_star = star.decorrelate(&left).unwrap().unwrap();
        assert!(right_star.sql.contains("`__spark_lateral_f0`.*"), "{}", right_star.sql);
        assert!(right_star.sql.contains("AS __spark_lateral_f0"), "{}", right_star.sql);

        // Scalar aggregate over an unaliased derived relation decorrelates cleanly.
        let scalar_derived = split(
            "SELECT * FROM t, LATERAL (SELECT count(*) AS c FROM (SELECT k FROM u) WHERE k > t.k) x",
        )
        .unwrap();
        let right_scalar = scalar_derived.decorrelate(&left).unwrap().unwrap();
        assert!(right_scalar.sql.contains("AS `__spark_lateral_f0`"), "{}", right_scalar.sql);
    }
}
