//! Spark's `SELECT gen(...) AS (a, b)`: a generator in the select list with
//! a column alias list. One alias is an ordinary alias; several become a
//! `LATERAL VIEW gen(...) AS a, b` whose columns take the generator's place.

use sqlparser::ast::{
    Expr, Ident, LateralView, ObjectName, SelectItem, SetExpr, Statement, TableFactor,
    TableWithJoins,
};

pub(crate) fn rewrite_generator_aliases(sql: &str) -> Option<String> {
    if !sql.contains('(') || !sql.to_ascii_lowercase().contains(" as (") {
        return None;
    }
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    let [Statement::Query(query)] = statements.as_mut_slice() else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return None;
    };
    let position = select
        .projection
        .iter()
        .position(|item| matches!(item, SelectItem::ExprWithAliases { .. }))?;
    let SelectItem::ExprWithAliases { expr, aliases } = select.projection[position].clone() else {
        return None;
    };
    if let [alias] = aliases.as_slice() {
        select.projection[position] = SelectItem::ExprWithAlias { expr, alias: alias.clone() };
        return Some(statements[0].to_string());
    }
    let Expr::Function(mut function) = expr else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    let (base, outer) = match name.strip_suffix("_outer") {
        Some(base) => (base.to_string(), true),
        None => (name, false),
    };
    if !["explode", "posexplode", "inline", "stack", "json_tuple"].contains(&base.as_str()) {
        return None;
    }
    function.name = ObjectName::from(vec![Ident::new(base)]);
    select.projection.splice(
        position..=position,
        aliases.iter().map(|alias| SelectItem::UnnamedExpr(Expr::Identifier(alias.clone()))),
    );
    if select.from.is_empty() {
        let one = crate::spark_names::parse_spark_sql("SELECT 1 FROM (SELECT 1) AS `__spark_one`")?;
        let Statement::Query(one) = &one[0] else { return None };
        let SetExpr::Select(one) = one.body.as_ref() else { return None };
        let from: Vec<TableWithJoins> = one.from.clone();
        if !matches!(from.first().map(|t| &t.relation), Some(TableFactor::Derived { .. })) {
            return None;
        }
        select.from = from;
    }
    select.lateral_views.push(LateralView {
        lateral_view: Expr::Function(function),
        lateral_view_name: ObjectName::from(vec![Ident::with_quote('`', "__spark_generator")]),
        lateral_col_alias: aliases,
        outer,
    });
    Some(statements[0].to_string())
}

#[cfg(test)]
mod tests {
    use super::rewrite_generator_aliases as r;

    #[test]
    fn rewrites_generator_alias_lists() {
        assert_eq!(
            r("SELECT explode(array(1, 2)) AS (x)").as_deref(),
            Some("SELECT explode(array(1, 2)) AS x")
        );
        assert_eq!(
            r("SELECT k, posexplode_outer(a) AS (p, v) FROM t").as_deref(),
            Some("SELECT k, p, v FROM t LATERAL VIEW OUTER posexplode(a) `__spark_generator` AS p, v")
        );
        assert!(r("SELECT 1 AS x").is_none());
    }
}
