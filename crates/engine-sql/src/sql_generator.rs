//! SQL AST rewrites for Spark generator expressions backed by DataFusion UNNEST.

use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArgumentList,
    FunctionArguments, Ident, ObjectNamePart, Select, SelectItem, SetExpr, Statement, TableFactor,
    VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

/// Rewrites direct SELECT-list `explode` calls to DataFusion's native UNNEST
/// expressions. Returning `None` preserves the original query byte-for-byte.
pub(crate) fn referenced_table_names(sql: &str) -> Vec<String> {
    let Ok(mut statements) = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql) else {
        return Vec::new();
    };
    let mut collector = TableNameCollector::default();
    let _ = statements.visit(&mut collector);
    collector.tables.into_iter().collect()
}

pub(crate) fn rewrite_select_generators(
    sql: &str,
    registered_map_columns: HashMap<String, HashSet<String>>,
) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let mut known_map_columns = collect_cte_map_columns(&statements);
    for (table, columns) in registered_map_columns {
        known_map_columns
            .entry(table.to_ascii_lowercase())
            .or_default()
            .extend(
                columns
                    .into_iter()
                    .map(|column| column.to_ascii_lowercase()),
            );
    }
    let mut rewriter = GeneratorRewriter {
        changed: false,
        cte_map_columns: known_map_columns,
    };
    let _ = statements.visit(&mut rewriter);
    if !rewriter.changed {
        return None;
    }
    Some(
        statements
            .iter()
            .map(Statement::to_string)
            .collect::<Vec<_>>()
            .join("; "),
    )
}

#[derive(Default)]
struct TableNameCollector {
    has_generator: bool,
    tables: HashSet<String>,
}

impl VisitorMut for TableNameCollector {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, .. } = table_factor {
            let parts = name
                .0
                .iter()
                .filter_map(|part| match part {
                    ObjectNamePart::Identifier(identifier) => Some(identifier.value.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if !parts.is_empty() {
                self.tables.insert(parts.join("."));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let is_generator = function.name.0.last().is_some_and(|part| match part {
            ObjectNamePart::Identifier(identifier) => matches!(
                identifier.value.to_ascii_lowercase().as_str(),
                "explode" | "explode_outer" | "posexplode" | "posexplode_outer"
            ),
            _ => false,
        });
        self.has_generator |= is_generator;
        ControlFlow::Continue(())
    }
}

#[derive(Debug, Default)]
struct GeneratorRewriter {
    changed: bool,
    cte_map_columns: HashMap<String, HashSet<String>>,
}

impl VisitorMut for GeneratorRewriter {
    type Break = ();

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        let mut index = 0;
        while index < select.projection.len() {
            if let Some(replacement) =
                rewrite_map_explode_item(&select.projection[index], select, &self.cte_map_columns)
            {
                select.projection.splice(index..=index, replacement);
                self.changed = true;
                index += 2;
                continue;
            }
            if let Some(replacement) =
                rewrite_posexplode_item(&select.projection[index], select, &self.cte_map_columns)
            {
                select.projection.splice(index..=index, replacement);
                self.changed = true;
                index += 2;
                continue;
            }
            let item = &mut select.projection[index];
            match item {
                SelectItem::UnnamedExpr(expression) => {
                    match rewrite_generator_expression(expression) {
                        Some("array") => {
                            *item = SelectItem::ExprWithAlias {
                                expr: expression.clone(),
                                alias: Ident::new("col"),
                            };
                            self.changed = true;
                        }
                        Some("map") => self.changed = true,
                        _ => {}
                    }
                }
                SelectItem::ExprWithAlias { expr, .. }
                | SelectItem::ExprWithAliases { expr, .. } => {
                    self.changed |= rewrite_generator_expression(expr).is_some();
                }
                SelectItem::QualifiedWildcard(_, _) | SelectItem::Wildcard(_) => {}
            }
            index += 1;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_posexplode_item(
    item: &SelectItem,
    select: &Select,
    cte_map_columns: &HashMap<String, HashSet<String>>,
) -> Option<Vec<SelectItem>> {
    let (expression, aliases) = match item {
        SelectItem::UnnamedExpr(expression) => (expression, Vec::new()),
        SelectItem::ExprWithAlias { expr, alias } => (expr, vec![alias.value.clone()]),
        SelectItem::ExprWithAliases { expr, aliases }
            if aliases.len() == 2 || aliases.len() == 3 =>
        {
            (
                expr,
                aliases.iter().map(|alias| alias.value.clone()).collect(),
            )
        }
        _ => return None,
    };
    let Expr::Function(function) = expression else {
        return None;
    };
    let name = function.name.0.last().and_then(|part| match part {
        ObjectNamePart::Identifier(identifier) => Some(identifier.value.to_ascii_lowercase()),
        _ => None,
    })?;
    let outer = match name.as_str() {
        "posexplode" => false,
        "posexplode_outer" => true,
        _ => return None,
    };
    if function.name.0.len() != 1 || !has_one_plain_argument(function) {
        return None;
    }

    let argument = sole_plain_argument(function)?;
    let is_map = is_map_source(argument, select, cte_map_columns);
    let (position_name, value_name) = if is_map {
        match aliases.as_slice() {
            [] => ("pos".to_string(), "key".to_string()),
            [position, key, _value] => (position.clone(), key.clone()),
            _ => return None,
        }
    } else {
        match aliases.as_slice() {
            [] => ("pos".to_string(), "col".to_string()),
            [value] => ("pos".to_string(), value.clone()),
            [position, value] => (position.clone(), value.clone()),
            _ => return None,
        }
    };

    if is_map {
        let key_name = value_name;
        let value_name = aliases
            .get(2)
            .cloned()
            .unwrap_or_else(|| "value".to_string());
        let map = argument.clone();
        let keys = call_function("map_keys", map.clone());
        let values = call_function("map_values", map);
        let indices = call_function("__spark_rust_array_indices", keys.clone());
        let unnest_name = if outer { "unnest_outer" } else { "unnest" };
        return Some(vec![
            SelectItem::ExprWithAlias {
                expr: call_function(unnest_name, indices),
                alias: Ident::new(position_name),
            },
            SelectItem::ExprWithAlias {
                expr: call_function(unnest_name, keys),
                alias: Ident::new(key_name),
            },
            SelectItem::ExprWithAlias {
                expr: call_function(unnest_name, values),
                alias: Ident::new(value_name),
            },
        ]);
    }

    let unnest_name = if outer { "unnest_outer" } else { "unnest" };
    let mut value_unnest = function.clone();
    rename_function(&mut value_unnest, unnest_name);

    let mut indices_function = function.clone();
    rename_function(&mut indices_function, "__spark_rust_array_indices");
    let mut position_unnest = function.clone();
    rename_function(&mut position_unnest, unnest_name);
    position_unnest.args = FunctionArguments::List(FunctionArgumentList {
        duplicate_treatment: None,
        args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(
            indices_function,
        )))],
        clauses: Vec::<FunctionArgumentClause>::new(),
    });

    Some(vec![
        SelectItem::ExprWithAlias {
            expr: Expr::Function(position_unnest),
            alias: Ident::new(position_name),
        },
        SelectItem::ExprWithAlias {
            expr: Expr::Function(value_unnest),
            alias: Ident::new(value_name),
        },
    ])
}

fn has_one_plain_argument(function: &Function) -> bool {
    matches!(
        &function.args,
        FunctionArguments::List(arguments)
            if arguments.args.len() == 1
                && arguments.duplicate_treatment.is_none()
                && arguments.clauses.is_empty()
    )
}

fn rename_function(function: &mut Function, name: &str) {
    if let Some(ObjectNamePart::Identifier(identifier)) = function.name.0.last_mut() {
        identifier.value = name.to_string();
    }
}

fn rewrite_map_explode_item(
    item: &SelectItem,
    select: &Select,
    cte_map_columns: &HashMap<String, HashSet<String>>,
) -> Option<Vec<SelectItem>> {
    let (expression, key_name, value_name) = match item {
        SelectItem::UnnamedExpr(expression) => (expression, "key".to_string(), "value".to_string()),
        SelectItem::ExprWithAliases { expr, aliases } if aliases.len() == 2 => {
            (expr, aliases[0].value.clone(), aliases[1].value.clone())
        }
        _ => return None,
    };
    let Expr::Function(function) = expression else {
        return None;
    };
    let name = function.name.0.last().and_then(|part| match part {
        ObjectNamePart::Identifier(identifier) => Some(identifier.value.to_ascii_lowercase()),
        _ => None,
    })?;
    let outer = match name.as_str() {
        "explode" => false,
        "explode_outer" => true,
        _ => return None,
    };
    if function.name.0.len() != 1 || !has_one_plain_argument(function) {
        return None;
    }
    let map = sole_plain_argument(function)?.clone();
    if !is_map_source(&map, select, cte_map_columns) {
        return None;
    }

    let unnest = if outer { "unnest_outer" } else { "unnest" };
    let keys = call_function("map_keys", map.clone());
    let values = call_function("map_values", map);
    Some(vec![
        SelectItem::ExprWithAlias {
            expr: call_function(unnest, keys),
            alias: Ident::new(key_name),
        },
        SelectItem::ExprWithAlias {
            expr: call_function(unnest, values),
            alias: Ident::new(value_name),
        },
    ])
}

fn is_map_source(
    expression: &Expr,
    select: &Select,
    cte_map_columns: &HashMap<String, HashSet<String>>,
) -> bool {
    if is_map_expression(expression) {
        return true;
    }
    let (column, qualifier) = match expression {
        Expr::Identifier(column) => (column, None),
        Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let Some(column) = parts.last() else {
                return false;
            };
            (column, parts.get(parts.len() - 2))
        }
        Expr::Nested(expression) => return is_map_source(expression, select, cte_map_columns),
        _ => return false,
    };

    select.from.iter().any(|table| match &table.relation {
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            if let (Some(qualifier), Some(alias)) = (qualifier, alias) {
                if !qualifier.value.eq_ignore_ascii_case(&alias.name.value) {
                    return false;
                }
            } else if qualifier.is_some() {
                return false;
            }
            let SetExpr::Select(input) = subquery.body.as_ref() else {
                return false;
            };
            input.projection.iter().any(|item| {
                let SelectItem::ExprWithAlias { expr, alias } = item else {
                    return false;
                };
                alias.value.eq_ignore_ascii_case(&column.value) && is_map_expression(expr)
            })
        }
        TableFactor::Table { name, alias, .. } => {
            let table_parts = name
                .0
                .iter()
                .filter_map(|part| match part {
                    ObjectNamePart::Identifier(identifier) => Some(identifier.value.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let Some(table_name) = table_parts.last().copied() else {
                return false;
            };
            if let Some(qualifier) = qualifier {
                let relation_alias = alias
                    .as_ref()
                    .map(|alias| alias.name.value.as_str())
                    .unwrap_or(table_name);
                if !qualifier.value.eq_ignore_ascii_case(relation_alias) {
                    return false;
                }
            }
            let full_table_name = table_parts.join(".").to_ascii_lowercase();
            cte_map_columns
                .get(&full_table_name)
                .or_else(|| cte_map_columns.get(&table_name.to_ascii_lowercase()))
                .is_some_and(|columns| columns.contains(&column.value.to_ascii_lowercase()))
        }
        _ => false,
    })
}

fn collect_cte_map_columns(statements: &[Statement]) -> HashMap<String, HashSet<String>> {
    let mut result = HashMap::new();
    for statement in statements {
        let Statement::Query(query) = statement else {
            continue;
        };
        let Some(with) = &query.with else {
            continue;
        };
        for cte in &with.cte_tables {
            let SetExpr::Select(select) = cte.query.body.as_ref() else {
                continue;
            };
            let map_columns = select
                .projection
                .iter()
                .filter_map(|item| {
                    let SelectItem::ExprWithAlias { expr, alias } = item else {
                        return None;
                    };
                    is_map_expression(expr).then(|| alias.value.to_ascii_lowercase())
                })
                .collect::<HashSet<_>>();
            if !map_columns.is_empty() {
                result.insert(cte.alias.name.value.to_ascii_lowercase(), map_columns);
            }
        }
    }
    result
}

fn rewrite_generator_expression(expression: &mut Expr) -> Option<&'static str> {
    let Expr::Function(function) = expression else {
        return None;
    };
    if function.name.0.len() != 1 {
        return None;
    }
    let ObjectNamePart::Identifier(identifier) = &mut function.name.0[0] else {
        return None;
    };
    let outer = if identifier.value.eq_ignore_ascii_case("explode") {
        false
    } else if identifier.value.eq_ignore_ascii_case("explode_outer") {
        true
    } else {
        return None;
    };
    if !has_one_plain_argument(function) {
        return None;
    }
    let argument = sole_plain_argument(function)?.clone();
    if is_map_expression(&argument) {
        return None;
    }
    rename_function(function, if outer { "unnest_outer" } else { "unnest" });
    Some("array")
}

fn sole_plain_argument(function: &Function) -> Option<&Expr> {
    let FunctionArguments::List(arguments) = &function.args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(expression))] = arguments.args.as_slice()
    else {
        return None;
    };
    Some(expression)
}

fn is_map_expression(expression: &Expr) -> bool {
    match expression {
        Expr::Nested(expression) => is_map_expression(expression),
        Expr::Map(_) => true,
        Expr::Cast { data_type, .. } => matches!(data_type, sqlparser::ast::DataType::Map(_, _, _)),
        Expr::Function(function) => {
            let Some(name) = function.name.0.last().and_then(|part| match part {
                ObjectNamePart::Identifier(identifier) => {
                    Some(identifier.value.to_ascii_lowercase())
                }
                _ => None,
            }) else {
                return false;
            };
            matches!(
                name.as_str(),
                "map"
                    | "create_map"
                    | "map_from_arrays"
                    | "map_from_entries"
                    | "map_concat"
                    | "str_to_map"
                    | "map_filter"
                    | "map_zip_with"
                    | "transform_keys"
                    | "transform_values"
            )
        }
        _ => false,
    }
}

fn call_function(name: &str, argument: Expr) -> Expr {
    Expr::Function(Function {
        name: Ident::new(name).into(),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: one_argument(argument),
        within_group: Vec::new(),
        filter: None,
        null_treatment: None,
        over: None,
    })
}

fn one_argument(argument: Expr) -> FunctionArguments {
    FunctionArguments::List(FunctionArgumentList {
        duplicate_treatment: None,
        args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))],
        clauses: Vec::new(),
    })
}

const GENERATORS: &[&str] = &[
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "stack",
    "json_tuple",
];

fn is_generator(expression: &Expr) -> bool {
    let Expr::Function(function) = expression else {
        return false;
    };
    function.name.0.len() == 1
        && function.name.0.last().is_some_and(|part| match part {
            ObjectNamePart::Identifier(identifier) => {
                GENERATORS.contains(&identifier.value.to_ascii_lowercase().as_str())
            }
            _ => false,
        })
}

/// Whether `expression` calls a generator outside any subquery.
fn calls_generator(expression: &Expr) -> bool {
    struct Find(usize, bool);
    impl VisitorMut for Find {
        type Break = ();
        fn pre_visit_query(&mut self, _: &mut sqlparser::ast::Query) -> ControlFlow<()> {
            self.0 += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut sqlparser::ast::Query) -> ControlFlow<()> {
            self.0 -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
            if self.0 == 0 && is_generator(expression) {
                self.1 = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut find = Find(0, false);
    let _ = expression.clone().visit(&mut find);
    find.1
}

/// Columns a generator outputs, when the query text fixes them (`given`:
/// the alias count, for a `posexplode` of unknown input).
fn generator_columns(generator: &Expr, select: &Select, given: usize) -> Option<usize> {
    let known = crate::spark_call_args::named_generator_fields(generator)
        .or_else(|| crate::spark_call_args::default_generator_names(generator));
    if let Some(names) = known {
        return Some(names.len());
    }
    let Expr::Function(function) = generator else {
        return None;
    };
    let is_map = is_map_source(sole_plain_argument(function)?, select, &HashMap::new());
    match function.name.to_string().to_ascii_lowercase().as_str() {
        "explode" | "explode_outer" => is_map.then_some(2),
        "posexplode" | "posexplode_outer" if is_map => Some(3),
        // ponytail: an input of unknown type counts as an ARRAY (2 columns);
        // for a MAP table column Spark reports 3.
        "posexplode" | "posexplode_outer" => (!(2..=3).contains(&given)).then_some(2),
        _ => None,
    }
}

/// Spark's `UNSUPPORTED_GENERATOR` errors: a generator nested in a SELECT
/// expression, or one in WHERE; `UDTF_ALIAS_NUMBER_MISMATCH` for a wrong
/// `AS (..)` alias count.
pub(crate) fn check_generators(sql: &str) -> datafusion::common::Result<()> {
    let lower = sql.to_ascii_lowercase();
    if !GENERATORS.iter().any(|name| lower.contains(name)) {
        return Ok(());
    }
    let Ok(mut statements) = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql) else {
        return Ok(());
    };
    struct Check(Option<String>);
    impl VisitorMut for Check {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
            for item in &select.projection {
                let (SelectItem::UnnamedExpr(expression)
                | SelectItem::ExprWithAlias {
                    expr: expression, ..
                }) = item
                else {
                    continue;
                };
                if !is_generator(expression) && calls_generator(expression) {
                    let text = crate::spark_names::spark_name(expression)
                        .unwrap_or_else(|| expression.to_string());
                    self.0 = Some(format!(
                        "[UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS] The generator is not supported: nested in expressions \"{text}\". SQLSTATE: 42K0E"
                    ));
                    return ControlFlow::Break(());
                }
            }
            let aliased = select
                .projection
                .iter()
                .filter_map(|item| match item {
                    SelectItem::ExprWithAlias { expr, alias } => {
                        Some((expr, std::slice::from_ref(alias)))
                    }
                    SelectItem::ExprWithAliases { expr, aliases } => {
                        Some((expr, aliases.as_slice()))
                    }
                    _ => None,
                })
                .chain(
                    select
                        .lateral_views
                        .iter()
                        .filter(|view| !view.lateral_col_alias.is_empty())
                        .map(|view| (&view.lateral_view, view.lateral_col_alias.as_slice())),
                );
            for (generator, aliases) in aliased {
                let Some(expected) = generator_columns(generator, &*select, aliases.len()) else {
                    continue;
                };
                if expected != aliases.len() {
                    let given = aliases
                        .iter()
                        .map(|alias| alias.value.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    self.0 = Some(format!(
                        "[UDTF_ALIAS_NUMBER_MISMATCH] The number of aliases supplied in the AS clause does not match the number of columns output by the UDTF.\nExpected {expected} aliases, but got {given}.\nPlease ensure that the number of aliases provided matches the number of columns output by the UDTF. SQLSTATE: 42802"
                    ));
                    return ControlFlow::Break(());
                }
            }
            if let Some(condition) = select.selection.as_ref().filter(|c| calls_generator(c)) {
                let text = crate::spark_names::spark_name(condition)
                    .unwrap_or_else(|| condition.to_string());
                self.0 = Some(format!(
                    "[UNSUPPORTED_GENERATOR.OUTSIDE_SELECT] The generator is not supported: outside the SELECT clause, found: 'Filter {text}. SQLSTATE: 42K0E"
                ));
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut check = Check(None);
    let _ = statements.visit(&mut check);
    match check.0 {
        Some(message) => Err(datafusion::common::DataFusionError::Plan(message)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod alias_count_tests {
    use super::check_generators;

    #[test]
    fn udtf_alias_count_follows_spark() {
        let error = |sql: &str| check_generators(sql).err().map(|e| e.to_string());
        let posexplode = error("SELECT posexplode(array(1)) AS a").unwrap();
        assert!(posexplode.contains("[UDTF_ALIAS_NUMBER_MISMATCH]"), "{posexplode}");
        assert!(posexplode.contains("Expected 2 aliases, but got a."), "{posexplode}");
        let view = error("SELECT * FROM t LATERAL VIEW explode(array(1)) v AS a, b").unwrap();
        assert!(view.contains("Expected 1 aliases, but got a,b."), "{view}");
        let map = error("SELECT explode(map(1, 2)) AS k").unwrap();
        assert!(map.contains("Expected 2 aliases, but got k."), "{map}");
        let stack = error("SELECT stack(2, 1, 2, 3, 4) AS (a, b, c)").unwrap();
        assert!(stack.contains("Expected 2 aliases, but got a,b,c."), "{stack}");
        for ok in [
            "SELECT stack(1, 1) AS a",
            "SELECT posexplode(array(1)) AS (p, v)",
            "SELECT posexplode(m) AS (p, k, v) FROM t",
            "SELECT inline(array(struct(1))) AS a",
            "SELECT explode(x) AS (k, v) FROM t",
        ] {
            assert!(check_generators(ok).is_ok(), "{ok}");
        }
    }
}
