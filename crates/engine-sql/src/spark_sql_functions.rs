//! Spark SQL functions (`CREATE FUNCTION f(x INT) RETURNS INT RETURN ...`
//! and `RETURNS TABLE(...)`): calls are expanded into their bodies before
//! planning, with parameters bound to the casted arguments. Output names
//! stay Spark's (`f(2)`, `spark_catalog.default.f(2)`).

use std::ops::ControlFlow;

use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectName, Query, SelectItem,
    SetExpr, Statement, TableFactor, VisitMut, VisitorMut,
};
use sqlparser::parser::Parser;

use crate::spark_dialect::SparkDialect;

/// A SQL function's definition.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlFunction {
    /// Lowercase name as called (`f`, or `db.f` for a qualified call).
    pub name: String,
    /// Name in output columns and errors (`f`, `spark_catalog.default.f`).
    pub display: String,
    /// (name, Spark type, DEFAULT expression).
    pub params: Vec<(String, String, Option<String>)>,
    /// Scalar return type; `None` for a table function.
    pub returns: Option<String>,
    /// Output columns of a table function.
    pub table_columns: Vec<String>,
    pub body: String,
}

fn parse_expr(text: &str) -> Option<Expr> {
    Parser::new(&SparkDialect).try_with_sql(text).ok()?.parse_expr().ok()
}

fn parse_query(text: &str) -> Option<Query> {
    Parser::new(&SparkDialect).try_with_sql(text).ok()?.parse_query().ok().map(|q| *q)
}

fn call_name(name: &ObjectName) -> String {
    name.0
        .iter()
        .map(|part| part.to_string().trim_matches('`').to_ascii_lowercase())
        .collect::<Vec<_>>()
        .join(".")
}

fn find<'a>(functions: &'a [SqlFunction], name: &ObjectName, table: bool) -> Option<&'a SqlFunction> {
    let called = call_name(name);
    functions
        .iter()
        .find(|f| f.name == called && f.returns.is_none() == table)
}

fn position(name: &ObjectName) -> String {
    match name.0.first().and_then(|part| part.as_ident()) {
        Some(ident) => format!(
            "; line {} pos {}",
            ident.span.start.line,
            ident.span.start.column.saturating_sub(1)
        ),
        None => String::new(),
    }
}

/// The argument texts bound to `function`'s parameters (defaults filled).
fn bind(function: &SqlFunction, args: &[FunctionArg], at: &str) -> Result<Vec<String>, String> {
    let mut bound: Vec<Option<String>> = vec![None; function.params.len()];
    let mut positional = 0;
    for arg in args {
        let (name, value) = match arg {
            FunctionArg::Named { name, arg, .. } => (Some(name.value.to_ascii_lowercase()), arg),
            FunctionArg::ExprNamed { name: Expr::Identifier(name), arg, .. } => {
                (Some(name.value.to_ascii_lowercase()), arg)
            }
            FunctionArg::ExprNamed { arg, .. } | FunctionArg::Unnamed(arg) => (None, arg),
        };
        let FunctionArgExpr::Expr(value) = value else {
            return Err(format!("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] wildcard argument to `{}`.", function.display));
        };
        let index = match name {
            Some(name) => function.params.iter().position(|(p, _, _)| *p == name).ok_or_else(|| {
                let names = function
                    .params
                    .iter()
                    .map(|(p, _, _)| format!("`{p}`"))
                    .collect::<Vec<_>>()
                    .join(" ");
                format!(
                    "[UNRECOGNIZED_PARAMETER_NAME] Cannot invoke routine `{}` because the routine call included a named argument reference for the argument named `{name}`, but this routine does not include any signature containing an argument with this name. Did you mean one of the following? [{names}]. SQLSTATE: 4274K{at}",
                    function.display
                )
            })?,
            None => {
                positional += 1;
                positional - 1
            }
        };
        if index < bound.len() {
            bound[index] = Some(value.to_string());
        } else {
            bound.push(Some(value.to_string()));
        }
    }
    let wrong = |actual: usize| {
        format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires {} parameters but the actual number is {actual}. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix. SQLSTATE: 42605{at}",
            function.display,
            function.params.len()
        )
    };
    if bound.len() > function.params.len() {
        return Err(wrong(args.len()));
    }
    bound
        .into_iter()
        .zip(&function.params)
        .map(|(value, (_, _, default))| value.or_else(|| default.clone()).ok_or_else(|| wrong(args.len())))
        .collect()
}

/// `function`'s body with each parameter replaced by its casted argument.
fn substitute(function: &SqlFunction, values: &[String]) -> String {
    struct Params<'a>(&'a SqlFunction, Vec<Expr>);
    impl VisitorMut for Params<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let name = match expr {
                Expr::Identifier(ident) => Some(ident.value.to_ascii_lowercase()),
                Expr::CompoundIdentifier(parts) if parts.len() == 2
                    && parts[0].value.eq_ignore_ascii_case(self.0.name.rsplit('.').next().unwrap_or_default()) =>
                {
                    Some(parts[1].value.to_ascii_lowercase())
                }
                _ => None,
            };
            if let Some(index) = name.and_then(|n| self.0.params.iter().position(|(p, _, _)| *p == n)) {
                *expr = self.1[index].clone();
            }
            ControlFlow::Continue(())
        }
    }
    let casted: Vec<Expr> = values
        .iter()
        .zip(&function.params)
        .map(|(value, (_, data_type, _))| {
            parse_expr(&format!("CAST(({value}) AS {data_type})")).unwrap_or_else(|| Expr::Identifier(Ident::new(value)))
        })
        .collect();
    let mut params = Params(function, casted);
    match &function.returns {
        Some(_) => match parse_expr(&function.body) {
            Some(mut body) => {
                let _ = VisitMut::visit(&mut body, &mut params);
                body.to_string()
            }
            None => function.body.clone(),
        },
        None => match parse_query(&function.body) {
            Some(mut body) => {
                let _ = VisitMut::visit(&mut body, &mut params);
                body.to_string()
            }
            None => function.body.clone(),
        },
    }
}

fn function_args(args: &FunctionArguments) -> &[FunctionArg] {
    match args {
        FunctionArguments::List(list) => &list.args,
        _ => &[],
    }
}

/// The functions `sql` calls, lowercase as written (`f`, `db.f`), without quotes.
pub fn called_functions(sql: &str) -> Vec<String> {
    let Some(statements) = crate::spark_names::parse_spark_sql(sql) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    let _ = sqlparser::ast::visit_expressions(&statements, |expr| {
        if let Expr::Function(call) = expr {
            let name = call.name.0.iter().map(|p| p.to_string().replace('`', "")).collect::<Vec<_>>().join(".");
            names.push(name.to_ascii_lowercase());
        }
        ControlFlow::<()>::Continue(())
    });
    names
}

/// `sql` with each unaliased select item that calls one of `names`
/// (lowercase name as called, display name) named as Spark shows it, the
/// call written with its display name (`spark_catalog.default.f(id)`);
/// `None` when nothing changed.
pub fn name_display_calls(sql: &str, names: &[(String, String)], zone: Option<&str>) -> Option<String> {
    struct Rename<'a>(&'a [(String, String)], bool);
    impl VisitorMut for Rename<'_> {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Function(call) = expr {
                let called = call.name.to_string().replace('`', "").to_ascii_lowercase();
                if let Some((_, display)) = self.0.iter().find(|(n, _)| *n == called) {
                    call.name = sqlparser::ast::ObjectName::from(
                        display.split('.').map(|p| Ident::with_quote('`', p)).collect::<Vec<_>>(),
                    );
                    self.1 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    struct Name<'a>(&'a [(String, String)], Option<&'a str>, bool);
    impl VisitorMut for Name<'_> {
        type Break = ();
        fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                let SelectItem::UnnamedExpr(expr) = item else { continue };
                let mut shown = expr.clone();
                let mut rename = Rename(self.0, false);
                let _ = VisitMut::visit(&mut shown, &mut rename);
                if !rename.1 {
                    continue;
                }
                if let Some(name) = name_of(&shown, self.1) {
                    *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias: Ident::with_quote('`', name) };
                    self.2 = true;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = crate::spark_names::parse_spark_sql(sql)?;
    let mut name = Name(names, zone, false);
    let _ = VisitMut::visit(&mut statements, &mut name);
    name.2.then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))
}

fn name_of(expr: &Expr, zone: Option<&str>) -> Option<String> {
    let named = crate::spark_names::name_select_items_in_zone(&format!("SELECT {expr}"), zone)?;
    let statements = crate::spark_names::parse_spark_sql(&named)?;
    let Statement::Query(query) = statements.first()? else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    match select.projection.first()? {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        SelectItem::UnnamedExpr(expr) => Some(expr.to_string()),
        _ => None,
    }
}

struct Expand<'a> {
    functions: &'a [SqlFunction],
    zone: Option<&'a str>,
    changed: bool,
    error: Option<String>,
    /// Bytes of expansion text still allowed.
    budget: usize,
}

impl Expand<'_> {
    /// Charges `text` to the budget; `false` (with the error set) past it.
    fn charge(&mut self, text: &str) -> bool {
        match self.budget.checked_sub(text.len()) {
            Some(left) => {
                self.budget = left;
                true
            }
            None => {
                self.error = Some(format!(
                    "[SQL_FUNCTION_EXPANSION_TOO_LARGE] SQL function calls expand to more than {MAX_EXPANDED_BYTES} bytes."
                ));
                false
            }
        }
    }
}

const MAX_EXPANDED_BYTES: usize = 4 * 1024 * 1024;

impl Expand<'_> {
    /// Calls shown as Spark names them: positional arguments in parameter
    /// order, the display name.
    fn display(&self, expr: &Expr) -> Expr {
        struct Display<'a>(&'a [SqlFunction]);
        impl VisitorMut for Display<'_> {
            type Break = ();
            fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
                if let Expr::Function(call) = expr {
                    if let Some(function) = find(self.0, &call.name, false) {
                        let args = function_args(&call.args);
                        // Named arguments are shown in parameter order, without defaults.
                        let mut ordered: Vec<(usize, String)> = Vec::new();
                        let mut positional = 0;
                        for arg in args {
                            match arg {
                                FunctionArg::Named { name, arg, .. } => {
                                    let index = function
                                        .params
                                        .iter()
                                        .position(|(p, _, _)| p.eq_ignore_ascii_case(&name.value))
                                        .unwrap_or(usize::MAX);
                                    ordered.push((index, arg.to_string()));
                                }
                                other => {
                                    ordered.push((positional, other.to_string()));
                                    positional += 1;
                                }
                            }
                        }
                        ordered.sort_by_key(|(i, _)| *i);
                        let text = format!(
                            "{}({})",
                            function
                                .display
                                .split('.')
                                .map(|p| format!("`{p}`"))
                                .collect::<Vec<_>>()
                                .join("."),
                            ordered.into_iter().map(|(_, a)| a).collect::<Vec<_>>().join(", ")
                        );
                        if let Some(shown) = parse_expr(&text) {
                            *expr = shown;
                        }
                    }
                }
                ControlFlow::Continue(())
            }
        }
        let mut shown = expr.clone();
        let _ = VisitMut::visit(&mut shown, &mut Display(self.functions));
        shown
    }
}

impl VisitorMut for Expand<'_> {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut sqlparser::ast::Select) -> ControlFlow<()> {
        for item in &mut select.projection {
            let SelectItem::UnnamedExpr(expr) = item else { continue };
            let mut calls = false;
            let _ = sqlparser::ast::visit_expressions(expr, |e| {
                if let Expr::Function(call) = e {
                    calls |= find(self.functions, &call.name, false).is_some();
                }
                ControlFlow::<()>::Continue(())
            });
            if !calls {
                continue;
            }
            if let Some(name) = name_of(&self.display(expr), self.zone) {
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias: Ident::with_quote('`', name) };
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let Expr::Function(call) = expr else {
            return ControlFlow::Continue(());
        };
        let Some(function) = find(self.functions, &call.name, false) else {
            return ControlFlow::Continue(());
        };
        let values = match bind(function, function_args(&call.args), &position(&call.name)) {
            Ok(values) => values,
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        };
        // Arguments are copied into each use: bound before building the text.
        let uses = function
            .body
            .split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .filter(|word| function.params.iter().any(|(p, _, _)| p.eq_ignore_ascii_case(word)))
            .count()
            .max(1);
        let estimate = function.body.len() + values.iter().map(String::len).sum::<usize>().saturating_mul(uses);
        if self.budget < estimate {
            self.error = Some(format!(
                "[SQL_FUNCTION_EXPANSION_TOO_LARGE] SQL function calls expand to more than {MAX_EXPANDED_BYTES} bytes."
            ));
            return ControlFlow::Break(());
        }
        let body = substitute(function, &values);
        if !self.charge(&body) {
            return ControlFlow::Break(());
        }
        let returns = function.returns.clone().unwrap_or_default();
        if let Some(expanded) = parse_expr(&format!("CAST(({body}) AS {returns})")) {
            *expr = expanded;
            self.changed = true;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        let TableFactor::Table { name, alias, args: Some(args), .. } = factor else {
            return ControlFlow::Continue(());
        };
        let Some(function) = find(self.functions, name, true) else {
            return ControlFlow::Continue(());
        };
        let values = match bind(function, &args.args, &position(name)) {
            Ok(values) => values,
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        };
        let body = substitute(function, &values);
        if !self.charge(&body) {
            return ControlFlow::Break(());
        }
        let alias_name = alias
            .as_ref()
            .map_or_else(|| function.name.rsplit('.').next().unwrap_or_default().to_owned(), |a| a.name.value.clone());
        let columns = function
            .table_columns
            .iter()
            .map(|c| format!("`{}`", c.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(", ");
        let text = format!(
            "SELECT * FROM ({body}) AS `{}`({columns})",
            alias_name.replace('`', "``")
        );
        let derived = parse_query(&text).and_then(|query| match *query.body {
            SetExpr::Select(select) => select.from.into_iter().next().map(|t| t.relation),
            _ => None,
        });
        if let Some(derived) = derived {
            *factor = derived;
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

/// `sql` with its SQL function calls expanded; `Ok(None)` when it has none.
pub fn expand_sql_functions(
    sql: &str,
    functions: &[SqlFunction],
    zone: Option<&str>,
) -> Result<Option<String>, String> {
    let lower = sql.to_ascii_lowercase();
    if !functions.iter().any(|f| lower.contains(f.name.rsplit('.').next().unwrap_or_default())) {
        return Ok(None);
    }
    let Some(mut statements) = crate::spark_names::parse_spark_sql(sql) else {
        return Ok(None);
    };
    // Bodies may call other SQL functions; each round expands one level.
    const MAX_DEPTH: usize = 16;
    let mut budget = MAX_EXPANDED_BYTES;
    for depth in 0..=MAX_DEPTH {
        let mut expand = Expand { functions, zone, changed: false, error: None, budget };
        let _ = VisitMut::visit(&mut statements, &mut expand);
        if let Some(error) = expand.error {
            return Err(error);
        }
        budget = expand.budget;
        if !expand.changed {
            return Ok((depth > 0).then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ")));
        }
    }
    Err(format!(
        "[CYCLIC_FUNCTION_REFERENCE] Cyclic function reference detected: SQL function calls nest deeper than {MAX_DEPTH}. SQLSTATE: 42887"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn functions() -> Vec<SqlFunction> {
        vec![
            SqlFunction {
                name: "f".into(),
                display: "f".into(),
                params: vec![("x".into(), "INT".into(), None)],
                returns: Some("INT".into()),
                table_columns: vec![],
                body: "x + 1".into(),
            },
            SqlFunction {
                name: "g".into(),
                display: "g".into(),
                params: vec![("a".into(), "INT".into(), None), ("b".into(), "INT".into(), Some("10".into()))],
                returns: Some("INT".into()),
                table_columns: vec![],
                body: "a * f(b)".into(),
            },
            SqlFunction {
                name: "t".into(),
                display: "t".into(),
                params: vec![("n".into(), "INT".into(), None)],
                returns: None,
                table_columns: vec!["i".into()],
                body: "SELECT id FROM range(10) WHERE id < n".into(),
            },
        ]
    }

    #[test]
    fn expands_calls_with_spark_names() {
        let out = expand_sql_functions("SELECT f(2), g(b => 4, a => 5) FROM t2", &functions(), None).unwrap().unwrap();
        assert!(out.contains("CAST((CAST((2) AS INT) + 1) AS INT) AS `f(2)`"), "{out}");
        assert!(out.contains("AS `g(5, 4)`"), "{out}");
        assert!(!out.contains(" f("), "{out}");
        let out = expand_sql_functions("SELECT * FROM t(3) x", &functions(), None).unwrap().unwrap();
        assert!(out.contains("AS `x` (`i`)"), "{out}");
        assert!(expand_sql_functions("SELECT f(1, 2)", &functions(), None).unwrap_err().contains("requires 1 parameters but the actual number is 2"));
        assert!(expand_sql_functions("SELECT h(1)", &functions(), None).unwrap().is_none());
        let mut cyclic = functions();
        cyclic[0].body = "f(x)".into();
        assert!(expand_sql_functions("SELECT f(1)", &cyclic, None).unwrap_err().contains("CYCLIC_FUNCTION_REFERENCE"));
    }
}
