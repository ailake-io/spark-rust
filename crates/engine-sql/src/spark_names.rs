//! Spark's output column names for unaliased SELECT items.
//!
//! Spark names an unaliased expression with `toPrettySQL` of the resolved
//! expression: binary operators in parentheses, literals without quotes,
//! columns without qualifiers, `count(*)` as `count(1)`, a top-level
//! `CAST(col AS T)` as `col` (nested ones keep the CAST), default arguments
//! filled in and window frames spelled out. This
//! pass gives each unaliased SELECT item that name as an explicit alias, on
//! the query as written (before the other rewrites change its text).
//! Expressions it cannot name keep DataFusion's name.

use std::ops::ControlFlow;

use sqlparser::ast::VisitMut;
use sqlparser::ast::{
    BinaryOperator, CastKind, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Select,
    SelectItem, Statement, UnaryOperator, Value, VisitorMut, WindowFrameBound, WindowFrameUnits,
    WindowType,
};
use sqlparser::parser::Parser;

/// Generators and functions whose output names other rewrites assign.
const NAMED_ELSEWHERE: &[&str] = &[
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "stack",
    "json_tuple",
    "window",
    "session_window",
    "unnest",
];

/// Separates a duplicate output name from its distinguishing suffix.
const DUPLICATE_MARKER: char = '\u{1}';

fn duplicate_alias(name: &str, used: &mut std::collections::HashSet<String>) -> Ident {
    let mut n = 2;
    loop {
        let alias = spark_duplicate_name(name, n);
        if used.insert(alias.to_ascii_lowercase()) {
            return Ident::with_quote('`', alias);
        }
        n += 1;
    }
}

/// Internal name for the `n`th (n >= 2) output column named `name`.
pub fn spark_duplicate_name(name: &str, n: usize) -> String {
    format!("{name}{DUPLICATE_MARKER}{n}")
}

/// The name Spark shows for an output column (duplicate names restored).
pub fn spark_output_name(name: &str) -> &str {
    name.split_once(DUPLICATE_MARKER)
        .map_or(name, |(name, _)| name)
}

/// `schema` with Spark's output names.
pub fn spark_output_schema(
    schema: &datafusion::arrow::datatypes::SchemaRef,
) -> datafusion::arrow::datatypes::SchemaRef {
    if !schema
        .fields()
        .iter()
        .any(|f| f.name().contains(DUPLICATE_MARKER))
    {
        return schema.clone();
    }
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_name(spark_output_name(f.name())))
        .collect();
    std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

thread_local! {
    /// The session time zone while naming (`TIMESTAMP '..'` literals).
    static SESSION_ZONE: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
    /// The query being named, for text the AST drops (`extract` fields).
    static QUERY_TEXT: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
    /// Table names and aliases of the query being named (lower case): the
    /// qualifiers a compound identifier may start with.
    static QUALIFIERS: std::cell::RefCell<Option<std::collections::HashSet<String>>> =
        const { std::cell::RefCell::new(None) };
}

/// Table names and aliases in `statements`, lower case.
fn qualifiers(statements: &Vec<Statement>) -> std::collections::HashSet<String> {
    struct Collect(std::collections::HashSet<String>);
    impl sqlparser::ast::Visitor for Collect {
        type Break = ();
        fn pre_visit_table_factor(&mut self, factor: &sqlparser::ast::TableFactor) -> ControlFlow<()> {
            use sqlparser::ast::TableFactor;
            let (name, alias) = match factor {
                TableFactor::Table { name, alias, .. } => (name.0.last().map(|part| part.to_string()), alias),
                TableFactor::Derived { alias, .. }
                | TableFactor::TableFunction { alias, .. }
                | TableFactor::Function { alias, .. }
                | TableFactor::UNNEST { alias, .. } => (None, alias),
                _ => (None, &None),
            };
            self.0.extend(name.map(|name| name.trim_matches('`').to_ascii_lowercase()));
            self.0.extend(alias.as_ref().map(|alias| alias.name.value.to_ascii_lowercase()));
            ControlFlow::Continue(())
        }
    }
    let mut collect = Collect(Default::default());
    let _ = sqlparser::ast::Visit::visit(statements, &mut collect);
    collect.0
}

/// The `extract` field as written (sqlparser keeps keyword fields only as
/// enum values).
fn written_extract_field(field: &str) -> Option<String> {
    QUERY_TEXT.with(|text| {
        extract_field_at(text.borrow().as_deref()?, field).map(|(written, _)| written.to_owned())
    })
}

/// The first `extract(<field>` in `text` spelling `field` (any case), with
/// the offset of its `extract` keyword.
// ponytail: first match wins; one query spelling a field two ways names both alike.
pub(crate) fn extract_field_at<'a>(text: &'a str, field: &str) -> Option<(&'a str, usize)> {
    let lower = text.to_ascii_lowercase();
    lower.match_indices("extract").find_map(|(at, _)| {
        let word_before = lower[..at]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
        let rest = text[at + "extract".len()..]
            .trim_start()
            .strip_prefix('(')?;
        let rest = rest.trim_start();
        let written = &rest[..rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len())];
        (!word_before && written.eq_ignore_ascii_case(field)).then_some((written, at))
    })
}

/// [`name_select_items`] with the session time zone, which Spark uses to
/// print TIMESTAMP literals.
pub fn name_select_items_in_zone(sql: &str, zone: Option<&str>) -> Option<String> {
    SESSION_ZONE.with(|current| *current.borrow_mut() = zone.map(str::to_owned));
    let named = name_select_items(sql);
    SESSION_ZONE.with(|current| *current.borrow_mut() = None);
    named
}

pub fn name_select_items(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
        return None;
    }
    QUERY_TEXT.with(|text| *text.borrow_mut() = Some(sql.to_owned()));
    QUALIFIERS.with(|current| *current.borrow_mut() = Some(qualifiers(&statements)));
    let mut namer = Namer { changed: false };
    let _ = statements.visit(&mut namer);
    QUERY_TEXT.with(|text| *text.borrow_mut() = None);
    QUALIFIERS.with(|current| *current.borrow_mut() = None);
    namer.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

struct Namer {
    changed: bool,
}

impl VisitorMut for Namer {
    type Break = ();

    // `count(*)` is `count(1)` in Spark (name included); DataFusion plans
    // both to the same aggregate and then rejects the two together.
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(function) = expr {
            if function.name.to_string().eq_ignore_ascii_case("count") {
                if let FunctionArguments::List(list) = &mut function.args {
                    if let [FunctionArg::Unnamed(arg @ FunctionArgExpr::Wildcard)] =
                        list.args.as_mut_slice()
                    {
                        *arg = FunctionArgExpr::Expr(Expr::value(Value::Number("1".into(), false)));
                        self.changed = true;
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let mut used = std::collections::HashSet::new();
        for item in &mut select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                if !used.insert(alias.value.to_ascii_lowercase()) {
                    // `SELECT 1 AS a, 2 AS a`: Spark keeps both names.
                    let name = alias.value.clone();
                    *alias = duplicate_alias(&name, &mut used);
                    self.changed = true;
                }
            }
        }
        for item in &mut select.projection {
            let SelectItem::UnnamedExpr(expr) = item else {
                continue;
            };
            if let Expr::Identifier(Ident { value, .. }) = expr {
                let name = value.clone();
                if !used.insert(name.to_ascii_lowercase()) {
                    let alias = duplicate_alias(&name, &mut used);
                    *item = SelectItem::ExprWithAlias {
                        expr: expr.clone(),
                        alias,
                    };
                    self.changed = true;
                }
                continue;
            }
            if matches!(expr, Expr::CompoundIdentifier(_)) {
                // Spark names `t.col` and `s.field` by the last part as
                // typed; DataFusion names a struct field `s[field]`.
                let Some(name) = spark_name(expr) else { continue };
                let name = match expr {
                    Expr::CompoundIdentifier(parts) if !name.contains("_metadata") => {
                        parts.last().map_or(name, |part| part.value.clone())
                    }
                    _ => name,
                };
                let alias = if used.insert(name.to_ascii_lowercase()) {
                    Ident::with_quote('`', name)
                } else {
                    duplicate_alias(&name, &mut used)
                };
                *item = SelectItem::ExprWithAlias { expr: expr.clone(), alias };
                self.changed = true;
                continue;
            }
            if let Expr::Function(function) = expr {
                let name = function.name.to_string().to_ascii_lowercase();
                if NAMED_ELSEWHERE.contains(&name.as_str()) {
                    continue;
                }
            }
            let marked = crate::spark_collation::mark_implicit_casts(expr);
            let Some(name) = top_level_name(marked.as_ref().unwrap_or(expr)) else {
                continue;
            };
            // Spark allows duplicate output names; DataFusion does not. A
            // duplicate carries a marker that `spark_output_name` drops.
            let alias = if used.insert(name.to_ascii_lowercase()) {
                Ident::with_quote('`', name)
            } else {
                duplicate_alias(&name, &mut used)
            };
            *item = SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias,
            };
            self.changed = true;
        }
        self.changed |= tag_cast_only_differences(select);
        ControlFlow::Continue(())
    }
}

/// Internal name of the identity function [`tag_cast_only_differences`] wraps
/// casts in.
pub const CAST_TAG: &str = "spark_cast_tag";

/// DataFusion leaves a cast's type out of an expression's internal name, so
/// `max(CAST(id AS SMALLINT))` and `max(CAST(id AS TINYINT))` both become
/// `max(id)` and the aggregate rejects the pair; Spark allows it. Calls of one
/// SELECT that differ only in cast types get their casts wrapped in
/// `spark_cast_tag(CAST(x AS T), 'T')`, an identity carrying the type into the
/// name. Runs after naming, so output names are unchanged.
fn tag_cast_only_differences(select: &mut Select) -> bool {
    fn without_casts(expr: &Expr) -> String {
        let mut expr = expr.clone();
        let _ = sqlparser::ast::visit_expressions_mut(&mut expr, |e| {
            while let Expr::Cast { expr: inner, .. } = e {
                *e = (**inner).clone();
            }
            ControlFlow::<()>::Continue(())
        });
        expr.to_string()
    }
    let mut calls: std::collections::HashMap<String, std::collections::HashSet<String>> =
        std::collections::HashMap::new();
    for item in &select.projection {
        let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item else {
            continue;
        };
        let _ = sqlparser::ast::visit_expressions(expr, |e| {
            if let Expr::Function(_) = e {
                let text = e.to_string();
                if text.to_ascii_uppercase().contains("CAST(") {
                    calls.entry(without_casts(e)).or_default().insert(text);
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let clashing: std::collections::HashSet<String> = calls
        .into_iter()
        .filter(|(_, texts)| texts.len() > 1)
        .map(|(key, _)| key)
        .collect();
    if clashing.is_empty() {
        return false;
    }
    for item in &mut select.projection {
        let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item else {
            continue;
        };
        let _ = sqlparser::ast::visit_expressions_mut(expr, |e| {
            if let Expr::Function(function) = e {
                if clashing.contains(&without_casts(&Expr::Function(function.clone()))) {
                    if let FunctionArguments::List(list) = &mut function.args {
                        for arg in &mut list.args {
                            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) = arg {
                                tag_casts(arg);
                            }
                        }
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    true
}

fn tag_casts(expr: &mut Expr) {
    let _ = sqlparser::ast::visit_expressions_mut(expr, |e| {
        if let Expr::Cast { data_type, .. } = e {
            let tag = Expr::value(Value::SingleQuotedString(data_type.to_string()));
            let cast = e.clone();
            *e = Expr::Function(sqlparser::ast::Function {
                name: sqlparser::ast::ObjectName::from(vec![Ident::new(CAST_TAG)]),
                uses_odbc_syntax: false,
                parameters: FunctionArguments::None,
                args: FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(cast)),
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(tag)),
                    ],
                    clauses: Vec::new(),
                }),
                filter: None,
                null_treatment: None,
                over: None,
                within_group: Vec::new(),
            });
            return ControlFlow::Break(());
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `spark_cast_tag(value, type_name)`: `value` unchanged.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct CastTag {
    signature: datafusion::logical_expr::Signature,
}

impl CastTag {
    pub(crate) fn new() -> Self {
        Self {
            signature: datafusion::logical_expr::Signature::any(
                2,
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for CastTag {
    fn name(&self) -> &str {
        CAST_TAG
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(
        &self,
        arg_types: &[datafusion::arrow::datatypes::DataType],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

/// Spark's output name for one SQL expression (DataFrame API naming);
/// `None` for plain columns or expressions not covered.
/// Parses `sql` with the engine's Spark SQL dialect.
pub fn parse_spark_sql(sql: &str) -> Option<Vec<sqlparser::ast::Statement>> {
    sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()
}

/// Gives every one-argument `assert_true(c)` in `sql` Spark's message
/// argument `'<c>' is not true!`; `None` when there is none.
pub(crate) fn rewrite_assert_true(sql: &str) -> Option<String> {
    if !sql.to_ascii_lowercase().contains("assert_true") {
        return None;
    }
    let mut statements = parse_spark_sql(sql)?;
    let mut changed = false;
    let _ = sqlparser::ast::visit_expressions_mut(&mut statements, |expr| {
        if let Expr::Function(function) = expr {
            let is_assert = function
                .name
                .to_string()
                .eq_ignore_ascii_case("assert_true");
            if let (true, FunctionArguments::List(list)) = (is_assert, &mut function.args) {
                if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(condition))] =
                    list.args.as_slice()
                {
                    if let Some(name) = spark_name(condition) {
                        list.args
                            .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(
                                Value::SingleQuotedString(format!("'{name}' is not true!")),
                            ))));
                        changed = true;
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

pub fn spark_expression_name(sql: &str) -> Option<String> {
    let mut parser = Parser::new(&crate::spark_dialect::SparkDialect)
        .try_with_sql(sql)
        .ok()?;
    let expr = parser.parse_expr().ok()?;
    // Text left over (`x AS name`): not one expression to name.
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return None;
    }
    if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
        return None;
    }
    QUERY_TEXT.with(|text| *text.borrow_mut() = Some(sql.to_owned()));
    let name = top_level_name(&expr);
    QUERY_TEXT.with(|text| *text.borrow_mut() = None);
    name
}

/// Spark's pretty SQL for `expr`, or `None` when not covered.
pub(crate) fn spark_name(expr: &Expr) -> Option<String> {
    Some(match expr {
        Expr::Identifier(ident) => ident.value.clone(),
        // `_metadata` is a struct: Spark shows its field path in full.
        Expr::CompoundIdentifier(parts) => match parts
            .iter()
            .position(|part| part.value.eq_ignore_ascii_case("_metadata"))
        {
            Some(at) if at + 1 < parts.len() => parts[at..]
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>()
                .join("."),
            // Spark shows a struct field as `s.c`: the path without the
            // table qualifier (`t.s.c`, `db.t.s.c`).
            _ => QUALIFIERS
                .with(|current| {
                    let current = current.borrow();
                    let qualifiers = current.as_ref()?;
                    let skip = (1..parts.len().min(4))
                        .rev()
                        .find(|k| qualifiers.contains(&parts[k - 1].value.to_ascii_lowercase()))
                        .unwrap_or(0);
                    Some(
                        parts[skip..]
                            .iter()
                            .map(|part| part.value.as_str())
                            .collect::<Vec<_>>()
                            .join("."),
                    )
                })
                .or_else(|| Some(parts.last()?.value.clone()))?,
        },
        Expr::Nested(inner) => spark_name(inner)?,
        // `collate(a, UTF8_LCASE)`, the name as written.
        Expr::Collate { expr, collation } => format!(
            "collate({}, {})",
            spark_name(expr)?,
            collation.0.last()?.to_string().trim_matches('`')
        ),
        Expr::Function(function)
            if function.name.to_string().trim_matches('`') == crate::spark_collation::IMPLICIT =>
        {
            let FunctionArguments::List(list) = &function.args else { return None };
            let texts: Vec<String> = list
                .args
                .iter()
                .filter_map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => match &v.value {
                        Value::SingleQuotedString(s) => Some(s.clone()),
                        _ => None,
                    },
                    _ => None,
                })
                .collect();
            let [value, collation] = texts.as_slice() else { return None };
            format!("'{value}' collate {collation}")
        }
        Expr::Value(value) => literal(&value.value)?,
        Expr::TypedString(typed) => {
            let text = match &typed.value.value {
                Value::SingleQuotedString(text) => text.clone(),
                _ => return None,
            };
            let type_name = typed.data_type.to_string().to_ascii_uppercase();
            // Exponent literals (`1e0`) are DOUBLE values, named by value.
            // Spark prints time values with two-digit fields and at most
            // microsecond fractions, trailing zeros dropped.
            let micros = |time: &str| {
                let (whole, fraction) = time.split_once('.').unwrap_or((time, ""));
                let whole = whole
                    .split(':')
                    .map(|part| format!("{part:0>2}"))
                    .collect::<Vec<_>>()
                    .join(":");
                let fraction = &fraction[..fraction.len().min(6)];
                let fraction = fraction.trim_end_matches('0');
                if fraction.is_empty() {
                    whole
                } else {
                    format!("{whole}.{fraction}")
                }
            };
            let timestamp = |text: &str| match text.split_once(' ') {
                Some((date, time)) => format!("{date} {}", micros(time)),
                None => text.to_owned(),
            };
            // Spark names DATE/TIMESTAMP literals by their value.
            let zone = SESSION_ZONE.with(|zone| zone.borrow().clone());
            if let Some(name) = crate::spark_string_datetime_cast::typed_literal_name(
                &type_name,
                &text,
                zone.as_deref().unwrap_or("UTC"),
            ) {
                return Some(name);
            }
            match (type_name.as_str(), text.parse::<f64>()) {
                ("DOUBLE", Ok(value)) => java_double(value),
                ("REAL", Ok(_)) => java_number(text.parse::<f32>().ok()?),
                ("TIME", _) => format!("TIME '{}'", micros(&text)),
                (name, Ok(_)) if name.starts_with("DECIMAL") => text,
                (name, _) if name == "TIMESTAMP_NTZ" || name.contains("WITHOUT TIME ZONE") => {
                    format!("TIMESTAMP_NTZ '{}'", timestamp(&text))
                }
                (name, _) if name == "TIMESTAMP_LTZ" || name.contains("WITH TIME ZONE") => {
                    format!("TIMESTAMP '{}'", timestamp(&text))
                }
                _ => format!("{type_name} '{text}'"),
            }
        }
        Expr::Extract { field, expr, .. } => {
            // Spark keeps the field as written (sqlparser spells keywords).
            let field = match field {
                sqlparser::ast::DateTimeField::Custom(ident) => ident.value.clone(),
                other => written_extract_field(&other.to_string())
                    .unwrap_or_else(|| other.to_string().to_ascii_lowercase()),
            };
            format!("extract({field} FROM {})", spark_name(expr)?)
        }
        Expr::Interval(interval) => interval_name(interval)?,
        Expr::Lambda(lambda) => {
            // Spark names lambda parameters namedlambdavariable().
            let params: Vec<Ident> = lambda.params.iter().map(|p| p.name.clone()).collect();
            let mut body = lambda.body.as_ref().clone();
            let is_param = |ident: &Ident| {
                params
                    .iter()
                    .any(|p| p.value.eq_ignore_ascii_case(&ident.value))
            };
            let _ = sqlparser::ast::visit_expressions_mut(&mut body, |e| {
                let renamed = match &*e {
                    Expr::Identifier(ident) if is_param(ident) => {
                        Some("namedlambdavariable()".to_string())
                    }
                    // `x.a` of a struct parameter: `namedlambdavariable().a`.
                    Expr::CompoundIdentifier(parts) if parts.first().is_some_and(is_param) => {
                        let fields: Vec<&str> =
                            parts[1..].iter().map(|part| part.value.as_str()).collect();
                        Some(format!("namedlambdavariable().{}", fields.join(".")))
                    }
                    _ => None,
                };
                if let Some(renamed) = renamed {
                    *e = Expr::Identifier(Ident::new(renamed));
                }
                ControlFlow::<()>::Continue(())
            });
            let variables = vec!["namedlambdavariable()"; params.len()].join(", ");
            format!("lambdafunction({}, {variables})", spark_name(&body)?)
        }
        Expr::IsNotDistinctFrom(left, right) => {
            format!("({} <=> {})", spark_name(left)?, spark_name(right)?)
        }
        Expr::IsDistinctFrom(left, right) => {
            format!("(NOT ({} <=> {}))", spark_name(left)?, spark_name(right)?)
        }
        Expr::BinaryOp { left, op, right } => {
            let (l, r) = (spark_name(left)?, spark_name(right)?);
            if let Some(name) = datetime_interval_name(left, op, right, &l, &r) {
                return Some(name);
            }
            match op {
                // Spark's MultiplyDTInterval/YMInterval put the interval first.
                BinaryOperator::Multiply
                    if matches!(right.as_ref(), Expr::Interval(_))
                        && !matches!(left.as_ref(), Expr::Interval(_)) =>
                {
                    format!("({r} * {l})")
                }
                BinaryOperator::NotEq => format!("(NOT ({l} = {r}))"),
                BinaryOperator::StringConcat => format!("concat({l}, {r})"),
                _ => format!("({l} {} {r})", binary_operator(op)?),
            }
        }
        Expr::UnaryOp { op, expr } => match (op, expr.as_ref()) {
            (UnaryOperator::Minus, Expr::Value(value)) => {
                let text = literal(&value.value)?;
                // Integer/decimal zero has no sign; DOUBLE -0.0 keeps it.
                let exact = matches!(&value.value, Value::Number(n, _)
                    if !n.to_ascii_lowercase().contains(['d', 'f', 'e']));
                if exact && text.parse::<f64>().is_ok_and(|v| v == 0.0) {
                    text
                } else {
                    format!("-{text}")
                }
            }
            (UnaryOperator::Minus, inner) => format!("(- {})", spark_name(inner)?),
            (UnaryOperator::Plus, inner) => format!("(+ {})", spark_name(inner)?),
            (UnaryOperator::Not, inner) => format!("(NOT {})", spark_name(inner)?),
            (UnaryOperator::BitwiseNot, inner) => format!("~{}", spark_name(inner)?),
            _ => return None,
        },
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => format!(
            "overlay({}, {}, {}, {})",
            spark_name(expr)?,
            spark_name(overlay_what)?,
            spark_name(overlay_from)?,
            match overlay_for {
                Some(length) => spark_name(length)?,
                None => "-1".into(),
            }
        ),
        Expr::IsNull(inner) => format!("({} IS NULL)", spark_name(inner)?),
        Expr::IsNotNull(inner) => format!("({} IS NOT NULL)", spark_name(inner)?),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let inner = format!("({} IN ({}))", spark_name(expr)?, names(list)?);
            negate(inner, *negated)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let inner = format!(
                "between({}, {}, {})",
                spark_name(expr)?,
                spark_name(low)?,
                spark_name(high)?
            );
            negate(inner, *negated)
        }
        Expr::Like { .. } | Expr::ILike { .. } if crate::like::quantified(expr).is_some() => {
            let found = crate::like::quantified(expr)?;
            let target = spark_name(found.expr)?;
            let literal = |pattern: &&Expr| {
                matches!(
                    pattern,
                    Expr::Value(v) if matches!(
                        v.value,
                        Value::SingleQuotedString(_) | Value::DoubleQuotedString(_)
                    )
                )
            };
            if found.patterns.iter().all(literal) {
                // Spark's `LikeAny`/`LikeAll` (over `lower(x)` for ILIKE).
                let target = if found.ilike {
                    format!("lower({target})")
                } else {
                    target
                };
                let not = if found.negated { "not" } else { "" };
                let quantifier = if found.all { "all" } else { "any" };
                format!("{not}like{quantifier}({target})")
            } else {
                // Spark's OR/AND chain of single LIKEs.
                let mut chain: Option<String> = None;
                for pattern in &found.patterns {
                    let pattern = spark_name(pattern)?;
                    let like = if found.ilike {
                        format!("ilike({target}, {pattern})")
                    } else {
                        format!("{target} LIKE {pattern}")
                    };
                    let like = negate(like, found.negated);
                    let op = if found.all { "AND" } else { "OR" };
                    chain = Some(match chain {
                        Some(left) => format!("({left} {op} {like})"),
                        None => like,
                    });
                }
                chain?
            }
        }
        Expr::Like {
            negated,
            expr,
            pattern,
            escape_char,
            any: false,
        } => {
            let mut inner = format!("{} LIKE {}", spark_name(expr)?, spark_name(pattern)?);
            // Spark names a non-default escape: `a LIKE p ESCAPE '/'`.
            if let Some(escape) = escape_char {
                let escape = spark_name(escape)?;
                if escape != "\\" {
                    inner.push_str(&format!(" ESCAPE '{escape}'"));
                }
            }
            negate(inner, *negated)
        }
        Expr::ILike {
            negated,
            expr,
            pattern,
            any: false,
            ..
        } => negate(
            format!("ilike({}, {})", spark_name(expr)?, spark_name(pattern)?),
            *negated,
        ),
        Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } => negate(
            format!("RLIKE({}, {})", spark_name(expr)?, spark_name(pattern)?),
            *negated,
        ),
        // Spark names a cast to a complex type after its input.
        Expr::Cast {
            expr,
            data_type:
                sqlparser::ast::DataType::Array(_)
                | sqlparser::ast::DataType::Map(..)
                | sqlparser::ast::DataType::Struct(..),
            format: None,
            ..
        } => spark_name(expr)?,
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => format!(
            "CAST({} AS {})",
            spark_name(expr)?,
            spark_cast_type_name(data_type)
        ),
        Expr::Cast {
            kind: CastKind::TryCast | CastKind::SafeCast,
            expr,
            data_type,
            format: None,
        } => format!(
            "TRY_CAST({} AS {})",
            spark_name(expr)?,
            spark_cast_type_name(data_type)
        ),
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut text = String::from("CASE");
            for when in conditions {
                let condition = match operand {
                    Some(operand) => {
                        format!(
                            "({} = {})",
                            spark_name(operand)?,
                            spark_name(&when.condition)?
                        )
                    }
                    None => spark_name(&when.condition)?,
                };
                text.push_str(&format!(
                    " WHEN {condition} THEN {}",
                    spark_name(&when.result)?
                ));
            }
            if let Some(otherwise) = else_result {
                text.push_str(&format!(" ELSE {}", spark_name(otherwise)?));
            }
            text.push_str(" END");
            text
        }
        Expr::Function(function) => {
            // The dialect parses `a DIV b` as a call to a quoted `div`.
            let name = function
                .name
                .to_string()
                .to_ascii_lowercase()
                .replace('`', "");
            // `exists(array, lambda)`, as `exists_lambda_rewrite` spells it.
            let name = if name == "array_any_match" {
                "exists".to_string()
            } else {
                name
            };
            // `-x`/`+x` rewritten by `spark_dialect::rewrite_unary_minus`.
            if let ("spark_negate" | "spark_positive", FunctionArguments::List(list)) =
                (name.as_str(), &function.args)
            {
                if let [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] = list.args.as_slice() {
                    let sign = if name == "spark_negate" { '-' } else { '+' };
                    return Some(format!("({sign} {})", spark_name(e)?));
                }
            }
            let (distinct, args) = match &function.args {
                FunctionArguments::None => (false, Vec::new()),
                FunctionArguments::List(list) => {
                    if !list.clauses.is_empty() {
                        return None;
                    }
                    let mut args = Vec::with_capacity(list.args.len());
                    for arg in &list.args {
                        args.push(match arg {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => spark_name(e)?,
                            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if name == "count" => {
                                "1".to_string()
                            }
                            FunctionArg::Named {
                                name: arg_name,
                                arg: FunctionArgExpr::Expr(e),
                                ..
                            } => format!("{} => {}", arg_name.value, spark_name(e)?),
                            _ => return None,
                        });
                    }
                    // Connect marks `k => v` for Python UDFs as a literal
                    // before the value (see engine-connect python_udf).
                    let mut merged: Vec<String> = Vec::with_capacity(args.len());
                    let mut pending: Option<String> = None;
                    for arg in args {
                        match arg.strip_prefix("\u{1}spark_rust_kwarg:") {
                            Some(key) => pending = Some(key.to_string()),
                            None => merged.push(match pending.take() {
                                Some(key) => format!("{key} => {arg}"),
                                None => arg,
                            }),
                        }
                    }
                    let args = merged;
                    (
                        matches!(
                            list.duplicate_treatment,
                            Some(sqlparser::ast::DuplicateTreatment::Distinct)
                        ),
                        args,
                    )
                }
                FunctionArguments::Subquery(_) => return None,
            };
            let listagg = matches!(name.as_str(), "listagg" | "string_agg");
            let within_group = match function.within_group.as_slice() {
                [] => String::new(),
                keys if listagg => format!(" WITHIN GROUP (ORDER BY {})", sort_keys(keys)?),
                // percentile_cont/disc show the key and only a DESC direction.
                [key] if matches!(name.as_str(), "percentile_cont" | "percentile_disc") => {
                    let descending =
                        matches!(key.options.sort, Some(sqlparser::ast::OrderBySort::Desc));
                    format!(
                        " WITHIN GROUP (ORDER BY {}{})",
                        spark_name(&key.expr)?,
                        if descending { " DESC" } else { "" }
                    )
                }
                _ => return None,
            };
            // Spark fills in the default (NULL) delimiter.
            let mut args = args;
            if listagg && args.len() == 1 {
                args.push("NULL".into());
            }
            let filter = match &function.filter {
                Some(condition) => format!(" FILTER (WHERE {})", spark_name(condition)?),
                None => String::new(),
            };
            // Spark's assert_true(c) is assert_true(c, "'<c>' is not true!").
            let args = match args.as_slice() {
                [condition] if name == "assert_true" => {
                    vec![condition.clone(), format!("'{condition}' is not true!")]
                }
                _ => args,
            };
            // `double(x)`, `int(x)`…: casts Spark names by their input.
            const CAST_ALIASES: &[&str] = &[
                "boolean",
                "tinyint",
                "smallint",
                "int",
                "bigint",
                "float",
                "double",
                "decimal",
                "date",
                "timestamp",
                "binary",
                "string",
            ];
            if CAST_ALIASES.contains(&name.as_str())
                && args.len() == 1
                && function.over.is_none()
                && function.filter.is_none()
                && !distinct
            {
                return args.into_iter().next();
            }
            // lag/lead: Spark fills in the defaults and names the offset frame.
            if let ("lag" | "lead", Some(WindowType::WindowSpec(spec))) =
                (name.as_str(), &function.over)
            {
                if spec.window_frame.is_some()
                    || !filter.is_empty()
                    || !(1..=4).contains(&args.len())
                {
                    return None;
                }
                let offset = args.get(1).map_or("1", String::as_str);
                let step: i64 = offset.parse().ok()?;
                let step = if name == "lag" { -step } else { step };
                // Spark's offset frame is `-1 FOLLOWING`, not `1 PRECEDING`.
                let bound = WindowFrameBound::Following(Some(Box::new(Expr::value(
                    Value::Number(step.to_string(), false),
                ))));
                let mut spec = spec.clone();
                spec.window_frame = Some(sqlparser::ast::WindowFrame {
                    units: WindowFrameUnits::Rows,
                    start_bound: bound.clone(),
                    end_bound: Some(bound),
                });
                let default = args.get(2).map_or("NULL", String::as_str);
                return Some(format!(
                    "{name}({}, {offset}, {default}) OVER ({})",
                    args[0],
                    window_spec(&name, &spec)?
                ));
            }
            if name == "nth_value" {
                let Some(WindowType::WindowSpec(spec)) = &function.over else {
                    return None;
                };
                if !(2..=3).contains(&args.len()) || !filter.is_empty() {
                    return None;
                }
                // nth_value(x, n, ignoreNulls): the flag shows as `ignore nulls`.
                let mut args = args;
                let flag = (args.len() == 3).then(|| args.pop()).flatten();
                let ignore = match (flag.as_deref(), function.null_treatment) {
                    (Some("true"), _)
                    | (None, Some(sqlparser::ast::NullTreatment::IgnoreNulls)) => " ignore nulls",
                    (Some("false"), _) | (None, _) => "",
                    _ => return None,
                };
                return Some(format!(
                    "nth_value({}){ignore} OVER ({})",
                    args.join(", "),
                    window_spec(&name, spec)?
                ));
            }
            let call = function_call(&name, args, distinct)? + &within_group + &filter;
            match &function.over {
                None => call,
                Some(WindowType::WindowSpec(spec)) => {
                    format!("{call} OVER ({})", window_spec(&name, spec)?)
                }
                Some(WindowType::NamedWindow(_)) => return None,
            }
        }
        Expr::Position { expr, r#in } => format!("locate({}, {}, 1)", spark_name(expr)?, spark_name(r#in)?),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            shorthand,
            ..
        } => {
            let mut args = vec![spark_name(expr)?];
            if let Some(from) = substring_from {
                args.push(spark_name(from)?);
            }
            match substring_for {
                Some(length) => args.push(spark_name(length)?),
                None if substring_from.is_some() => args.push("2147483647".into()),
                None => {}
            }
            let name = if *shorthand { "substr" } else { "substring" };
            format!("{name}({})", args.join(", "))
        }
        Expr::Trim {
            trim_where: None,
            trim_what: None,
            expr,
            trim_characters: None,
        } => format!("trim({})", spark_name(expr)?),
        Expr::Struct { values, fields } if fields.is_empty() => {
            format!("struct({})", names(values)?)
        }
        Expr::Named { expr, name } => format!("{} AS {}", spark_name(expr)?, name.value),
        Expr::CompoundFieldAccess { root, access_chain } => {
            let mut text = spark_name(root)?;
            for access in access_chain {
                match access {
                    sqlparser::ast::AccessExpr::Subscript(sqlparser::ast::Subscript::Index {
                        index,
                    }) => text.push_str(&format!("[{}]", spark_name(index)?)),
                    // A struct field of a function result (`struct(1, 2).col1`)
                    // or of an element (`n[0].y`).
                    sqlparser::ast::AccessExpr::Dot(Expr::Identifier(field))
                        if matches!(root.as_ref(), Expr::Function(_) | Expr::Struct { .. })
                            || text.ends_with(']')
                            // `q.a['b']`: a field path mixed with subscripts.
                            || access_chain.iter().any(|a| matches!(a, sqlparser::ast::AccessExpr::Subscript(_))) =>
                    {
                        text.push('.');
                        text.push_str(&field.value);
                    }
                    _ => return None,
                }
            }
            text
        }
        _ => return None,
    })
}

/// `INTERVAL '05' MINUTE`: Spark pads single hour/minute/second values.
fn interval_name(interval: &sqlparser::ast::Interval) -> Option<String> {
    let unit = |field: &sqlparser::ast::DateTimeField| {
        let text = field.to_string().to_ascii_uppercase();
        text.strip_suffix('S').map(str::to_owned).unwrap_or(text)
    };
    let leading = unit(interval.leading_field.as_ref()?);
    let literal = |e: &Expr| match e {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
            Value::Number(number, _) => Some(number.clone()),
            _ => None,
        },
        _ => None,
    };
    let mut value = match interval.value.as_ref() {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => format!("-{}", literal(expr)?),
        other => literal(other)?,
    };
    match &interval.last_field {
        Some(last) if leading != "YEAR" => {
            // Day-time ranges print every field after the days as two digits.
            let mut text = String::new();
            for (index, part) in value.split([' ', ':']).enumerate() {
                if index > 0 {
                    text.push(if index == 1 && leading == "DAY" {
                        ' '
                    } else {
                        ':'
                    });
                }
                let (whole, fraction) = part.split_once('.').unwrap_or((part, ""));
                if index == 0 && leading == "DAY" {
                    text.push_str(whole);
                } else {
                    text.push_str(&format!("{whole:0>2}"));
                }
                if !fraction.is_empty() {
                    text.push('.');
                    text.push_str(fraction);
                }
            }
            Some(format!("INTERVAL '{text}' {leading} TO {}", unit(last)))
        }
        Some(last) => Some(format!("INTERVAL '{value}' {leading} TO {}", unit(last))),
        None => {
            if matches!(leading.as_str(), "HOUR" | "MINUTE" | "SECOND") {
                let (sign, digits) = match value.strip_prefix('-') {
                    Some(digits) => ("-", digits),
                    None => ("", value.as_str()),
                };
                let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
                let whole = format!("{sign}{whole:0>2}");
                value = if fraction.is_empty() {
                    whole
                } else {
                    format!("{whole}.{fraction}")
                };
            }
            Some(format!("INTERVAL '{value}' {leading}"))
        }
    }
}

/// Spark's names for DATE/TIMESTAMP literal +/- interval literal: a day
/// interval on a date is `date_add`, other combinations drop parentheses.
fn datetime_interval_name(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    l: &str,
    r: &str,
) -> Option<String> {
    let typed = |e: &Expr| match e {
        Expr::TypedString(t) => Some(t.data_type.to_string().to_ascii_uppercase()),
        _ => None,
    };
    let symbol = match op {
        BinaryOperator::Plus => "+",
        BinaryOperator::Minus => "-",
        _ => return None,
    };
    // `DATE '..' + 1`: Spark's `date_add` / `date_sub` (`1 + DATE '..'` too).
    let integer = |e: &Expr| matches!(e, Expr::Value(v) if matches!(&v.value, Value::Number(n, _) if n.parse::<i64>().is_ok()));
    match (typed(left).as_deref(), typed(right).as_deref()) {
        (Some("DATE"), _) if integer(right) => {
            let function = if symbol == "+" {
                "date_add"
            } else {
                "date_sub"
            };
            return Some(format!("{function}({l}, {r})"));
        }
        (_, Some("DATE")) if symbol == "+" && integer(left) => {
            return Some(format!("date_add({r}, {l})"));
        }
        _ => {}
    }
    let (datetime, interval, d, i) = match (left, right) {
        (_, Expr::Interval(i)) if typed(left).is_some() => (typed(left)?, i, l, r),
        (Expr::Interval(i), _) if symbol == "+" && typed(right).is_some() => {
            (typed(right)?, i, r, l)
        }
        _ => return None,
    };
    let day_only = interval.last_field.is_none()
        && interval
            .leading_field
            .as_ref()
            .is_some_and(|f| f.to_string().to_ascii_uppercase().starts_with("DAY"));
    if datetime == "DATE" && day_only {
        let days = format!("extractansiintervaldays({i})");
        return Some(if symbol == "+" {
            format!("date_add({d}, {days})")
        } else {
            format!("date_add({d}, (- {days}))")
        });
    }
    (std::ptr::eq(d, l)).then(|| format!("{d} {symbol} {i}"))
}

/// A select item's name: a top-level cast column is named after the column
/// (nested, it keeps its CAST).
fn top_level_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Nested(inner) => top_level_name(inner),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon | CastKind::TryCast | CastKind::SafeCast,
            expr: inner,
            format: None,
            ..
        } if matches!(
            inner.as_ref(),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
        ) =>
        {
            spark_name(inner)
        }
        _ => spark_name(expr),
    }
}

/// Java's `Double.toString` for ordinary magnitudes (`1.0`, `0.5`, `1.0E10`).
fn java_double(value: f64) -> String {
    java_number(value)
}

/// Java's `Double.toString`/`Float.toString` text (shortest digits of `T`).
fn java_number<T: Copy + Into<f64> + std::fmt::Debug + std::fmt::UpperExp>(value: T) -> String {
    let magnitude = value.into().abs();
    if magnitude != 0.0 && !(1e-3..1e7).contains(&magnitude) {
        let text = format!("{value:E}");
        let (mantissa, exponent) = text.split_once('E').unwrap_or((&text, "0"));
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{mantissa}.0")
        };
        return format!("{mantissa}E{exponent}");
    }
    format!("{value:?}")
}

fn negate(inner: String, negated: bool) -> String {
    if negated {
        format!("(NOT {inner})")
    } else {
        inner
    }
}

fn names(list: &[Expr]) -> Option<String> {
    Some(
        list.iter()
            .map(spark_name)
            .collect::<Option<Vec<_>>>()?
            .join(", "),
    )
}

fn literal(value: &Value) -> Option<String> {
    Some(match value {
        Value::Number(number, _) => {
            // Integral suffixes print as the plain number: 1L -> 1.
            let trimmed = number.trim_end_matches(['L', 'l', 'S', 's', 'Y', 'y']);
            trimmed.to_string()
        }
        Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => text.clone(),
        Value::Boolean(value) => value.to_string(),
        Value::Null => "NULL".into(),
        Value::HexStringLiteral(hex) => format!("X'{}'", hex.to_ascii_uppercase()),
        _ => return None,
    })
}

fn binary_operator(op: &BinaryOperator) -> Option<&'static str> {
    Some(match op {
        BinaryOperator::Plus => "+",
        BinaryOperator::Minus => "-",
        BinaryOperator::Multiply => "*",
        BinaryOperator::Divide => "/",
        BinaryOperator::Modulo => "%",
        BinaryOperator::Gt => ">",
        BinaryOperator::Lt => "<",
        BinaryOperator::GtEq => ">=",
        BinaryOperator::LtEq => "<=",
        BinaryOperator::Eq => "=",
        BinaryOperator::Spaceship => "<=>",
        BinaryOperator::And => "AND",
        BinaryOperator::Or => "OR",
        BinaryOperator::BitwiseAnd => "&",
        BinaryOperator::BitwiseOr => "|",
        BinaryOperator::BitwiseXor => "^",
        BinaryOperator::MyIntegerDivide => "div",
        _ => return None,
    })
}

/// Sketch functions: required argument count and the defaults Spark shows
/// for the optional ones.
fn sketch_defaults(name: &str) -> Option<(usize, &'static [&'static str])> {
    let base = name
        .strip_suffix("_double")
        .or_else(|| name.strip_suffix("_integer"))
        .unwrap_or(name);
    Some(match base {
        "hll_sketch_agg" | "theta_sketch_agg" | "theta_union_agg" => (1, &["12"]),
        "hll_union_agg" => (1, &["false"]),
        "hll_union" => (2, &["false"]),
        "theta_union" => (2, &["12"]),
        "tuple_sketch_agg" => (2, &["12", "sum"]),
        "tuple_union_agg" => (1, &["12", "sum"]),
        "tuple_intersection_agg" | "tuple_sketch_summary" => (1, &["sum"]),
        "tuple_union" | "tuple_union_theta" => (2, &["12", "sum"]),
        "tuple_intersection" | "tuple_intersection_theta" => (2, &["sum"]),
        "approx_top_k_accumulate" => (1, &["10000"]),
        "approx_top_k" => (1, &["5", "10000"]),
        "approx_top_k_estimate" => (1, &["5"]),
        "approx_top_k_combine" => (1, &["-1"]),
        _ => return None,
    })
}

/// `name(args)` with Spark's display name and filled-in defaults.
fn function_call(name: &str, mut args: Vec<String>, distinct: bool) -> Option<String> {
    if let Some((required, defaults)) = sketch_defaults(name) {
        for index in args.len().max(required)..required + defaults.len() {
            args.push(defaults[index - required].into());
        }
    }
    match (name, args.len()) {
        ("percentile_approx" | "approx_percentile", 2) => args.push("10000".into()),
        ("regexp_replace", 3) => args.push("1".into()),
        ("split", 2) => args.push("-1".into()),
        ("sort_array", 1) => args.push("true".into()),
        ("round" | "bround", 1) => args.push("0".into()),
        ("percentile", 2) => args.push("1".into()),
        ("array_sort", 1) => args.push(
            "lambdafunction((IF(((namedlambdavariable() IS NULL) AND (namedlambdavariable() IS NULL)), 0, (IF((namedlambdavariable() IS NULL), 1, (IF((namedlambdavariable() IS NULL), -1, (IF((namedlambdavariable() < namedlambdavariable()), -1, (IF((namedlambdavariable() > namedlambdavariable()), 1, 0)))))))))), namedlambdavariable(), namedlambdavariable())".into(),
        ),
        ("aggregate" | "reduce", 3) => {
            args.push("lambdafunction(namedlambdavariable(), namedlambdavariable())".into())
        }
        ("time_bucket", 2) => args.push("TIMESTAMP '1970-01-01 00:00:00'".into()),
        ("make_interval" | "try_make_interval", 0..=6) => {
            while args.len() < 6 {
                args.push("0".into());
            }
            args.push("0.000000".into());
        }
        ("make_dt_interval", 0..=3) => {
            while args.len() < 3 {
                args.push("0".into());
            }
            args.push("0.000000".into());
        }
        ("make_ym_interval", 0..=1) => {
            while args.len() < 2 {
                args.push("0".into());
            }
        }
        ("months_between", 2) => args.push("true".into()),
        ("unix_timestamp" | "to_unix_timestamp" | "from_unixtime", 1) => {
            args.push("yyyy-MM-dd HH:mm:ss".into())
        }
        ("convert_timezone", 2) => args.insert(0, "current_timezone()".into()),
        // Spark leaves the relative SD out of the name.
        ("approx_count_distinct", 2) => args.truncate(1),
        ("div", 2) => return Some(format!("({} div {})", args[0], args[1])),
        ("isnull", 1) => return Some(format!("({} IS NULL)", args[0])),
        ("isnotnull", 1) => return Some(format!("({} IS NOT NULL)", args[0])),
        // A MAP schema: Spark's `JsonToStructs` over a map is named `entries`.
        ("from_json", 2 | 3) if args[1].trim().to_ascii_lowercase().starts_with("map<") => {
            return Some("entries".into());
        }
        // Spark leaves the schema (and options) out of the name.
        ("from_json" | "from_csv" | "from_xml", 2 | 3) => args.truncate(1),
        // ... and the options of these.
        ("to_json" | "to_csv" | "to_xml" | "schema_of_json" | "schema_of_csv" | "schema_of_xml", 2) => {
            args.truncate(1)
        }
        // Spark names calls with their default arguments filled in.
        ("locate" | "position", 2) => args.push("1".into()),
        ("substr" | "substring", 2) => args.push("2147483647".into()),
        ("regexp_instr", 2) => args.push("0".into()),
        ("st_geomfromwkb", 1) => args.push("0".into()),
        ("st_asbinary", 1) => args.push("NDR".into()),
        ("str_to_map", 1) => args.extend([",".into(), ":".into()]),
        ("str_to_map", 2) => args.push(":".into()),
        ("sentences", 1) => args.extend([String::new(), String::new()]),
        ("sentences", 2) => args.push(String::new()),
        ("mask", 1..=4) => {
            let defaults = ["X", "x", "n", "NULL"];
            let given = args.len() - 1;
            args.extend(defaults[given..].iter().map(|d| d.to_string()));
        }
        ("like", 2) => return Some(format!("{} LIKE {}", args[0], args[1])),
        ("lpad" | "rpad", 2) => args.push(" ".into()),
        // Spark leaves the ignoreNulls flag out of the name.
        ("first" | "last" | "first_value" | "last_value" | "any_value", 2) => args.truncate(1),
        // trim(chars, str): Spark shows the TRIM(... FROM ...) syntax.
        ("trim" | "ltrim" | "rtrim", 2) => {
            let side = match name {
                "trim" => "BOTH",
                "ltrim" => "LEADING",
                _ => "TRAILING",
            };
            return Some(format!("TRIM({side} {} FROM {})", args[0], args[1]));
        }
        ("positive", 1) => return Some(format!("(+ {})", args[0])),
        // `~x` rewritten as a call: Spark's `~x` (BitwiseNot).
        ("~", 1) => return Some(format!("~{}", args[0])),
        // log(x) is the natural log: Spark shows it as LOG(E(), x).
        ("log", 1) => return Some(format!("LOG(E(), {})", args[0])),
        // mode(x, deterministic): Spark's name for the ordered-set form.
        ("mode", 2) if args[1].eq_ignore_ascii_case("true") => {
            return Some(format!("mode() WITHIN GROUP (ORDER BY {} DESC)", args[0]));
        }
        ("mode", 2) => args.truncate(1),
        // Spark drops the zone of the field form from the name.
        ("try_make_timestamp", 7) => args.truncate(6),
        // The (date, time) form of make_timestamp_ltz is make_timestamp.
        ("make_timestamp_ltz", 2 | 3) if args[1].starts_with("TIME '") => {
            return Some(format!("make_timestamp({})", args.join(", ")));
        }
        _ => {}
    }
    let display = match name {
        "sqrt" => "SQRT",
        "datediff" | "date_diff" if args.len() == 3 => "timestampdiff",
        "dateadd" | "date_add" if args.len() == 3 => "timestampadd",
        "floor" if args.len() == 1 => "FLOOR",
        "ceil" if args.len() == 1 => "CEIL",
        // Spark's math expressions are named in upper case when called by
        // their canonical name (aliases such as `ln`, `sign`, `pow` keep
        // the called name).
        "acos" | "asin" | "atan" | "cbrt" | "cos" | "cosh" | "acosh" | "exp" | "expm1"
        | "log10" | "log1p" | "log2" | "signum" | "sin" | "sinh" | "tan" | "cot" | "tanh"
        | "degrees" | "radians" | "asinh" | "atanh" | "sec" | "csc" | "e" | "pi" | "atan2"
        | "hypot" | "power" => {
            return Some(format!(
                "{}({})",
                name.to_ascii_uppercase(),
                args.join(", ")
            ));
        }
        "log" if args.len() == 2 => "LOG",
        "rank" => "RANK",
        "spark_partition_id" => "SPARK_PARTITION_ID",
        "dense_rank" => "DENSE_RANK",
        "percent_rank" => "PERCENT_RANK",
        "rlike" | "regexp" | "regexp_like" => {
            return (args.len() == 2)
                .then(|| format!("{}({}, {})", name.to_ascii_uppercase(), args[0], args[1]));
        }
        "if" | "iff" => return (args.len() == 3).then(|| format!("(IF({}))", args.join(", "))),
        // Spark folds these to other expressions with names of their own.
        // uuid(seed) is named uuid() by Spark.
        "uuid" => return Some("uuid()".into()),
        "rand" | "randn" | "random" if args.is_empty() => return None,
        "random" => "rand",
        // `current_database()` is Spark's `CurrentDatabase`, named current_schema().
        "current_database" => "current_schema",
        "array_agg" => "collect_list",
        "lag" | "lead" | "nth_value" => return None,
        other => other,
    };
    let distinct = if distinct { "DISTINCT " } else { "" };
    Some(format!("{display}({distinct}{})", args.join(", ")))
}

const RANKING: &[&str] = &[
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
];

/// `x ASC NULLS FIRST, y DESC NULLS LAST`, Spark's sort-order text.
fn sort_keys(order_by: &[sqlparser::ast::OrderByExpr]) -> Option<String> {
    let mut keys = Vec::with_capacity(order_by.len());
    for key in order_by {
        let ascending = match key.options.sort {
            None | Some(sqlparser::ast::OrderBySort::Asc) => true,
            Some(sqlparser::ast::OrderBySort::Desc) => false,
            Some(_) => return None,
        };
        let nulls_first = key.options.nulls_first.unwrap_or(ascending);
        keys.push(format!(
            "{} {} NULLS {}",
            spark_name(&key.expr)?,
            if ascending { "ASC" } else { "DESC" },
            if nulls_first { "FIRST" } else { "LAST" }
        ));
    }
    Some(keys.join(", "))
}

fn window_spec(function: &str, spec: &sqlparser::ast::WindowSpec) -> Option<String> {
    if spec.window_name.is_some() {
        return None;
    }
    let mut parts = Vec::new();
    if !spec.partition_by.is_empty() {
        parts.push(format!("PARTITION BY {}", names(&spec.partition_by)?));
    }
    if !spec.order_by.is_empty() {
        parts.push(format!("ORDER BY {}", sort_keys(&spec.order_by)?));
    }
    parts.push(match &spec.window_frame {
        Some(frame) => {
            let units = match frame.units {
                WindowFrameUnits::Rows => "ROWS",
                WindowFrameUnits::Range => "RANGE",
                WindowFrameUnits::Groups => return None,
            };
            let end = frame
                .end_bound
                .as_ref()
                .unwrap_or(&WindowFrameBound::CurrentRow);
            format!(
                "{units} BETWEEN {} AND {}",
                frame_bound(&frame.start_bound)?,
                frame_bound(end)?
            )
        }
        None if spec.order_by.is_empty() => {
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING".into()
        }
        // cume_dist is a RANGE frame in Spark.
        None if function == "cume_dist" => {
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into()
        }
        None if RANKING.contains(&function) || function == "counter_diff" => {
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into()
        }
        None => "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into(),
    });
    Some(parts.join(" "))
}

fn frame_bound(bound: &WindowFrameBound) -> Option<String> {
    Some(match bound {
        WindowFrameBound::CurrentRow => "CURRENT ROW".into(),
        WindowFrameBound::Preceding(None) => "UNBOUNDED PRECEDING".into(),
        WindowFrameBound::Following(None) => "UNBOUNDED FOLLOWING".into(),
        WindowFrameBound::Preceding(Some(value)) => format!("{} PRECEDING", spark_name(value)?),
        WindowFrameBound::Following(Some(value)) => format!("{} FOLLOWING", spark_name(value)?),
    })
}

/// A cast target as Spark names it in column names (`INTEGER` → `INT`,
/// bare `DECIMAL` → `DECIMAL(10,0)`).
fn spark_cast_type_name(data_type: &sqlparser::ast::DataType) -> String {
    use sqlparser::ast::{DataType, ExactNumberInfo};
    if let Some(name) = crate::spark_collation::collated_cast(data_type) {
        let shown = crate::spark_collation::canonical(&name).map_or(name, str::to_owned);
        return format!("STRING COLLATE {shown}");
    }
    match data_type {
        DataType::Int(_) | DataType::Integer(_) => "INT".into(),
        DataType::Decimal(info) | DataType::Numeric(info) | DataType::Dec(info) => match info {
            ExactNumberInfo::None => "DECIMAL(10,0)".into(),
            ExactNumberInfo::Precision(precision) => format!("DECIMAL({precision},0)"),
            ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                format!("DECIMAL({precision},{scale})")
            }
        },
        other => other.to_string().to_ascii_uppercase(),
    }
}

/// [`tag_cast_only_differences`] for DataFrame expressions: window
/// functions (planned by their internal name) that differ only in cast
/// types get their casts wrapped in `spark_cast_tag`.
pub(crate) fn tag_cast_only_window_clashes(
    expressions: Vec<datafusion::logical_expr::Expr>,
) -> datafusion::common::Result<Vec<datafusion::logical_expr::Expr>> {
    use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::Expr as E;
    let mut names: std::collections::HashMap<String, std::collections::HashSet<String>> =
        std::collections::HashMap::new();
    for expression in &expressions {
        expression.apply(|e| {
            if let E::WindowFunction(_) = e {
                names
                    .entry(e.schema_name().to_string())
                    .or_default()
                    .insert(format!("{e}"));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    let clashing: std::collections::HashSet<String> = names
        .into_iter()
        .filter(|(_, texts)| texts.len() > 1)
        .map(|(name, _)| name)
        .collect();
    if clashing.is_empty() {
        return Ok(expressions);
    }
    let tag = std::sync::Arc::new(datafusion::logical_expr::ScalarUDF::new_from_impl(
        CastTag::new(),
    ));
    expressions
        .into_iter()
        .map(|expression| {
            expression
                .transform_down(|e| {
                    if !matches!(&e, E::WindowFunction(_))
                        || !clashing.contains(&e.schema_name().to_string())
                    {
                        return Ok(Transformed::no(e));
                    }
                    let tagged = e
                        .transform_up(|inner| match inner {
                            E::Cast(cast) => {
                                let type_name = cast.field.data_type().to_string();
                                Ok(Transformed::yes(tag.call(vec![
                                    E::Cast(cast),
                                    datafusion::prelude::lit(type_name),
                                ])))
                            }
                            other => Ok(Transformed::no(other)),
                        })?
                        .data;
                    Ok(Transformed::new(tagged, true, TreeNodeRecursion::Jump))
                })
                .map(|t| t.data)
        })
        .collect()
}
