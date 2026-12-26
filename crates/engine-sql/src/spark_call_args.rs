//! Spark call forms DataFusion rejects, rewritten on the AST:
//! - `rank(x)`, `dense_rank(x)`, `percent_rank(x)`: Spark accepts (and
//!   ignores) arguments, the order comes from the window;
//! - `first_value(x, ignoreNulls)`/`last_value(x, ignoreNulls)`: a constant
//!   boolean second argument becomes `IGNORE NULLS`;
//! - `decode(expr, search, result, ..., [default])`: a NULL-safe `CASE`
//!   (two-argument `decode(bin, charset)` keeps the charset function);
//! - `struct(a, 1)`: `named_struct` with Spark's field names (the column
//!   name for a column reference, otherwise `colN`);
//! - `inline`, `stack` and `json_tuple` in a SELECT list expand into
//!   columns through `unnest` (DataFusion unnests a struct into its fields);
//! - lateral column aliases in a SELECT without FROM (`SELECT 'a' AS s,
//!   s LIKE 'a'`) are replaced by the aliased expression;
//! - unaliased SELECT items with the same text (Spark allows duplicate
//!   column names, DataFusion does not) get distinct aliases;
//! - the `a RLIKE b`/`a REGEXP b` operators become `rlike(a, b)`;
//! - named arguments of generators (`explode(collection => ...)`,
//!   `inline(input => ...)`) become positional.

use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    CaseWhen, Expr, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    NullTreatment, ObjectName, Statement, Value, VisitMut, VisitorMut,
};
use sqlparser::ast::{Select, SelectItem};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

const RANKS: [&str; 3] = ["rank", "dense_rank", "percent_rank"];
const FIRST_LAST: [&str; 2] = ["first_value", "last_value"];
const GENERATORS: [&str; 6] = [
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
];

pub(crate) fn rewrite_call_args(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    // Queries, and the queries inside CTAS and INSERT ... SELECT.
    if !statements.iter().all(|statement| match statement {
        Statement::Query(_) | Statement::Insert(_) => true,
        Statement::CreateTable(create) => create.query.is_some(),
        _ => false,
    }) {
        return None;
    }
    let mut visitor = CallArgsRewriter { changed: false };
    let _ = statements.visit(&mut visitor);
    visitor.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

/// Only the subscript / field access rewrites of [`rewrite_call_args`], for
/// one expression (`F.expr("struct(i).i")`, `selectExpr("a[0]")`).
pub(crate) fn rewrite_expression_access(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    let mut changed = false;
    let _ = sqlparser::ast::visit_expressions_mut(&mut statements, |expression| {
        // `struct(i).i`: Spark's field names (the column's, else colN), which
        // the planner's struct literal (c0, c1, ...) lacks.
        if let Expr::CompoundFieldAccess { root, .. } = expression {
            let named = match root.as_ref() {
                Expr::Struct { values, fields } if fields.is_empty() => Some(
                    values
                        .iter()
                        .enumerate()
                        .flat_map(|(index, value)| {
                            let (name, value) = match value {
                                Expr::Identifier(ident) => (ident.value.clone(), value.clone()),
                                Expr::CompoundIdentifier(parts) => (
                                    parts.last().map(|part| part.value.clone()).unwrap_or_default(),
                                    value.clone(),
                                ),
                                Expr::Named { name, expr } => (name.value.clone(), expr.as_ref().clone()),
                                _ => (format!("col{}", index + 1), value.clone()),
                            };
                            [Expr::value(Value::SingleQuotedString(name)), value]
                        })
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            };
            if let Some(args) = named {
                **root = crate::spark_dialect::call("named_struct", args);
                changed = true;
            }
        }
        if let Some(access) = subscript_access(expression).or_else(|| function_field_access(expression)) {
            *expression = access;
            changed = true;
        }
        ControlFlow::<()>::Continue(())
    });
    changed.then(|| statements.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))
}

struct CallArgsRewriter {
    changed: bool,
}

impl VisitorMut for CallArgsRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut sqlparser::ast::Query) -> ControlFlow<Self::Break> {
        self.changed |= rewrite_lateral_views(query);
        self.changed |= minus_to_except(&mut query.body);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        self.changed |= alias_repeated_table_functions(select);
        self.changed |= outer_join_using(select);
        self.changed |= expand_named_generators(select);
        if select.from.is_empty() {
            self.changed |= substitute_lateral_aliases(select);
        }
        self.changed |= alias_duplicate_items(select);
        self.changed |= group_by_modifier(select);
        self.changed |= hive_grouping_id(select);
        for item in &mut select.projection {
            let expression = match item {
                SelectItem::UnnamedExpr(expression)
                | SelectItem::ExprWithAlias {
                    expr: expression, ..
                }
                | SelectItem::ExprWithAliases {
                    expr: expression, ..
                } => expression,
                _ => continue,
            };
            let Expr::Function(function) = expression else {
                continue;
            };
            let (source, unnests) = match function.name.to_string().to_ascii_lowercase().as_str() {
                name @ ("inline" | "inline_outer") => match &function.args {
                    FunctionArguments::List(list) => match list.args.as_slice() {
                        [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))] => {
                            if name == "inline_outer" {
                                (outer_rows(value), 2)
                            } else {
                                (value.clone(), 2)
                            }
                        }
                        _ => continue,
                    },
                    _ => continue,
                },
                "stack" => (expression.clone(), 2),
                "json_tuple" => (expression.clone(), 1),
                _ => continue,
            };
            let mut expanded = source;
            for _ in 0..unnests {
                expanded = crate::spark_dialect::call("unnest", vec![expanded]);
            }
            *expression = expanded;
            self.changed = true;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        // `NOT s`: a STRING operand is cast when it runs (see `spark_not_operand`).
        if let Expr::UnaryOp { op: sqlparser::ast::UnaryOperator::Not, expr: inner } = expression {
            let mut operand = inner.as_ref();
            while let Expr::Nested(nested) = operand {
                operand = nested;
            }
            if matches!(
                operand,
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) | Expr::Function(_) | Expr::Cast { .. }
            ) {
                let operand = std::mem::replace(inner.as_mut(), Expr::value(sqlparser::ast::Value::Null));
                **inner = crate::spark_dialect::call(crate::spark_not_operand::NAME, vec![operand]);
                self.changed = true;
            }
        }
        // `position(a IN b)` is Spark's `locate(a, b)` (the planner's strpos
        // skips Spark's casts of a non-string `b`).
        if let Expr::Position { expr, r#in } = expression {
            *expression = crate::spark_dialect::call("locate", vec![expr.as_ref().clone(), r#in.as_ref().clone()]);
            self.changed = true;
        }
        // uuid(seed): the seed only fixes Spark's generator; still a random UUID.
        if let Expr::Function(function) = expression {
            if function
                .name
                .to_string()
                .trim_matches('`')
                .eq_ignore_ascii_case("uuid")
            {
                if let FunctionArguments::List(list) = &mut function.args {
                    if list.args.len() == 1 {
                        list.args.clear();
                        self.changed = true;
                    }
                }
            }
        }
        // Spark's round(x) is round(x, 0): a DECIMAL drops its scale.
        if let Expr::Function(function) = expression {
            if function.name.to_string().eq_ignore_ascii_case("round") && function.over.is_none() {
                if let FunctionArguments::List(list) = &mut function.args {
                    if list.args.len() == 1 && list.clauses.is_empty() {
                        list.args
                            .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(
                                Value::Number("0".into(), false),
                            ))));
                        self.changed = true;
                    }
                }
            }
        }
        if let Some(access) = subscript_access(expression) {
            *expression = access;
            self.changed = true;
            return ControlFlow::Continue(());
        }
        if let Some(access) = function_field_access(expression) {
            *expression = access;
            self.changed = true;
            return ControlFlow::Continue(());
        }
        if let Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } = expression
        {
            let call = crate::spark_dialect::call(
                "rlike",
                vec![expr.as_ref().clone(), pattern.as_ref().clone()],
            );
            *expression = if *negated {
                Expr::UnaryOp {
                    op: sqlparser::ast::UnaryOperator::Not,
                    expr: Box::new(Expr::Nested(Box::new(call))),
                }
            } else {
                call
            };
            self.changed = true;
            return ControlFlow::Continue(());
        }
        // DataFusion plans `OVERLAY(... PLACING ...)` with its own STRING-only overlay.
        if let Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } = expression
        {
            let mut args = vec![
                expr.as_ref().clone(),
                overlay_what.as_ref().clone(),
                overlay_from.as_ref().clone(),
            ];
            args.extend(overlay_for.as_deref().cloned());
            *expression = crate::spark_dialect::call("overlay", args);
            self.changed = true;
            return ControlFlow::Continue(());
        }
        // A lambda body `(y, x)` is Spark's struct(y, x): fields named after the columns.
        if let Expr::Lambda(lambda) = expression {
            if let Expr::Tuple(values) = lambda.body.as_ref() {
                lambda.body = Box::new(named_struct(values));
                self.changed = true;
            }
        }
        if let Expr::Struct { values, fields } = expression {
            if fields.is_empty() {
                *expression = named_struct(values);
                self.changed = true;
            }
            return ControlFlow::Continue(());
        }
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let name = function.name.to_string().to_ascii_lowercase();
        let FunctionArguments::List(arguments) = &mut function.args else {
            return ControlFlow::Continue(());
        };
        // Spark's cast functions: `float(x)` is `CAST(x AS FLOAT)`, and so on.
        if matches!(
            name.as_str(),
            "boolean"
                | "tinyint"
                | "smallint"
                | "int"
                | "bigint"
                | "float"
                | "double"
                | "decimal"
                | "binary"
                | "string"
                | "date"
                | "timestamp"
                | "time"
        ) && arguments.args.len() == 1
        {
            if let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = &arguments.args[0] {
                if name == "time" {
                    // CAST AS TIME(6) is rejected by DataFusion here (the
                    // temporal-calls rewrite that converts it already ran);
                    // emit a marked spark_time_microsecond(CAST(x AS TIME),
                    // true) call so the disabled-TIME analyzer can distinguish
                    // this explicit cast from a TIME typed literal.
                    let cast = Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(value.clone()),
                        data_type: sqlparser::ast::DataType::Time(
                            None,
                            sqlparser::ast::TimezoneInfo::None,
                        ),
                        format: None,
                    };
                    let normalized = Expr::Function(sqlparser::ast::Function {
                        name: ObjectName::from(vec![Ident::new("spark_time_microsecond")]),
                        uses_odbc_syntax: false,
                        parameters: FunctionArguments::None,
                        args: FunctionArguments::List(FunctionArgumentList {
                            duplicate_treatment: None,
                            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(cast))],
                            clauses: vec![],
                        }),
                        filter: None,
                        null_treatment: None,
                        over: None,
                        within_group: Vec::new(),
                    });
                    *expression =
                        crate::spark_temporal_calls_rewrite::mark_explicit_time_cast(normalized);
                    self.changed = true;
                    return ControlFlow::Continue(());
                }
                let type_sql: &str = match name.as_str() {
                    "decimal" => "DECIMAL(10, 0)",
                    "timestamp" => "TIMESTAMP(6)",
                    _ => &name,
                };
                let data_type =
                    sqlparser::parser::Parser::new(&sqlparser::dialect::GenericDialect {})
                        .try_with_sql(type_sql)
                        .and_then(|mut parser| parser.parse_data_type());
                if let Ok(data_type) = data_type {
                    *expression = Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(value.clone()),
                        data_type,
                        format: None,
                    };
                    self.changed = true;
                    return ControlFlow::Continue(());
                }
            }
        }
        if name == "struct" && !arguments.args.is_empty() {
            let mut named = Vec::with_capacity(arguments.args.len() * 2);
            for (index, argument) in arguments.args.iter().enumerate() {
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) = argument else {
                    return ControlFlow::Continue(());
                };
                let field = match value {
                    Expr::Identifier(ident) => ident.value.clone(),
                    Expr::CompoundIdentifier(parts) => parts
                        .last()
                        .map(|ident| ident.value.clone())
                        .unwrap_or_default(),
                    _ => format!("col{}", index + 1),
                };
                named.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString(field).with_empty_span(),
                ))));
                named.push(argument.clone());
            }
            arguments.args = named;
            function.name = ObjectName::from(vec![Ident::new("named_struct")]);
            self.changed = true;
            return ControlFlow::Continue(());
        }
        if name == "decode" && arguments.args.len() >= 3 {
            let values = arguments
                .args
                .iter()
                .map(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) => Some(value.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>();
            let Some(mut values) = values else {
                return ControlFlow::Continue(());
            };
            let subject = values.remove(0);
            let else_result = (values.len() % 2 == 1).then(|| Box::new(values.pop().unwrap()));
            let conditions = values
                .chunks(2)
                .map(|pair| CaseWhen {
                    condition: Expr::IsNotDistinctFrom(
                        Box::new(subject.clone()),
                        Box::new(pair[0].clone()),
                    ),
                    result: pair[1].clone(),
                })
                .collect();
            *expression = Expr::Case {
                case_token: AttachedToken::empty(),
                end_token: AttachedToken::empty(),
                operand: None,
                conditions,
                else_result,
            };
            self.changed = true;
            return ControlFlow::Continue(());
        }
        // The aggregate `first(x) IGNORE NULLS` is `first(x, true)`;
        // DataFusion takes the modifier on window calls only.
        if matches!(
            name.as_str(),
            "first" | "last" | "any_value" | "first_value" | "last_value"
        ) && function.over.is_none()
            && arguments.args.len() == 1
        {
            if let Some(treatment) = function.null_treatment.take() {
                if matches!(treatment, NullTreatment::IgnoreNulls) {
                    arguments
                        .args
                        .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                            Value::Boolean(true).with_empty_span(),
                        ))));
                }
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        if RANKS.contains(&name.as_str()) && function.over.is_some() && !arguments.args.is_empty() {
            arguments.args.clear();
            self.changed = true;
        } else if let Some(flag) = match name.as_str() {
            _ if FIRST_LAST.contains(&name.as_str()) => Some(1),
            // lag(x, offset, default, ignoreNulls), nth_value(x, n, ignoreNulls).
            "lag" | "lead" if function.over.is_some() => Some(3),
            "nth_value" if function.over.is_some() => Some(2),
            _ => None,
        }
        .filter(|flag| arguments.args.len() == flag + 1)
        {
            let ignore_nulls = match &arguments.args[flag] {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => {
                    match &value.value {
                        Value::Boolean(ignore) => *ignore,
                        _ => return ControlFlow::Continue(()),
                    }
                }
                _ => return ControlFlow::Continue(()),
            };
            arguments.args.truncate(flag);
            if ignore_nulls {
                function.null_treatment = Some(NullTreatment::IgnoreNulls);
            }
            self.changed = true;
        } else if GENERATORS.contains(&name.as_str()) {
            for argument in &mut arguments.args {
                let value = match argument {
                    FunctionArg::Named { arg, .. } | FunctionArg::ExprNamed { arg, .. } => {
                        arg.clone()
                    }
                    FunctionArg::Unnamed(_) => continue,
                };
                *argument = FunctionArg::Unnamed(value);
                self.changed = true;
            }
        }
        ControlFlow::Continue(())
    }
}

/// `GROUP BY a, b WITH ROLLUP|CUBE` and Hive's `GROUP BY a, b GROUPING
/// SETS (...)` as `ROLLUP(a, b)`/`CUBE(a, b)`/`GROUPING SETS (...)`;
/// DataFusion ignores the modifier.
fn group_by_modifier(select: &mut Select) -> bool {
    use sqlparser::ast::{GroupByExpr, GroupByWithModifier};
    let GroupByExpr::Expressions(exprs, modifiers) = &mut select.group_by else {
        return false;
    };
    let sets = || exprs.iter().map(|e| vec![e.clone()]).collect();
    let grouped = match modifiers.as_slice() {
        [GroupByWithModifier::Rollup] => Expr::Rollup(sets()),
        [GroupByWithModifier::Cube] => Expr::Cube(sets()),
        [GroupByWithModifier::GroupingSets(set)] => set.clone(),
        _ => return false,
    };
    *exprs = vec![grouped];
    modifiers.clear();
    true
}

/// Hive's `grouping__id` column is Spark's `grouping_id()` under GROUPING
/// SETS, CUBE or ROLLUP.
fn hive_grouping_id(select: &mut Select) -> bool {
    let sqlparser::ast::GroupByExpr::Expressions(exprs, _) = &select.group_by else {
        return false;
    };
    if !matches!(
        exprs.as_slice(),
        [Expr::Rollup(_) | Expr::Cube(_) | Expr::GroupingSets(_)]
    ) {
        return false;
    }
    let is_hive_id = |expression: &Expr| {
        matches!(expression, Expr::Identifier(id)
            if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("grouping__id"))
    };
    // A bare `grouping__id` item keeps its name.
    for item in &mut select.projection {
        if let SelectItem::UnnamedExpr(expression) = item {
            if is_hive_id(expression) {
                *item = SelectItem::ExprWithAlias {
                    expr: expression.clone(),
                    alias: Ident::new("grouping__id"),
                };
            }
        }
    }
    let mut changed = false;
    let mut replace = |expression: &mut Expr| {
        if is_hive_id(expression) {
            *expression = crate::spark_dialect::call("grouping_id", Vec::new());
            changed = true;
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.projection, &mut replace);
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.having, &mut replace);
    changed
}

const MAX_LATERAL_ALIAS_TEXT: usize = 4096;

/// Replaces references to earlier aliases of the same SELECT list.
fn substitute_lateral_aliases(select: &mut Select) -> bool {
    let mut aliases: Vec<(String, Expr)> = Vec::new();
    let mut changed = false;
    for item in &mut select.projection {
        let (expression, alias) = match item {
            SelectItem::UnnamedExpr(expression) => (expression, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            _ => continue,
        };
        if !aliases.is_empty() {
            let _ = expression.visit(&mut AliasSubstituter {
                aliases: &aliases,
                changed: &mut changed,
            });
        }
        // Chained aliases (`a || a AS b, b || b AS c, ...`) grow exponentially
        // when expanded; stop offering an alias once its text gets large.
        if let Some(alias) = alias {
            if expression.to_string().len() <= MAX_LATERAL_ALIAS_TEXT {
                aliases.push((alias.to_ascii_lowercase(), expression.clone()));
            }
        }
    }
    changed
}

struct AliasSubstituter<'a> {
    aliases: &'a [(String, Expr)],
    changed: &'a mut bool,
}

impl VisitorMut for AliasSubstituter<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Identifier(ident) = expression {
            let name = ident.value.to_ascii_lowercase();
            if let Some((_, value)) = self.aliases.iter().rev().find(|(alias, _)| *alias == name) {
                *expression = Expr::Nested(Box::new(value.clone()));
                *self.changed = true;
            }
        }
        ControlFlow::Continue(())
    }
}

/// DataFusion names a CAST after its operand, so `CAST(x AS INT)` and
/// `CAST(x AS BIGINT)` collide; this is the text DataFusion's name follows.
fn name_key(expression: &Expr) -> String {
    let mut stripped = expression.clone();
    let _ = sqlparser::ast::visit_expressions_mut(&mut stripped, |expression| {
        while let Expr::Cast { expr, .. } = expression {
            *expression = expr.as_ref().clone();
        }
        ControlFlow::<()>::Continue(())
    });
    stripped.to_string()
}

fn alias_duplicate_items(select: &mut Select) -> bool {
    let mut keys = std::collections::HashSet::<String>::new();
    let mut texts = std::collections::HashMap::<String, usize>::new();
    let mut changed = false;
    for item in &mut select.projection {
        let SelectItem::UnnamedExpr(expression) = item else {
            continue;
        };
        let text = expression.to_string();
        let count = texts.entry(text.clone()).or_insert(0);
        *count += 1;
        let collides = !keys.insert(name_key(expression));
        if collides || *count > 1 {
            let alias = if *count > 1 {
                format!("{text}_{count}")
            } else {
                text.clone()
            };
            *item = SelectItem::ExprWithAlias {
                expr: expression.clone(),
                alias: sqlparser::ast::Ident::with_quote('`', alias),
            };
            changed = true;
        }
    }
    changed
}

/// Spark's `struct(...)` field names: aliases, column names, else `colN`.
fn named_struct(values: &[Expr]) -> Expr {
    let mut args = Vec::with_capacity(values.len() * 2);
    for (index, value) in values.iter().enumerate() {
        let (field, value) = match value {
            Expr::Named { expr, name } => (name.value.clone(), expr.as_ref().clone()),
            Expr::Identifier(ident) => (ident.value.clone(), value.clone()),
            Expr::CompoundIdentifier(parts) => (
                parts
                    .last()
                    .map(|ident| ident.value.clone())
                    .unwrap_or_default(),
                value.clone(),
            ),
            _ => (format!("col{}", index + 1), value.clone()),
        };
        args.push(Expr::Value(
            Value::SingleQuotedString(field).with_empty_span(),
        ));
        args.push(value);
    }
    crate::spark_dialect::call("named_struct", args)
}

/// `stack`, `json_tuple` and `inline` (over literal structs) as SELECT items
/// expand into one named column per output field, with Spark's names
/// (`col0..`, `c0..`, the struct's fields) or the `AS (a, b)` aliases.
fn expand_named_generators(select: &mut Select) -> bool {
    let mut changed = false;
    let mut index = 0;
    // Output names so far: Spark allows `stack(1, 1), stack(1, 2)` to give
    // `col0` twice, DataFusion does not, so a repeat gets the duplicate
    // marker `spark_output_name` drops.
    let mut used = std::collections::HashMap::<String, usize>::new();
    for item in &select.projection {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            if named_generator_fields(expr).is_none() {
                *used.entry(alias.value.to_ascii_lowercase()).or_default() += 1;
            }
        }
    }
    while index < select.projection.len() {
        match named_generator_items(&select.projection[index]) {
            Some(mut items) => {
                for item in &mut items {
                    if let SelectItem::ExprWithAlias { alias, .. } = item {
                        let count = used.entry(alias.value.to_ascii_lowercase()).or_default();
                        *count += 1;
                        if *count > 1 {
                            let name = crate::spark_names::spark_duplicate_name(&alias.value, *count);
                            *alias = Ident::with_quote('`', name);
                        }
                    }
                }
                let count = items.len();
                select.projection.splice(index..=index, items);
                index += count;
                changed = true;
            }
            None => index += 1,
        }
    }
    changed
}

fn named_generator_items(item: &SelectItem) -> Option<Vec<SelectItem>> {
    let (expression, aliases) = match item {
        SelectItem::UnnamedExpr(expression) => (expression, Vec::new()),
        SelectItem::ExprWithAlias { expr, alias } => (expr, vec![alias.clone()]),
        SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.clone()),
        _ => return None,
    };
    let fields = named_generator_fields(expression)?;
    let Expr::Function(function) = expression else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    let source = match name.as_str() {
        "stack" => crate::spark_dialect::call("unnest", vec![expression.clone()]),
        "json_tuple" => expression.clone(),
        _ => {
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            let [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))] = list.args.as_slice() else {
                return None;
            };
            let value = if name == "inline_outer" {
                outer_rows(value)
            } else {
                value.clone()
            };
            crate::spark_dialect::call("unnest", vec![value])
        }
    };
    if !aliases.is_empty() && aliases.len() != fields.len() {
        return None;
    }
    Some(
        fields
            .iter()
            .enumerate()
            .map(|(index, field)| SelectItem::ExprWithAlias {
                expr: Expr::CompoundFieldAccess {
                    root: Box::new(source.clone()),
                    access_chain: vec![sqlparser::ast::AccessExpr::Subscript(
                        sqlparser::ast::Subscript::Index {
                            index: Expr::value(Value::SingleQuotedString(field.clone())),
                        },
                    )],
                },
                alias: aliases
                    .get(index)
                    .cloned()
                    .unwrap_or_else(|| field_ident(field.clone())),
            })
            .collect(),
    )
}

/// A field name from the query text as an alias: bare when a plain name
/// (unquoted names fold case as before), quoted otherwise, never bare SQL.
fn field_ident(name: String) -> Ident {
    let plain = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        Ident::new(name)
    } else {
        Ident::with_quote('`', name)
    }
}

/// Output columns of `stack` (`col0..`), `json_tuple` (`c0..`) and `inline`
/// over literal structs (the fields), when the query text fixes them.
pub(crate) fn named_generator_fields(expression: &Expr) -> Option<Vec<String>> {
    let Expr::Function(function) = expression else {
        return None;
    };
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let args = list
        .args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    match function.name.to_string().to_ascii_lowercase().as_str() {
        "stack" => {
            let Some(Expr::Value(value)) = args.first() else {
                return None;
            };
            let Value::Number(rows, _) = &value.value else {
                return None;
            };
            let rows: usize = rows.parse().ok().filter(|rows| *rows > 0)?;
            let columns = (args.len() - 1).div_ceil(rows);
            Some((0..columns).map(|i| format!("col{i}")).collect())
        }
        "json_tuple" if args.len() >= 2 => {
            Some((0..args.len() - 1).map(|i| format!("c{i}")).collect())
        }
        "inline" | "inline_outer" if args.len() == 1 => literal_struct_fields(args[0]),
        _ => None,
    }
}

/// Field names of `array(named_struct('a', .., 'b', ..), ..)` or
/// `array(struct(x AS a, ..), ..)` written in the query.
fn literal_struct_fields(array: &Expr) -> Option<Vec<String>> {
    let Expr::Function(function) = array else {
        return None;
    };
    if !function
        .name
        .to_string()
        .trim_matches('`')
        .eq_ignore_ascii_case("array")
    {
        return None;
    }
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    // `struct(1, c AS n)` parsed as a struct literal: names by alias,
    // column, else col1, col2, ...
    if let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Struct { values, .. }))) =
        list.args.first()
    {
        return Some(
            values
                .iter()
                .enumerate()
                .map(|(index, value)| match value {
                    Expr::Named { name, .. } => name.value.clone(),
                    Expr::Identifier(ident) => ident.value.clone(),
                    Expr::CompoundIdentifier(parts) => {
                        parts.last().map(|p| p.value.clone()).unwrap_or_default()
                    }
                    _ => format!("col{}", index + 1),
                })
                .collect(),
        );
    }
    let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(first)))) =
        list.args.first()
    else {
        return None;
    };
    let FunctionArguments::List(fields) = &first.args else {
        return None;
    };
    // `struct(1, c)`: Spark names fields by column, else col1, col2, ...
    if first
        .name
        .to_string()
        .trim_matches('`')
        .eq_ignore_ascii_case("struct")
    {
        return fields
            .args
            .iter()
            .enumerate()
            .map(|(index, arg)| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(ident))) => {
                    Some(ident.value.clone())
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::CompoundIdentifier(parts))) => {
                    parts.last().map(|part| part.value.clone())
                }
                FunctionArg::Unnamed(_) => Some(format!("col{}", index + 1)),
                _ => None,
            })
            .collect();
    }
    if !first
        .name
        .to_string()
        .trim_matches('`')
        .eq_ignore_ascii_case("named_struct")
    {
        return None;
    }
    fields
        .args
        .iter()
        .step_by(2)
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => match &value.value {
                Value::SingleQuotedString(name) | Value::DoubleQuotedString(name) => {
                    Some(name.clone())
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// `inline_outer` input: a NULL or empty array yields one all-NULL row.
fn outer_rows(value: &Expr) -> Expr {
    let zero = || Expr::value(Value::Number("0".into(), false));
    let size = crate::spark_dialect::call("size", vec![value.clone()]);
    let has_rows = Expr::BinaryOp {
        left: Box::new(crate::spark_dialect::call("coalesce", vec![size, zero()])),
        op: sqlparser::ast::BinaryOperator::Gt,
        right: Box::new(zero()),
    };
    let null_row = crate::spark_dialect::call("array", vec![Expr::value(Value::Null)]);
    crate::spark_dialect::call("if", vec![has_rows, value.clone(), null_row])
}

/// `FROM t LATERAL VIEW [OUTER] gen(..) v AS a, b` becomes
/// `FROM (SELECT *, gen(..) AS (a, b) FROM t) AS __lateral_view`; column
/// references qualified by `t` or `v` lose the qualifier.
/// `f(..).a.b` (a struct field of a function result, e.g.
/// `named_struct(..).x` or `from_json(..).x`) as `get_field(get_field(f(..), 'a'), 'b')`;
/// DataFusion only resolves dot access on column references.
/// `x[k]` (and fields after it, `x[k].f`) with Spark semantics: 0-based
/// arrays, map lookup, struct fields. Leading `a.b` stays as written, since it
/// may be a table qualifier.
/// `l RIGHT|FULL JOIN r USING (c)`: Spark's `c` is `coalesce(l.c, r.c)`,
/// but DataFusion takes the left side's. Rewritten to `ON l.c = r.c` with
/// `*` and unqualified `c` spelled out. Covers a single join of named or
/// aliased relations.
/// `range(3) JOIN range(2) USING (id)`: Spark keeps unaliased table
/// functions apart, DataFusion qualifies both as `range` and rejects the
/// duplicate. Later repeats get a private alias.
fn relation_alias(
    relation: &mut sqlparser::ast::TableFactor,
) -> &mut Option<sqlparser::ast::TableAlias> {
    match relation {
        sqlparser::ast::TableFactor::Derived { alias, .. } => alias,
        _ => unreachable!(),
    }
}

fn alias_repeated_table_functions(select: &mut Select) -> bool {
    use sqlparser::ast::{TableAlias, TableFactor};
    let mut seen = std::collections::HashSet::new();
    let mut changed = false;
    let mut index = 0;
    for from in &mut select.from {
        let relations = std::iter::once(&mut from.relation)
            .chain(from.joins.iter_mut().map(|join| &mut join.relation));
        for relation in relations {
            // `range(n)` is already `(SELECT id FROM spark_range(n)) AS range`.
            let alias = match relation {
                TableFactor::Table {
                    name,
                    args: Some(_),
                    alias,
                    ..
                } if alias.is_none() => {
                    if seen.insert(name.to_string().to_ascii_lowercase()) {
                        continue;
                    }
                    alias
                }
                TableFactor::Derived {
                    alias: Some(current),
                    ..
                } if current.name.value == "range" => {
                    if seen.insert("range".into()) {
                        continue;
                    }
                    &mut *relation_alias(relation)
                }
                _ => continue,
            };
            index += 1;
            *alias = Some(TableAlias {
                explicit: true,
                name: Ident::new(format!("__table_function{index}")),
                columns: vec![],
                at: None,
            });
            changed = true;
        }
    }
    changed
}

fn outer_join_using(select: &mut Select) -> bool {
    use sqlparser::ast::{
        BinaryOperator, ExceptSelectItem, JoinConstraint, JoinOperator,
        SelectItemQualifiedWildcardKind, TableFactor,
    };
    fn qualifier(relation: &TableFactor) -> Option<Ident> {
        match relation {
            TableFactor::Table {
                alias: Some(alias), ..
            }
            | TableFactor::Derived {
                alias: Some(alias), ..
            } => Some(alias.name.clone()),
            TableFactor::Table {
                name, alias: None, ..
            } => name.0.last()?.as_ident().cloned(),
            _ => None,
        }
    }
    let [from] = select.from.as_mut_slice() else {
        return false;
    };
    let [join] = from.joins.as_mut_slice() else {
        return false;
    };
    let (JoinOperator::Right(constraint)
    | JoinOperator::RightOuter(constraint)
    | JoinOperator::FullOuter(constraint)) = &mut join.join_operator
    else {
        return false;
    };
    let JoinConstraint::Using(columns) = constraint else {
        return false;
    };
    let (Some(left), Some(right)) = (qualifier(&from.relation), qualifier(&join.relation)) else {
        return false;
    };
    let Some(columns) = columns
        .iter()
        .map(|c| c.0.last()?.as_ident().cloned())
        .collect::<Option<Vec<Ident>>>()
    else {
        return false;
    };
    let side = |table: &Ident, column: &Ident| {
        Expr::CompoundIdentifier(vec![table.clone(), column.clone()])
    };
    let merged = |column: &Ident| {
        Expr::Function(sqlparser::ast::Function {
            name: ObjectName::from(vec![Ident::new("coalesce")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(side(&left, column))),
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(side(&right, column))),
                ],
                clauses: Vec::new(),
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: Vec::new(),
        })
    };
    let condition = columns
        .iter()
        .map(|c| Expr::BinaryOp {
            left: Box::new(side(&left, c)),
            op: BinaryOperator::Eq,
            right: Box::new(side(&right, c)),
        })
        .reduce(|a, b| Expr::BinaryOp {
            left: Box::new(a),
            op: BinaryOperator::And,
            right: Box::new(b),
        });
    let Some(condition) = condition else {
        return false;
    };
    *constraint = JoinConstraint::On(condition);
    let using = |ident: &Ident| {
        columns
            .iter()
            .find(|c| c.value.eq_ignore_ascii_case(&ident.value))
    };
    let mut projection = Vec::with_capacity(select.projection.len() + 2);
    for item in std::mem::take(&mut select.projection) {
        match item {
            SelectItem::Wildcard(options) => {
                for column in &columns {
                    projection.push(SelectItem::ExprWithAlias {
                        expr: merged(column),
                        alias: column.clone(),
                    });
                }
                for table in [&left, &right] {
                    let mut options = options.clone();
                    // The rewritten SQL is re-parsed: the Spark dialect
                    // knows `* EXCEPT (...)`, not `EXCLUDE`.
                    options.opt_except = Some(ExceptSelectItem {
                        first_element: columns[0].clone(),
                        additional_elements: columns[1..].to_vec(),
                    });
                    projection.push(SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![
                            table.clone(),
                        ])),
                        options,
                    ));
                }
            }
            SelectItem::UnnamedExpr(Expr::Identifier(ident)) if using(&ident).is_some() => {
                projection.push(SelectItem::ExprWithAlias {
                    expr: merged(using(&ident).unwrap()),
                    alias: ident,
                });
            }
            other => projection.push(other),
        }
    }
    select.projection = projection;
    let replace = |expr: &mut Expr| {
        if let Expr::Identifier(ident) = expr {
            if let Some(column) = using(ident) {
                *expr = merged(column);
            }
        }
        ControlFlow::<()>::Continue(())
    };
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.projection, replace);
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.selection, replace);
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.group_by, replace);
    let _ = sqlparser::ast::visit_expressions_mut(&mut select.having, replace);
    true
}

/// Spark's `MINUS` is `EXCEPT`; DataFusion only plans the latter.
fn minus_to_except(body: &mut sqlparser::ast::SetExpr) -> bool {
    use sqlparser::ast::{SetExpr, SetOperator};
    let SetExpr::SetOperation {
        op, left, right, ..
    } = body
    else {
        return false;
    };
    let mut changed = minus_to_except(left) | minus_to_except(right);
    if *op == SetOperator::Minus {
        *op = SetOperator::Except;
        changed = true;
    }
    changed
}

fn subscript_access(expression: &Expr) -> Option<Expr> {
    use sqlparser::ast::{AccessExpr, Subscript};
    let Expr::CompoundFieldAccess { root, access_chain } = expression else {
        return None;
    };
    let subscript = access_chain
        .iter()
        .position(|access| matches!(access, AccessExpr::Subscript(Subscript::Index { .. })))?;
    // After a function result every `.f` is a struct field, not a qualifier.
    let first = if matches!(root.as_ref(), Expr::Function(_) | Expr::Struct { .. }) {
        0
    } else {
        subscript
    };
    let mut result = if first == 0 {
        root.as_ref().clone()
    } else {
        Expr::CompoundFieldAccess {
            root: root.clone(),
            access_chain: access_chain[..first].to_vec(),
        }
    };
    for access in &access_chain[first..] {
        let key = match access {
            AccessExpr::Subscript(Subscript::Index { index }) => index.clone(),
            AccessExpr::Dot(Expr::Identifier(field)) => {
                Expr::value(Value::SingleQuotedString(field.value.clone()))
            }
            _ => return None,
        };
        result = crate::spark_dialect::call("spark_extract_value", vec![result, key]);
    }
    Some(result)
}

fn function_field_access(expression: &Expr) -> Option<Expr> {
    use sqlparser::ast::AccessExpr;
    let Expr::CompoundFieldAccess { root, access_chain } = expression else {
        return None;
    };
    if !matches!(root.as_ref(), Expr::Function(_)) {
        return None;
    }
    let mut result = root.as_ref().clone();
    for access in access_chain {
        let AccessExpr::Dot(Expr::Identifier(field)) = access else {
            return None;
        };
        result = crate::spark_dialect::call(
            "get_field",
            vec![
                result,
                Expr::value(Value::SingleQuotedString(field.value.clone())),
            ],
        );
    }
    Some(result)
}

fn set_operation_generators(body: &mut sqlparser::ast::SetExpr) -> bool {
    use sqlparser::ast::SetExpr;
    match body {
        SetExpr::SetOperation { left, right, .. } => {
            let left = set_operation_generators(left);
            set_operation_generators(right) | left
        }
        SetExpr::Select(select) => generators_from_relations(select),
        _ => false,
    }
}

fn rewrite_lateral_views(query: &mut sqlparser::ast::Query) -> bool {
    use sqlparser::ast::{SetExpr, TableAlias, TableFactor, TableWithJoins};
    let SetExpr::Select(select) = query.body.as_mut() else {
        // UNION/INTERSECT/EXCEPT branches: range() and FROM generators.
        return set_operation_generators(query.body.as_mut());
    };
    let table_generators = generators_from_relations(select);
    select_generators_as_views(select);
    if select.lateral_views.is_empty() || select.from.len() != 1 {
        return table_generators;
    }
    let mut qualifiers = Vec::new();
    collect_relation_names(&select.from[0], &mut qualifiers);
    // `r.*` of the sole base relation: every column but the views' ones.
    let base = (select.from[0].joins.is_empty()).then(|| qualifiers.clone());
    let mut view_columns: Option<Vec<Ident>> = Some(Vec::new());
    let views = std::mem::take(&mut select.lateral_views);
    let view_count = views.len();
    let mut from = select.from.remove(0);
    // Generator columns seen so far, and (view, column) -> internal name for
    // a later view repeating one (`LATERAL VIEW explode(a) x LATERAL VIEW
    // explode(b) y` both give `col`; the nesting below needs them distinct).
    // The internal name is a duplicate-marked one, so `SELECT *` still shows
    // Spark's name.
    let mut seen = std::collections::HashMap::<String, usize>::new();
    let mut renames: Vec<(String, String, String)> = Vec::new();
    // `v.*` of a view with known columns: `v.c` for each (renamed below).
    let mut wildcards: Vec<(String, Vec<SelectItem>)> = Vec::new();
    for (index, mut view) in views.into_iter().enumerate() {
        let qualifier = view.lateral_view_name.to_string().to_ascii_lowercase();
        qualifiers.push(qualifier.clone());
        // Names keep the user's `Ident` (and its quoting); internal names
        // carry no user text.
        let names: Option<Vec<Ident>> = if view.lateral_col_alias.is_empty() {
            default_generator_names(&view.lateral_view)
                .map(|names| names.into_iter().map(Ident::new).collect())
                .or_else(|| {
                    named_generator_fields(&view.lateral_view)
                        .map(|names| names.into_iter().map(field_ident).collect())
                })
        } else {
            Some(view.lateral_col_alias.clone())
        };
        if let Some(names) = names {
            let mut renamed_any = false;
            let aliases = names
                .iter()
                .map(|name| {
                    let count = seen.entry(name.value.to_ascii_lowercase()).or_default();
                    *count += 1;
                    if *count == 1 {
                        return name.clone();
                    }
                    let internal = crate::spark_names::spark_duplicate_name(&name.value, *count);
                    renames.push((
                        qualifier.clone(),
                        name.value.to_ascii_lowercase(),
                        internal.clone(),
                    ));
                    renamed_any = true;
                    Ident::with_quote('`', internal)
                })
                .collect::<Vec<_>>();
            if let Some(columns) = &mut view_columns {
                columns.extend(aliases.iter().cloned());
            }
            if let Some(view_name) = view.lateral_view_name.0.last().and_then(|p| p.as_ident()) {
                let columns = names
                    .iter()
                    .map(|name| {
                        SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                            view_name.clone(),
                            name.clone(),
                        ]))
                    })
                    .collect();
                wildcards.push((qualifier.clone(), columns));
            }
            if renamed_any {
                view.lateral_col_alias = aliases;
            }
        } else {
            view_columns = None;
        }
        let mut generator = view.lateral_view;
        if let (true, Expr::Function(function)) = (view.outer, &mut generator) {
            let name = function.name.to_string().to_ascii_lowercase();
            if matches!(name.as_str(), "explode" | "posexplode" | "inline") {
                function.name = ObjectName::from(vec![Ident::new(format!("{name}_outer"))]);
            }
        }
        let item = match view.lateral_col_alias.len() {
            0 => SelectItem::UnnamedExpr(generator),
            1 => SelectItem::ExprWithAlias {
                expr: generator,
                alias: view.lateral_col_alias[0].clone(),
            },
            _ => SelectItem::ExprWithAliases {
                expr: generator,
                aliases: view.lateral_col_alias,
            },
        };
        let inner = "SELECT * FROM t";
        let Ok(sqlparser::ast::Statement::Query(mut inner)) =
            Parser::new(&crate::spark_dialect::SparkDialect)
                .try_with_sql(inner)
                .and_then(|mut parser| parser.parse_statement())
        else {
            return false;
        };
        let SetExpr::Select(inner_select) = inner.body.as_mut() else {
            return false;
        };
        inner_select.projection.push(item);
        inner_select.from = vec![from];
        strip_qualifiers_in_select(inner_select, &qualifiers);
        from = TableWithJoins {
            relation: TableFactor::Derived {
                lateral: false,
                subquery: inner,
                alias: Some(TableAlias {
                    explicit: true,
                    name: Ident::new(format!("__lateral_view{index}")),
                    columns: vec![],
                    at: None,
                }),
                sample: None,
            },
            joins: vec![],
        };
    }
    select.from = vec![from];
    let projection = std::mem::take(&mut select.projection);
    for item in projection {
        let columns = match &item {
            SelectItem::QualifiedWildcard(
                sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => {
                let name = name.to_string().to_ascii_lowercase();
                wildcards.iter().find(|(view, _)| *view == name)
            }
            _ => None,
        };
        match columns {
            Some((_, columns)) => select.projection.extend(columns.iter().cloned()),
            None => select.projection.push(base_wildcard(
                item,
                base.as_deref(),
                view_columns.as_deref(),
                view_count,
            )),
        }
    }
    if !renames.is_empty() {
        let renamed = |expr: &Expr| match expr {
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                renames.iter().find_map(|(view, column, internal)| {
                    (parts[0].value.eq_ignore_ascii_case(view)
                        && parts[1].value.eq_ignore_ascii_case(column))
                    .then(|| (Ident::with_quote('`', internal.clone()), parts[1].clone()))
                })
            }
            _ => None,
        };
        // Naming ran already: a repeated output name gets its marker here.
        let mut names = std::collections::HashMap::<String, usize>::new();
        for item in &mut select.projection {
            if let SelectItem::UnnamedExpr(expr) = item {
                let name = match expr {
                    Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
                    Expr::Identifier(ident) => Some(ident.value.clone()),
                    _ => None,
                };
                let count = name.map(|name| {
                    let count = names.entry(name.to_ascii_lowercase()).or_default();
                    *count += 1;
                    *count
                });
                if let Some((internal, name)) = renamed(expr) {
                    let alias = match count {
                        Some(n) if n > 1 => Ident::with_quote(
                            '`',
                            crate::spark_names::spark_duplicate_name(&name.value, n),
                        ),
                        _ => name,
                    };
                    *item = SelectItem::ExprWithAlias {
                        expr: Expr::Identifier(internal),
                        alias,
                    };
                }
            }
        }
        let rename_all = |expr: &mut Expr| {
            if let Some((internal, _)) = renamed(expr) {
                *expr = Expr::Identifier(internal);
            }
            ControlFlow::<()>::Continue(())
        };
        let _ = sqlparser::ast::visit_expressions_mut(select, rename_all);
        if let Some(order_by) = &mut query.order_by {
            let _ = sqlparser::ast::visit_expressions_mut(order_by, rename_all);
        }
    }
    strip_qualifiers_in_select(select, &qualifiers);
    if let Some(order_by) = &mut query.order_by {
        let _ = sqlparser::ast::visit_expressions_mut(order_by, |expr| {
            strip_qualifier(expr, &qualifiers);
            ControlFlow::<()>::Continue(())
        });
    }
    true
}

/// `r.*` of the sole base relation `r` under LATERAL VIEWs: the outermost
/// nesting's columns except the views' (`__lateral_viewN.* EXCEPT (..)`).
fn base_wildcard(
    item: SelectItem,
    base: Option<&[String]>,
    view_columns: Option<&[Ident]>,
    views: usize,
) -> SelectItem {
    use sqlparser::ast::{ExceptSelectItem, SelectItemQualifiedWildcardKind};
    let (Some(base), Some([first, rest @ ..])) = (base, view_columns) else {
        return item;
    };
    let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), options) =
        &item
    else {
        return item;
    };
    if options.opt_except.is_some()
        || options.opt_exclude.is_some()
        || !base.contains(&name.to_string().to_ascii_lowercase())
    {
        return item;
    }
    let mut options = options.clone();
    options.opt_except = Some(ExceptSelectItem {
        first_element: first.clone(),
        additional_elements: rest.to_vec(),
    });
    SelectItem::QualifiedWildcard(
        SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![Ident::new(format!(
            "__lateral_view{}",
            views - 1
        ))])),
        options,
    )
}

fn collect_relation_names(from: &sqlparser::ast::TableWithJoins, names: &mut Vec<String>) {
    use sqlparser::ast::TableFactor;
    let relations =
        std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation));
    for relation in relations {
        match relation {
            TableFactor::Table { name, alias, .. } => {
                if let Some(alias) = alias {
                    names.push(alias.name.value.to_ascii_lowercase());
                }
                if let Some(last) = name.0.last() {
                    names.push(last.to_string().to_ascii_lowercase());
                }
            }
            TableFactor::Derived {
                alias: Some(alias), ..
            }
            | TableFactor::Function {
                alias: Some(alias), ..
            }
            | TableFactor::UNNEST {
                alias: Some(alias), ..
            } => {
                names.push(alias.name.value.to_ascii_lowercase());
            }
            _ => {}
        }
    }
}

/// Spark 4 runs several SELECT-list generators as nested generates (the
/// first outermost): `SELECT a, explode(x), explode(y) FROM t` becomes
/// `SELECT a, __g0.col, __g1.col FROM t LATERAL VIEW explode(x) __g0 AS col
/// LATERAL VIEW explode(y) __g1 AS col`.
fn select_generators_as_views(select: &mut Select) {
    use sqlparser::ast::{GroupByExpr, LateralView, ObjectName, SetExpr};
    let generator = |expr: &Expr| match expr {
        Expr::Function(function) => {
            let name = function.name.to_string().to_ascii_lowercase();
            matches!(
                name.as_str(),
                "explode" | "explode_outer" | "posexplode" | "posexplode_outer"
            )
            .then_some(name)
        }
        _ => None,
    };
    let count = select
        .projection
        .iter()
        .filter(|item| match item {
            SelectItem::UnnamedExpr(expr)
            | SelectItem::ExprWithAlias { expr, .. }
            | SelectItem::ExprWithAliases { expr, .. } => generator(expr).is_some(),
            _ => false,
        })
        .count();
    let grouped = !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty());
    if count < 2 || grouped || !select.lateral_views.is_empty() || select.from.len() > 1 {
        return;
    }
    if select.from.is_empty() {
        let Ok(sqlparser::ast::Statement::Query(query)) =
            Parser::new(&crate::spark_dialect::SparkDialect)
                .try_with_sql("SELECT 1 FROM (SELECT 1) AS __one")
                .and_then(|mut parser| parser.parse_statement())
        else {
            return;
        };
        let SetExpr::Select(one) = *query.body else {
            return;
        };
        select.from = one.from;
    }
    let mut projection = Vec::new();
    for item in std::mem::take(&mut select.projection) {
        let (expr, aliases) = match &item {
            SelectItem::UnnamedExpr(expr) => (expr, Vec::new()),
            SelectItem::ExprWithAlias { expr, alias } => (expr, vec![alias.clone()]),
            SelectItem::ExprWithAliases { expr, aliases } => (expr, aliases.clone()),
            _ => {
                projection.push(item);
                continue;
            }
        };
        let Some(name) = generator(expr) else {
            projection.push(item);
            continue;
        };
        let view = Ident::new(format!("__g{}", select.lateral_views.len()));
        let aliases = if aliases.is_empty() {
            let names: &[&str] = if name.starts_with("pos") {
                &["pos", "col"]
            } else {
                &["col"]
            };
            names.iter().map(|n| Ident::new(*n)).collect()
        } else {
            aliases
        };
        for alias in &aliases {
            projection.push(SelectItem::UnnamedExpr(Expr::CompoundIdentifier(vec![
                view.clone(),
                alias.clone(),
            ])));
        }
        let mut call = expr.clone();
        let outer = name.ends_with("_outer");
        if let (true, Expr::Function(function)) = (outer, &mut call) {
            let base = name.trim_end_matches("_outer");
            function.name = ObjectName::from(vec![Ident::new(base)]);
        }
        select.lateral_views.push(LateralView {
            lateral_view: call,
            lateral_view_name: ObjectName::from(vec![view]),
            lateral_col_alias: aliases,
            outer,
        });
    }
    select.projection = projection;
}

/// Output columns of an `explode`/`posexplode` over an array-making call;
/// `None` when they depend on the argument's type.
pub(crate) fn default_generator_names(generator: &Expr) -> Option<Vec<String>> {
    let Expr::Function(function) = generator else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Function(argument)))] =
        list.args.as_slice()
    else {
        return None;
    };
    let makes_array = matches!(
        argument.name.to_string().to_ascii_lowercase().as_str(),
        "array" | "sequence" | "split" | "array_repeat" | "array_distinct" | "flatten"
    );
    match name.as_str() {
        "explode" | "explode_outer" if makes_array => Some(vec!["col".into()]),
        "posexplode" | "posexplode_outer" if makes_array => Some(vec!["pos".into(), "col".into()]),
        _ => None,
    }
}

fn strip_qualifiers_in_select(select: &mut Select, qualifiers: &[String]) {
    let _ = sqlparser::ast::visit_expressions_mut(select, |expr| {
        strip_qualifier(expr, qualifiers);
        ControlFlow::<()>::Continue(())
    });
}

fn strip_qualifier(expr: &mut Expr, qualifiers: &[String]) {
    let column = match expr {
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2 && qualifiers.contains(&parts[0].value.to_ascii_lowercase()) =>
        {
            parts[1].clone()
        }
        _ => return,
    };
    *expr = Expr::Identifier(column);
}

const TABLE_GENERATORS: [&str; 8] = [
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "stack",
    "json_tuple",
];

/// `range(start, end[, step[, partitions]])` as a relation becomes
/// `(SELECT value AS id FROM range(..)) AS alias`, Spark's column name.
fn rename_range(relation: &mut sqlparser::ast::TableFactor) -> bool {
    use sqlparser::ast::{TableAlias, TableFactor};
    let (name, args, alias) = match relation {
        TableFactor::Table {
            name,
            args: Some(args),
            alias,
            ..
        } => (name.clone(), args.args.clone(), alias.clone()),
        TableFactor::Function {
            lateral: false,
            name,
            args,
            alias,
            ..
        } => (name.clone(), args.clone(), alias.clone()),
        _ => return false,
    };
    if !name.to_string().eq_ignore_ascii_case("range") || !(1..=4).contains(&args.len()) {
        return false;
    }
    let args = args
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT id FROM spark_range({args})");
    let Ok(sqlparser::ast::Statement::Query(inner)) =
        Parser::new(&crate::spark_dialect::SparkDialect)
            .try_with_sql(&sql)
            .and_then(|mut parser| parser.parse_statement())
    else {
        return false;
    };
    *relation = TableFactor::Derived {
        lateral: false,
        subquery: inner,
        alias: Some(alias.unwrap_or(TableAlias {
            explicit: true,
            name: Ident::new(name.to_string()),
            columns: vec![],
            at: None,
        })),
        sample: None,
    };
    true
}

/// Generator calls in FROM: `FROM explode(..) AS t(c)` becomes a derived
/// table `(SELECT explode(..) AS c)`, and a comma-joined
/// `LATERAL explode(t.arr)` becomes a LATERAL VIEW.
fn generators_from_relations(select: &mut Select) -> bool {
    use sqlparser::ast::{LateralView, TableAlias, TableFactor};
    let mut changed = false;
    let mut index = 0;
    while index < select.from.len() {
        let generator = match &select.from[index].relation {
            TableFactor::Table {
                name,
                args: Some(args),
                alias,
                ..
            } => Some((name.clone(), args.args.clone(), alias.clone(), false)),
            TableFactor::Function {
                lateral,
                name,
                args,
                alias,
                ..
            } => Some((name.clone(), args.clone(), alias.clone(), *lateral)),
            _ => None,
        };
        // Spark's range(start, end[, step[, partitions]]) names its column `id`.
        // Our own `SELECT value AS id FROM range(..)` is already renamed.
        let renamed = select.projection.len() == 1
            && select.projection[0]
                .to_string()
                .eq_ignore_ascii_case("value AS id");
        if !renamed {
            let item = &mut select.from[index];
            for join in &mut item.joins {
                changed |= rename_range(&mut join.relation);
            }
            if rename_range(&mut item.relation) {
                changed = true;
                index += 1;
                continue;
            }
        }
        let Some((name, args, alias, _lateral)) = generator.filter(|(name, ..)| {
            TABLE_GENERATORS.contains(&name.to_string().to_ascii_lowercase().as_str())
        }) else {
            index += 1;
            continue;
        };
        if !select.from[index].joins.is_empty() {
            index += 1;
            continue;
        }
        let call = Expr::Function(sqlparser::ast::Function {
            name: name.clone(),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args,
                clauses: vec![],
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: vec![],
        });
        let columns = alias
            .as_ref()
            .map(|alias| {
                alias
                    .columns
                    .iter()
                    .map(|column| column.name.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if index == 0 {
            // A leading generator has no input rows to correlate with.
            let item = match columns.len() {
                0 => SelectItem::UnnamedExpr(call),
                1 => SelectItem::ExprWithAlias {
                    expr: call,
                    alias: columns[0].clone(),
                },
                _ => SelectItem::ExprWithAliases {
                    expr: call,
                    aliases: columns,
                },
            };
            let Ok(sqlparser::ast::Statement::Query(mut inner)) =
                Parser::new(&crate::spark_dialect::SparkDialect)
                    .try_with_sql("SELECT 1")
                    .and_then(|mut parser| parser.parse_statement())
            else {
                return changed;
            };
            if let sqlparser::ast::SetExpr::Select(inner_select) = inner.body.as_mut() {
                inner_select.projection = vec![item];
            }
            select.from[index].relation = TableFactor::Derived {
                lateral: false,
                subquery: inner,
                alias: Some(TableAlias {
                    explicit: true,
                    name: alias
                        .map(|alias| alias.name)
                        .unwrap_or_else(|| Ident::new("__generator")),
                    columns: vec![],
                    at: None,
                }),
                sample: None,
            };
            index += 1;
        } else {
            select.from.remove(index);
            select.lateral_views.push(LateralView {
                lateral_view: call,
                lateral_view_name: ObjectName::from(vec![
                    alias
                        .map(|alias| alias.name)
                        .unwrap_or_else(|| Ident::new(format!("__generator{index}"))),
                ]),
                lateral_col_alias: columns,
                outer: false,
            });
        }
        changed = true;
    }
    changed
}

#[cfg(test)]
mod subscript_tests {
    #[test]
    fn subscripts_use_spark_extract_value() {
        let sql = super::rewrite_call_args("SELECT t.a[0], s.f, named_struct('x', 1).x[1] FROM t")
            .unwrap();
        assert!(sql.contains("`spark_extract_value`(t.a, 0)"), "{sql}");
        assert!(sql.contains("s.f"), "{sql}");
        assert!(
            sql.contains(
                "`spark_extract_value`(`spark_extract_value`(named_struct('x', 1), 'x'), 1)"
            ),
            "{sql}"
        );
    }
}

#[cfg(test)]
mod table_function_alias_tests {
    #[test]
    fn repeated_table_functions_get_aliases() {
        let sql =
            super::rewrite_call_args("SELECT * FROM range(3) JOIN range(2) USING (id)").unwrap();
        assert!(sql.contains("AS __table_function1"), "{sql}");
    }
}

#[cfg(test)]
mod inline_struct_tests {
    #[test]
    fn inline_struct_literal_names() {
        let out =
            super::rewrite_call_args("select inline(array(struct(1,'a'),struct(2,'b')))").unwrap();
        assert!(out.contains("AS col1") && out.contains("AS col2"), "{out}");
    }
}

#[cfg(test)]
mod generator_alias_tests {
    #[test]
    fn repeated_generator_and_view_names_stay_spark_names() {
        let out = super::rewrite_call_args("SELECT stack(1, 1, 2), stack(1, 3)").unwrap();
        assert!(out.contains("AS col0") && out.contains("AS `col0\u{1}2`"), "{out}");
        let out = super::rewrite_call_args(
            "SELECT * FROM r LATERAL VIEW explode(array(1)) a LATERAL VIEW explode(array(2)) b",
        )
        .unwrap();
        assert!(out.contains("AS `col\u{1}2`") && !out.contains("__lv"), "{out}");
        let out = super::rewrite_call_args(
            "SELECT r.*, a.col FROM r LATERAL VIEW explode(array(1)) a",
        )
        .unwrap();
        assert!(out.contains("__lateral_view0.* EXCEPT (col)"), "{out}");
    }

    #[test]
    fn single_alias_and_view_wildcard_expand() {
        let out = super::rewrite_call_args("SELECT stack(1, 1) AS a").unwrap();
        assert!(out.contains("['col0'] AS a"), "{out}");
        let out = super::rewrite_call_args(
            "SELECT t.* FROM r LATERAL VIEW inline(array(named_struct('x y', 1))) t",
        )
        .unwrap();
        assert!(!out.contains("t.*") && out.contains("`x y`"), "{out}");
    }
}
