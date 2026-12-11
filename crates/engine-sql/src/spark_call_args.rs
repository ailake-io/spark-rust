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
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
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

struct CallArgsRewriter {
    changed: bool,
}

impl VisitorMut for CallArgsRewriter {
    type Break = ();

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<Self::Break> {
        if select.from.is_empty() {
            self.changed |= substitute_lateral_aliases(select);
        }
        self.changed |= alias_duplicate_items(select);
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
                // ponytail: inline_outer drops NULL/empty arrays like inline; Spark emits a NULL row.
                "inline" | "inline_outer" => match &function.args {
                    FunctionArguments::List(list) => match list.args.as_slice() {
                        [FunctionArg::Unnamed(FunctionArgExpr::Expr(value))] => (value.clone(), 2),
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
                    // emit spark_time_microsecond(CAST(x AS TIME)) instead.
                    let cast = Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(value.clone()),
                        data_type: sqlparser::ast::DataType::Time(
                            None,
                            sqlparser::ast::TimezoneInfo::None,
                        ),
                        format: None,
                    };
                    *expression = Expr::Function(sqlparser::ast::Function {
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
        if RANKS.contains(&name.as_str()) && function.over.is_some() && !arguments.args.is_empty() {
            arguments.args.clear();
            self.changed = true;
        } else if FIRST_LAST.contains(&name.as_str()) && arguments.args.len() == 2 {
            let ignore_nulls = match &arguments.args[1] {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => {
                    match &value.value {
                        Value::Boolean(flag) => *flag,
                        _ => return ControlFlow::Continue(()),
                    }
                }
                _ => return ControlFlow::Continue(()),
            };
            arguments.args.truncate(1);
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
