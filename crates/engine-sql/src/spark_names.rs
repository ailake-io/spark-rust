//! Spark's output column names for unaliased SELECT items.
//!
//! Spark names an unaliased expression with `toPrettySQL` of the resolved
//! expression: binary operators in parentheses, literals without quotes,
//! columns without qualifiers, `count(*)` as `count(1)`, `CAST(col AS T)` as
//! `col`, default arguments filled in and window frames spelled out. This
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

pub(crate) fn name_select_items(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()?;
    if !statements
        .iter()
        .all(|statement| matches!(statement, Statement::Query(_)))
    {
        return None;
    }
    let mut namer = Namer { changed: false };
    let _ = statements.visit(&mut namer);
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

    fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let mut used = std::collections::HashSet::new();
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                used.insert(alias.value.to_ascii_lowercase());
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
                used.insert(expr.to_string().to_ascii_lowercase());
                continue;
            }
            if let Expr::Function(function) = expr {
                let name = function.name.to_string().to_ascii_lowercase();
                if NAMED_ELSEWHERE.contains(&name.as_str()) {
                    continue;
                }
            }
            let Some(name) = spark_name(expr) else {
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
        ControlFlow::Continue(())
    }
}

/// Spark's output name for one SQL expression (DataFrame API naming);
/// `None` for plain columns or expressions not covered.
/// Parses `sql` with the engine's Spark SQL dialect.
pub fn parse_spark_sql(sql: &str) -> Option<Vec<sqlparser::ast::Statement>> {
    sqlparser::parser::Parser::parse_sql(&crate::spark_dialect::SparkDialect, sql).ok()
}

pub fn spark_expression_name(sql: &str) -> Option<String> {
    let expr = Parser::new(&crate::spark_dialect::SparkDialect)
        .try_with_sql(sql)
        .ok()?
        .parse_expr()
        .ok()?;
    if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
        return None;
    }
    spark_name(&expr)
}

/// Spark's pretty SQL for `expr`, or `None` when not covered.
pub(crate) fn spark_name(expr: &Expr) -> Option<String> {
    Some(match expr {
        Expr::Identifier(ident) => ident.value.clone(),
        Expr::CompoundIdentifier(parts) => parts.last()?.value.clone(),
        Expr::Nested(inner) => spark_name(inner)?,
        Expr::Value(value) => literal(&value.value)?,
        Expr::TypedString(typed) => {
            let text = match &typed.value.value {
                Value::SingleQuotedString(text) => text.clone(),
                _ => return None,
            };
            let type_name = typed.data_type.to_string().to_ascii_uppercase();
            // Exponent literals (`1e0`) are DOUBLE values, named by value.
            match (type_name.as_str(), text.parse::<f64>()) {
                ("DOUBLE", Ok(value)) => java_double(value),
                _ => format!("{type_name} '{text}'"),
            }
        }
        Expr::Extract { field, expr, .. } => {
            format!(
                "extract({} FROM {})",
                field.to_string().to_ascii_lowercase(),
                spark_name(expr)?
            )
        }
        Expr::Interval(interval) => interval_name(interval)?,
        Expr::Lambda(lambda) => {
            // Spark names lambda parameters namedlambdavariable().
            let params: Vec<Ident> = lambda.params.iter().map(|p| p.name.clone()).collect();
            let mut body = lambda.body.as_ref().clone();
            let _ = sqlparser::ast::visit_expressions_mut(&mut body, |e| {
                if let Expr::Identifier(ident) = e {
                    if params.iter().any(|p| p.value.eq_ignore_ascii_case(&ident.value)) {
                        *ident = Ident::new("namedlambdavariable()");
                    }
                }
                ControlFlow::<()>::Continue(())
            });
            let variables = vec!["namedlambdavariable()"; params.len()].join(", ");
            format!("lambdafunction({}, {variables})", spark_name(&body)?)
        }
        Expr::BinaryOp { left, op, right } => {
            let (l, r) = (spark_name(left)?, spark_name(right)?);
            match op {
                BinaryOperator::NotEq => format!("(NOT ({l} = {r}))"),
                BinaryOperator::StringConcat => format!("concat({l}, {r})"),
                _ => format!("({l} {} {r})", binary_operator(op)?),
            }
        }
        Expr::UnaryOp { op, expr } => match (op, expr.as_ref()) {
            (UnaryOperator::Minus, Expr::Value(value)) => format!("-{}", literal(&value.value)?),
            (UnaryOperator::Minus, inner) => format!("(- {})", spark_name(inner)?),
            (UnaryOperator::Plus, inner) => format!("(+ {})", spark_name(inner)?),
            (UnaryOperator::Not, inner) => format!("(NOT {})", spark_name(inner)?),
            (UnaryOperator::BitwiseNot, inner) => format!("~{}", spark_name(inner)?),
            _ => return None,
        },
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
            let value = spark_name(expr)?;
            let inner = format!(
                "(({value} >= {}) AND ({value} <= {}))",
                spark_name(low)?,
                spark_name(high)?
            );
            negate(inner, *negated)
        }
        Expr::Like {
            negated,
            expr,
            pattern,
            escape_char: None,
            any: false,
        } => {
            let inner = format!("{} LIKE {}", spark_name(expr)?, spark_name(pattern)?);
            if *negated {
                format!("NOT {inner}")
            } else {
                inner
            }
        }
        Expr::RLike {
            negated,
            expr,
            pattern,
            ..
        } => negate(
            format!("RLIKE({}, {})", spark_name(expr)?, spark_name(pattern)?),
            *negated,
        ),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type,
            format: None,
        } => match expr.as_ref() {
            // Spark keeps the column's name for a cast column.
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => spark_name(expr)?,
            _ => format!(
                "CAST({} AS {})",
                spark_name(expr)?,
                data_type.to_string().to_ascii_uppercase()
            ),
        },
        Expr::Cast {
            kind: CastKind::TryCast | CastKind::SafeCast,
            expr,
            data_type,
            format: None,
        } => format!(
            "TRY_CAST({} AS {})",
            spark_name(expr)?,
            data_type.to_string().to_ascii_uppercase()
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
            let (distinct, args) = match &function.args {
                FunctionArguments::None => (false, Vec::new()),
                FunctionArguments::List(list) => {
                    if !list.clauses.is_empty() {
                        return None;
                    }
                    let mut args = Vec::with_capacity(list.args.len());
                    for arg in &list.args {
                        args.push(match arg {
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => argument_name(e)?,
                            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if name == "count" => {
                                "1".to_string()
                            }
                            _ => return None,
                        });
                    }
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
            if function.filter.is_some() || !function.within_group.is_empty() {
                return None;
            }
            let call = function_call(&name, args, distinct)?;
            match &function.over {
                None => call,
                Some(WindowType::WindowSpec(spec)) => {
                    format!("{call} OVER ({})", window_spec(&name, spec)?)
                }
                Some(WindowType::NamedWindow(_)) => return None,
            }
        }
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
                    // A struct field of a function result: `struct(1, 2).col1`.
                    sqlparser::ast::AccessExpr::Dot(Expr::Identifier(field))
                        if matches!(root.as_ref(), Expr::Function(_) | Expr::Struct { .. }) =>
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
    let mut value = match interval.value.as_ref() {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => text.clone(),
            Value::Number(number, _) => number.clone(),
            _ => return None,
        },
        _ => return None,
    };
    match &interval.last_field {
        Some(last) => Some(format!("INTERVAL '{value}' {leading} TO {}", unit(last))),
        None => {
            if matches!(leading.as_str(), "HOUR" | "MINUTE" | "SECOND") {
                let (whole, fraction) = value.split_once('.').unwrap_or((value.as_str(), ""));
                let whole = format!("{whole:0>2}");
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

/// A function argument's name: a cast column keeps its CAST, unlike a
/// top-level cast column (named after the column).
fn argument_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: inner,
            data_type,
            format: None,
        } if matches!(
            inner.as_ref(),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
        ) =>
        {
            Some(format!(
                "CAST({} AS {})",
                spark_name(inner)?,
                data_type.to_string().to_ascii_uppercase()
            ))
        }
        _ => spark_name(expr),
    }
}

/// Java's `Double.toString` for ordinary magnitudes (`1.0`, `0.5`, `1.0E10`).
fn java_double(value: f64) -> String {
    let magnitude = value.abs();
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

/// `name(args)` with Spark's display name and filled-in defaults.
fn function_call(name: &str, mut args: Vec<String>, distinct: bool) -> Option<String> {
    match (name, args.len()) {
        ("percentile_approx" | "approx_percentile", 2) => args.push("10000".into()),
        ("regexp_replace", 3) => args.push("1".into()),
        ("split", 2) => args.push("-1".into()),
        ("round" | "bround", 1) => args.push("0".into()),
        ("percentile", 2) => args.push("1".into()),
        ("aggregate" | "reduce", 3) => {
            args.push("lambdafunction(namedlambdavariable(), namedlambdavariable())".into())
        }
        ("time_bucket", 2) => args.push("TIMESTAMP '1970-01-01 00:00:00'".into()),
        ("months_between", 2) => args.push("true".into()),
        ("div", 2) => return Some(format!("({} div {})", args[0], args[1])),
        // Spark leaves the schema (and options) out of the name.
        ("from_json" | "from_csv", 2 | 3) => args.truncate(1),
        // Spark names calls with their default arguments filled in.
        ("locate" | "position", 2) => args.push("1".into()),
        ("substr" | "substring", 2) => args.push("2147483647".into()),
        ("regexp_instr", 2) => args.push("0".into()),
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
        ("positive", 1) => return Some(format!("(+ {})", args[0])),
        // log(x) is the natural log: Spark shows it as LOG(E(), x).
        ("log", 1) => return Some(format!("LOG(E(), {})", args[0])),
        // mode(x, deterministic): Spark's name for the ordered-set form.
        ("mode", 2) if args[1].eq_ignore_ascii_case("true") => {
            return Some(format!("mode() WITHIN GROUP (ORDER BY {} DESC)", args[0]));
        }
        ("mode", 2) => args.truncate(1),
        _ => {}
    }
    let display = match name {
        "sqrt" => "SQRT",
        "floor" if args.len() == 1 => "FLOOR",
        "ceil" if args.len() == 1 => "CEIL",
        // Spark's math expressions are named in upper case when called by
        // their canonical name (aliases such as `ln`, `sign`, `pow` keep
        // the called name).
        "acos" | "asin" | "atan" | "cbrt" | "cos" | "cosh" | "acosh" | "exp" | "expm1"
        | "log10" | "log1p" | "log2" | "signum" | "sin" | "sinh" | "tan" | "cot" | "tanh"
        | "degrees" | "radians" | "asinh" | "atanh" | "sec" | "csc" | "e" | "pi" | "atan2"
        | "hypot" | "power" => return Some(format!("{}({})", name.to_ascii_uppercase(), args.join(", "))),
        "log" if args.len() == 2 => "LOG",
        "rank" => "RANK",
        "dense_rank" => "DENSE_RANK",
        "percent_rank" => "PERCENT_RANK",
        "cume_dist" => "CUME_DIST",
        "rlike" | "regexp" | "regexp_like" => {
            return (args.len() == 2).then(|| format!("RLIKE({}, {})", args[0], args[1]));
        }
        "if" | "iff" => return (args.len() == 3).then(|| format!("(IF({}))", args.join(", "))),
        // Spark folds these to other expressions with names of their own.
        // uuid(seed) is named uuid() by Spark.
        "uuid" => return Some("uuid()".into()),
        "lag" | "lead" | "nth_value" | "current_timestamp" | "now" | "rand" | "randn" | "uuid"
        | "shuffle" => return None,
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

fn window_spec(function: &str, spec: &sqlparser::ast::WindowSpec) -> Option<String> {
    if spec.window_name.is_some() {
        return None;
    }
    let mut parts = Vec::new();
    if !spec.partition_by.is_empty() {
        parts.push(format!("PARTITION BY {}", names(&spec.partition_by)?));
    }
    if !spec.order_by.is_empty() {
        let mut keys = Vec::with_capacity(spec.order_by.len());
        for key in &spec.order_by {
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
        parts.push(format!("ORDER BY {}", keys.join(", ")));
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
        WindowFrameBound::Preceding(Some(value)) => format!("-{} FOLLOWING", spark_name(value)?),
        WindowFrameBound::Following(Some(value)) => format!("{} FOLLOWING", spark_name(value)?),
    })
}
