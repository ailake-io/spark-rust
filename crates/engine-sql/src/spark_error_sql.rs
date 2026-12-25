//! Spark's analysis errors for SQL text whose DataFusion planning error
//! names types but not the expression: the failing expression is found in
//! the query as written, named as Spark prints it (`toPrettySQL`, see
//! [`crate::spark_names`]), with Spark's origin (`; line L pos P`). Also
//! the fragment a runtime error's `== SQL ==` context points at.

use std::ops::ControlFlow;
use std::str::FromStr;

use datafusion::arrow::datatypes::{DataType, IntervalUnit};
use sqlparser::ast::{
    AccessExpr, BinaryOperator, CastKind, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArguments, GroupByExpr, Ident, OrderByKind, Query, Select, SelectItem, SetExpr,
    SetOperator, Spanned, Subscript, TableFactor, UnaryOperator, Value, Visit, Visitor,
};
use sqlparser::tokenizer::Location;

use crate::spark_names::spark_name;

/// Spark's aggregate functions, space separated.
const AGGREGATES: &str = " any any_value approx_count_distinct array_agg avg bool_and bool_or \
    collect_list collect_set corr count count_if covar_pop covar_samp every first kurtosis last \
    listagg max max_by mean median min min_by mode percentile percentile_approx skewness some \
    stddev stddev_pop stddev_samp string_agg sum try_avg try_sum var_pop var_samp variance ";

/// Every query, SELECT and expression of the text, in source order.
struct Nodes {
    queries: Vec<Query>,
    selects: Vec<Select>,
    exprs: Vec<Expr>,
}

impl Visitor for Nodes {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        self.queries.push(query.clone());
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.selects.push(select.clone());
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        self.exprs.push(expr.clone());
        ControlFlow::Continue(())
    }
}

fn nodes(sql: &str) -> Option<Nodes> {
    // ponytail: every node is cloned (quadratic in nesting); long texts keep the engine message.
    if sql.len() > 64 * 1024 {
        return None;
    }
    let statements = crate::parse_spark_sql(sql)?;
    let mut nodes = Nodes {
        queries: Vec::new(),
        selects: Vec::new(),
        exprs: Vec::new(),
    };
    let _ = statements.visit(&mut nodes);
    Some(nodes)
}

/// Spark's message for the DataFusion planning error `message` of `sql`.
pub fn spark_sql_error(message: &str, sql: &str) -> Option<String> {
    if message.contains("Source table contains ")
        || message.contains("Inconsistent data length across values list")
    {
        return inline_table_error(sql);
    }
    let nodes = nodes(sql)?;
    [
        comparison_error,
        ordering_error,
        number_format_error,
        cast_error,
        filter_error,
        generator_error,
        extract_field_error,
        coalesce_types_error,
        not_error,
        if_error,
        case_error,
        in_error,
        union_error,
        ambiguous_error,
        group_by_error,
        position_aggregate_error,
        where_aggregate_error,
        order_by_zero_error,
        aggregate_filter_error,
    ]
    .iter()
    .find_map(|handler| handler(message, sql, &nodes))
}

/// Byte span of the expression a runtime error comes from, when the query
/// has one candidate: an implicit cast's operation or call, an array
/// subscript, an `element_at` call or the overflowing operation.
pub fn spark_runtime_fragment(message: &str, sql: &str) -> Option<(usize, usize)> {
    let nodes = nodes(sql)?;
    let span = |expr: &Expr| Some((start(sql, expr)?, end(sql, expr)?));
    let mut spans: Vec<(usize, usize)> = if message.starts_with("[CAST_INVALID_INPUT]") {
        let value = between(message, "The value ", " of the type")?;
        let literal = |expr: &Expr| {
            matches!(expr, Expr::Value(v)
                if matches!(&v.value, Value::SingleQuotedString(text) if format!("'{text}'") == value))
        };
        nodes
            .exprs
            .iter()
            .filter(|expr| match expr {
                Expr::BinaryOp { left, op, right } => {
                    matches!(
                        op,
                        BinaryOperator::Plus
                            | BinaryOperator::Minus
                            | BinaryOperator::Multiply
                            | BinaryOperator::Divide
                            | BinaryOperator::Modulo
                            | BinaryOperator::Eq
                            | BinaryOperator::NotEq
                            | BinaryOperator::Lt
                            | BinaryOperator::LtEq
                            | BinaryOperator::Gt
                            | BinaryOperator::GtEq
                            | BinaryOperator::Spaceship
                    ) && (literal(left.as_ref()) || literal(right.as_ref()))
                }
                Expr::Function(function) => {
                    arguments(function).is_some_and(|args| args.into_iter().any(literal))
                }
                _ => false,
            })
            .filter_map(span)
            .collect()
    } else if message.starts_with("[INVALID_ARRAY_INDEX]") {
        nodes
            .exprs
            .iter()
            .filter(|expr| {
                matches!(expr, Expr::CompoundFieldAccess { access_chain, .. }
                    if matches!(access_chain.last(), Some(AccessExpr::Subscript(Subscript::Index { .. }))))
            })
            .filter_map(span)
            .collect()
    } else if message.starts_with("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]") {
        nodes
            .exprs
            .iter()
            .filter(|expr| matches!(expr, Expr::Function(f) if function_name(f) == "element_at"))
            .filter_map(span)
            .collect()
    } else if message.starts_with("[ARITHMETIC_OVERFLOW]") {
        let op = if message.contains("'try_add'") {
            BinaryOperator::Plus
        } else if message.contains("'try_subtract'") {
            BinaryOperator::Minus
        } else if message.contains("'try_multiply'") {
            BinaryOperator::Multiply
        } else {
            return None;
        };
        nodes
            .exprs
            .iter()
            .filter(|expr| matches!(expr, Expr::BinaryOp { op: found, .. } if *found == op))
            .filter_map(span)
            .collect()
    } else {
        return None;
    };
    spans.sort();
    spans.dedup();
    match spans.as_slice() {
        [only] => Some(*only),
        _ => None,
    }
}

/// Spark's `== SQL (line L, position P) ==` block under a runtime error:
/// each query line of `sql[start..end]`, with `^` under the fragment.
pub fn sql_context(sql: &str, start: usize, end: usize) -> String {
    let line_start = sql[..start].rfind('\n').map_or(0, |at| at + 1);
    let mut text = format!(
        "\n== SQL (line {}, position {}) ==\n",
        sql[..start].matches('\n').count() + 1,
        sql[line_start..start].chars().count() + 1
    );
    let mut at = line_start;
    loop {
        let line_end = sql[at..].find('\n').map_or(sql.len(), |offset| at + offset);
        let (from, to) = (start.max(at), end.min(line_end));
        text.push_str(&sql[at..line_end]);
        text.push('\n');
        text.push_str(&" ".repeat(sql[at..from].chars().count()));
        text.push_str(&"^".repeat(sql[from..to.max(from)].chars().count()));
        text.push('\n');
        if line_end >= end || line_end == sql.len() {
            return text;
        }
        at = line_end + 1;
    }
}

/// Spark's `DataType.sql` (`ARRAY<INT>`, `MAP<INT, STRING>`, `STRUCT<a: INT NOT NULL>`).
pub(crate) fn type_sql(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "VOID".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 | DataType::UInt8 => "TINYINT".into(),
        DataType::Int16 | DataType::UInt16 => "SMALLINT".into(),
        DataType::Int32 | DataType::UInt32 => "INT".into(),
        DataType::Int64 | DataType::UInt64 => "BIGINT".into(),
        DataType::Float16 | DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "STRING".into(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "BINARY".into(),
        DataType::Date32 | DataType::Date64 => "DATE".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Time32(_) | DataType::Time64(_) => "TIME(6)".into(),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => format!("DECIMAL({p},{s})"),
        DataType::Interval(IntervalUnit::YearMonth) => "INTERVAL YEAR TO MONTH".into(),
        DataType::Interval(_) | DataType::Duration(_) => "INTERVAL DAY TO SECOND".into(),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => format!("ARRAY<{}>", type_sql(field.data_type())),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "MAP<{}, {}>",
                type_sql(fields[0].data_type()),
                type_sql(fields[1].data_type())
            ),
            other => other.to_string(),
        },
        DataType::Struct(fields) => format!(
            "STRUCT<{}>",
            fields
                .iter()
                .map(|field| format!(
                    "{}: {}{}",
                    quote_if_needed(field.name()),
                    type_sql(field.data_type()),
                    if field.is_nullable() { "" } else { " NOT NULL" }
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        DataType::Dictionary(_, value) => type_sql(value),
        other => other.to_string().to_ascii_uppercase(),
    }
}

/// Spark's `quoteIfNeeded`.
fn quote_if_needed(name: &str) -> String {
    let plain = !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.chars().all(|c| c.is_ascii_digit());
    if plain {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

/// Spark's `ordinalNumber`.
fn ordinal(index: usize) -> String {
    match index {
        0 => "first".into(),
        1 => "second".into(),
        2 => "third".into(),
        index => format!("{}th", index + 1),
    }
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let rest = &text[text.find(start)? + start.len()..];
    Some(&rest[..rest.find(end)?])
}

fn after<'a>(text: &'a str, start: &str) -> Option<&'a str> {
    Some(&text[text.find(start)? + start.len()..])
}

/// An Arrow type as DataFusion's messages print it.
fn arrow_type(text: &str) -> Option<DataType> {
    DataType::from_str(text.trim()).ok()
}

/// A `, ` separated list of Arrow types (whose texts contain `, `).
fn arrow_types(text: &str) -> Option<Vec<DataType>> {
    let mut types = Vec::new();
    let mut rest = text.trim();
    while !rest.is_empty() {
        let cut = rest
            .match_indices(", ")
            .map(|(at, _)| at)
            .chain([rest.len()])
            .find(|&at| arrow_type(&rest[..at]).is_some())?;
        types.push(arrow_type(&rest[..cut])?);
        rest = rest.get(cut + 2..).unwrap_or("");
    }
    Some(types)
}

fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_complex(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Struct(_)
    )
}

/// Byte offset of a sqlparser location (1-based line and character column).
pub(crate) fn offset(sql: &str, location: Location) -> Option<usize> {
    if location.line == 0 || location.column == 0 {
        return None;
    }
    let line_start = match location.line {
        1 => 0,
        line => sql.match_indices('\n').nth(line as usize - 2)?.0 + 1,
    };
    sql[line_start..]
        .char_indices()
        .map(|(at, _)| line_start + at)
        .chain([sql.len()])
        .nth(location.column as usize - 1)
}

/// Spark's origin of the text at `at`: `; line L pos P`.
fn place(sql: &str, at: usize) -> String {
    let before = &sql[..at];
    let line = before.matches('\n').count() + 1;
    let pos = before.rsplit('\n').next().unwrap_or(before).chars().count();
    format!("; line {line} pos {pos}")
}

fn before_space(sql: &str, at: usize) -> usize {
    sql[..at].trim_end().len()
}

fn after_space(sql: &str, at: usize) -> usize {
    sql.len() - sql[at..].trim_start().len()
}

/// Offset of the `)`/`]` closing the bracket at `open`, quoted text skipped.
fn closing(sql: &str, open: usize) -> Option<usize> {
    let mut depth = 0_i32;
    let mut quote = None;
    for (at, c) in sql[open..].char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"' | '`') => quote = Some(c),
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') => {
                depth -= 1;
                if depth == 0 {
                    return Some(open + at);
                }
            }
            _ => {}
        }
    }
    None
}

/// Number of top-level comma separated items of `text` (0 when blank).
fn items(text: &str) -> usize {
    if text.trim().is_empty() {
        return 0;
    }
    let mut depth = 0_i32;
    let mut quote = None;
    let mut count = 1;
    for c in text.chars() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"' | '`') => quote = Some(c),
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') => depth -= 1,
            (None, ',') if depth == 0 => count += 1,
            _ => {}
        }
    }
    count
}

/// Where Spark's origin of `expr` starts: its first token, parentheses and
/// `NOT`/`CAST(` included (sqlparser spans leave them out).
fn start(sql: &str, expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Nested(inner) => {
            let at = before_space(sql, start(sql, inner)?);
            sql[..at].ends_with('(').then(|| at - 1)
        }
        Expr::UnaryOp { op, expr: inner } => {
            let at = before_space(sql, start(sql, inner)?);
            let word = match op {
                UnaryOperator::Not => "NOT",
                UnaryOperator::Minus => "-",
                UnaryOperator::Plus => "+",
                _ => return None,
            };
            let from = at.checked_sub(word.len())?;
            sql.get(from..at)?
                .eq_ignore_ascii_case(word)
                .then_some(from)
        }
        Expr::Cast {
            kind: CastKind::DoubleColon,
            expr: inner,
            ..
        } => start(sql, inner),
        Expr::Cast { expr: inner, .. } => {
            let at = before_space(sql, start(sql, inner)?);
            let at = before_space(sql, sql[..at].strip_suffix('(')?.len());
            let word = sql[..at]
                .trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .len();
            (word < at).then_some(word)
        }
        Expr::BinaryOp { left, .. } => start(sql, left),
        Expr::InList { expr: inner, .. }
        | Expr::Between { expr: inner, .. }
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::Like { expr: inner, .. }
        | Expr::ILike { expr: inner, .. } => start(sql, inner),
        Expr::CompoundFieldAccess { root, .. } => start(sql, root),
        Expr::Case { case_token, .. } => offset(sql, case_token.0.span.start),
        // `DATE '..'`: sqlparser spans only the quoted value.
        Expr::TypedString(typed) => {
            let at = before_space(sql, offset(sql, typed.value.span.start)?);
            let word = sql[..at]
                .trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .len();
            (word < at).then_some(word)
        }
        other => offset(sql, other.span().start),
    }
}

/// Where `expr` ends (exclusive), for the expressions runtime errors name.
fn end(sql: &str, expr: &Expr) -> Option<usize> {
    match expr {
        Expr::Nested(inner) => {
            let at = after_space(sql, end(sql, inner)?);
            sql[at..].starts_with(')').then_some(at + 1)
        }
        Expr::Function(function) if function.over.is_none() => {
            let open = after_space(sql, offset(sql, function.name.span().end)?);
            if !sql[open..].starts_with('(') {
                return None;
            }
            Some(closing(sql, open)? + 1)
        }
        Expr::Cast {
            kind: CastKind::Cast | CastKind::TryCast | CastKind::SafeCast,
            ..
        } => {
            let from = start(sql, expr)?;
            Some(closing(sql, from + sql[from..].find('(')?)? + 1)
        }
        Expr::BinaryOp { right, .. } => end(sql, right),
        Expr::UnaryOp { expr: inner, .. } => end(sql, inner),
        Expr::CompoundFieldAccess { access_chain, .. } => match access_chain.last()? {
            AccessExpr::Subscript(Subscript::Index { index }) => {
                let at = after_space(sql, end(sql, index)?);
                sql[at..].starts_with(']').then_some(at + 1)
            }
            AccessExpr::Dot(_) => offset(sql, expr.span().end),
            AccessExpr::Subscript(_) => None,
        },
        Expr::Value(_)
        | Expr::TypedString(_)
        | Expr::Identifier(_)
        | Expr::CompoundIdentifier(_) => offset(sql, expr.span().end),
        _ => None,
    }
}

fn function_name(function: &Function) -> String {
    function
        .name
        .to_string()
        .to_ascii_lowercase()
        .replace('`', "")
}

/// A call's positional arguments, `None` with other kinds of arguments.
fn arguments(function: &Function) -> Option<Vec<&Expr>> {
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    list.args
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
            _ => None,
        })
        .collect()
}

/// Spark's type of a literal (`1` INT, `'x'` STRING), when `expr` is one.
fn literal_type(expr: &Expr) -> Option<&'static str> {
    match expr {
        Expr::Nested(inner) => literal_type(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => literal_type(inner).filter(|t| *t == "INT" || *t == "BIGINT"),
        Expr::Value(value) => match &value.value {
            Value::Number(text, false) if text.bytes().all(|b| b.is_ascii_digit()) => {
                match text.parse::<i64>() {
                    Ok(n) if i32::try_from(n).is_ok() => Some("INT"),
                    Ok(_) => Some("BIGINT"),
                    Err(_) => None,
                }
            }
            Value::SingleQuotedString(_) | Value::DoubleQuotedString(_) => Some("STRING"),
            Value::Boolean(_) => Some("BOOLEAN"),
            Value::Null => Some("VOID"),
            _ => None,
        },
        _ => None,
    }
}

/// Whether `expr` may have the type `data_type` (false only when its
/// literal or constructor says otherwise).
fn could_be(expr: &Expr, data_type: &DataType) -> bool {
    match expr {
        Expr::Nested(inner) => could_be(inner, data_type),
        Expr::Function(function) => match function_name(function).as_str() {
            "array" => matches!(
                data_type,
                DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
            ),
            "map" => matches!(data_type, DataType::Map(..)),
            "struct" | "named_struct" => matches!(data_type, DataType::Struct(_)),
            _ => true,
        },
        _ => match literal_type(expr) {
            Some("INT" | "BIGINT") => data_type.is_numeric(),
            Some("STRING") => is_text(data_type),
            Some("BOOLEAN") => *data_type == DataType::Boolean,
            Some(_) => *data_type == DataType::Null,
            None => true,
        },
    }
}

/// Whether `expr` is a predicate by its form.
fn looks_boolean(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => looks_boolean(inner),
        Expr::BinaryOp { op, .. } => matches!(
            op,
            BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
                | BinaryOperator::Spaceship
                | BinaryOperator::And
                | BinaryOperator::Or
                | BinaryOperator::Xor
        ),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            ..
        } => true,
        Expr::Value(value) => matches!(value.value, Value::Boolean(_) | Value::Null),
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsDistinctFrom(..)
        | Expr::IsNotDistinctFrom(..)
        | Expr::InList { .. }
        | Expr::InSubquery { .. }
        | Expr::Between { .. }
        | Expr::Like { .. }
        | Expr::ILike { .. }
        | Expr::RLike { .. }
        | Expr::SimilarTo { .. }
        | Expr::Exists { .. }
        | Expr::AnyOp { .. }
        | Expr::AllOp { .. } => true,
        _ => false,
    }
}

fn select_start(sql: &str, select: &Select) -> Option<usize> {
    offset(sql, select.select_token.0.span.start)
}

/// Start of a query body: its first SELECT, or the `(` of a parenthesized one.
fn set_start(sql: &str, set: &SetExpr) -> Option<usize> {
    match set {
        SetExpr::Select(select) => select_start(sql, select),
        SetExpr::SetOperation { left, .. } => set_start(sql, left),
        SetExpr::Query(query) => {
            let inner = set_start(sql, &query.body)?;
            let at = before_space(sql, inner);
            Some(if sql[..at].ends_with('(') {
                at - 1
            } else {
                inner
            })
        }
        _ => None,
    }
}

fn projection(set: &SetExpr) -> Option<&[SelectItem]> {
    match set {
        SetExpr::Select(select) => Some(&select.projection),
        SetExpr::Query(query) => projection(&query.body),
        _ => None,
    }
}

/// A select item's output name (its alias or Spark's name).
fn item_name(item: &SelectItem) -> Option<String> {
    match item {
        SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.clone()),
        SelectItem::UnnamedExpr(expr) => spark_name(expr),
        _ => None,
    }
}

fn group_by_is_empty(select: &Select) -> bool {
    matches!(&select.group_by, GroupByExpr::Expressions(exprs, _) if exprs.is_empty())
}

fn is_aggregate(function: &Function) -> bool {
    function.over.is_none() && AGGREGATES.contains(&format!(" {} ", function_name(function)))
}

/// The outermost aggregate calls of `node`.
fn aggregate_calls<V: Visit>(node: &V) -> Vec<Expr> {
    let mut calls: Vec<Expr> = Vec::new();
    let _ = sqlparser::ast::visit_expressions(node, |expr| {
        if let Expr::Function(function) = expr {
            if is_aggregate(function) && !calls.iter().any(|outer| contains(outer, expr)) {
                calls.push(expr.clone());
            }
        }
        ControlFlow::<()>::Continue(())
    });
    calls
}

fn contains(outer: &Expr, inner: &Expr) -> bool {
    let mut found = false;
    let _ = sqlparser::ast::visit_expressions(outer, |expr| {
        if expr == inner {
            found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    found
}

/// The qualifier Spark's `Expression.sql` gives the columns of a one-relation
/// SELECT (`Some(None)`: unqualified); `None` when not known (joins, tables).
fn qualifier(select: &Select) -> Option<Option<String>> {
    let [from] = select.from.as_slice() else {
        return None;
    };
    if !from.joins.is_empty() {
        return None;
    }
    match &from.relation {
        TableFactor::Derived {
            alias: Some(alias), ..
        }
        | TableFactor::Table {
            alias: Some(alias),
            args: Some(_),
            ..
        } => Some(Some(alias.name.value.clone())),
        TableFactor::Derived { alias: None, .. } => {
            Some(Some("__auto_generated_subquery_name".to_owned()))
        }
        TableFactor::Table {
            alias: None,
            args: Some(_),
            ..
        } => Some(None),
        _ => None,
    }
}

/// Spark's `Expression.sql` of `expr`: its pretty text with qualified columns.
fn qualified_sql(expr: &Expr, qualifier: Option<&str>) -> Option<String> {
    let mut expr = expr.clone();
    if let Some(qualifier) = qualifier {
        let _ = sqlparser::ast::visit_expressions_mut(&mut expr, |expr| {
            if let Expr::Identifier(ident) = expr {
                *ident = Ident::new(format!("{qualifier}.{}", ident.value));
            }
            ControlFlow::<()>::Continue(())
        });
    }
    spark_name(&expr)
}

fn comparison_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(
        message,
        "Cannot infer common argument type for comparison operation ",
    )?;
    let rest = rest.lines().next()?;
    let operators = [
        (">=", BinaryOperator::GtEq),
        ("<=", BinaryOperator::LtEq),
        ("!=", BinaryOperator::NotEq),
        ("<>", BinaryOperator::NotEq),
        ("=", BinaryOperator::Eq),
        (">", BinaryOperator::Gt),
        ("<", BinaryOperator::Lt),
    ];
    let (left_type, op, right_type) = operators.into_iter().find_map(|(symbol, op)| {
        let (left, right) = rest.split_once(&format!(" {symbol} "))?;
        Some((arrow_type(left)?, op, arrow_type(right)?))
    })?;
    // EXCEPT/INTERSECT compare their columns with `=`: not an operator of the text.
    let set_compare = nodes.queries.iter().any(|query| {
        matches!(
            query.body.as_ref(),
            SetExpr::SetOperation {
                op: SetOperator::Except | SetOperator::Intersect | SetOperator::Minus,
                ..
            }
        )
    });
    if set_compare && op == BinaryOperator::Eq {
        return None;
    }
    let (expr, left, right) = nodes.exprs.iter().find_map(|expr| match expr {
        Expr::BinaryOp {
            left,
            op: found,
            right,
        } if *found == op && could_be(left, &left_type) && could_be(right, &right_type) => {
            Some((expr, left, right))
        }
        _ => None,
    })?;
    // Spark's `a != b` is `NOT (a = b)`: the comparison is the `=`.
    let name = match op {
        BinaryOperator::NotEq => spark_name(&Expr::BinaryOp {
            left: left.clone(),
            op: BinaryOperator::Eq,
            right: right.clone(),
        })?,
        _ => spark_name(expr)?,
    };
    Some(format!(
        "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{name}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
        type_sql(&left_type),
        type_sql(&right_type),
        place(sql, start(sql, expr)?)
    ))
}

/// A comparison's INVALID_ORDERING_TYPE: the comparison of the text with
/// that operator (the planner's text renders literals its own way).
fn ordering_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(
        message,
        "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"",
    )?;
    let (_, rest) = rest.split_once("\" due to data type mismatch: The `")?;
    let (symbol, rest) = rest.split_once('`')?;
    let (_, data_type) = rest.split_once(" on type ")?;
    let (data_type, _) = data_type.split_once(". SQLSTATE")?;
    let matches = |op: &BinaryOperator| match symbol {
        "=" => matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq),
        "<=>" => matches!(op, BinaryOperator::Spaceship),
        "<" => matches!(op, BinaryOperator::Lt),
        "<=" => matches!(op, BinaryOperator::LtEq),
        ">" => matches!(op, BinaryOperator::Gt),
        ">=" => matches!(op, BinaryOperator::GtEq),
        _ => false,
    };
    if symbol == "in" {
        // Spark places `x IN (..)` at its IN keyword.
        let (expr, inner) = nodes.exprs.iter().find_map(|expr| match expr {
            Expr::InList { expr: inner, .. } => Some((expr, inner)),
            _ => None,
        })?;
        let after = end(sql, inner)?;
        let at = after + (sql[after..].len() - sql[after..].trim_start().len());
        return Some(format!(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"{}\" due to data type mismatch: The `in` does not support ordering on type {data_type}. SQLSTATE: 42K09{};",
            spark_name(expr)?,
            place(sql, at)
        ));
    }
    let (expr, left, right) = nodes.exprs.iter().find_map(|expr| match expr {
        Expr::BinaryOp { left, op, right } if matches(op) => Some((expr, left, right)),
        _ => None,
    })?;
    let op = match symbol {
        "=" => BinaryOperator::Eq,
        _ => match expr {
            Expr::BinaryOp { op, .. } => op.clone(),
            _ => return None,
        },
    };
    let name = spark_name(&Expr::BinaryOp {
        left: left.clone(),
        op,
        right: right.clone(),
    })?;
    Some(format!(
        "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"{name}\" due to data type mismatch: The `{symbol}` does not support ordering on type {data_type}. SQLSTATE: 42K09{};",
        place(sql, start(sql, expr)?)
    ))
}

/// An invalid `to_number` format is an analysis error: placed at the call.
fn number_format_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let start_at = message.find("[INVALID_FORMAT.")?;
    let message = &message[start_at..];
    if message.starts_with("[INVALID_FORMAT.MISMATCH_INPUT]") || message.contains("; line ") {
        return None;
    }
    let (head, _) = message.split_once("SQLSTATE: 42601")?;
    let call = nodes.exprs.iter().find(|expr| {
        matches!(expr, Expr::Function(function)
            if matches!(function_name(function).as_str(), "to_number" | "try_to_number"))
    })?;
    Some(format!(
        "{head}SQLSTATE: 42601{};",
        place(sql, start(sql, call)?)
    ))
}

fn cast_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "Unsupported CAST from ")?;
    let (source, target) = rest.lines().next()?.split_once(" to ")?;
    let (source, target) = (arrow_type(source)?, arrow_type(target)?);
    if !is_complex(&source) && !is_complex(&target) {
        return None;
    }
    let squash = |text: &str| {
        text.chars()
            .filter(|c| !c.is_whitespace())
            .collect::<String>()
            .to_ascii_uppercase()
            .replace("INTEGER", "INT")
    };
    let wanted = squash(&type_sql(&target));
    let casts: Vec<(&Expr, &Expr, bool)> = nodes
        .exprs
        .iter()
        .filter_map(|expr| match expr {
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => Some((
                expr,
                inner.as_ref(),
                squash(&data_type.to_string()) == wanted,
            )),
            _ => None,
        })
        .collect();
    let (expr, inner) = match casts.iter().find(|(_, _, same)| *same) {
        Some((expr, inner, _)) => (*expr, *inner),
        None => match casts.as_slice() {
            [(expr, inner, _)] => (*expr, *inner),
            _ => return None,
        },
    };
    // Spark names the operand of a cast to a complex type.
    let name = if is_complex(&target) {
        spark_name(inner)?
    } else {
        spark_name(expr)?
    };
    Some(format!(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{name}\" due to data type mismatch: cannot cast \"{}\" to \"{}\". SQLSTATE: 42K09{};",
        type_sql(&source),
        type_sql(&target),
        place(sql, start(sql, expr)?)
    ))
}

fn filter_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "Cannot create filter with non-boolean predicate '")?;
    let (_, data_type) = rest.rsplit_once("' returning ")?;
    let data_type = arrow_type(data_type.lines().next()?)?;
    let (select, filter) = nodes.selects.iter().find_map(|select| {
        let filter = select.selection.as_ref()?;
        (!looks_boolean(filter) && could_be(filter, &data_type)).then_some((select, filter))
    })?;
    let name = spark_name(filter)?;
    Some(format!(
        "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] Cannot resolve \"{name}\" due to data type mismatch: Filter expression \"{name}\" of type \"{}\" is not a boolean. SQLSTATE: 42K09{};",
        type_sql(&data_type),
        place(sql, select_start(sql, select)?)
    ))
}

/// `explode(1)`: the argument must be an ARRAY or a MAP (its type is known
/// for literals only).
fn generator_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("unnest() can only be applied to array, struct and null") {
        return None;
    }
    nodes.exprs.iter().find_map(|expr| {
        let Expr::Function(function) = expr else {
            return None;
        };
        let generator = matches!(
            function_name(function).as_str(),
            "explode" | "explode_outer" | "posexplode" | "posexplode_outer"
        );
        let args = arguments(function).filter(|_| generator)?;
        let [arg] = args.as_slice() else {
            return None;
        };
        let input = literal_type(arg).filter(|t| *t != "VOID")?;
        Some(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the (\"ARRAY\" or \"MAP\") type, however \"{}\" has the type \"{input}\". SQLSTATE: 42K09{};",
            spark_name(expr)?,
            spark_name(arg)?,
            place(sql, lateral_view_start(sql, start(sql, expr)?))
        ))
    })
}

/// `extract(EPOCH FROM ts)`, `date_part('decade', d)`: a field Spark does
/// not extract from that type.
fn extract_field_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "date_part field ")?;
    let part = rest.split(" is not supported for ").next()?;
    nodes.exprs.iter().find_map(|expr| {
        let (written, source, at) = match expr {
            Expr::Extract {
                field,
                expr: source,
                ..
            } => {
                let field = match field {
                    sqlparser::ast::DateTimeField::Custom(ident) => ident.value.clone(),
                    other => other.to_string(),
                };
                let (written, keyword) = crate::spark_names::extract_field_at(sql, &field)?;
                (written.to_owned(), source.as_ref(), keyword)
            }
            Expr::Function(function)
                if matches!(function_name(function).as_str(), "date_part" | "datepart") =>
            {
                let [field, source] = arguments(function)?.try_into().ok()?;
                let Expr::Value(value) = field else {
                    return None;
                };
                let Value::SingleQuotedString(written) = &value.value else {
                    return None;
                };
                (written.clone(), source, start(sql, expr)?)
            }
            _ => return None,
        };
        written.eq_ignore_ascii_case(part).then_some(())?;
        Some(format!(
            "[INVALID_EXTRACT_FIELD] Cannot extract `{written}` from \"{}\". SQLSTATE: 42601{}",
            spark_name(source)?,
            place(sql, at)
        ))
    })
}

/// `coalesce(d, array(1))`: inputs without a common type.
fn coalesce_types_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("Function 'coalesce' user-defined coercion failed") {
        return None;
    }
    let types = between(message, "argument types 'coalesce(", ")'. You might")?;
    let types = arrow_types(types)?;
    // Types Spark widens in either mode are not this error.
    if [true, false]
        .iter()
        .any(|&ansi| crate::spark_cast_rules::branch_target(&types, ansi).is_some())
    {
        return None;
    }
    nodes.exprs.iter().find_map(|expr| {
        let Expr::Function(function) = expr else {
            return None;
        };
        let args = arguments(function).filter(|_| function_name(function) == "coalesce")?;
        (args.len() == types.len()).then_some(())?;
        let shown = types
            .iter()
            .map(|t| format!("\"{}\"", type_sql(t)))
            .collect::<Vec<_>>()
            .join(" or ");
        Some(format!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `coalesce` should all be the same type, but it's ({shown}). SQLSTATE: 42K09{};",
            spark_name(expr)?,
            place(sql, start(sql, expr)?)
        ))
    })
}

/// Spark places a LATERAL VIEW generator's error at `LATERAL`.
fn lateral_view_start(sql: &str, offset: usize) -> usize {
    let before = sql[..offset].trim_end().to_ascii_lowercase();
    let words: Vec<&str> = before.split_whitespace().rev().take(3).collect();
    let keyword = match words.as_slice() {
        ["outer", "view", "lateral", ..] | ["view", "lateral", ..] => "lateral",
        _ => return offset,
    };
    before.rfind(keyword).unwrap_or(offset)
}

/// `"(NOT 1)"`: Spark casts a string operand instead (and fails at runtime).
fn not_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let data_type = after(
        message,
        "Unary operator 'NOT' requires a boolean expression, got ",
    )?;
    let data_type = arrow_type(data_type.lines().next()?)?;
    if is_text(&data_type) {
        return None;
    }
    nodes.exprs.iter().find_map(|expr| match expr {
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: inner,
        } if could_be(inner, &data_type) => Some(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the \"BOOLEAN\" type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
            spark_name(expr)?,
            spark_name(inner)?,
            type_sql(&data_type),
            place(sql, start(sql, expr)?)
        )),
        _ => None,
    })
}

fn if_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let data_type = between(message, "For function 'if' ", " is not a boolean or null")?;
    let data_type = arrow_type(data_type)?;
    if is_text(&data_type) {
        return None;
    }
    nodes.exprs.iter().find_map(|expr| {
        let Expr::Function(function) = expr else {
            return None;
        };
        let args = arguments(function).filter(|_| function_name(function) == "if")?;
        let condition = args.first().filter(|arg| could_be(arg, &data_type))?;
        Some(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the \"BOOLEAN\" type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
            spark_name(expr)?,
            spark_name(condition)?,
            type_sql(&data_type),
            place(sql, start(sql, expr)?)
        ))
    })
}

/// The engine's CASE WHEN check names the type: Spark names the CASE and
/// the condition's position among its children.
fn case_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let shown = after(
        message,
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] CASE WHEN condition requires \"BOOLEAN\" type, however it has the type \"",
    )?;
    let shown = &shown[..shown.find('"')?];
    nodes.exprs.iter().find_map(|expr| {
        let Expr::Case {
            operand: None,
            conditions,
            ..
        } = expr
        else {
            return None;
        };
        let (index, when) = conditions.iter().enumerate().find(|(_, when)| {
            !looks_boolean(&when.condition)
                && literal_type(&when.condition).is_none_or(|t| t == shown)
        })?;
        Some(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The {} parameter requires the \"BOOLEAN\" type, however \"{}\" has the type \"{shown}\". SQLSTATE: 42K09{};",
            spark_name(expr)?,
            ordinal(index),
            spark_name(&when.condition)?,
            place(sql, start(sql, expr)?)
        ))
    })
}

/// `x IN (...)` with values of another type: Spark points at `IN`.
fn in_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "Can not find compatible types to compare ")?;
    let (left, list) = rest.lines().next()?.split_once(" with [")?;
    let left = arrow_type(left)?;
    let list = arrow_types(list.strip_suffix(']')?)?;
    nodes.exprs.iter().find_map(|expr| {
        let Expr::InList {
            expr: value,
            list: values,
            negated: false,
        } = expr
        else {
            return None;
        };
        if values.len() != list.len()
            || !could_be(value, &left)
            || !values.iter().zip(&list).all(|(e, t)| could_be(e, t))
        {
            return None;
        }
        let at = after_space(sql, end(sql, value)?);
        if !sql[at..].get(..2)?.eq_ignore_ascii_case("IN") {
            return None;
        }
        let types = std::iter::once(&left)
            .chain(&list)
            .map(|t| format!("\"{}\"", type_sql(t)))
            .collect::<Vec<_>>()
            .join(", ");
        Some(format!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `in` should all be the same type, but it's [{types}]. SQLSTATE: 42K09{};",
            spark_name(expr)?,
            place(sql, at)
        ))
    })
}

fn union_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(
        message,
        "Incompatible inputs for Union: Previous inputs were of type ",
    )?;
    let (previous, rest) = rest.split_once(", but got incompatible type ")?;
    let (got, column) = rest.rsplit_once(" on column '")?;
    let column = column.rsplit_once('\'')?.0;
    let (previous, got) = (arrow_type(previous)?, arrow_type(got)?);
    fn leaves<'a>(set: &'a SetExpr, out: &mut Vec<&'a SetExpr>) {
        match set {
            SetExpr::SetOperation {
                op: SetOperator::Union,
                left,
                right,
                ..
            } => {
                leaves(left, out);
                leaves(right, out);
            }
            other => out.push(other),
        }
    }
    nodes.queries.iter().find_map(|query| {
        let body = query.body.as_ref();
        if !matches!(body, SetExpr::SetOperation { op: SetOperator::Union, .. }) {
            return None;
        }
        let mut inputs = Vec::new();
        leaves(body, &mut inputs);
        let index = inputs.iter().skip(1).find_map(|input| {
            projection(input)?.iter().position(|item| {
                item_name(item).is_some_and(|name| name.eq_ignore_ascii_case(column))
            })
        })?;
        Some(format!(
            "[INCOMPATIBLE_COLUMN_TYPE] UNION can only be performed on tables with compatible column types. The {} column of the second table is \"{}\" type which is not compatible with \"{}\" at the same column of the first table.. SQLSTATE: 42825{};",
            ordinal(index),
            type_sql(&got),
            type_sql(&previous),
            place(sql, set_start(sql, body)?)
        ))
    })
}

/// The first unqualified reference to `name` in `node`: its offset and text.
fn reference<V: Visit>(sql: &str, node: &V, name: &str) -> Option<(usize, String)> {
    let mut found = None;
    let _ = sqlparser::ast::visit_expressions(node, |expr| {
        if let Expr::Identifier(ident) = expr {
            if ident.value.eq_ignore_ascii_case(name) {
                found = offset(sql, ident.span.start).map(|at| (at, ident.value.clone()));
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    found
}

/// `` `x`.`a` `` when relation `factor` (aliased, with known columns) has column `name`.
fn relation_with(factor: &TableFactor, name: &str) -> Option<String> {
    let (alias, columns) = match factor {
        TableFactor::Derived {
            subquery,
            alias: Some(alias),
            ..
        } => {
            let columns = if alias.columns.is_empty() {
                projection(&subquery.body)?
                    .iter()
                    .map(item_name)
                    .collect::<Option<Vec<_>>>()?
            } else {
                alias.columns.iter().map(|c| c.name.value.clone()).collect()
            };
            (alias, columns)
        }
        TableFactor::Table {
            name: function,
            alias: Some(alias),
            args: Some(_),
            ..
        } => {
            let columns = if !alias.columns.is_empty() {
                alias.columns.iter().map(|c| c.name.value.clone()).collect()
            } else if function.to_string().eq_ignore_ascii_case("range") {
                vec!["id".to_owned()]
            } else {
                return None;
            };
            (alias, columns)
        }
        _ => return None,
    };
    let column = columns.iter().find(|c| c.eq_ignore_ascii_case(name))?;
    Some(format!("`{}`.`{column}`", alias.name.value))
}

fn ambiguous_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let name = after(message, "Ambiguous reference to unqualified field ")?;
    let name = name.split_whitespace().next()?.trim_matches(['"', '.']);
    nodes.selects.iter().find_map(|select| {
        let candidates: Vec<String> = select
            .from
            .iter()
            .flat_map(|from| {
                std::iter::once(&from.relation).chain(from.joins.iter().map(|join| &join.relation))
            })
            .filter_map(|factor| relation_with(factor, name))
            .collect();
        if candidates.len() < 2 {
            return None;
        }
        // Spark resolves the joins, WHERE, GROUP BY and HAVING before the list.
        let (at, written) = select
            .from
            .iter()
            .find_map(|from| reference(sql, &from.joins, name))
            .or_else(|| reference(sql, &select.selection, name))
            .or_else(|| reference(sql, &select.group_by, name))
            .or_else(|| reference(sql, &select.having, name))
            .or_else(|| reference(sql, &select.projection, name))?;
        Some(format!(
            "[AMBIGUOUS_REFERENCE] Reference `{written}` is ambiguous, could be: [{}]. SQLSTATE: 42704{}",
            candidates.join(", "),
            place(sql, at)
        ))
    })
}

/// HAVING without GROUP BY: Spark's MISSING_GROUP_BY, at the SELECT.
fn group_by_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let having = message.contains("HAVING clause references: ")
        && message.contains("must appear in the GROUP BY clause");
    let unplaced = message.starts_with("[MISSING_GROUP_BY]") && !message.contains("; line ");
    if !having && !unplaced {
        return None;
    }
    let select = nodes.selects.iter().find(|select| {
        group_by_is_empty(select) && !select.from.is_empty() && (!having || select.having.is_some())
    })?;
    Some(format!(
        "[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses. SQLSTATE: 42803{};",
        place(sql, select_start(sql, select)?)
    ))
}

/// `GROUP BY 2` naming an aggregate (DataFusion: a duplicate field).
fn position_aggregate_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("Schema contains duplicate unqualified field name") {
        return None;
    }
    nodes.selects.iter().find_map(|select| {
        let GroupByExpr::Expressions(keys, _) = &select.group_by else {
            return None;
        };
        keys.iter().find_map(|key| {
            let Expr::Value(value) = key else {
                return None;
            };
            let Value::Number(text, _) = &value.value else {
                return None;
            };
            let index: usize = text.parse().ok()?;
            let (expr, name) = match select.projection.get(index.checked_sub(1)?)? {
                SelectItem::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
                SelectItem::UnnamedExpr(expr) => (expr, spark_name(expr)?),
                _ => return None,
            };
            if aggregate_calls(expr).is_empty() {
                return None;
            }
            let qualifier = qualifier(select)?;
            Some(format!(
                "[GROUP_BY_POS_AGGREGATE] GROUP BY {index} refers to an expression {} AS {} that contains an aggregate function. Aggregate functions are not allowed in GROUP BY. SQLSTATE: 42903{}",
                qualified_sql(expr, qualifier.as_deref())?,
                quote_if_needed(&name),
                place(sql, offset(sql, value.span.start)?)
            ))
        })
    })
}

fn where_aggregate_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("Aggregate functions are not allowed in the WHERE clause") {
        return None;
    }
    nodes.selects.iter().find_map(|select| {
        let condition = select.selection.as_ref()?;
        let calls = aggregate_calls(condition);
        if calls.is_empty() {
            return None;
        }
        let qualifier = qualifier(select)?;
        let list = calls
            .iter()
            .map(|call| qualified_sql(call, qualifier.as_deref()))
            .collect::<Option<Vec<_>>>()?
            .join(", ");
        Some(format!(
            "[INVALID_WHERE_CONDITION] The WHERE condition \"{}\" contains invalid expressions: {list}.\nRewrite the query to avoid window functions, aggregate functions, and generator functions in the WHERE clause. SQLSTATE: 42903{};",
            spark_name(condition)?,
            place(sql, select_start(sql, select)?)
        ))
    })
}

fn order_by_zero_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("Order by index starts at 1 for column indexes") {
        return None;
    }
    nodes.queries.iter().find_map(|query| {
        let OrderByKind::Expressions(keys) = &query.order_by.as_ref()?.kind else {
            return None;
        };
        let at = keys.iter().find_map(|key| match &key.expr {
            Expr::Value(value) if matches!(&value.value, Value::Number(n, _) if n == "0") => {
                offset(sql, value.span.start)
            }
            _ => None,
        })?;
        let items = projection(&query.body)?;
        if items.iter().any(|item| {
            matches!(
                item,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        }) {
            return None;
        }
        Some(format!(
            "[ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position 0 is not in select list (valid range is [1, {}]). SQLSTATE: 42805{}",
            items.len(),
            place(sql, at)
        ))
    })
}

/// The engine's check names the FILTER as DataFusion prints it: Spark's
/// name and the position of the aggregate call.
fn aggregate_filter_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.starts_with("[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN]") || message.contains("; line ")
    {
        return None;
    }
    nodes.exprs.iter().find_map(|expr| {
        let Expr::Function(function) = expr else {
            return None;
        };
        let filter = function.filter.as_ref().filter(|f| !looks_boolean(f))?;
        Some(format!(
            "[INVALID_AGGREGATE_FILTER.NOT_BOOLEAN] The FILTER expression \"{}\" in an aggregate function is invalid. Expected a FILTER expression of the BOOLEAN type. SQLSTATE: 42903{}",
            spark_name(filter)?,
            place(sql, start(sql, expr)?)
        ))
    })
}

/// `FROM VALUES (...), (...) [AS] t(cols)` whose rows do not match the
/// columns: Spark's ParseException with the inline table's context.
fn inline_table_error(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let values = lower
        .match_indices("values")
        .map(|(at, _)| at)
        .find(|&at| {
            let before = lower[..at].trim_end();
            !lower[..at].ends_with(ident)
                && !lower[at + 6..].starts_with(ident)
                && before.ends_with("from")
                && !before[..before.len() - 4].ends_with(ident)
        })?;
    let mut widths = Vec::new();
    let mut at = after_space(sql, values + 6);
    let rows_end = loop {
        if !sql[at..].starts_with('(') {
            return None;
        }
        let close = closing(sql, at)?;
        widths.push(items(&sql[at + 1..close]));
        let next = after_space(sql, close + 1);
        if !sql[next..].starts_with(',') {
            break close + 1;
        }
        at = after_space(sql, next + 1);
    };
    // The alias: `[AS] name[(columns)]`.
    let mut at = after_space(sql, rows_end);
    if lower[at..].starts_with("as") && !lower[at + 2..].starts_with(ident) {
        at = after_space(sql, at + 2);
    }
    let name_end = at + lower[at..].len() - lower[at..].trim_start_matches(ident).len();
    const CLAUSES: &[&str] = &[
        "where",
        "group",
        "order",
        "limit",
        "join",
        "left",
        "right",
        "inner",
        "cross",
        "full",
        "union",
        "except",
        "intersect",
        "having",
        "window",
        "lateral",
        "natural",
        "on",
        "cluster",
        "distribute",
        "sort",
    ];
    let named = name_end > at && !CLAUSES.contains(&&lower[at..name_end]);
    let open = after_space(sql, name_end);
    let (expected, end) = if named && sql[open..].starts_with('(') {
        let close = closing(sql, open)?;
        (items(&sql[open + 1..close]), close + 1)
    } else if named {
        (*widths.first()?, name_end)
    } else {
        (*widths.first()?, rows_end)
    };
    let (row, found) = widths
        .iter()
        .enumerate()
        .find(|(_, width)| **width != expected)?;
    Some(format!(
        "\n[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Invalid inline table. Inline table expected {expected} columns but found {found} columns in row {row}. SQLSTATE: 42000{}",
        sql_context(sql, values, end)
    ))
}

#[cfg(test)]
mod tests {
    use super::{spark_runtime_fragment, spark_sql_error};

    #[test]
    fn names_the_failing_expression() {
        let error = |message: &str, sql: &str| spark_sql_error(message, sql).unwrap();
        assert_eq!(
            error(
                "Error during planning: Cannot infer common argument type for comparison operation Utf8 > List(Int32, field: 'element')",
                "SELECT 'a' > array(1)"
            ),
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(a > array(1))\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"STRING\" and \"ARRAY<INT>\"). SQLSTATE: 42K09; line 1 pos 7;"
        );
        assert_eq!(
            error(
                "This feature is not implemented: Unsupported CAST from List(Int32, field: 'element') to Int32",
                "SELECT CAST(array(1) AS INT)"
            ),
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"CAST(array(1) AS INT)\" due to data type mismatch: cannot cast \"ARRAY<INT>\" to \"INT\". SQLSTATE: 42K09; line 1 pos 7;"
        );
        assert_eq!(
            error(
                "Error during planning: Cannot create filter with non-boolean predicate 'Utf8(\"x\")' returning Utf8",
                "SELECT * FROM range(3) WHERE id IN (SELECT id FROM range(3) WHERE 'x')"
            ),
            "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] Cannot resolve \"x\" due to data type mismatch: Filter expression \"x\" of type \"STRING\" is not a boolean. SQLSTATE: 42K09; line 1 pos 36;"
        );
        assert_eq!(
            error(
                "Error during planning: unnest() can only be applied to array, struct and null",
                "SELECT 1 FROM range(1) LATERAL VIEW explode(1) t AS x"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"explode(1)\" due to data type mismatch: The first parameter requires the (\"ARRAY\" or \"MAP\") type, however \"1\" has the type \"INT\". SQLSTATE: 42K09; line 1 pos 23;"
        );
        assert_eq!(
            error(
                "Error during planning: Unary operator 'NOT' requires a boolean expression, got Int64",
                "SELECT id FROM range(3) WHERE NOT id"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"(NOT id)\" due to data type mismatch: The first parameter requires the \"BOOLEAN\" type, however \"id\" has the type \"BIGINT\". SQLSTATE: 42K09; line 1 pos 30;"
        );
        assert_eq!(
            error(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] CASE WHEN condition requires \"BOOLEAN\" type, however it has the type \"INT\"",
                "SELECT CASE WHEN 1 > 0 THEN 1 WHEN 2 THEN 3 END"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"CASE WHEN (1 > 0) THEN 1 WHEN 2 THEN 3 END\" due to data type mismatch: The second parameter requires the \"BOOLEAN\" type, however \"2\" has the type \"INT\". SQLSTATE: 42K09; line 1 pos 7;"
        );
        assert_eq!(
            error(
                "Error during planning: Can not find compatible types to compare Int64 with [List(Int32, field: 'element')]",
                "SELECT id FROM range(3) WHERE id IN (array(1))"
            ),
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"(id IN (array(1)))\" due to data type mismatch: Input to `in` should all be the same type, but it's [\"BIGINT\", \"ARRAY<INT>\"]. SQLSTATE: 42K09; line 1 pos 33;"
        );
        assert_eq!(
            error(
                "Error during planning: Incompatible inputs for Union: Previous inputs were of type Utf8, but got incompatible type List(Int32, field: 'element') on column 'array(1)'",
                "SELECT 1 a, 'x' b UNION SELECT 2, array(1)"
            ),
            "[INCOMPATIBLE_COLUMN_TYPE] UNION can only be performed on tables with compatible column types. The second column of the second table is \"ARRAY<INT>\" type which is not compatible with \"STRING\" at the same column of the first table.. SQLSTATE: 42825; line 1 pos 0;"
        );
        assert_eq!(
            error(
                "Schema error: Ambiguous reference to unqualified field a",
                "SELECT a FROM range(1) x(a) JOIN range(1) y(a) WHERE a = 1"
            ),
            "[AMBIGUOUS_REFERENCE] Reference `a` is ambiguous, could be: [`x`.`a`, `y`.`a`]. SQLSTATE: 42704; line 1 pos 53"
        );
        assert_eq!(
            error(
                "Schema error: Schema contains duplicate unqualified field name \"sum(t.id)\"",
                "SELECT id, sum(id) AS s FROM range(3) t GROUP BY 2"
            ),
            "[GROUP_BY_POS_AGGREGATE] GROUP BY 2 refers to an expression sum(t.id) AS s that contains an aggregate function. Aggregate functions are not allowed in GROUP BY. SQLSTATE: 42903; line 1 pos 49"
        );
        assert_eq!(
            error(
                "Error during planning: Aggregate functions are not allowed in the WHERE clause. Consider using HAVING instead",
                "SELECT a FROM (SELECT 1 a) WHERE sum(a) > 1"
            ),
            "[INVALID_WHERE_CONDITION] The WHERE condition \"(sum(a) > 1)\" contains invalid expressions: sum(__auto_generated_subquery_name.a).\nRewrite the query to avoid window functions, aggregate functions, and generator functions in the WHERE clause. SQLSTATE: 42903; line 1 pos 0;"
        );
        assert_eq!(
            error(
                "Error during planning: Order by index starts at 1 for column indexes",
                "SELECT id, id FROM range(3) ORDER BY 0"
            ),
            "[ORDER_BY_POS_OUT_OF_RANGE] ORDER BY position 0 is not in select list (valid range is [1, 2]). SQLSTATE: 42805; line 1 pos 37"
        );
        assert_eq!(
            error(
                "Error during planning: HAVING clause references: a > CAST(Int64(1) AS Int32) must appear in the GROUP BY clause or be used in an aggregate function",
                "SELECT a FROM (SELECT 1 a) HAVING a > 1"
            ),
            "[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses. SQLSTATE: 42803; line 1 pos 0;"
        );
        assert_eq!(
            error(
                "Error during planning: Source table contains 1 columns but only 2 names given as column alias",
                "SELECT * FROM VALUES (1) t(a, b)"
            ),
            "\n[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Invalid inline table. Inline table expected 2 columns but found 1 columns in row 0. SQLSTATE: 42000\n== SQL (line 1, position 15) ==\nSELECT * FROM VALUES (1) t(a, b)\n              ^^^^^^^^^^^^^^^^^^\n"
        );
    }

    #[test]
    fn coalesce_without_common_type() {
        assert!(spark_sql_error(
            "Error during planning: Execution error: Function 'coalesce' user-defined coercion failed with: Execution error: Fail to find the coerced type, errors: Execution error: Expect to get struct but got Date32. No function matches the given name and argument types 'coalesce(Date32, List(non-null Int32, field: 'element'))'. You might need to add explicit type casts.\n\tCandidate functions:\n\tcoalesce(UserDefined)",
            "SELECT coalesce(d, array(1)) FROM VALUES (DATE'2024-01-01') AS t(d)"
        )
        .is_some());
        assert_eq!(
            spark_sql_error(
                "Error during planning: Execution error: Function 'coalesce' user-defined coercion failed with: Execution error: Fail to find the coerced type. No function matches the given name and argument types 'coalesce(Date32, List(non-null Int32, field: 'element'))'. You might need to add explicit type casts.",
                "SELECT coalesce(d, array(1)) FROM t"
            )
            .as_deref(),
            Some("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"coalesce(d, array(1))\" due to data type mismatch: Input to `coalesce` should all be the same type, but it's (\"DATE\" or \"ARRAY<INT>\"). SQLSTATE: 42K09; line 1 pos 7;")
        );
    }

    #[test]
    fn runtime_fragments() {
        let fragment = |message: &str, sql: &str| {
            spark_runtime_fragment(message, sql).map(|(start, end)| sql[start..end].to_owned())
        };
        assert_eq!(
            fragment("[CAST_INVALID_INPUT] The value 'a' of the type \"STRING\" cannot be cast to \"BIGINT\" because it is malformed.", "SELECT 1 + 'a'").as_deref(),
            Some("1 + 'a'")
        );
        assert_eq!(
            fragment("[CAST_INVALID_INPUT] The value 'x' of the type \"STRING\" cannot be cast to \"TIMESTAMP\" because it is malformed.", "SELECT to_timestamp('x')").as_deref(),
            Some("to_timestamp('x')")
        );
        assert_eq!(
            fragment("[CAST_INVALID_INPUT] The value 'bad' of the type \"STRING\" cannot be cast to \"DATE\" because it is malformed.", "SELECT DATE'2024-01-01' = 'bad'").as_deref(),
            Some("DATE'2024-01-01' = 'bad'")
        );
        assert_eq!(
            fragment(
                "[INVALID_ARRAY_INDEX] The index 5 is out of bounds.",
                "SELECT array(1,2)[5]"
            )
            .as_deref(),
            Some("array(1,2)[5]")
        );
        assert_eq!(
            fragment("[ARITHMETIC_OVERFLOW] overflow. Use 'try_add' to tolerate overflow and return NULL instead.", "SELECT sum(id + 9223372036854775807) FROM range(3)").as_deref(),
            Some("id + 9223372036854775807")
        );
        assert_eq!(
            fragment("[ARITHMETIC_OVERFLOW] overflow. Use 'try_subtract' to tolerate overflow and return NULL instead.", "SELECT 2147483647 - (-1)").as_deref(),
            Some("2147483647 - (-1)")
        );
    }
}
