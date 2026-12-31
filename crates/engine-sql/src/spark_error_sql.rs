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
    // `exists(arr, x -> ..)` parses as a call once spelled `array_any_match`
    // (positions after it shift).
    let rewritten;
    let (sql, nodes) = match nodes(sql) {
        Some(nodes) => (sql, nodes),
        None => {
            rewritten = crate::exists_lambda_rewrite::rewrite_exists_lambda(sql)?;
            (rewritten.as_str(), nodes(&rewritten)?)
        }
    };
    [
        comparison_error,
        ordering_error,
        number_format_error,
        cast_error,
        filter_error,
        generator_error,
        extract_field_error,
        struct_field_error,
        indeterminate_collation_error,
        coalesce_types_error,
        not_error,
        if_error,
        case_error,
        in_error,
        union_error,
        set_operation_error,
        logical_error,
        arithmetic_error,
        between_error,
        concat_error,
        unary_error,
        function_input_error,
        signature_input_error,
        raw_struct_field_error,
        date_part_error,
        nullif_error,
        time_type_error,
        try_arithmetic_error,
        string_concat_error,
        struct_index_error,
        lambda_input_error,
        coercion_input_error,
        raw_logical_error,
        raw_sign_error,
        table_input_error,
        array_diff_types_error,
        element_at_index_error,
        ambiguous_error,
        group_by_error,
        position_aggregate_error,
        where_aggregate_error,
        order_by_zero_error,
        aggregate_filter_error,
        raw_diff_types_error,
        named_error,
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
    // INTERSECT / EXCEPT cast their columns: the origin is the whole query.
    let set_cast = message.starts_with("[CAST_INVALID_INPUT]")
        && nodes.queries.iter().any(|query| {
            matches!(
                query.body.as_ref(),
                SetExpr::SetOperation {
                    op: SetOperator::Except | SetOperator::Intersect | SetOperator::Minus,
                    ..
                }
            )
        });
    if set_cast {
        let text = sql.trim_end().trim_end_matches(';').trim_end();
        let from = sql.len() - sql.trim_start().len();
        return Some((from, text.len()));
    }
    let mut spans: Vec<(usize, usize)> = if message.starts_with("[CAST_INVALID_INPUT]") {
        let value = between(message, "The value ", " of the type")?;
        let literal = |expr: &Expr| {
            matches!(expr, Expr::Value(v)
                if matches!(&v.value, Value::SingleQuotedString(text) if format!("'{text}'") == value))
        };
        let found: Vec<(usize, usize)> = nodes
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
                            | BinaryOperator::And
                            | BinaryOperator::Or
                    ) && (literal(left.as_ref()) || literal(right.as_ref()))
                }
                Expr::UnaryOp {
                    op: UnaryOperator::Not | UnaryOperator::Minus | UnaryOperator::Plus,
                    expr: inner,
                } => literal(inner.as_ref()),
                Expr::Function(function) => {
                    arguments(function).is_some_and(|args| args.into_iter().any(literal))
                }
                _ => false,
            })
            .filter_map(span)
            .chain(nodes.exprs.iter().filter_map(|expr| match expr {
                // Spark's origin of BETWEEN starts at the keyword.
                Expr::Between { low, high, .. } if literal(low) || literal(high) => {
                    let from = start(sql, expr)?;
                    let keyword = sql.get(from..)?.to_ascii_uppercase().find("BETWEEN")? + from;
                    Some((keyword, end(sql, expr)?))
                }
                _ => None,
            }))
            .collect::<Vec<_>>();
        if found.is_empty() {
            // A column's value: the one call or operator taking a column
            // (calls taking text as it is cast nothing).
            let origins = column_cast_origins(&nodes);
            let casting: Vec<&Expr> = origins
                .iter()
                .copied()
                .filter(|expr| match expr {
                    Expr::Function(function) => !TEXT_NATIVE.contains(&function_name(function).as_str()),
                    _ => true,
                })
                .collect();
            let origins = if casting.is_empty() { origins } else { casting };
            origins.into_iter().filter_map(span).collect()
        } else {
            found
        }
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

/// Functions that take a STRING argument as it is (no implicit cast).
const TEXT_NATIVE: &[&str] = &[
    "upper", "lower", "ucase", "lcase", "length", "char_length", "character_length", "len", "concat",
    "concat_ws", "substring", "substr", "trim", "ltrim", "rtrim", "btrim", "lpad", "rpad", "replace",
    "reverse", "initcap", "split", "regexp_replace", "regexp_extract", "translate", "instr", "locate",
    "position", "left", "right", "contains", "startswith", "endswith", "like", "rlike", "coalesce",
    "nvl", "ifnull", "count", "first", "last", "min", "max", "collect_list", "collect_set", "md5",
    "sha1", "sha2", "crc32", "hash", "xxhash64", "base64", "ascii", "string", "typeof", "isnull",
    "isnotnull", "octet_length", "bit_length", "repeat", "format_string", "printf", "lcase",
];

/// The calls and arithmetic/comparison operators taking a column directly
/// (where Spark's implicit cast of a column value has its origin).
fn column_cast_origins(nodes: &Nodes) -> Vec<&Expr> {
    let column = |expr: &Expr| matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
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
                ) && (column(left) || column(right))
            }
            Expr::Function(function) => arguments(function).is_some_and(|args| args.into_iter().any(column)),
            _ => false,
        })
        .collect()
}

/// Spark's `== SQL (line L, position P) ==` block under a runtime error:
/// each query line of `sql[start..end]`, with `^` under the fragment.
pub fn sql_context(sql: &str, start: usize, end: usize) -> String {
    // Spark's `SQLQueryContext.summary`: the fragment's lines with at most
    // 32 characters around it (`...` where cut), in characters.
    const EXTRA: isize = 32;
    let line_start = sql[..start].rfind('\n').map_or(0, |at| at + 1);
    let mut out = format!(
        "\n== SQL (line {}, position {}) ==\n",
        sql[..start].matches('\n').count() + 1,
        sql[line_start..start].chars().count() + 1
    );
    let text: Vec<char> = sql.chars().collect();
    let len = text.len() as isize;
    let start = sql[..start].chars().count() as isize;
    let stop = (sql[..end.max(1)].chars().count() as isize - 1).clamp(start, (len - 1).max(start));
    let mut first = start;
    while first >= 0 && start - first <= EXTRA && text.get(first as usize) != Some(&'\n') {
        first -= 1;
    }
    let start_cut = start - first > EXTRA;
    let mut last = stop;
    while last < len && last - stop <= EXTRA && text[last as usize] != '\n' {
        last += 1;
    }
    let stop_cut = last - stop > EXTRA;
    let mut shown = String::new();
    if start_cut {
        shown.push_str("...");
    }
    shown.extend(&text[(first + 1) as usize..last.max(first + 1) as usize]);
    if stop_cut {
        shown.push_str("...");
    }
    let mut index = if start_cut { first - 3 } else { first };
    for line in shown.split('\n') {
        out.push_str(line);
        out.push('\n');
        index += 1;
        for _ in line.chars() {
            if index < start {
                out.push(' ');
            } else if index <= stop {
                out.push('^');
            }
            index += 1;
        }
        out.push('\n');
    }
    out
}

/// Spark's `DataType.sql` (`ARRAY<INT>`, `MAP<INT, STRING>`, `STRUCT<a: INT NOT NULL>`).
pub fn type_sql(data_type: &DataType) -> String {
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
        | DataType::FixedSizeList(field, _) => format!("ARRAY<{}>", field_type_sql(field)),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "MAP<{}, {}>",
                field_type_sql(&fields[0]),
                field_type_sql(&fields[1])
            ),
            other => other.to_string(),
        },
        data_type if crate::spark_geo::geo_type_info(data_type).is_some() => {
            crate::spark_geo::geo_type_name(data_type).unwrap_or_default().to_uppercase()
        }
        DataType::Struct(fields) => format!(
            "STRUCT<{}>",
            fields
                .iter()
                .map(|field| format!(
                    "{}: {}{}",
                    quote_if_needed(field.name()),
                    field_type_sql(field),
                    if field.is_nullable() { "" } else { " NOT NULL" }
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        DataType::Dictionary(_, value) => type_sql(value),
        other => other.to_string().to_ascii_uppercase(),
    }
}

/// A nested field's type, its collation included (`STRING COLLATE UTF8_LCASE`).
fn field_type_sql(field: &datafusion::arrow::datatypes::Field) -> String {
    match field.metadata().get(crate::spark_collation::COLLATION_METADATA_KEY) {
        Some(name) => format!("{} COLLATE {name}", type_sql(field.data_type())),
        None => type_sql(field.data_type()),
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
pub(crate) fn ordinal(index: usize) -> String {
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
        // `substring(x, 1)` / `trim(x)`: sqlparser spans only the argument;
        // the call starts at the word before its `(`.
        Expr::Substring { expr: inner, .. } | Expr::Trim { expr: inner, trim_where: None, .. } => {
            let at = before_space(sql, start(sql, inner)?);
            let open = sql[..at].strip_suffix('(')?;
            let open = open.trim_end();
            let word = open.len() - open.trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_').len();
            (word > 0).then(|| open.len() - word)
        }
        // `struct(1)`: sqlparser spans only the values.
        Expr::Struct { values, .. } => {
            let at = before_space(sql, start(sql, values.first()?)?);
            let at = before_space(sql, sql[..at].strip_suffix('(')?.len());
            let word = sql[..at]
                .trim_end_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .len();
            (word < at).then_some(word)
        }
        // `CEIL(x)`: sqlparser spans only the argument, as for casts.
        Expr::Cast { expr: inner, .. } | Expr::Ceil { expr: inner, .. } | Expr::Floor { expr: inner, .. } => {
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
        Expr::BinaryOp { right, .. } | Expr::Between { high: right, .. } => end(sql, right),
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

pub(crate) fn group_by_is_empty(select: &Select) -> bool {
    matches!(&select.group_by, GroupByExpr::Expressions(exprs, _) if exprs.is_empty())
}

pub(crate) fn is_aggregate(function: &Function) -> bool {
    function.over.is_none() && AGGREGATES.contains(&format!(" {} ", function_name(function)))
}

pub(crate) fn has_aggregate<V: Visit>(node: &V) -> bool {
    !aggregate_calls(node).is_empty()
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
    let (left_type, op, right_type) = std::iter::once(("IS NOT DISTINCT FROM", BinaryOperator::Spaceship))
        .chain(operators)
        .find_map(|(symbol, op)| {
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

/// Spark's functions that are a CAST of their one argument.
const CAST_FUNCTIONS: &[&str] = &[
    "date", "timestamp", "int", "bigint", "smallint", "tinyint", "double", "float", "boolean",
    "binary", "decimal", "string",
];

fn cast_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    // Refused at planning (Spark's ANSI cast table): name and place the cast.
    let refused = [
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"",
        "[DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION] Cannot resolve \"",
        "[DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION] Cannot resolve \"",
    ]
    .iter()
    .find_map(|prefix| message.find(prefix));
    if let Some(at) = refused {
        let (message, _) = message[at..].split_once(" SQLSTATE: 42K09")?;
        let named = between(message, "Cannot resolve \"", "\" due")?;
        if message.contains("; line ") || !(named.starts_with("CAST(") || named.starts_with("TRY_CAST(")) {
            return None;
        }
        let casts: Vec<&Expr> =
            nodes.exprs.iter().filter(|expr| matches!(expr, Expr::Cast { .. })).collect();
        let (name, at) = match casts.iter().find(|expr| spark_name(expr).as_deref() == Some(named)) {
            Some(expr) => (named.to_owned(), start(sql, expr)?),
            None => match casts.as_slice() {
                [expr] => (spark_name(expr)?, start(sql, expr)?),
                // `date(1)`: Spark names the argument of the cast function.
                [] => {
                    let mut calls = nodes.exprs.iter().filter_map(|expr| match expr {
                        Expr::Function(function) if CAST_FUNCTIONS.contains(&function_name(function).as_str()) => {
                            Some((expr, function))
                        }
                        _ => None,
                    });
                    let (Some((expr, function)), None) = (calls.next(), calls.next()) else {
                        return None;
                    };
                    let FunctionArguments::List(list) = &function.args else {
                        return None;
                    };
                    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = list.args.as_slice() else {
                        return None;
                    };
                    (spark_name(arg)?, start(sql, expr)?)
                }
                _ => return None,
            },
        };
        return Some(format!(
            "{} SQLSTATE: 42K09{};",
            message.replacen(named, &name, 1),
            place(sql, at)
        ));
    }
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
    // `int(arr)`: Spark names the operand.
    let mut calls = nodes.exprs.iter().filter_map(|expr| match expr {
        Expr::Function(function) if CAST_FUNCTIONS.contains(&function_name(function).as_str()) => {
            match arguments(function)?.as_slice() {
                [arg] => Some((expr, *arg)),
                _ => None,
            }
        }
        _ => None,
    });
    if let (Some((expr, arg)), None) = (calls.next(), calls.next()) {
        return Some(format!(
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{}\" due to data type mismatch: cannot cast \"{}\" to \"{}\". SQLSTATE: 42K09{};",
            spark_name(arg)?,
            type_sql(&source),
            type_sql(&target),
            place(sql, start(sql, expr)?)
        ));
    }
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

/// Struct field errors from the field planner: Spark places them at the
/// compound identifier (`s.z`) that names the field.
fn struct_field_error(message: &str, sql: &str, _nodes: &Nodes) -> Option<String> {
    let name = after(message, "[FIELD_NOT_FOUND] No such struct field `")
        .or_else(|| after(message, "[AMBIGUOUS_REFERENCE_TO_FIELDS] Ambiguous reference to the field `"))?
        .split('`')
        .next()?;
    if message.contains("; line ") {
        return None;
    }
    let statements = crate::spark_names::parse_spark_sql(sql)?;
    let mut found = None;
    let _ = sqlparser::ast::visit_expressions(&statements, |expr| {
        if let Expr::CompoundIdentifier(parts) = expr {
            if parts.iter().skip(1).any(|part| part.value == name) {
                found = parts.first().and_then(|first| offset(sql, first.span.start));
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    let at = found?;
    let start = message.find('[').unwrap_or(0);
    Some(format!("{}{}", message[start..].trim_end(), place(sql, at)))
}

/// `a = b` of differently collated columns: placed at the named expression.
fn indeterminate_collation_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let name = between(message, "[INDETERMINATE_COLLATION_IN_EXPRESSION] Data type of \"", "\" has")
        .or_else(|| {
            message
                .contains("can't be \"MAP\" or \"COLLATED STRING\" type data")
                .then(|| between(message, "Cannot resolve \"", "\" due"))
                .flatten()
        })?;
    if message.contains("; line ") {
        return None;
    }
    let expr = nodes.exprs.iter().find(|e| crate::spark_names::spark_name(e).as_deref() == Some(name))?;
    let at = start(sql, expr)?;
    let begin = message.find('[').unwrap_or(0);
    Some(format!("{}{}", message[begin..].trim_end(), place(sql, at)))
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
    let data_type = arrow_type(data_type.lines().next()?.split(". No function").next()?)?;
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

/// The analyzer's AND / OR type errors: named from the SQL, at the operation.
fn logical_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let start_at = ["[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] ", "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] "]
        .iter()
        .find_map(|class| message.find(class))?;
    let message = message[start_at..].lines().next()?;
    if message.contains("; line ") {
        return None;
    }
    let name = between(message, "Cannot resolve \"", "\" due to")?;
    // `x BETWEEN a AND b` compares a common reference to x, at BETWEEN.
    if name.starts_with("(commonexpressionref() ") {
        let expr = nodes.exprs.iter().find(|expr| matches!(expr, Expr::Between { .. }))?;
        let at = start(sql, expr)?;
        let keyword = sql.to_ascii_uppercase()[at..].find("BETWEEN")? + at;
        return Some(format!("{message}{};", place(sql, keyword)));
    }
    let op = if name.contains(" AND ") {
        Some(BinaryOperator::And)
    } else if name.contains(" OR ") {
        Some(BinaryOperator::Or)
    } else {
        None
    };
    let binary = |expr: &&Expr| match (expr, &op) {
        (Expr::BinaryOp { op: found, .. }, Some(op)) => found == op,
        (Expr::BinaryOp { .. }, None) => true,
        _ => false,
    };
    let named = nodes
        .exprs
        .iter()
        .filter(binary)
        .find(|expr| spark_name(expr).is_some_and(|written| written == name));
    let expr = match (named, op.is_some()) {
        (Some(expr), _) => expr,
        (None, true) => nodes.exprs.iter().find(binary)?,
        // `CASE x WHEN v`: Spark compares `x = v`, placed at the CASE.
        (None, false) => {
            let mut cases = nodes
                .exprs
                .iter()
                .filter(|expr| matches!(expr, Expr::Case { operand: Some(_), .. }));
            let (Some(case), None) = (cases.next(), cases.next()) else {
                return None;
            };
            return Some(format!("{message}{};", place(sql, start(sql, case)?)));
        }
    };
    Some(format!(
        "{};",
        message.replacen(name, &spark_name(expr)?, 1) + &place(sql, start(sql, expr)?)
    ))
}

/// Split `text` at the first top-level `separator` whose two sides are
/// Arrow types (their texts contain separators).
fn split_types(text: &str, separator: &str) -> Option<(DataType, DataType)> {
    text.match_indices(separator).find_map(|(at, _)| {
        Some((arrow_type(&text[..at])?, arrow_type(&text[at + separator.len()..])?))
    })
}

/// `named_struct('a', 1) + 1`: DataFusion's arithmetic coercion error.
fn arithmetic_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if let Some(rest) = after(message, "div expects integral or decimal arguments, got ") {
        // `a div b`: Spark casts integers to BIGINT first.
        let (left, right) = split_types(rest.split(". No function").next()?, " and ")?;
        let shown = |t: DataType| if t.is_integer() { DataType::Int64 } else { t };
        let expr = nodes.exprs.iter().find(|expr| match expr {
            Expr::BinaryOp { op, .. } => matches!(op, BinaryOperator::MyIntegerDivide | BinaryOperator::DuckIntegerDivide),
            Expr::Function(function) => function_name(function).eq_ignore_ascii_case("div"),
            _ => false,
        })?;
        return Some(format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
            spark_name(expr)?,
            type_sql(&shown(left)),
            type_sql(&shown(right)),
            place(sql, start(sql, expr)?)
        ));
    }
    let rest = between(message, "Cannot coerce arithmetic expression ", " to valid types")
        .or_else(|| between(message, "Cannot get result type for temporal operation ", ": "))?;
    let operators = [
        (" + ", BinaryOperator::Plus),
        (" - ", BinaryOperator::Minus),
        (" * ", BinaryOperator::Multiply),
        (" / ", BinaryOperator::Divide),
        (" % ", BinaryOperator::Modulo),
    ];
    let (left_type, op, right_type) = operators.into_iter().find_map(|(symbol, op)| {
        let (left, right) = split_types(rest, symbol)?;
        Some((left, op, right))
    })?;
    let expr = nodes.exprs.iter().find(|expr| {
        matches!(expr, Expr::BinaryOp { left, op: found, right }
            if *found == op && could_be(left, &left_type) && could_be(right, &right_type))
    })?;
    // `ts - 1`: Spark's timestamp difference wants a second timestamp.
    if let (Expr::BinaryOp { right, .. }, BinaryOperator::Minus, DataType::Timestamp(..)) = (expr, &op, &left_type) {
        if right_type.is_numeric() || right_type == DataType::Boolean {
            return Some(format!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The second parameter requires the (\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\" or \"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\") type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
                spark_name(expr)?,
                spark_name(right)?,
                type_sql(&right_type),
                place(sql, start(sql, expr)?)
            ));
        }
    }
    Some(format!(
        "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
        spark_name(expr)?,
        type_sql(&left_type),
        type_sql(&right_type),
        place(sql, start(sql, expr)?)
    ))
}

/// BETWEEN with incompatible bounds: Spark compares `expr >= low` and then
/// `expr <= high`, the expression shown as `commonexpressionref()`.
fn between_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = between(message, "Failed to coerce types ", " in BETWEEN expression")?;
    // `A, B and C` (the three types) or `A and B` (the value and its low bound).
    let (value, low, high) = match rest
        .match_indices(" and ")
        .find_map(|(at, _)| Some((split_types(&rest[..at], ", ")?, arrow_type(&rest[at + 5..])?)))
    {
        Some(((value, low), high)) => (value, low, high),
        None => {
            let (value, low) = split_types(rest, " and ")?;
            (value, low, DataType::Null)
        }
    };
    let fails = |a: &DataType, b: &DataType| {
        datafusion::logical_expr::type_coercion::binary::comparison_coercion(a, b).is_none()
    };
    let (expr, low_expr, high_expr) = nodes.exprs.iter().find_map(|expr| match expr {
        Expr::Between { low, high, .. } => Some((expr, low, high)),
        _ => None,
    })?;
    let (symbol, bound, bound_type) = if fails(&value, &low) {
        (">=", low_expr, low)
    } else {
        ("<=", high_expr, high)
    };
    let keyword = sql.to_ascii_uppercase()[start(sql, expr)?..].find("BETWEEN")? + start(sql, expr)?;
    Some(format!(
        "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(commonexpressionref() {symbol} {})\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
        spark_name(bound)?,
        type_sql(&value),
        type_sql(&bound_type),
        place(sql, keyword)
    ))
}

/// `'a' || array(1)`: DataFusion plans `||` with an array as array_prepend /
/// array_append; Spark's concat wants one type.
fn concat_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    // `concat(array, string)`: DataFusion's own concat.
    if message.contains("concat requires all inputs to be arrays when any input is an array") {
        let types = arrow_types(between(message, "argument types 'concat(", ")'. ")?)?;
        let expr = nodes
            .exprs
            .iter()
            .find(|expr| matches!(expr, Expr::Function(f) if function_name(f) == "concat"))?;
        let mut shown: Vec<String> = Vec::new();
        for t in &types {
            let text = format!("\"{}\"", type_sql(t));
            if !shown.contains(&text) {
                shown.push(text);
            }
        }
        return Some(format!(
            "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `concat` should all be the same type, but it's ({}). SQLSTATE: 42K09{};",
            spark_name(expr)?,
            shown.join(" or "),
            place(sql, start(sql, expr)?)
        ));
    }
    let rest = after(message, "Failed to coerce arguments to satisfy a call to 'array_")?;
    let types = between(rest, "coercion from ", " to the signature")?;
    let (left, right) = split_types(types, ", ")?;
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::BinaryOp { op: BinaryOperator::StringConcat, .. }))?;
    let Expr::BinaryOp { left: l, right: r, .. } = expr else {
        return None;
    };
    Some(format!(
        "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"concat({}, {})\" due to data type mismatch: Input to `concat` should all be the same type, but it's (\"{}\" or \"{}\"). SQLSTATE: 42K09{};",
        spark_name(l)?,
        spark_name(r)?,
        type_sql(&left),
        type_sql(&right),
        place(sql, start(sql, expr)?)
    ))
}

/// Functions whose first input has one Spark type, and that type's text.
const FIRST_INPUT_TYPES: &[(&[&str], &str)] = &[
    (&["upper", "lower", "ucase", "lcase"], "\"STRING\""),
    (
        &[
            "sqrt", "cbrt", "exp", "expm1", "ln", "log10", "log2", "log1p", "sin", "cos", "tan", "asin",
            "acos", "atan", "sinh", "cosh", "tanh", "asinh", "acosh", "atanh", "degrees", "radians",
            "cot", "sec", "csc", "rint", "signum", "sign",
        ],
        "\"DOUBLE\"",
    ),
    (
        &["year", "month", "day", "dayofmonth", "dayofweek", "dayofyear", "weekofyear", "weekday", "quarter"],
        "\"DATE\"",
    ),
    (&["array_max", "array_min"], "\"ARRAY\""),
    (&["element_at"], "(\"ARRAY\" or \"MAP\")"),
    (&["avg", "mean", "sum"], "\"NUMERIC\" or \"ANSI INTERVAL\""),
    (&["format_number"], "\"NUMERIC\""),
    (&["sha1", "sha", "md5", "sha2", "crc32"], "\"BINARY\""),
    (&["bit_and", "bit_or", "bit_xor"], "\"INTEGRAL\""),
];

/// DataFusion's typing errors of the functions in `FIRST_INPUT_TYPES`:
/// Spark's UNEXPECTED_INPUT_TYPE, the type read from the message.
fn table_input_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if message.contains("[DATATYPE_MISMATCH") {
        return None;
    }
    let mentioned = |name: &str| {
        [format!("Function '{name}'"), format!("'{name}' function"), format!("{name} expects"), format!("argument types '{name}(")]
            .iter()
            .any(|pattern| message.contains(pattern.as_str()))
    };
    let (names, required) = FIRST_INPUT_TYPES.iter().find(|(names, _)| names.iter().any(|n| mentioned(n)))?;
    let input = between(message, "argument types '", ")'")
        .and_then(|types| arrow_types(&types[types.find('(')? + 1..]))
        .and_then(|types| types.into_iter().next())
        .or_else(|| between(message, "(DataType: ", ").").and_then(arrow_type))
        .or_else(|| between(message, "but received ", " (DataType").and_then(arrow_type))
        .or_else(|| arrow_type(after(message, ", got ")?.lines().next()?.trim()))?;
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::Function(f) if names.contains(&function_name(f).as_str())))?;
    let Expr::Function(function) = expr else { return None };
    let argument = *arguments(function)?.first()?;
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the {required} type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
        spark_name(expr)?,
        spark_name(argument)?,
        type_sql(&input),
        place(sql, start(sql, expr)?)
    ))
}

/// `element_at(array, '1')`: Spark's INT index, no implicit cast.
fn element_at_index_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let name = ["try_element_at", "element_at"]
        .into_iter()
        .find(|name| message.contains(&format!("{name} array index must be an integer, got ")))?;
    let got = arrow_type(after(message, "array index must be an integer, got ")?.lines().next()?.trim())?;
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::Function(f) if function_name(f) == name))?;
    let Expr::Function(function) = expr else { return None };
    let index = *arguments(function)?.get(1)?;
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The second parameter requires the \"INT\" type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
        // try_element_at is element_at underneath, as Spark names it here.
        spark_name(expr)?.replacen("try_element_at(", "element_at(", 1),
        spark_name(index)?,
        type_sql(&got),
        place(sql, start(sql, expr)?)
    ))
}

/// `array_contains(array<T>, v)` with `v` of another type: Spark's
/// ARRAY_FUNCTION_DIFF_TYPES.
fn array_diff_types_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let name = ["array_contains", "array_position"]
        .into_iter()
        .find(|name| message.contains(&format!("{name} arguments have incompatible element types ")))?;
    let types = match between(message, "argument types '", ")'") {
        Some(types) => arrow_types(&types[types.find('(')? + 1..])?,
        None => {
            // `array_position ... element types T and U`: the array of T, then U.
            let rest = after(message, "incompatible element types ")?.lines().next()?.trim();
            let (element, value) = split_types(rest, " and ")?;
            vec![DataType::List(std::sync::Arc::new(datafusion::arrow::datatypes::Field::new("item", element, true))), value]
        }
    };
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::Function(f) if function_name(f) == name))?;
    let shown = types.iter().map(|t| format!("\"{}\"", type_sql(t))).collect::<Vec<_>>().join(", ");
    Some(format!(
        "[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] Cannot resolve \"{}\" due to data type mismatch: Input to `{name}` should have been \"ARRAY\" followed by a value with same element type, but it's [{shown}]. SQLSTATE: 42K09{};",
        spark_name(expr)?,
        place(sql, start(sql, expr)?)
    ))
}

/// DataFusion's own `a AND b` typing error (the DataFrame API's columns):
/// Spark's BINARY_OP_WRONG_TYPE / BINARY_OP_DIFF_TYPES.
fn raw_logical_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "Cannot infer common argument type for logical boolean operation ")?;
    let rest = rest.lines().next()?.trim();
    let (op, (left, right)) = [(BinaryOperator::And, " AND "), (BinaryOperator::Or, " OR ")]
        .into_iter()
        .find_map(|(op, separator)| Some((op, split_types(rest, separator)?)))?;
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::BinaryOp { op: found, .. } if *found == op))?;
    let name = spark_name(expr)?;
    let at = place(sql, start(sql, expr)?);
    let is_string = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let promoted = |t: &DataType| if t.is_integer() { DataType::Int64 } else { DataType::Float64 };
    let actual = if is_string(&left) && right.is_numeric() {
        Some(promoted(&right))
    } else if is_string(&right) && left.is_numeric() {
        Some(promoted(&left))
    } else if left == right {
        Some(right.clone())
    } else {
        None
    };
    Some(match actual {
        Some(t) => format!(
            "[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"{name}\" due to data type mismatch: the binary operator requires the input type \"BOOLEAN\", not \"{}\". SQLSTATE: 42K09{at};",
            type_sql(&t)
        ),
        None => format!(
            "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"{name}\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{at};",
            type_sql(&left),
            type_sql(&right)
        ),
    })
}

/// DataFusion's `negative(x)` / `positive(x)` coercion error (the DataFrame
/// API's `-col`): Spark's UNEXPECTED_INPUT_TYPE.
fn raw_sign_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let (name, rest) = ["negative", "positive"]
        .into_iter()
        .find_map(|name| Some((name, after(message, &format!("a call to '{name}' function: coercion from "))?)))?;
    let input = arrow_type(rest.split(" to the signature").next()?)?;
    let expr = nodes
        .exprs
        .iter()
        .find(|expr| matches!(expr, Expr::Function(f) if function_name(f) == name))?;
    let Expr::Function(function) = expr else { return None };
    let argument = *arguments(function)?.first()?;
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL\") type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
        spark_name(expr)?,
        spark_name(argument)?,
        type_sql(&input),
        place(sql, start(sql, expr)?)
    ))
}

/// DataFusion's planning-time input errors of `abs` and `array_contains`:
/// Spark's UNEXPECTED_INPUT_TYPE (NULL_TYPE for a NULL array).
fn coercion_input_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    // `size`/`cardinality` and the map extractors name the type themselves.
    let own = ["size", "cardinality", "map_keys", "map_values", "map_entries"].into_iter().find_map(|name| {
        let required = if name.starts_with("map_") { "\"MAP\"" } else { "(\"ARRAY\" or \"MAP\")" };
        let expects = if name.starts_with("map_") { "expects MAP, got " } else { "expects ARRAY or MAP, got " };
        let got = after(message, &format!("{name} {expects}"))?;
        let got = got.lines().next()?.trim();
        Some((name, required, arrow_types(got)?.into_iter().next()?))
    });
    let (name, required, input) = if let Some(own) = own {
        own
    } else {
        let (name, required) = if message.contains("Function 'abs' expects Numeric but received ") {
            (
                "abs",
                "(\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\")",
            )
        } else if message.contains("array_contains expects an ARRAY, got ")
            || message.contains("array_contains requires an ARRAY as its first argument")
        {
            ("array_contains", "\"ARRAY\"")
        } else {
            return None;
        };
        let types = between(message, &format!("argument types '{name}("), ")'. ")
            .or_else(|| between(message, &format!("argument types 'spark_{name}("), ")'. "))?;
        (name, required, arrow_types(types)?.into_iter().next()?)
    };
    let input_sql = type_sql(&input);
    let calls: Vec<&Expr> = nodes
        .exprs
        .iter()
        .filter(|expr| matches!(expr, Expr::Function(f) if function_name(f) == name))
        .collect();
    fn first(expr: &Expr) -> Option<&Expr> {
        match expr {
            Expr::Function(function) => arguments(function)?.first().copied(),
            _ => None,
        }
    }
    // Several calls: the one whose literal argument has the failing type.
    let expr = match calls.as_slice() {
        [only] => *only,
        _ => calls
            .iter()
            .copied()
            .find(|call| first(call).and_then(literal_type).is_some_and(|t| t == input_sql))?,
    };
    let at = place(sql, start(sql, expr)?);
    if input == DataType::Null {
        return Some(format!(
            "[DATATYPE_MISMATCH.NULL_TYPE] Cannot resolve \"{}\" due to data type mismatch: Null typed values cannot be used as arguments of `{name}`. SQLSTATE: 42K09{at};",
            spark_name(expr)?
        ));
    }
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{}\" due to data type mismatch: The first parameter requires the {required} type, however \"{}\" has the type \"{input_sql}\". SQLSTATE: 42K09{at};",
        spark_name(expr)?,
        spark_name(first(expr)?)?
    ))
}

/// `date_part('year', 1)`: Spark's extraction function (`year(1)`) refuses
/// the value.
fn date_part_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let value = after(message, "date_part expects a string field and temporal value, got ")?
        .split_once(" and ")?
        .1;
    let value = value.lines().next()?;
    let value = arrow_type(value.split(". ").next()?.trim_end_matches('.'))?;
    let mut calls = nodes.exprs.iter().filter_map(|expr| match expr {
        Expr::Extract { field, expr: value, .. } => Some((expr, field.to_string(), value.as_ref())),
        Expr::Function(function) if matches!(function_name(function).as_str(), "date_part" | "datepart") => {
            let args = arguments(function)?;
            match args.as_slice() {
                [Expr::Value(field), value] => Some((expr, field.value.to_string().trim_matches('\'').to_owned(), *value)),
                _ => None,
            }
        }
        _ => None,
    });
    let (Some((expr, field, arg)), None) = (calls.next(), calls.next()) else {
        return None;
    };
    let timestamp = "\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\"";
    let (function, required) = match crate::spark_date_part::canonical(&field).as_str() {
        "year" => ("year", "\"DATE\""),
        "month" => ("month", "\"DATE\""),
        "day" => ("dayofmonth", "\"DATE\""),
        "dayofweek" => ("dayofweek", "\"DATE\""),
        "dayofweek_iso" => ("weekday", "\"DATE\""),
        "doy" => ("dayofyear", "\"DATE\""),
        "quarter" => ("quarter", "\"DATE\""),
        "week" => ("weekofyear", "\"DATE\""),
        "yearofweek" => ("yearofweek", "\"DATE\""),
        "hour" => ("hour", timestamp),
        "minute" => ("minute", timestamp),
        "second" => ("secondwithfraction", timestamp),
        _ => return None,
    };
    // `extract(YEAR FROM x)` spans `x` alone: the keyword before it.
    let at = match expr {
        Expr::Extract { expr: value, .. } => sql[..start(sql, value)?].to_ascii_lowercase().rfind("extract")?,
        _ => start(sql, expr)?,
    };
    let arg = spark_name(arg)?;
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{function}({arg})\" due to data type mismatch: The first parameter requires the {required} type, however \"{arg}\" has the type \"{}\". SQLSTATE: 42K09{};",
        type_sql(&value),
        place(sql, at)
    ))
}

/// Spark's text of a higher-order function's argument: a lambda is
/// `lambdafunction(body, params)`.
fn lambda_arg_text(arg: &Expr) -> Option<String> {
    match arg {
        Expr::Lambda(lambda) => {
            let params: Vec<String> = lambda.params.iter().map(|p| p.name.value.clone()).collect();
            Some(format!("lambdafunction({}, {})", spark_name(&lambda.body)?, params.join(", ")))
        }
        other => spark_name(other),
    }
}

/// `transform(i, x -> x)`: Spark's UNEXPECTED_INPUT_TYPE of a higher-order
/// function's ARRAY or MAP argument.
fn lambda_input_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let message = message.split("Error during planning: ").last()?;
    let (head, received) = message.lines().next()?.split_once(", received ")?;
    let (received, index) = match received.rsplit_once(" as argument ") {
        Some((received, index)) => (received, index.trim().parse::<usize>().ok()?),
        None => (received, 0),
    };
    let data_type = arrow_type(received)?;
    let function = head.split_whitespace().next()?;
    // filter/exists share transform's check.
    let (names, required): (&[&str], &str) = match function {
        "transform" | "forall" => {
            (&["transform", "filter", "exists", "array_any_match", "forall"], "ARRAY")
        }
        "aggregate" => (&["aggregate", "reduce"], "ARRAY"),
        "array_sort" => (&["array_sort"], "ARRAY"),
        "zip_with" => (&["zip_with"], "ARRAY"),
        "transform_keys" => (&["transform_keys"], "MAP"),
        "transform_values" => (&["transform_values"], "MAP"),
        "map_filter" => (&["map_filter"], "MAP"),
        _ => return None,
    };
    let mut calls = nodes.exprs.iter().filter(|expr| {
        matches!(expr, Expr::Function(f) if names.iter().any(|n| function_name(f).eq_ignore_ascii_case(n)))
    });
    let (Some(expr @ Expr::Function(call)), None) = (calls.next(), calls.next()) else {
        return None;
    };
    // `exists_lambda_rewrite` spells `exists` as `array_any_match`.
    let name = function_name(call).to_ascii_lowercase().replace("array_any_match", "exists");
    let args = arguments(call)?;
    let mut texts = args.iter().map(|arg| lambda_arg_text(arg)).collect::<Option<Vec<_>>>()?;
    // Spark's default arguments: the identity finish and the ascending order.
    match (name.as_str(), texts.len()) {
        ("aggregate" | "reduce", 3) => texts.push("lambdafunction(id, id)".into()),
        ("array_sort", 1) => texts.push(
            "lambdafunction((IF(((left IS NULL) AND (right IS NULL)), 0, (IF((left IS NULL), 1, (IF((right IS NULL), -1, (IF((left < right), -1, (IF((left > right), 1, 0)))))))))), left, right)".into(),
        ),
        _ => {}
    }
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}({})\" due to data type mismatch: The {} parameter requires the \"{required}\" type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
        texts.join(", "),
        ordinal(index),
        texts.get(index)?,
        type_sql(&data_type),
        place(sql, start(sql, expr)?)
    ))
}

/// `ms || 'x'`: Spark's `concat` refuses a MAP or STRUCT.
/// `st[0]`: Spark's INVALID_EXTRACT_FIELD_TYPE shows the literal index.
fn struct_index_error(message: &str, _sql: &str, nodes: &Nodes) -> Option<String> {
    if !message.contains("[INVALID_EXTRACT_FIELD] a struct field must be extracted with a string literal") {
        return None;
    }
    let mut numbers = nodes.exprs.iter().filter_map(|expr| match expr {
        Expr::CompoundFieldAccess { access_chain, .. } => match access_chain.last()? {
            AccessExpr::Subscript(Subscript::Index { index: Expr::Value(value) }) => match &value.value {
                Value::Number(number, _) => Some(number.clone()),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    });
    let (Some(number), None) = (numbers.next(), numbers.next()) else {
        return None;
    };
    Some(format!(
        "[INVALID_EXTRACT_FIELD_TYPE] Field name should be a non-null string literal, but it's \"{number}\". SQLSTATE: 42000"
    ))
}

fn string_concat_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let rest = after(message, "Cannot infer common string type for string concat operation ")?;
    let (left, right) = rest.lines().next()?.rsplit_once(" || ")?;
    let types = [arrow_type(left)?, arrow_type(right)?];
    let index = types
        .iter()
        .position(|t| matches!(t, DataType::Map(..) | DataType::Struct(_)))?;
    let mut ops = nodes.exprs.iter().filter(|expr| {
        matches!(expr, Expr::BinaryOp { op: sqlparser::ast::BinaryOperator::StringConcat, .. })
    });
    let (Some(expr @ Expr::BinaryOp { left, right, .. }), None) = (ops.next(), ops.next()) else {
        return None;
    };
    let args = [spark_name(left)?, spark_name(right)?];
    Some(format!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"concat({}, {})\" due to data type mismatch: The {} parameter requires the (\"STRING\" or \"BINARY\" or \"ARRAY\") type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
        args[0],
        args[1],
        ordinal(index),
        args[index],
        type_sql(&types[index]),
        place(sql, start(sql, expr)?)
    ))
}

/// `try_add(ts, 1)`: Spark's refusal of the operator underneath (`(ts + 1)`).
fn try_arithmetic_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let (function, rest) = message
        .split_once("Error during planning: ")
        .map_or(message, |(_, rest)| rest)
        .split_once(" does not support argument types ")?;
    let symbol = match function {
        "try_add" => "+",
        "try_subtract" => "-",
        "try_multiply" => "*",
        "try_divide" => "/",
        "try_mod" => "%",
        _ => return None,
    };
    let (left, right) = rest.split(" in the current native implementation").next()?.split_once(" and ")?;
    let (left, right) = (arrow_type(left)?, arrow_type(right)?);
    let mut calls = nodes
        .exprs
        .iter()
        .filter(|expr| matches!(expr, Expr::Function(f) if function_name(f) == function));
    let (Some(expr @ Expr::Function(call)), None) = (calls.next(), calls.next()) else {
        return None;
    };
    let args = arguments(call)?;
    let [a, b] = args.as_slice() else {
        return None;
    };
    Some(format!(
        "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"({} {symbol} {})\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
        spark_name(a)?,
        spark_name(b)?,
        type_sql(&left),
        type_sql(&right),
        place(sql, start(sql, expr)?)
    ))
}

/// `median(dt)`: Spark's TIME cast refusal, without the planner's tail.
fn time_type_error(message: &str, _sql: &str, _nodes: &Nodes) -> Option<String> {
    message
        .contains("[UNSUPPORTED_TIME_TYPE]")
        .then(|| "[UNSUPPORTED_TIME_TYPE] The data type TIME is not supported. SQLSTATE: 0A000".to_owned())
}

/// `nullif(dt, 3)`: Spark's `=` of the two refuses the types.
fn nullif_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let types = between(message, "nullif arguments ", " are not comparable")?;
    let (left, right) = types.split_once(" and ")?;
    let (left, right) = (arrow_type(left)?, arrow_type(right)?);
    let mut calls = nodes
        .exprs
        .iter()
        .filter(|expr| matches!(expr, Expr::Function(f) if function_name(f) == "nullif"));
    let (Some(expr @ Expr::Function(function)), None) = (calls.next(), calls.next()) else {
        return None;
    };
    let right_text = spark_name(arguments(function)?.get(1)?)?;
    Some(format!(
        "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(commonexpressionref() = {right_text})\" due to data type mismatch: the left and right operands of the binary operator have incompatible types (\"{}\" and \"{}\"). SQLSTATE: 42K09{};",
        type_sql(&left),
        type_sql(&right),
        place(sql, start(sql, expr)?)
    ))
}

/// `struct(i).x` without such field: Spark's FIELD_NOT_FOUND with the
/// struct's field names.
fn raw_struct_field_error(message: &str, _sql: &str, nodes: &Nodes) -> Option<String> {
    let field = between(message, "Field ", " not found in struct")?;
    nodes.exprs.iter().find_map(|expr| {
        let Expr::CompoundFieldAccess { root, access_chain } = expr else {
            return None;
        };
        let named = access_chain.iter().any(|access| {
            matches!(access, sqlparser::ast::AccessExpr::Dot(Expr::Identifier(ident)) if ident.value == field)
        });
        if !named {
            return None;
        }
        let names: Vec<String> = match root.as_ref() {
            Expr::Struct { values, fields } if fields.is_empty() => values
                .iter()
                .enumerate()
                .map(|(index, arg)| match arg {
                    Expr::Identifier(ident) => ident.value.clone(),
                    Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()).unwrap_or_default(),
                    Expr::Named { name, .. } => name.value.clone(),
                    _ => format!("col{}", index + 1),
                })
                .collect(),
            _ => return None,
        };
        let names = names.iter().map(|n| format!("`{n}`")).collect::<Vec<_>>().join(", ");
        Some(format!(
            "[FIELD_NOT_FOUND] No such struct field `{field}` in {names}. SQLSTATE: 42704"
        ))
    })
}

/// A DataFusion signature refusal (`... argument types 'date_trunc(Utf8,
/// Int32)'`) of a function with Spark's input types: its UNEXPECTED_INPUT_TYPE.
fn signature_input_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    if message.contains("[DATATYPE_MISMATCH") {
        return None;
    }
    let call = between(message, "argument types '", ")'")?;
    let (name, types) = call.split_once('(')?;
    let types = if types.is_empty() { Vec::new() } else { arrow_types(types)? };
    let spark = crate::spark_implicit_casts::signature_input_error(name, &types)?;
    function_input_error(&spark, sql, nodes)
}

/// The analyzer's function input errors: named from the SQL, at the call.
fn function_input_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let at = message.find("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"")?;
    let message = message[at..].lines().next()?;
    // A coercion error carries DataFusion's `No function matches ...` after.
    let message = match message.find(" SQLSTATE: 42K09") {
        Some(stop) => &message[..stop + " SQLSTATE: 42K09".len()],
        None => message,
    };
    if message.contains("; line ") {
        return None;
    }
    let named = between(message, "Cannot resolve \"", "\" due")?;
    let name = &named[..named.find('(')?];
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return None;
    }
    let word = between(message, "mismatch: The ", " parameter")?;
    let index = (0..8).find(|i| ordinal(*i) == word.trim_end_matches("..."))?;
    let input = between(message, "however \"", "\" has the type")?;
    // Names of one function (the error may carry either).
    const ALIASES: &[&[&str]] = &[
        &["sign", "signum"],
        &["datediff", "date_diff"],
        &["ceil", "ceiling"],
        &["pow", "power"],
        &["day", "dayofmonth"],
        &["stddev", "stddev_samp", "std"],
        &["variance", "var_samp"],
        &["every", "bool_and"],
        &["length", "char_length", "character_length", "len"],
        &["any", "some", "bool_or"],
        &["rlike", "regexp", "regexp_like"],
    ];
    let group = ALIASES
        .iter()
        .find(|group| group.iter().any(|alias| alias.eq_ignore_ascii_case(name)))
        .copied()
        .unwrap_or(std::slice::from_ref(&name));
    // `substring(..)`/`trim(..)` parse as their own expressions.
    fn special<'a>(group: &[&str], expr: &'a Expr) -> Option<Vec<&'a Expr>> {
        match expr {
            Expr::Substring { expr, substring_from, substring_for, .. }
                if group.iter().any(|n| matches!(*n, "substring" | "substr")) =>
            {
                Some(std::iter::once(expr.as_ref()).chain(substring_from.as_deref()).chain(substring_for.as_deref()).collect())
            }
            Expr::Trim { expr, .. } if group.iter().any(|n| matches!(*n, "trim" | "ltrim" | "rtrim" | "btrim")) => {
                Some(vec![expr.as_ref()])
            }
            Expr::RLike { expr, pattern, .. } if group.contains(&"rlike") => Some(vec![expr.as_ref(), pattern.as_ref()]),
            Expr::Like { expr, pattern, .. } if group.contains(&"like") => Some(vec![expr.as_ref(), pattern.as_ref()]),
            _ => None,
        }
    }
    let mut calls = nodes.exprs.iter().filter(|expr| {
        special(group, expr).is_some()
            || matches!(expr, Expr::Function(function)
                if group.iter().any(|alias| function_name(function).eq_ignore_ascii_case(alias)))
    });
    let (Some(expr), None) = (calls.next(), calls.next()) else {
        return None;
    };
    let args = match expr {
        Expr::Function(function) => arguments(function)?,
        other => special(group, other)?,
    };
    // `?n`: the call's argument n (Spark's position can differ: `LOG(E(), x)`).
    let shown = input.strip_prefix('?').and_then(|n| n.parse::<usize>().ok()).unwrap_or(index);
    let arg = *args.get(shown)?;
    // Spark places `x LIKE p` / `x RLIKE p` at the operator.
    let at = match expr {
        Expr::Like { expr: inner, .. } | Expr::RLike { expr: inner, .. } => {
            let from = start(sql, inner)?;
            let upper = sql[from..].to_ascii_uppercase();
            from + ["RLIKE", "REGEXP", "LIKE"].iter().filter_map(|word| upper.find(word)).min()?
        }
        _ => start(sql, expr)?,
    };
    if named.contains(" collate ") {
        return Some(format!("{message}{};", place(sql, at)));
    }
    Some(format!(
        "{}{};",
        message
            .replacen(
                &format!("\"{named}\""),
                // Spark's outer generator wraps `explode`, the name it shows.
                &format!("\"{}\"", spark_name(expr)?.replacen("explode_outer(", "explode(", 1)),
                1,
            )
            .replacen(&format!("however \"{input}\""), &format!("however \"{}\"", spark_name(arg)?), 1),
        place(sql, at)
    ))
}

/// A Spark-worded analysis error still without its origin: placed at the
/// one expression of the query with the name it shows.
fn named_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let at = message.find("[DATATYPE_MISMATCH.")?;
    let message = &message[at..];
    let stop = message.find(" SQLSTATE: 42K09")? + " SQLSTATE: 42K09".len();
    let message = &message[..stop];
    if message.contains("; line ") {
        return None;
    }
    let name = between(message, "Cannot resolve \"", "\" due")?;
    // `nvl`/`ifnull` are Spark's `coalesce` underneath, the name it shows.
    let shown = |expr: &Expr| {
        let written = spark_name(expr)?;
        Some(match written.split_once('(') {
            Some(("nvl" | "ifnull", rest)) => format!("coalesce({rest}"),
            _ => written,
        })
    };
    // `dt + n` / `n + dt` / `dt - n` are Spark's `date_add`/`date_sub`.
    let date_arithmetic = |expr: &Expr| -> Option<String> {
        let Expr::BinaryOp { left, op, right } = expr else {
            return None;
        };
        let (l, r) = (spark_name(left)?, spark_name(right)?);
        let forms = match op {
            BinaryOperator::Plus => vec![format!("date_add({l}, {r})"), format!("date_add({r}, {l})")],
            BinaryOperator::Minus => vec![format!("date_sub({l}, {r})")],
            _ => return None,
        };
        forms.into_iter().find(|form| form.eq_ignore_ascii_case(name))
    };
    // `pmod(?)`: the one call of that function, named as Spark shows it.
    if let Some(function) = name.strip_suffix("(?)") {
        let mut calls = nodes.exprs.iter().filter(|expr| {
            matches!(expr, Expr::Function(f) if function_name(f).eq_ignore_ascii_case(function))
        });
        let (Some(expr), None) = (calls.next(), calls.next()) else {
            return None;
        };
        let message = message.replacen(&format!("\"{name}\""), &format!("\"{}\"", spark_name(expr)?), 1);
        return Some(format!("{message}{};", place(sql, start(sql, expr)?)));
    }
    let mut named = nodes.exprs.iter().filter(|expr| shown(expr).as_deref() == Some(name));
    let (expr, message) = match (named.next(), named.next()) {
        (Some(expr), None) => (expr, message.to_owned()),
        (None, _) => {
            let mut dated = nodes.exprs.iter().filter_map(|expr| Some((expr, date_arithmetic(expr)?)));
            let (Some((expr, form)), None) = (dated.next(), dated.next()) else {
                return None;
            };
            // The argument texts as Spark writes them (`E()`).
            let (_, args) = form.split_once('(')?;
            let (_, written) = name.split_once('(')?;
            let args = args.strip_suffix(')')?;
            let written = written.strip_suffix(')')?;
            let (_, days) = args.split_once(", ")?;
            let (_, written_days) = written.split_once(", ")?;
            let message = message
                .replacen(&format!("\"{name}\""), &format!("\"{form}\""), 1)
                .replacen(&format!("however \"{written_days}\""), &format!("however \"{days}\""), 1);
            (expr, message)
        }
        _ => return None,
    };
    // Spark places `x IN (...)` at its IN.
    let at = match expr {
        Expr::InList { expr: inner, .. } => after_space(sql, end(sql, inner)?),
        _ => start(sql, expr)?,
    };
    Some(format!("{message}{};", place(sql, at)))
}

/// DataFusion's planning errors for `array`/`if`/`ifnull` inputs without a
/// common type: Spark's DATA_DIFF_TYPES.
fn raw_diff_types_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let (function, types) = if let Some(types) = between(message, "Failed to unify argument types of array: [", "]") {
        ("array", arrow_types(types)?)
    } else if let Some(input) = between(message, "For function 'if' ", " is not a boolean or null") {
        // `if(s, 1, 2)`: Spark does not cast the condition.
        let input = arrow_type(input)?;
        let mut calls = nodes.exprs.iter().filter(|expr| {
            matches!(expr, Expr::Function(f) if matches!(function_name(f).as_str(), "if" | "iff"))
        });
        let (Some(expr), None) = (calls.next(), calls.next()) else {
            return None;
        };
        let Expr::Function(call) = expr else {
            return None;
        };
        let args = arguments(call)?;
        let names = args.iter().map(|arg| spark_name(arg)).collect::<Option<Vec<_>>>()?;
        return Some(format!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"(IF({}))\" due to data type mismatch: The first parameter requires the \"BOOLEAN\" type, however \"{}\" has the type \"{}\". SQLSTATE: 42K09{};",
            names.join(", "),
            names.first()?,
            type_sql(&input),
            place(sql, start(sql, expr)?)
        ));
    } else if let Some((function, types)) = ["greatest", "least"].into_iter().find_map(|name| {
        Some((name, between(message, &format!("argument types '{name}("), ")'")?))
    }) {
        (function, arrow_types(types)?)
    } else if let Some(types) = between(message, "argument types 'if(", ")'") {
        ("if", arrow_types(types)?.split_off(1))
    } else if let Some(types) = between(message, "ifnull arguments have no common type: ", "\n")
        .or_else(|| after(message, "ifnull arguments have no common type: "))
    {
        let (a, b) = split_types(types.trim(), " and ")?;
        ("ifnull", vec![a, b])
    } else {
        return None;
    };
    if !crate::spark_cast_rules::no_common_type(&types, true) {
        return None;
    }
    let names: &[&str] = match function {
        "array" => &["array"],
        "greatest" => &["greatest"],
        "least" => &["least"],
        "if" => &["if", "iff"],
        _ => &["ifnull", "nvl"],
    };
    let mut calls = nodes.exprs.iter().filter(|expr| {
        matches!(expr, Expr::Function(f) if names.contains(&function_name(f).as_str()))
    });
    let (Some(expr), None) = (calls.next(), calls.next()) else {
        return None;
    };
    let Expr::Function(call) = expr else {
        return None;
    };
    let args = arguments(call)?
        .iter()
        .map(|arg| spark_name(arg))
        .collect::<Option<Vec<_>>>()?
        .join(", ");
    let listed = |separator: &str| {
        types.iter().map(|t| format!("\"{}\"", type_sql(t))).collect::<Vec<_>>().join(separator)
    };
    let (name, shown, list) = match function {
        "array" => (format!("array({args})"), "array", format!("({})", listed(" or "))),
        "if" => (format!("(IF({args}))"), "if", format!("[{}]", listed(", "))),
        "greatest" | "least" => (format!("{function}({args})"), function, format!("[{}]", listed(", "))),
        _ => (format!("coalesce({args})"), "coalesce", format!("({})", listed(" or "))),
    };
    Some(format!(
        "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"{name}\" due to data type mismatch: Input to `{shown}` should all be the same type, but it's {list}. SQLSTATE: 42K09{};",
        place(sql, start(sql, expr)?)
    ))
}

/// The analyzer's `-x` / `+x` / `~x` input errors: named from the SQL, placed.
fn unary_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let at = message.find("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"")?;
    let message = message[at..].lines().next()?;
    if message.contains("; line ") {
        return None;
    }
    let (text, wanted) = if let Some(text) = between(message, "resolve \"(- ", ")\" due") {
        (text, UnaryOperator::Minus)
    } else if let Some(text) = between(message, "resolve \"(+ ", ")\" due") {
        (text, UnaryOperator::Plus)
    } else if let Some(text) = between(message, "resolve \"~", "\" due") {
        (text, UnaryOperator::BitwiseNot)
    } else {
        return None;
    };
    // Spark's dialect reads `~x` as the call `~`(x).
    let (expr, inner) = nodes.exprs.iter().find_map(|expr| match expr {
        Expr::UnaryOp { op, expr: inner } if *op == wanted => Some((expr, inner.as_ref())),
        Expr::Function(function)
            if wanted == UnaryOperator::BitwiseNot && function_name(function) == "~" =>
        {
            Some((expr, *arguments(function)?.first()?))
        }
        _ => None,
    })?;
    let at = match wanted {
        UnaryOperator::BitwiseNot => sql[..start(sql, inner)?].rfind('~')?,
        _ => start(sql, expr)?,
    };
    Some(format!(
        "{}{};",
        message.replace(&format!("\"{text}\""), &format!("\"{}\"", spark_name(inner)?))
            .replacen(&format!(" {text})"), &format!(" {})", spark_name(inner)?), 1)
            .replacen(&format!("~{text}\""), &format!("~{}\"", spark_name(inner)?), 1),
        place(sql, at)
    ))
}

/// INTERSECT/EXCEPT column types (the analyzer's text): Spark's position,
/// the set operation's first SELECT.
fn set_operation_error(message: &str, sql: &str, nodes: &Nodes) -> Option<String> {
    let start = message.find("[INCOMPATIBLE_COLUMN_TYPE] ")?;
    let message = message[start..].lines().next()?;
    let wanted = if message.contains("] INTERSECT ") {
        SetOperator::Intersect
    } else if message.contains("] EXCEPT ") {
        SetOperator::Except
    } else {
        return None;
    };
    let body = nodes.queries.iter().find_map(|query| match query.body.as_ref() {
        body @ SetExpr::SetOperation { op, .. }
            if *op == wanted || (wanted == SetOperator::Except && *op == SetOperator::Minus) =>
        {
            Some(body)
        }
        _ => None,
    })?;
    Some(format!("{message}{};", place(sql, set_start(sql, body)?)))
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
    // Only aggregates selected: Spark's HAVING sees just their outputs.
    let only_aggregates = select.projection.iter().all(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            has_aggregate(expr) || literal_type(expr).is_some()
        }
        _ => false,
    });
    if only_aggregates && select.having.is_some() {
        let calls = aggregate_calls(&select.having);
        let mut column = None;
        let _ = sqlparser::ast::visit_expressions(&select.having, |expr| {
            if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_))
                && !calls.iter().any(|call| contains(call, expr))
            {
                column = Some(expr.clone());
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });
        if let Some(column) = column {
            let proposal = select
                .projection
                .iter()
                .filter_map(item_name)
                .collect::<Vec<_>>();
            // Spark lists the closest names first.
            let wanted = column.to_string().replace('`', "");
            let mut proposal = proposal;
            // Ties in name order, as Spark.
            proposal.sort_by_cached_key(|name| {
                (datafusion::common::utils::datafusion_strsim::levenshtein(name, &wanted), name.clone())
            });
            let proposal = proposal
                .iter()
                .map(|name| format!("`{}`", name.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(", ");
            return Some(format!(
                "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `{}` cannot be resolved. Did you mean one of the following? [{proposal}]. SQLSTATE: 42703{};",
                column.to_string().replace('`', ""),
                place(sql, start(sql, &column)?)
            ));
        }
    }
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
                "This feature is not implemented: Unsupported CAST from Struct(\"col1\": non-null Int32) to List(Int32)",
                "SELECT CAST(map(1,2) AS STRING) x, CAST(struct(1) AS ARRAY<INT>)"
            ),
            "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"struct(1)\" due to data type mismatch: cannot cast \"STRUCT<col1: INT NOT NULL>\" to \"ARRAY<INT>\". SQLSTATE: 42K09; line 1 pos 35;"
        );
        assert_eq!(
            error(
                "Error during planning: Execution error: Function 'abs' user-defined coercion failed with: Error during planning: Function 'abs' expects Numeric but received List(non-null Int32). No function matches the given name and argument types 'abs(List(non-null Int32, field: 'element'))'. You might need to add explicit type casts.",
                "SELECT abs(array(1))"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"abs(array(1))\" due to data type mismatch: The first parameter requires the (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\") type, however \"array(1)\" has the type \"ARRAY<INT>\". SQLSTATE: 42K09; line 1 pos 7;"
        );
        assert_eq!(
            error(
                "Error during planning: Execution error: Function 'abs' user-defined coercion failed with: Error during planning: Function 'abs' expects Numeric but received Boolean. No function matches the given name and argument types 'abs(Boolean)'. You might need to add explicit type casts.",
                "SELECT abs('1'), abs(true)"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"abs(true)\" due to data type mismatch: The first parameter requires the (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO MONTH\") type, however \"true\" has the type \"BOOLEAN\". SQLSTATE: 42K09; line 1 pos 17;"
        );
        assert_eq!(
            error(
                "Error during planning: Execution error: Function 'array_contains' user-defined coercion failed with: Error during planning: array_contains expects an ARRAY, got Map(\"entries\": non-null Struct(\"key\": non-null Int32, \"value\": non-null Int32), unsorted). No function matches the given name and argument types 'array_contains(Map(\"entries\": non-null Struct(\"key\": non-null Int32, \"value\": non-null Int32), unsorted), Int32)'. You might need to add explicit type casts.",
                "SELECT array_contains(map(1,2), 1)"
            ),
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"array_contains(map(1, 2), 1)\" due to data type mismatch: The first parameter requires the \"ARRAY\" type, however \"map(1, 2)\" has the type \"MAP<INT, INT>\". SQLSTATE: 42K09; line 1 pos 7;"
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
