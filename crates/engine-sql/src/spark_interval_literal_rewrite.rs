//! Rewrite qualified ANSI interval literals to the Spark native constructor.

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sqlparser::ast::{
    DateTimeField, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, UnaryOperator, Value, VisitMut,
    VisitorMut,
};
use sqlparser::parser::Parser;
use std::ops::ControlFlow;
use std::sync::Arc;

pub const SPARK_INTERVAL_TYPE_METADATA: &str = "spark.interval.type";

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkIntervalTypeMarker {
    name: String,
    interval_type: String,
    signature: Signature,
}

impl SparkIntervalTypeMarker {
    pub(crate) fn new(interval_type: &str) -> Self {
        Self {
            name: format!("spark_interval_type_{}", interval_type.replace(' ', "_")),
            interval_type: interval_type.to_owned(),
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkIntervalTypeMarker {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        let [data_type] = types else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one interval argument",
                self.name
            )));
        };
        if !matches!(data_type, DataType::Interval(_) | DataType::Duration(_)) {
            return Err(DataFusionError::Plan(format!(
                "{} expects an interval, got {data_type}",
                self.name
            )));
        }
        Ok(data_type.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let [field] = args.arg_fields.as_ref() else {
            return Err(DataFusionError::Plan(format!(
                "{} expects one interval argument",
                self.name
            )));
        };
        self.return_type(std::slice::from_ref(field.data_type()))?;
        Ok(Arc::new(
            Field::new(&self.name, field.data_type().clone(), field.is_nullable()).with_metadata(
                [(
                    SPARK_INTERVAL_TYPE_METADATA.to_owned(),
                    self.interval_type.clone(),
                )]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} expects one argument",
                self.name
            )));
        };
        Ok(value.clone())
    }
}

pub(crate) fn rewrite_qualified_intervals(sql: &str) -> Option<String> {
    let marked = mark_interval_types(sql);
    let mut statements = Parser::parse_sql(
        &crate::spark_dialect::SparkDialect,
        marked.as_deref().unwrap_or(sql),
    )
    .ok()?;
    let mut rewriter = IntervalRewriter::default();
    let _ = statements.visit(&mut rewriter);
    (rewriter.changed || marked.is_some()).then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct IntervalRewriter {
    changed: bool,
    /// Frames of the window calls being visited, kept out of the rewrite:
    /// DataFusion reads only `INTERVAL` literals as RANGE offsets.
    frames: Vec<Option<sqlparser::ast::WindowFrame>>,
}

fn window_spec(expression: &mut Expr) -> Option<&mut sqlparser::ast::WindowSpec> {
    match expression {
        Expr::Function(Function {
            over: Some(sqlparser::ast::WindowType::WindowSpec(spec)),
            ..
        }) => Some(spec),
        _ => None,
    }
}

const INTERVAL_TYPE_PREFIX: &str = "__spark_interval_type_";

/// sqlparser cannot read `INTERVAL DAY [TO SECOND]` as a type: replace each
/// such type (an `INTERVAL` keyword directly followed by a field word) with
/// a custom type name the cast rewrite below recognizes.
fn mark_interval_types(sql: &str) -> Option<String> {
    use sqlparser::tokenizer::{Location, Token, Tokenizer};
    if !sql.to_ascii_lowercase().contains("interval") {
        return None;
    }
    let tokens = Tokenizer::new(&crate::spark_dialect::SparkDialect, sql)
        .tokenize_with_location()
        .ok()?;
    let field = |index: usize| match tokens.get(index).map(|token| &token.token) {
        Some(Token::Word(word)) if word.quote_style.is_none() => {
            let name = word.value.to_ascii_lowercase();
            ["year", "month", "day", "hour", "minute", "second"]
                .contains(&name.as_str())
                .then_some(name)
        }
        _ => None,
    };
    let word = |index: usize, text: &str| {
        matches!(tokens.get(index).map(|token| &token.token), Some(Token::Word(word)) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(text))
    };
    let next_solid = |from: usize| {
        (from..tokens.len()).find(|&index| !matches!(tokens[index].token, Token::Whitespace(_)))
    };
    // Byte offset of a 1-based line/column (columns count chars).
    let line_starts: Vec<usize> = std::iter::once(0)
        .chain(sql.match_indices('\n').map(|(at, _)| at + 1))
        .collect();
    let offset = |location: Location| -> Option<usize> {
        let line = *line_starts.get(usize::try_from(location.line).ok()?.checked_sub(1)?)?;
        let column = usize::try_from(location.column).ok()?.checked_sub(1)?;
        Some(
            sql[line..]
                .char_indices()
                .nth(column)
                .map_or(sql.len(), |(at, _)| line + at),
        )
    };
    let mut replacements: Vec<(usize, usize, String)> = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        if word(index, "interval") {
            if let Some(start_at) = next_solid(index + 1) {
                if let Some(start) = field(start_at) {
                    let mut name = start;
                    let mut last = start_at;
                    if let Some(to_at) = next_solid(start_at + 1).filter(|&at| word(at, "to")) {
                        if let Some(end_at) = next_solid(to_at + 1) {
                            if let Some(end) = field(end_at) {
                                name = format!("{name}_to_{end}");
                                last = end_at;
                            }
                        }
                    }
                    let from = offset(tokens[index].span.start)?;
                    let to = offset(tokens[last].span.end)?;
                    replacements.push((from, to, format!("{INTERVAL_TYPE_PREFIX}{name}")));
                    index = last + 1;
                    continue;
                }
            }
        }
        index += 1;
    }
    if replacements.is_empty() {
        return None;
    }
    let mut out = sql.to_owned();
    for (from, to, text) in replacements.into_iter().rev() {
        out.replace_range(from..to, &text);
    }
    Some(out)
}

/// `CAST(x AS INTERVAL q)` → `spark_interval_type_q(spark_cast_interval(x, 'q', '<cast sql>'))`.
fn rewrite_interval_cast(expression: &mut Expr) -> bool {
    let Expr::Cast {
        expr, data_type, ..
    } = expression
    else {
        return false;
    };
    let sqlparser::ast::DataType::Custom(name, modifiers) = data_type else {
        return false;
    };
    let type_name = name.to_string().to_ascii_lowercase();
    let Some(qualifier) = type_name.strip_prefix(INTERVAL_TYPE_PREFIX) else {
        return false;
    };
    if !modifiers.is_empty() {
        return false;
    }
    let qualifier = qualifier.replace('_', " ");
    let cast_sql = format!(
        "CAST({} AS INTERVAL {})",
        restore_interval_types(&expr.to_string()),
        qualifier.to_ascii_uppercase()
    );
    let text = |value: String| {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::SingleQuotedString(value).with_empty_span(),
        )))
    };
    let value = (**expr).clone();
    let call = function_call(
        "spark_cast_interval",
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![
                FunctionArg::Unnamed(FunctionArgExpr::Expr(value)),
                text(qualifier.clone()),
                text(cast_sql),
            ],
            clauses: vec![],
        }),
    );
    *expression = marker_call(&qualifier, call);
    true
}

/// Undo [`mark_interval_types`] in text shown to users.
fn restore_interval_types(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find(INTERVAL_TYPE_PREFIX) {
        out.push_str(&rest[..at]);
        let tail = &rest[at + INTERVAL_TYPE_PREFIX.len()..];
        let end = tail
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(tail.len());
        out.push_str("INTERVAL ");
        out.push_str(&tail[..end].replace('_', " ").to_ascii_uppercase());
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

const INTERVAL_FIELDS: [&str; 6] = ["year", "month", "day", "hour", "minute", "second"];

/// `(start, end)` field indexes of a marker such as `spark_interval_type_day_to_hour`.
fn marker_range(expression: &Expr) -> Option<(usize, usize)> {
    let Expr::Function(function) = expression else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    let qualifier = name.strip_prefix("spark_interval_type_")?;
    let (start, end) = qualifier.split_once("_to_").unwrap_or((qualifier, qualifier));
    let index = |name: &str| INTERVAL_FIELDS.iter().position(|field| *field == name);
    Some((index(start)?, index(end)?))
}

/// Spark widens VALUES columns of one interval family to the union of
/// their fields (`HOUR` and `DAY` rows give `DAY TO HOUR`).
fn widen_values_intervals(values: &mut sqlparser::ast::Values) -> bool {
    let width = values.rows.first().map_or(0, |row| row.len());
    let mut changed = false;
    for column in 0..width {
        let ranges: Vec<Option<(usize, usize)>> = values
            .rows
            .iter()
            .map(|row| row.get(column).and_then(marker_range))
            .collect();
        let present: Vec<(usize, usize)> = ranges.iter().flatten().copied().collect();
        let Some(first) = present.first() else {
            continue;
        };
        let year_month = first.0 < 2;
        if present.iter().any(|range| (range.0 < 2) != year_month)
            || present.iter().all(|range| range == first)
        {
            continue;
        }
        let start = present.iter().map(|range| range.0).min().unwrap_or(first.0);
        let end = present.iter().map(|range| range.1).max().unwrap_or(first.1);
        let qualifier = if start == end {
            INTERVAL_FIELDS[start].to_owned()
        } else {
            format!("{}_to_{}", INTERVAL_FIELDS[start], INTERVAL_FIELDS[end])
        };
        for row in values.rows.iter_mut() {
            if let Some(Expr::Function(function)) = row.get_mut(column) {
                if marker_range(&Expr::Function(function.clone())).is_some() {
                    function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(
                        format!("spark_interval_type_{qualifier}"),
                    ))]);
                    changed = true;
                }
            }
        }
    }
    changed
}

impl VisitorMut for IntervalRewriter {
    type Break = ();

    fn post_visit_query(
        &mut self,
        query: &mut sqlparser::ast::Query,
    ) -> ControlFlow<Self::Break> {
        if let sqlparser::ast::SetExpr::Values(values) = query.body.as_mut() {
            if widen_values_intervals(values) {
                self.changed = true;
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(spec) = window_spec(expression) {
            self.frames.push(spec.window_frame.take());
        }
        if rewrite_interval_cast(expression) {
            self.changed = true;
            return ControlFlow::Continue(());
        }
        if let Expr::Function(function) = expression {
            if let Some(name) = rewrite_interval_arithmetic(function) {
                function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]);
                self.changed = true;
                return ControlFlow::Continue(());
            }
        }
        let Expr::Interval(interval) = expression else {
            return ControlFlow::Continue(());
        };
        let Some(leading) = interval.leading_field.as_ref() else {
            return ControlFlow::Continue(());
        };
        if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
            return ControlFlow::Continue(());
        }
        let Some(text) = interval_text(interval.value.as_ref()) else {
            return ControlFlow::Continue(());
        };
        let Some(arguments) = interval_arguments(&text, leading, interval.last_field.as_ref())
        else {
            return ControlFlow::Continue(());
        };
        let year_month = matches!(
            leading,
            DateTimeField::Year
                | DateTimeField::Years
                | DateTimeField::Month
                | DateTimeField::Months
        );
        let function_name = if year_month {
            "make_ym_interval"
        } else {
            "make_interval"
        };
        let interval_value = make_interval(function_name, arguments);
        let type_marker = interval_type_name(leading, interval.last_field.as_ref());
        *expression = marker_call(&type_marker, interval_value);
        self.changed = true;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<Self::Break> {
        if let Some(spec) = window_spec(expression) {
            spec.window_frame = self.frames.pop().flatten();
            // DataFusion reads only a quoted value (`INTERVAL '1' DAY`).
            if let Some(frame) = &mut spec.window_frame {
                for bound in std::iter::once(&mut frame.start_bound).chain(frame.end_bound.as_mut())
                {
                    if let sqlparser::ast::WindowFrameBound::Preceding(Some(offset))
                    | sqlparser::ast::WindowFrameBound::Following(Some(offset)) = bound
                    {
                        if let Expr::Interval(interval) = offset.as_mut() {
                            if let Expr::Value(value) = interval.value.as_mut() {
                                if let Value::Number(number, _) = &value.value {
                                    value.value = Value::SingleQuotedString(number.clone());
                                    self.changed = true;
                                }
                            }
                        }
                    }
                }
            }
        }
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(arguments) = &function.args else {
            return ControlFlow::Continue(());
        };
        let values = arguments
            .args
            .iter()
            .filter_map(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => Some(expression),
                _ => None,
            })
            .collect::<Vec<_>>();
        let function_name = function.name.to_string().to_ascii_lowercase();
        let rewritten_name = match (function_name.as_str(), values.as_slice()) {
            ("abs", [value]) if is_interval_type_marker(value) => Some("spark_interval_abs"),
            _ => None,
        };
        if let Some(name) = rewritten_name {
            function.name = ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]);
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}

fn rewrite_interval_arithmetic(function: &mut Function) -> Option<&'static str> {
    let name = function.name.to_string().to_ascii_lowercase();
    let FunctionArguments::List(arguments) = &mut function.args else {
        return None;
    };
    if name != "abs" || arguments.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) = &mut arguments.args[0] else {
        return None;
    };
    let (interval_type, interval_value) = rewrite_interval_value(expression)?;
    *expression = marker_call(&interval_type, interval_value);
    Some("spark_interval_abs")
}

fn rewrite_interval_value(expression: &Expr) -> Option<(String, Expr)> {
    let Expr::Interval(interval) = expression else {
        return None;
    };
    let leading = interval.leading_field.as_ref()?;
    if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
        return None;
    }
    let text = interval_text(interval.value.as_ref())?;
    let arguments = interval_arguments(&text, leading, interval.last_field.as_ref())?;
    let year_month = matches!(
        leading,
        DateTimeField::Year | DateTimeField::Years | DateTimeField::Month | DateTimeField::Months
    );
    let function_name = if year_month {
        "make_ym_interval"
    } else {
        "make_interval"
    };
    let interval_value = make_interval(function_name, arguments);
    let type_name = interval_type_name(leading, interval.last_field.as_ref());
    Some((type_name, interval_value))
}

fn is_interval_type_marker(expression: &Expr) -> bool {
    let Expr::Function(function) = expression else {
        return false;
    };
    function
        .name
        .to_string()
        .to_ascii_lowercase()
        .starts_with("spark_interval_type_")
}

fn interval_type_name(leading: &DateTimeField, trailing: Option<&DateTimeField>) -> String {
    let start = date_time_field_name(leading);
    trailing.map_or(start.clone(), |trailing| {
        format!("{start} to {}", date_time_field_name(trailing))
    })
}

fn date_time_field_name(field: &DateTimeField) -> String {
    match field {
        DateTimeField::Year | DateTimeField::Years => "year",
        DateTimeField::Month | DateTimeField::Months => "month",
        DateTimeField::Day | DateTimeField::Days => "day",
        DateTimeField::Hour | DateTimeField::Hours => "hour",
        DateTimeField::Minute | DateTimeField::Minutes => "minute",
        DateTimeField::Second | DateTimeField::Seconds => "second",
        _ => "day to second",
    }
    .to_owned()
}

fn marker_call(interval_type: &str, value: Expr) -> Expr {
    function_call(
        &format!("spark_interval_type_{}", interval_type.replace(' ', "_")),
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(value))],
            clauses: vec![],
        }),
    )
}

fn function_call(name: &str, args: FunctionArguments) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn interval_text(value: &Expr) -> Option<String> {
    match value {
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
            Value::Number(text, _) => Some(text.clone()),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => interval_text(expr).map(|value| format!("-{value}")),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => interval_text(expr),
        _ => None,
    }
}

fn interval_arguments(
    text: &str,
    leading: &DateTimeField,
    trailing: Option<&DateTimeField>,
) -> Option<Vec<String>> {
    let (negative, magnitude) = if let Some(value) = text.trim().strip_prefix('-') {
        (true, value)
    } else if let Some(value) = text.trim().strip_prefix('+') {
        (false, value)
    } else {
        (false, text.trim())
    };
    let sign = |value: String| if negative { format!("-{value}") } else { value };

    match (leading, trailing) {
        (
            DateTimeField::Year | DateTimeField::Years,
            Some(DateTimeField::Month | DateTimeField::Months),
        ) => {
            let (years, months) = magnitude.split_once('-')?;
            let years = years.parse::<u64>().ok()?;
            let months = months.parse::<u64>().ok()?;
            if months >= 12 {
                return None;
            }
            Some(vec![sign(years.to_string()), sign(months.to_string())])
        }
        (DateTimeField::Year | DateTimeField::Years, None) => {
            Some(vec![sign(magnitude.parse::<u64>().ok()?.to_string())])
        }
        (DateTimeField::Month | DateTimeField::Months, None) => Some(vec![
            sign("0".into()),
            sign(magnitude.parse::<u64>().ok()?.to_string()),
        ]),
        (DateTimeField::Day | DateTimeField::Days, trailing) => {
            let mut pieces = magnitude.split_whitespace();
            let days = pieces.next()?.parse::<u64>().ok()?;
            let time = pieces.next();
            if pieces.next().is_some() {
                return None;
            }
            let mut args = vec!["0".into(), "0".into(), "0".into(), sign(days.to_string())];
            match (time, trailing) {
                (None, None | Some(DateTimeField::Day | DateTimeField::Days)) => {}
                (Some(time), Some(DateTimeField::Hour | DateTimeField::Hours)) => {
                    let hours = time.parse::<u64>().ok()?;
                    args.push(sign(hours.to_string()));
                }
                (Some(time), Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    let (hours, minutes) = time.split_once(':')?;
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                (Some(time), Some(DateTimeField::Second | DateTimeField::Seconds)) => {
                    let parts = time.split(':').collect::<Vec<_>>();
                    if parts.len() != 3 {
                        return None;
                    }
                    args.push(sign(parts[0].parse::<u64>().ok()?.to_string()));
                    args.push(sign(parts[1].parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(parts[2])?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Hour | DateTimeField::Hours, trailing) => {
            let mut args = vec!["0".into(), "0".into(), "0".into(), "0".into()];
            match (
                magnitude.split(':').collect::<Vec<_>>().as_slice(),
                trailing,
            ) {
                ([hours], None | Some(DateTimeField::Hour | DateTimeField::Hours)) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                }
                ([hours, minutes], Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                (
                    [hours, minutes, seconds],
                    Some(DateTimeField::Second | DateTimeField::Seconds),
                ) => {
                    args.push(sign(hours.parse::<u64>().ok()?.to_string()));
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(seconds)?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Minute | DateTimeField::Minutes, trailing) => {
            let mut args = vec!["0".into(), "0".into(), "0".into(), "0".into(), "0".into()];
            match (
                magnitude.split(':').collect::<Vec<_>>().as_slice(),
                trailing,
            ) {
                ([minutes], None | Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                }
                ([minutes, seconds], Some(DateTimeField::Second | DateTimeField::Seconds)) => {
                    args.push(sign(minutes.parse::<u64>().ok()?.to_string()));
                    args.push(sign(valid_seconds(seconds)?));
                }
                _ => return None,
            }
            Some(args)
        }
        (DateTimeField::Second | DateTimeField::Seconds, None) => Some(vec![
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            "0".into(),
            sign(valid_seconds(magnitude)?),
        ]),
        _ => None,
    }
}

fn valid_seconds(value: &str) -> Option<String> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    whole.parse::<u64>().ok()?;
    if !fraction.bytes().all(|byte| byte.is_ascii_digit()) || fraction.len() > 9 {
        return None;
    }
    Some(value.to_owned())
}

fn make_interval(function_name: &str, arguments: Vec<String>) -> Expr {
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(function_name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: arguments
                .into_iter()
                .map(|value| {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                        Value::Number(value, false).with_empty_span(),
                    )))
                })
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

#[cfg(test)]
mod interval_type_tests {
    #[test]
    fn rewrites_interval_type_casts() {
        let sql = super::rewrite_qualified_intervals(
            "SELECT CAST(x AS INTERVAL DAY TO SECOND), INTERVAL '1' DAY, CAST(NULL AS interval year)",
        )
        .unwrap();
        assert!(sql.contains("spark_cast_interval(x, 'day to second', 'CAST(x AS INTERVAL DAY TO SECOND)')"), "{sql}");
        assert!(sql.contains("spark_cast_interval(NULL, 'year'"), "{sql}");
        assert!(!sql.contains("__spark_interval_type_"), "{sql}");
        assert!(super::mark_interval_types("SELECT 'interval day'").is_none());
        let sql = super::rewrite_qualified_intervals(
            "SELECT CAST('INTERVAL ''3'' HOUR' AS INTERVAL HOUR),\n  CAST(x AS INTERVAL day)",
        )
        .unwrap();
        assert!(sql.contains("'INTERVAL ''3'' HOUR', 'hour'"), "{sql}");
        assert!(sql.contains("spark_cast_interval(x, 'day'"), "{sql}");
    }
}
