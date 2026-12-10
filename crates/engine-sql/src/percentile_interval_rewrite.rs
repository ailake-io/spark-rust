//! Preserve Spark ANSI interval qualifiers on percentile SQL literals.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use sqlparser::ast::{
    DateTimeField, Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, Query, Value, Visit, VisitMut, Visitor,
    VisitorMut,
};
use sqlparser::dialect::SparkSqlDialect;
use sqlparser::parser::Parser;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum IntervalKind {
    YearMonth,
    DayTime,
}

/// Rewrites explicit ANSI interval literals in percentile WITHIN GROUP ordering
/// expressions before DataFusion turns every interval literal into MonthDayNano.
pub(crate) fn rewrite_percentile_interval_literals(sql: &str) -> Option<String> {
    let mut statements = Parser::parse_sql(&SparkSqlDialect {}, sql).ok()?;
    let mut rewriter = PercentileIntervalLiteralRewriter::default();
    let _ = VisitMut::visit(&mut statements, &mut rewriter);
    rewriter.changed.then(|| {
        statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

#[derive(Default)]
struct PercentileIntervalLiteralRewriter {
    changed: bool,
    percentile_queries: Vec<bool>,
}

impl VisitorMut for PercentileIntervalLiteralRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let parent_contains_percentile = self.percentile_queries.last().copied().unwrap_or(false);
        self.percentile_queries
            .push(parent_contains_percentile || query_contains_percentile(query));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.percentile_queries.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &mut SqlExpr) -> ControlFlow<Self::Break> {
        if let SqlExpr::Interval(_) = expression {
            if self.percentile_queries.last().copied().unwrap_or(false) {
                if let Some((kind, units)) = rewrite_units_for_interval_literal(expression) {
                    *expression = typed_interval_function(kind, units);
                    self.changed = true;
                }
            }
            return ControlFlow::Continue(());
        }
        let SqlExpr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let name = function.name.to_string().to_ascii_lowercase();
        if !matches!(name.as_str(), "percentile_cont" | "percentile_disc") {
            return ControlFlow::Continue(());
        }
        if function.within_group.len() != 1 {
            return ControlFlow::Continue(());
        }
        let order_expression = &mut function.within_group[0].expr;
        let Some((kind, units)) = rewrite_units_for_interval_literal(order_expression) else {
            return ControlFlow::Continue(());
        };
        *order_expression = typed_interval_function(kind, units);
        self.changed = true;
        ControlFlow::Continue(())
    }
}

#[derive(Default)]
struct PercentileCallDetector {
    found: bool,
}

impl Visitor for PercentileCallDetector {
    type Break = ();

    fn pre_visit_expr(&mut self, expression: &SqlExpr) -> ControlFlow<Self::Break> {
        if let SqlExpr::Function(function) = expression {
            let name = function.name.to_string().to_ascii_lowercase();
            self.found |= matches!(name.as_str(), "percentile_cont" | "percentile_disc");
        }
        ControlFlow::Continue(())
    }
}

fn query_contains_percentile(query: &Query) -> bool {
    let mut detector = PercentileCallDetector::default();
    let _ = query.visit(&mut detector);
    detector.found
}

fn rewrite_units_for_interval_literal(expression: &SqlExpr) -> Option<(IntervalKind, i64)> {
    let SqlExpr::Interval(interval) = expression else {
        return None;
    };
    if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
        return None;
    }
    let text = match interval.value.as_ref() {
        SqlExpr::Value(value) => match &value.value {
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => text.clone(),
            _ => return None,
        },
        _ => return None,
    };
    let leading = interval.leading_field.as_ref()?;
    if is_year_month_field(leading) {
        let months = match interval.last_field.as_ref() {
            Some(trailing) => parse_year_month(&text, leading, trailing)?,
            None => parse_year_month_single(&text, leading)?,
        };
        Some((IntervalKind::YearMonth, months))
    } else if is_day_time_field(leading) {
        parse_day_time_millis(&text, leading, interval.last_field.as_ref())
            .map(|millis| (IntervalKind::DayTime, millis))
    } else {
        None
    }
}

fn is_year_month_field(field: &DateTimeField) -> bool {
    matches!(
        field,
        DateTimeField::Year | DateTimeField::Years | DateTimeField::Month | DateTimeField::Months
    )
}

fn is_day_time_field(field: &DateTimeField) -> bool {
    matches!(
        field,
        DateTimeField::Day
            | DateTimeField::Days
            | DateTimeField::Hour
            | DateTimeField::Hours
            | DateTimeField::Minute
            | DateTimeField::Minutes
            | DateTimeField::Second
            | DateTimeField::Seconds
    )
}

fn parse_year_month_single(text: &str, leading: &DateTimeField) -> Option<i64> {
    let (negative, digits) = signed_magnitude(text)?;
    let value = digits.parse::<i64>().ok()?;
    let months = if matches!(leading, DateTimeField::Year | DateTimeField::Years) {
        value.checked_mul(12)?
    } else {
        value
    };
    Some(if negative { -months } else { months })
}

fn parse_year_month(text: &str, leading: &DateTimeField, trailing: &DateTimeField) -> Option<i64> {
    if !matches!(leading, DateTimeField::Year | DateTimeField::Years)
        || !matches!(trailing, DateTimeField::Month | DateTimeField::Months)
    {
        return None;
    }
    let (negative, digits) = signed_magnitude(text)?;
    let (years, months) = digits.split_once('-')?;
    let years = years.parse::<i64>().ok()?;
    let months = months.parse::<i64>().ok()?;
    if months >= 12 {
        return None;
    }
    let total = years.checked_mul(12)?.checked_add(months)?;
    Some(if negative { -total } else { total })
}

fn signed_magnitude(text: &str) -> Option<(bool, &str)> {
    let text = text.trim();
    if let Some(value) = text.strip_prefix('-') {
        Some((true, value))
    } else if let Some(value) = text.strip_prefix('+') {
        Some((false, value))
    } else {
        Some((false, text))
    }
}

fn parse_day_time_millis(
    text: &str,
    leading: &DateTimeField,
    trailing: Option<&DateTimeField>,
) -> Option<i64> {
    let (negative, magnitude) = signed_magnitude(text)?;
    let mut fields = magnitude.split_whitespace();
    let first = fields.next()?;
    let time_text = fields.next();
    if fields.next().is_some() {
        return None;
    }
    let total_ms;
    match leading {
        DateTimeField::Day | DateTimeField::Days => {
            let mut day_ms = first.parse::<i64>().ok()?.checked_mul(86_400_000)?;
            if let Some(time) = time_text {
                let parts = time.split(':').collect::<Vec<_>>();
                day_ms = day_ms.checked_add(parse_clock_millis(&parts, trailing)?)?;
            } else if trailing.is_some() {
                return None;
            }
            total_ms = day_ms;
        }
        DateTimeField::Hour | DateTimeField::Hours => {
            let parts = first.split(':').collect::<Vec<_>>();
            total_ms = parse_clock_millis(&parts, trailing)?;
        }
        DateTimeField::Minute | DateTimeField::Minutes => {
            let parts = first.split(':').collect::<Vec<_>>();
            total_ms = parse_minute_millis(&parts, trailing)?;
        }
        DateTimeField::Second | DateTimeField::Seconds => {
            total_ms = parse_seconds_millis(first)?;
            if trailing.is_some() {
                return None;
            }
        }
        _ => return None,
    }
    Some(if negative { -total_ms } else { total_ms })
}

fn parse_clock_millis(parts: &[&str], trailing: Option<&DateTimeField>) -> Option<i64> {
    let hours = parts.first()?.parse::<i64>().ok()?;
    let mut total = hours.checked_mul(3_600_000)?;
    match (parts.len(), trailing) {
        (1, None) | (1, Some(DateTimeField::Hour | DateTimeField::Hours)) => {}
        (2, Some(DateTimeField::Minute | DateTimeField::Minutes)) => {
            total = total.checked_add(parts[1].parse::<i64>().ok()?.checked_mul(60_000)?)?;
        }
        (3, Some(DateTimeField::Second | DateTimeField::Seconds)) => {
            let minutes = parts[1].parse::<i64>().ok()?;
            total = total.checked_add(minutes.checked_mul(60_000)?)?;
            total = total.checked_add(parse_seconds_millis(parts[2])?)?;
        }
        _ => return None,
    }
    Some(total)
}

fn parse_minute_millis(parts: &[&str], trailing: Option<&DateTimeField>) -> Option<i64> {
    let minutes = parts.first()?.parse::<i64>().ok()?;
    let mut total = minutes.checked_mul(60_000)?;
    match (parts.len(), trailing) {
        (1, None) | (1, Some(DateTimeField::Minute | DateTimeField::Minutes)) => {}
        (2, Some(DateTimeField::Second | DateTimeField::Seconds)) => {
            total = total.checked_add(parse_seconds_millis(parts[1])?)?;
        }
        _ => return None,
    }
    Some(total)
}

fn parse_seconds_millis(text: &str) -> Option<i64> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let whole = whole.parse::<i64>().ok()?;
    if fraction.len() > 3 && fraction[3..].bytes().any(|byte| byte != b'0') {
        // Arrow IntervalDayTime stores milliseconds. Leave submillisecond
        // literals untouched instead of silently changing their value.
        return None;
    }
    let mut millis = fraction.chars().take(3).collect::<String>();
    while millis.len() < 3 {
        millis.push('0');
    }
    whole.checked_mul(1_000)?.checked_add(if millis.is_empty() {
        0
    } else {
        millis.parse::<i64>().ok()?
    })
}

fn typed_interval_function(kind: IntervalKind, units: i64) -> SqlExpr {
    let name = match kind {
        IntervalKind::YearMonth => "spark_interval_year_month",
        IntervalKind::DayTime => "spark_interval_day_time",
    };
    let argument = SqlExpr::Value(Value::Number(units.to_string(), false).with_empty_span());
    SqlExpr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))],
            clauses: vec![],
        }),
        within_group: vec![],
        filter: None,
        null_treatment: None,
        over: None,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkIntervalLiteralTypeFunction {
    kind: IntervalKind,
    name: &'static str,
    return_type: DataType,
    signature: Signature,
}

impl SparkIntervalLiteralTypeFunction {
    pub(crate) fn year_month() -> Self {
        Self::new(
            "spark_interval_year_month",
            IntervalKind::YearMonth,
            DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::YearMonth),
        )
    }

    pub(crate) fn day_time() -> Self {
        Self::new(
            "spark_interval_day_time",
            IntervalKind::DayTime,
            DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::DayTime),
        )
    }

    fn new(name: &'static str, kind: IntervalKind, return_type: DataType) -> Self {
        Self {
            kind,
            name,
            return_type,
            signature: Signature::one_of(vec![TypeSignature::Any(1)], Volatility::Immutable),
        }
    }

    fn convert(&self, value: ScalarValue) -> Result<ScalarValue> {
        if value.is_null() {
            return ScalarValue::try_new_null(&self.return_type);
        }
        let units = match value.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(value)) => value,
            other => {
                return Err(DataFusionError::Execution(format!(
                    "{} expects an integer interval literal, got {other:?}",
                    self.name
                )));
            }
        };
        match self.kind {
            IntervalKind::YearMonth => {
                let months = i32::try_from(units).map_err(|_| {
                    DataFusionError::Execution("year-month interval is out of range".into())
                })?;
                Ok(ScalarValue::IntervalYearMonth(Some(months)))
            }
            IntervalKind::DayTime => {
                let days = units / 86_400_000;
                let millis = units % 86_400_000;
                let days = i32::try_from(days).map_err(|_| {
                    DataFusionError::Execution("day-time interval is out of range".into())
                })?;
                Ok(ScalarValue::IntervalDayTime(Some(
                    datafusion::arrow::datatypes::IntervalDayTimeType::make_value(
                        days,
                        millis as i32,
                    ),
                )))
            }
        }
    }
}

impl ScalarUDFImpl for SparkIntervalLiteralTypeFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        match argument_types {
            [
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64,
            ] => Ok(self.return_type.clone()),
            [other] => Err(DataFusionError::Plan(format!(
                "{} requires integer interval units, got {other}",
                self.name
            ))),
            _ => Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.name
            ))),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if args.arg_fields.len() != 1 {
            return Err(DataFusionError::Plan(format!(
                "{} requires exactly one argument",
                self.name
            )));
        }
        self.return_type(&[args.arg_fields[0].data_type().clone()])?;
        Ok(Arc::new(Field::new(
            self.name,
            self.return_type.clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return Err(DataFusionError::Execution(format!(
                "{} requires exactly one argument",
                self.name
            )));
        };
        self.return_type(&[input.data_type()])?;
        match input {
            ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(self.convert(value.clone())?)),
            ColumnarValue::Array(array) => {
                let units = cast(array, &DataType::Int64)?;
                let units = units.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    DataFusionError::Internal("interval units were not INT64".into())
                })?;
                let values = (0..units.len())
                    .map(|index| {
                        let value = if units.is_null(index) {
                            ScalarValue::Int64(None)
                        } else {
                            ScalarValue::Int64(Some(units.value(index)))
                        };
                        self.convert(value)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(ColumnarValue::Array(ScalarValue::iter_to_array(values)?))
            }
        }
    }
}
