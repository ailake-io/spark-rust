//! Spark's `CAST(x AS INTERVAL <start> [TO <end>])` for ANSI interval types.
//!
//! The SQL rewrite turns the cast into
//! `spark_cast_interval(x, '<qualifier>', '<cast sql>')`; this function
//! converts strings, exact numerics and other intervals like Spark and tags
//! the result with the interval qualifier.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, IntervalMonthDayNano, IntervalUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::spark_interval_literal_rewrite::SPARK_INTERVAL_TYPE_METADATA;

const MICROS_PER_DAY: i128 = 86_400_000_000;
const MICROS_PER_HOUR: i128 = 3_600_000_000;
const MICROS_PER_MINUTE: i128 = 60_000_000;
const MICROS_PER_SECOND: i128 = 1_000_000;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkCastInterval {
    signature: Signature,
}

impl SparkCastInterval {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

/// Field of an interval qualifier such as `day to second`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Unit {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
}

impl Unit {
    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "year" => Unit::Year,
            "month" => Unit::Month,
            "day" => Unit::Day,
            "hour" => Unit::Hour,
            "minute" => Unit::Minute,
            "second" => Unit::Second,
            _ => return None,
        })
    }

    fn year_month(self) -> bool {
        matches!(self, Unit::Year | Unit::Month)
    }

    /// Months (year-month) or microseconds (day-time) in one unit.
    fn size(self) -> i128 {
        match self {
            Unit::Year => 12,
            Unit::Month => 1,
            Unit::Day => MICROS_PER_DAY,
            Unit::Hour => MICROS_PER_HOUR,
            Unit::Minute => MICROS_PER_MINUTE,
            Unit::Second => 1,
        }
    }

    /// Size of the unit a value is truncated to (seconds keep microseconds).
    fn truncation(self) -> i128 {
        if self == Unit::Second {
            1
        } else {
            self.size()
        }
    }

    /// Size a numeric value is multiplied by (seconds are whole seconds).
    fn numeric_scale(self) -> i128 {
        if self == Unit::Second {
            MICROS_PER_SECOND
        } else {
            self.size()
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Qualifier {
    start: Unit,
    end: Unit,
}

impl Qualifier {
    fn parse(text: &str) -> Option<Self> {
        let text = text.trim().to_ascii_lowercase();
        let (start, end) = match text.split_once(" to ") {
            Some((start, end)) => (Unit::parse(start.trim())?, Unit::parse(end.trim())?),
            None => {
                let unit = Unit::parse(&text)?;
                (unit, unit)
            }
        };
        (start <= end && start.year_month() == end.year_month()).then_some(Self { start, end })
    }

    fn year_month(self) -> bool {
        self.start.year_month()
    }

    fn name(self) -> String {
        let name = |unit: Unit| format!("{unit:?}").to_ascii_lowercase();
        if self.start == self.end {
            name(self.start)
        } else {
            format!("{} to {}", name(self.start), name(self.end))
        }
    }

    fn data_type(self) -> DataType {
        if self.year_month() {
            DataType::Interval(IntervalUnit::YearMonth)
        } else {
            DataType::Interval(IntervalUnit::MonthDayNano)
        }
    }

    /// Spark's `[+|-]d h:m:s.n`-style pattern for the qualifier.
    fn pattern(self) -> String {
        if self.year_month() {
            return match (self.start, self.end) {
                (Unit::Year, Unit::Month) => "y-m",
                (Unit::Year, _) => "y",
                _ => "m",
            }
            .to_owned();
        }
        let piece = |unit: Unit| match unit {
            Unit::Day => "d",
            Unit::Hour => "h",
            Unit::Minute => "m",
            _ => "s.n",
        };
        let units = [Unit::Day, Unit::Hour, Unit::Minute, Unit::Second];
        let mut pattern = String::new();
        for unit in units
            .into_iter()
            .filter(|unit| *unit >= self.start && *unit <= self.end)
        {
            if !pattern.is_empty() {
                pattern.push(if pattern == "d" { ' ' } else { ':' });
            }
            pattern.push_str(piece(unit));
        }
        pattern
    }

    fn format_error(self, value: &str) -> DataFusionError {
        let pattern = self.pattern();
        let name = self.name();
        let upper = name.to_ascii_uppercase();
        let message = if self.year_month() {
            format!(
                "[INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING] Error parsing '{value}' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match year-month format of `[+|-]{pattern}`, `INTERVAL [+|-]'[+|-]{pattern}' {upper}` when cast to interval {name}: {value}. SQLSTATE: 22006"
            )
        } else {
            format!(
                "[INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE] Error parsing '{value}' to interval. Please ensure that the value provided is in a valid format for defining an interval. You can reference the documentation for the correct format. Interval string does not match day-time format of `[+|-]{pattern}`, `INTERVAL [+|-]'[+|-]{pattern}' {upper}` when cast to interval {name}: {value}. Set \"spark.sql.legacy.fromDayTimeString.enabled\" to \"true\" to restore the behavior before Spark 3.0. SQLSTATE: 22006"
            )
        };
        DataFusionError::Execution(message)
    }

    /// Months or microseconds of a string in the qualifier's format.
    fn parse_value(self, text: &str) -> Result<i128> {
        let trimmed = text.trim();
        let parsed = parse_wrapped(trimmed, self).or_else(|| parse_bare(trimmed, self));
        parsed.ok_or_else(|| self.format_error(text))
    }

    fn scalar(self, amount: i128) -> Result<ScalarValue> {
        let overflow = interval_overflow;
        if self.year_month() {
            let months = i32::try_from(amount).map_err(|_| overflow())?;
            return Ok(ScalarValue::IntervalYearMonth(Some(months)));
        }
        i64::try_from(amount).map_err(|_| overflow())?;
        Ok(ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano {
            months: 0,
            days: (amount / MICROS_PER_DAY) as i32,
            nanoseconds: ((amount % MICROS_PER_DAY) * 1_000) as i64,
        })))
    }
}

fn interval_overflow() -> DataFusionError {
    DataFusionError::Execution(
        "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals. SQLSTATE: 22015".into(),
    )
}

/// `INTERVAL [+|-]'<value>' <qualifier>` with the target's own qualifier.
fn parse_wrapped(text: &str, qualifier: Qualifier) -> Option<i128> {
    let lower = text.to_ascii_lowercase();
    let rest = lower.strip_prefix("interval")?.trim_start();
    let (negative, rest) = match rest.strip_prefix('-') {
        Some(rest) => (true, rest.trim_start()),
        None => (false, rest.strip_prefix('+').unwrap_or(rest).trim_start()),
    };
    let rest = rest.strip_prefix('\'')?;
    let (value, rest) = rest.split_once('\'')?;
    let written = Qualifier::parse(rest.trim())?;
    if written.start != qualifier.start || written.end != qualifier.end {
        return None;
    }
    let amount = parse_bare(value.trim(), qualifier)?;
    Some(if negative { -amount } else { amount })
}

fn parse_bare(text: &str, qualifier: Qualifier) -> Option<i128> {
    let (negative, body) = match text.strip_prefix('-') {
        Some(body) => (true, body),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let number = |part: &str| -> Option<i128> {
        (!part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse().ok())
            .flatten()
    };
    let amount = if qualifier.year_month() {
        match (qualifier.start, qualifier.end) {
            (Unit::Year, Unit::Month) => {
                let (years, months) = body.split_once('-')?;
                let months = number(months)?;
                (months < 12).then_some(())?;
                number(years)?.checked_mul(12)?.checked_add(months)?
            }
            (Unit::Year, _) => number(body)?.checked_mul(12)?,
            _ => number(body)?,
        }
    } else {
        let mut pieces: Vec<&str> = Vec::new();
        let (day, time) = if qualifier.start == Unit::Day && qualifier.end != Unit::Day {
            let (day, time) = body.split_once(' ')?;
            (Some(day), time.trim_start())
        } else if qualifier.start == Unit::Day {
            (Some(body), "")
        } else {
            (None, body)
        };
        if !time.is_empty() {
            pieces.extend(time.split(':'));
        }
        let units: Vec<Unit> = [Unit::Hour, Unit::Minute, Unit::Second]
            .into_iter()
            .filter(|unit| *unit >= qualifier.start.max(Unit::Hour) && *unit <= qualifier.end)
            .collect();
        if pieces.len() != units.len() {
            return None;
        }
        let mut micros = match day {
            Some(day) => number(day)?.checked_mul(MICROS_PER_DAY)?,
            None => 0,
        };
        for (piece, unit) in pieces.into_iter().zip(units) {
            let part = if unit == Unit::Second {
                seconds_micros(piece)?
            } else {
                number(piece)?.checked_mul(unit.size())?
            };
            micros = micros.checked_add(part)?;
        }
        micros
    };
    Some(if negative { -amount } else { amount })
}

/// `s[.n]` to microseconds, nanosecond digits truncated.
fn seconds_micros(text: &str) -> Option<i128> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 9
    {
        return None;
    }
    let mut digits = fraction.to_owned();
    digits.truncate(6);
    while digits.len() < 6 {
        digits.push('0');
    }
    whole
        .parse::<i128>()
        .ok()?
        .checked_mul(MICROS_PER_SECOND)?
        .checked_add(digits.parse::<i128>().ok()?)
}

fn literal_text(args: &ReturnFieldArgs, index: usize) -> Option<String> {
    match args.scalar_arguments.get(index)? {
        Some(ScalarValue::Utf8(Some(text))) => Some(text.clone()),
        _ => None,
    }
}

fn source_interval_type(field: &Field) -> Option<String> {
    if let Some(name) = field.metadata().get(SPARK_INTERVAL_TYPE_METADATA) {
        return Some(name.clone());
    }
    match field.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) => Some("year to month".into()),
        DataType::Interval(_) => Some("day to second".into()),
        _ => None,
    }
}

fn castable(data_type: &DataType, source: Option<&Qualifier>, target: Qualifier) -> bool {
    match data_type {
        DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Decimal128(_, _) => true,
        DataType::Interval(_) => {
            source.is_some_and(|source| source.year_month() == target.year_month())
        }
        _ => false,
    }
}

impl ScalarUDFImpl for SparkCastInterval {
    fn name(&self) -> &str {
        "spark_cast_interval"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _types: &[DataType]) -> Result<DataType> {
        Err(DataFusionError::Internal(
            "spark_cast_interval uses return_field_from_args".into(),
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let qualifier = literal_text(&args, 1)
            .and_then(|text| Qualifier::parse(&text))
            .ok_or_else(|| {
                DataFusionError::Plan("spark_cast_interval needs an interval qualifier".into())
            })?;
        let input = &args.arg_fields[0];
        let source_name = source_interval_type(input);
        let source = source_name.as_deref().and_then(Qualifier::parse);
        if !castable(input.data_type(), source.as_ref(), qualifier) {
            let from = match &source_name {
                Some(name) => format!("INTERVAL {}", name.to_ascii_uppercase()),
                None => crate::spark_ddl_type_name(input.data_type())
                    .unwrap_or_else(|_| input.data_type().to_string())
                    .to_ascii_uppercase(),
            };
            let target = format!("INTERVAL {}", qualifier.name().to_ascii_uppercase());
            let sql = literal_text(&args, 2).unwrap_or_default();
            return Err(DataFusionError::Plan(format!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve \"{sql}\" due to data type mismatch: cannot cast \"{from}\" to \"{target}\". SQLSTATE: 42K09"
            )));
        }
        Ok(Arc::new(
            Field::new(self.name(), qualifier.data_type(), true).with_metadata(
                [(SPARK_INTERVAL_TYPE_METADATA.to_owned(), qualifier.name())]
                    .into_iter()
                    .collect::<std::collections::HashMap<_, _>>(),
            ),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let qualifier = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(text))) => Qualifier::parse(text),
            _ => None,
        }
        .ok_or_else(|| {
            DataFusionError::Execution("spark_cast_interval needs an interval qualifier".into())
        })?;
        let source = source_interval_type(&args.arg_fields[0])
            .as_deref()
            .and_then(Qualifier::parse);
        let convert = |value: ScalarValue| -> Result<ScalarValue> {
            if value.is_null() {
                return ScalarValue::try_new_null(&qualifier.data_type());
            }
            let amount = match value {
                ScalarValue::Utf8(Some(text))
                | ScalarValue::LargeUtf8(Some(text))
                | ScalarValue::Utf8View(Some(text)) => qualifier.parse_value(&text)?,
                ScalarValue::Decimal128(Some(raw), _, scale) => {
                    let scaled = raw.checked_mul(qualifier.end.numeric_scale());
                    let power = 10_i128.checked_pow(u32::from(scale.unsigned_abs()));
                    match (scaled, power) {
                        (Some(scaled), Some(power)) if scale >= 0 => {
                            crate::try_avg::div_half_up(scaled, power)
                        }
                        (Some(scaled), Some(power)) => {
                            scaled.checked_mul(power).ok_or_else(interval_overflow)?
                        }
                        _ => return Err(interval_overflow()),
                    }
                }
                ScalarValue::IntervalYearMonth(Some(months)) => {
                    let unit = qualifier.end.truncation();
                    i128::from(months) / unit * unit
                }
                ScalarValue::IntervalMonthDayNano(Some(value)) => {
                    if source.is_some_and(|source| source.year_month()) {
                        let unit = qualifier.end.truncation();
                        i128::from(value.months) / unit * unit
                    } else {
                        let micros = i128::from(value.days) * MICROS_PER_DAY
                            + i128::from(value.nanoseconds) / 1_000;
                        let unit = qualifier.end.truncation();
                        micros / unit * unit
                    }
                }
                other => {
                    let integer = other.cast_to(&DataType::Int64)?;
                    let ScalarValue::Int64(Some(integer)) = integer else {
                        return Err(DataFusionError::Execution(format!(
                            "cannot cast {other:?} to an interval"
                        )));
                    };
                    i128::from(integer) * qualifier.end.numeric_scale() // i64 × ≤8.64e10 fits i128
                }
            };
            qualifier.scalar(amount)
        };
        match &args.args[0] {
            ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(convert(value.clone())?)),
            ColumnarValue::Array(array) => {
                let values = (0..array.len())
                    .map(|row| convert(ScalarValue::try_from_array(array, row)?))
                    .collect::<Result<Vec<_>>>()?;
                let array: ArrayRef = if values.is_empty() {
                    datafusion::arrow::array::new_empty_array(&qualifier.data_type())
                } else {
                    ScalarValue::iter_to_array(values)?
                };
                Ok(ColumnarValue::Array(array))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str, qualifier: &str) -> Option<i128> {
        Qualifier::parse(qualifier)
            .and_then(|qualifier| qualifier.parse_value(text).ok())
    }

    #[test]
    fn parses_spark_interval_strings() {
        assert_eq!(parse(" 1 ", "day"), Some(MICROS_PER_DAY));
        assert_eq!(parse("-1 02", "day to hour"), Some(-(MICROS_PER_DAY + 2 * MICROS_PER_HOUR)));
        assert_eq!(parse("INTERVAL '3' HOUR", "hour"), Some(3 * MICROS_PER_HOUR));
        assert_eq!(parse("INTERVAL '3' HOUR", "day"), None);
        assert_eq!(parse("1 day", "day"), None);
        assert_eq!(parse("1:02.5", "minute to second"), Some(MICROS_PER_MINUTE + 2_500_000));
        assert_eq!(parse("-1-11", "year to month"), Some(-23));
        assert_eq!(parse("2", "year"), Some(24));
        assert_eq!(parse(&"9".repeat(38), "day"), None);
        assert_eq!(parse(&format!("1 {}", "9".repeat(38)), "day to hour"), None);
        assert_eq!(Qualifier::parse("day to second").unwrap().pattern(), "d h:m:s.n");
        assert_eq!(Qualifier::parse("minute to second").unwrap().pattern(), "m:s.n");
    }
}

/// Qualifier of an interval field, from Spark's metadata or its Arrow type.
pub(crate) fn interval_qualifier(field: &Field) -> Option<String> {
    match field.data_type() {
        DataType::Interval(IntervalUnit::YearMonth) | DataType::Interval(IntervalUnit::MonthDayNano) => {
            source_interval_type(field).filter(|_name| {
                field.data_type() == &DataType::Interval(IntervalUnit::YearMonth)
                    || field.metadata().contains_key(SPARK_INTERVAL_TYPE_METADATA)
            })
        }
        _ => None,
    }
}

/// `CAST(interval AS <exact numeric>)`: the amount in the qualifier's end
/// unit as DECIMAL(38, 6), truncated toward zero except for seconds.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkIntervalToNumber {
    signature: Signature,
}

impl SparkIntervalToNumber {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    datafusion::logical_expr::TypeSignature::Any(2),
                    datafusion::logical_expr::TypeSignature::Any(3),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkIntervalToNumber {
    fn name(&self) -> &str {
        "spark_interval_to_number"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Decimal128(38, 6))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let qualifier = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(text))) => Qualifier::parse(text),
            _ => None,
        }
        .ok_or_else(|| {
            DataFusionError::Execution("spark_interval_to_number needs a qualifier".into())
        })?;
        let unit = qualifier.end.truncation();
        // Optional integer target (`TINYINT`, ...): out of range is CAST_OVERFLOW.
        let target = match args.args.get(2) {
            Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(name)))) => Some(name.clone()),
            _ => None,
        };
        let bounds = target.as_deref().and_then(|name| {
            Some(match name {
                "TINYINT" => (i128::from(i8::MIN), i128::from(i8::MAX)),
                "SMALLINT" => (i128::from(i16::MIN), i128::from(i16::MAX)),
                "INT" => (i128::from(i32::MIN), i128::from(i32::MAX)),
                "BIGINT" => (i128::from(i64::MIN), i128::from(i64::MAX)),
                _ => return None,
            })
        });
        let qualifier_name = qualifier.name();
        let convert = |value: ScalarValue| -> Result<ScalarValue> {
            let original = value.clone();
            let amount = match value {
                ScalarValue::IntervalYearMonth(Some(months)) => {
                    i128::from(months) / unit * MICROS_PER_SECOND
                }
                ScalarValue::IntervalMonthDayNano(Some(value)) if qualifier.year_month() => {
                    i128::from(value.months) / unit * MICROS_PER_SECOND
                }
                ScalarValue::IntervalMonthDayNano(Some(value)) => {
                    let micros = i128::from(value.days) * MICROS_PER_DAY
                        + i128::from(value.nanoseconds) / 1_000;
                    if qualifier.end == Unit::Second {
                        micros
                    } else {
                        micros / unit * MICROS_PER_SECOND
                    }
                }
                _ => return Ok(ScalarValue::Decimal128(None, 38, 6)),
            };
            if let (Some((low, high)), Some(target)) = (bounds, target.as_deref()) {
                let whole = amount / MICROS_PER_SECOND;
                if whole < low || whole > high {
                    let text = crate::spark_temporal_string::interval_text(&original, &qualifier_name)
                        .unwrap_or_default();
                    return Err(DataFusionError::Execution(format!(
                        "[CAST_OVERFLOW] The value {text} of the type \"INTERVAL {}\" cannot be cast to \"{target}\" due to an overflow. Use `try_cast` to tolerate overflow and return NULL instead. SQLSTATE: 22003",
                        qualifier_name.to_ascii_uppercase()
                    )));
                }
            }
            Ok(ScalarValue::Decimal128(Some(amount), 38, 6))
        };
        match &args.args[0] {
            ColumnarValue::Scalar(value) => Ok(ColumnarValue::Scalar(convert(value.clone())?)),
            ColumnarValue::Array(array) => {
                let values = (0..array.len())
                    .map(|row| convert(ScalarValue::try_from_array(array, row)?))
                    .collect::<Result<Vec<_>>>()?;
                Ok(ColumnarValue::Array(if values.is_empty() {
                    datafusion::arrow::array::new_empty_array(&DataType::Decimal128(38, 6))
                } else {
                    ScalarValue::iter_to_array(values)?
                }))
            }
        }
    }
}
